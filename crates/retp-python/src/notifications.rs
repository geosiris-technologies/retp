//! `Session.subscribe`, `subscribe_channels`, `start_streaming`, `subscribe_parts` - **conversion,
//! and nothing else**.
//!
//! Behind the `python` feature, like [`crate::bindings`]. The subscriptions themselves are the
//! live session's (`LiveSession::subscribe_to`, `subscribe_channels_to`, `start_streaming_to`,
//! `subscribe_parts_to`), and what an arrival looks like is
//! `retp_client::live::destination::as_json`'s: this file turns that JSON into a Python
//! dictionary, hands it to a callable or a queue, and releases the GIL while it waits. What the
//! answers of the store come to, and how each kind ends, is `crate::streams`'s (plain Rust,
//! tested without an interpreter). **Events reach Python without holding the session**: they are
//! delivered on the live session's dispatcher thread, so requests go on meanwhile.
//!
//! Where an arrival goes is chosen by `to`:
//!
//! - `None`: a bounded queue the returned [`PySubscription`] reads (`for event in sub`,
//!   `sub.get(timeout)`);
//! - a `str` or an `os.PathLike`: a JSON Lines file (`JsonLines::create`, truncating);
//! - a callable: called with the dictionary of each arrival, on the session's dispatcher
//!   thread. A Python exception it raises ends that destination (the session says so
//!   once); it never panics.
//!
//! It follows pyo3 0.29 as the crate locks it (`Python::attach`, `Python::detach`, `Py::get`,
//! `Python::check_signals`).

use std::path::PathBuf;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use retp_client::growing::notification::PartSubscription;
use retp_client::live::destination::as_json;
use retp_client::live::{Destination, Filter, JsonLines, Queue};
use retp_client::native::random_uuid;
use retp_client::notifications::{Watch, uuid_text};
use retp_proto::connection::Event;

use crate::bindings::{PySession, failed};
use crate::lifecycle::{Attempt, attempt_of, end_once};
use crate::session::{Failure, Kind, parse_scope};
use crate::streams::{self, Ending};

/// How many arrivals a subscription without a destination keeps for the reader before the
/// newest are dropped and counted (`Subscription.lost`).
const QUEUE_CAPACITY: usize = 1024;

/// The longest the GIL stays released in one wait: after this the interpreter is asked
/// whether a signal (Ctrl-C) is pending, so that a blocked `get()` can be interrupted.
const SLICE: Duration = Duration::from_millis(100);

/// Where `to` says the arrivals go.
#[derive(Debug, PartialEq, Eq)]
enum Target {
    /// A queue the subscription reads.
    Queue,
    /// A JSON Lines file.
    File(PathBuf),
    /// A Python callable.
    Callable,
}

/// Which target `to` names, given what it is: a path (a `str` or an `os.PathLike`), a
/// callable, or nothing. A path wins over a callable. Plain Rust, so that the dispatch is
/// tested with no interpreter.
fn choose(path: Option<PathBuf>, callable: bool, given: bool) -> Result<Target, String> {
    match (path, callable, given) {
        (Some(path), _, _) => Ok(Target::File(path)),
        (None, true, _) => Ok(Target::Callable),
        (None, false, false) => Ok(Target::Queue),
        (None, false, true) => Err(
            "`to` must be None (read the subscription), a path (a JSON Lines file) or a callable".to_string(),
        ),
    }
}

/// The target of `to`.
fn target_of(to: Option<&Bound<'_, PyAny>>) -> PyResult<Target> {
    let Some(to) = to.filter(|to| !to.is_none()) else {
        return choose(None, false, false).map_err(PyTypeError::new_err);
    };
    // `PathBuf` extraction goes through `os.fspath`: a `str` and any `os.PathLike`.
    let path = to.extract::<PathBuf>().ok();
    choose(path, to.is_callable(), true).map_err(PyTypeError::new_err)
}

/// The JSON text of an arrival (`as_json`, written by the Rust library) as the Python
/// object `json.loads` makes of it: Python's own decoder, not a second conversion (the way
/// `bindings.rs` turns EnergyML JSON into dictionaries).
fn to_python<'py>(py: Python<'py>, json: &str) -> PyResult<Bound<'py, PyAny>> {
    py.import("json")?.call_method1("loads", (json,))
}

/// A [`Destination`] that calls a Python callable with the dictionary of each arrival.
pub struct PyCallback {
    callable: Py<PyAny>,
}

impl PyCallback {
    /// Call `callable` for each arrival.
    pub fn new(callable: Py<PyAny>) -> PyCallback {
        PyCallback { callable }
    }
}

impl Destination for PyCallback {
    /// Takes the GIL, builds the dictionary, calls. A Python exception is returned as its
    /// text (the session then removes this destination and says so once), never raised here.
    fn deliver(&self, event: &Event) -> Result<(), String> {
        let json = as_json(event).to_string();
        Python::attach(|py| {
            let arrival = to_python(py, &json).map_err(|e| format!("cannot build the arrival: {e}"))?;
            self.callable
                .call1(py, (arrival,))
                .map(|_| ())
                .map_err(|e| format!("the subscription callback raised: {e}"))
        })
    }
}

/// A subscription to notifications on a live session.
///
/// Opened by `Session.subscribe`. With no destination it is an iterator of the arrivals
/// (dictionaries, the JSON of the message: `received`, `protocol`, `message`,
/// `subscription`, `body`), blocking until one comes:
///
///     with session.subscribe(uri) as sub:
///         for event in sub:
///             print(event["message"])
///
/// With a path or a callable it only holds the subscription: `close()` ends it.
#[pyclass(name = "Subscription")]
pub struct PySubscription {
    /// The subscription's uuid, as text; none for the protocols that name no subscription
    /// (channels, streaming).
    id: Option<String>,
    /// The context it watches; none for channels and streaming.
    uri: Option<String>,
    /// The channels the store accepted (`subscribe_channels`), empty otherwise.
    channels: Vec<i64>,
    /// The channels it refused, with why (`subscribe_channels`), empty otherwise.
    refused: Vec<(i64, Failure)>,
    /// The session it runs on, to end it.
    session: Py<PySession>,
    /// `"notifications"`, `"channels"`, `"streaming"`, `"parts"` or `"session"`.
    kind: &'static str,
    /// What ending it takes; `None` once ended.
    open: Mutex<Option<Ending>>,
    /// The queue's reading end, when no destination was given. A receiver is `Send` but not
    /// `Sync`, which a `#[pyclass]` must be: the mutex.
    arrivals: Option<Mutex<Receiver<Event>>>,
    /// The queue's counters, without keeping its sender alive: when the route goes, the
    /// reader sees the end of the stream.
    queue: Weak<Queue>,
}

impl PySubscription {
    fn open(&self) -> MutexGuard<'_, Option<Ending>> {
        self.open.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The next arrival within `timeout` (`None`: no limit), the GIL released while it
    /// waits, a pending signal raised between slices. `Ok(None)` at the timeout or at the end
    /// of the stream.
    fn next_within(&self, py: Python<'_>, timeout: Option<Duration>) -> PyResult<Option<Event>> {
        let Some(arrivals) = &self.arrivals else {
            return Err(PyTypeError::new_err(
                "this subscription sends its arrivals to a file or a callable; there is nothing to read",
            ));
        };
        let until = timeout.map(|t| Instant::now() + t);
        loop {
            let slice = match until {
                Some(until) => until.saturating_duration_since(Instant::now()).min(SLICE),
                None => SLICE,
            };
            let step = py.detach(|| {
                arrivals
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .recv_timeout(slice)
            });
            match step {
                Ok(event) => return Ok(Some(event)),
                Err(RecvTimeoutError::Disconnected) => return Ok(None),
                Err(RecvTimeoutError::Timeout) => {
                    py.check_signals()?;
                    if until.is_some_and(|until| Instant::now() >= until) {
                        return Ok(None);
                    }
                }
            }
        }
    }
}

#[pymethods]
impl PySubscription {
    /// The subscription's uuid, as text; `None` for a subscription to channels or a streaming,
    /// which the protocol names by nothing.
    #[getter]
    fn id(&self) -> Option<String> {
        self.id.clone()
    }

    /// The context URI it watches; `None` for channels and streaming.
    #[getter]
    fn uri(&self) -> Option<String> {
        self.uri.clone()
    }

    /// `"notifications"`, `"channels"`, `"streaming"`, `"parts"` or `"session"`.
    #[getter]
    fn kind(&self) -> &'static str {
        self.kind
    }

    /// The ids of the channels the store accepted (`subscribe_channels`); empty for the others.
    #[getter]
    fn channels(&self) -> Vec<i64> {
        self.channels.clone()
    }

    /// The channels the store refused, `{channel_id: {"kind", "code", "message"}}`: they are not
    /// subscribed. Empty when it accepted all of them, and for the other kinds.
    #[getter]
    fn refused<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, pyo3::types::PyDict>> {
        let out = pyo3::types::PyDict::new(py);
        for (id, failure) in &self.refused {
            out.set_item(id, crate::bindings::failure_into_py(py, failure)?)?;
        }
        Ok(out)
    }

    /// Whether `close()` was called (or the session ended it).
    #[getter]
    fn closed(&self) -> bool {
        self.open().is_none()
    }

    /// How many arrivals were dropped because the reader was behind (0 when the arrivals
    /// go to a file or a callable).
    #[getter]
    fn lost(&self) -> u64 {
        self.queue.upgrade().map_or(0, |queue| queue.lost())
    }

    /// End the subscription (`UnsubscribeNotifications`, `UnsubscribeChannels`, `StopStreaming` or
    /// `UnsubscribePartNotification`, by its kind) and its route. Closing twice does nothing. A
    /// refusal by the server is raised as `ServerError`.
    ///
    /// On a session that was closed, or whose connection is gone (an earlier connection that a
    /// reconnecting push replaced), the subscription ended with it: `close()` marks it closed
    /// and raises `ConnectionLost` for a closed session (and does nothing, quietly, for a stale
    /// subscription); leaving a `with` block never raises for it.
    ///
    /// A close that could not be made (`SessionBusy`: another thread is using the session)
    /// leaves the subscription open, and `closed` says so: call `close()` again. Once the
    /// request was made the route is gone whatever the server answered (the library's rule),
    /// so the subscription counts as closed even when the answer is a refusal.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        end_once(&self.open, |ending| {
            // Borrowed, and the borrow kept while the GIL is released; the session's own
            // lock refuses (`SessionBusy`) when another thread is using it.
            let guard = self.session.borrow(py);
            let session: &PySession = &guard;
            let outcome =
                py.detach(|| session.with_live("ending a subscription", |live| streams::end(live, &ending)));
            match attempt_of(outcome) {
                Attempt::NotMade(not_made) => Attempt::NotMade(failed(not_made)),
                Attempt::Made(made) => Attempt::Made(made.map_err(failed)),
            }
        })
    }

    /// The next arrival as a dictionary, waiting at most `timeout` seconds (for ever when
    /// `None`) with the GIL released; `None` when the time ran out or the stream ended.
    #[pyo3(signature = (timeout = None))]
    fn get<'py>(&self, py: Python<'py>, timeout: Option<f64>) -> PyResult<Option<Bound<'py, PyAny>>> {
        let timeout = match timeout {
            None => None,
            Some(seconds) => Some(Duration::try_from_secs_f64(seconds).map_err(|_| {
                pyo3::exceptions::PyValueError::new_err("`timeout` must be a non-negative number of seconds")
            })?),
        };
        match self.next_within(py, timeout)? {
            Some(event) => Ok(Some(to_python(py, &as_json(&event).to_string())?)),
            None => Ok(None),
        }
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// The next arrival; blocks until one comes. `StopIteration` when the stream ended.
    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        match self.next_within(py, None)? {
            Some(event) => Ok(Some(to_python(py, &as_json(&event).to_string())?)),
            None => Ok(None),
        }
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    /// Close; a close that fails while the block is leaving on an exception is not raised
    /// (it would replace that exception).
    #[pyo3(signature = (*args))]
    fn __exit__(&self, py: Python<'_>, args: &Bound<'_, pyo3::types::PyTuple>) -> PyResult<bool> {
        let in_flight = args.get_item(0).is_ok_and(|kind| !kind.is_none());
        match self.close(py) {
            Err(error) if in_flight => drop(error),
            // The session was closed first (the usual order of two nested `with` blocks is the
            // other one, but a caller may close the session by hand): the subscription ended
            // with it, and leaving the block must not raise for that.
            Err(error) if error.is_instance_of::<crate::bindings::ConnectionLost>(py) => drop(error),
            other => other?,
        }
        Ok(false)
    }

    fn __repr__(&self) -> String {
        match (&self.id, &self.uri) {
            (Some(id), Some(uri)) => format!("Subscription(kind={}, id={id}, uri={uri})", self.kind),
            _ => format!("Subscription(kind={}, channels={:?})", self.kind, self.channels),
        }
    }
}

/// Where the arrivals of a new subscription go, built from `to`.
struct Sink {
    destination: Arc<dyn Destination>,
    /// The queue's reading end, when no destination was given.
    arrivals: Option<Mutex<Receiver<Event>>>,
    queue: Weak<Queue>,
}

/// The destination `to` names: a queue the subscription reads, a JSON Lines file, a callable.
fn sink(to: Option<&Bound<'_, PyAny>>) -> PyResult<Sink> {
    let target = target_of(to)?;
    Ok(match &target {
        Target::Queue => {
            let (queue, receiver) = Queue::bounded(QUEUE_CAPACITY);
            let queue = Arc::new(queue);
            Sink {
                destination: Arc::clone(&queue) as Arc<dyn Destination>,
                arrivals: Some(Mutex::new(receiver)),
                queue: Arc::downgrade(&queue),
            }
        }
        Target::File(path) => {
            let file = JsonLines::create(path).map_err(|e| {
                failed(Failure {
                    kind: Kind::Local,
                    message: format!("cannot create {}: {e}", path.display()),
                    code: None,
                })
            })?;
            Sink {
                destination: Arc::new(file) as Arc<dyn Destination>,
                arrivals: None,
                queue: Weak::new(),
            }
        }
        Target::Callable => {
            let callable = to.expect("a callable target has a `to`").clone().unbind();
            Sink {
                destination: Arc::new(PyCallback::new(callable)) as Arc<dyn Destination>,
                arrivals: None,
                queue: Weak::new(),
            }
        }
    })
}

/// The server's refusal of a whole subscription, as the failure it raises.
fn refused(refusal: retp_types::datatypes::ErrorInfo) -> PyErr {
    failed(Failure::of_error(refusal))
}

/// What a subscription is made of once the store accepted it.
struct Opened {
    kind_ending: Ending,
    id: Option<String>,
    uri: Option<String>,
    channels: Vec<i64>,
    refused: Vec<(i64, Failure)>,
}

fn subscription(py: Python<'_>, session: &Py<PySession>, sink: Sink, opened: Opened) -> PySubscription {
    PySubscription {
        id: opened.id,
        uri: opened.uri,
        kind: opened.kind_ending.kind(),
        channels: opened.channels,
        refused: opened.refused,
        session: session.clone_ref(py),
        open: Mutex::new(Some(opened.kind_ending)),
        arrivals: sink.arrivals,
        queue: sink.queue,
    }
}

/// Subscribe to the notifications of `uri` on a live session.
///
/// `scope` is one of the five ETP names (`parse_scope`); `to` as the module doc says. Refuses
/// by name on a session that is not live (`PySession::with_live`). The GIL is released
/// around the network call.
#[allow(clippy::too_many_arguments)]
pub fn subscribe(
    py: Python<'_>,
    session: &Py<PySession>,
    uri: &str,
    depth: i32,
    scope: &str,
    types: Vec<String>,
    with_data: bool,
    to: Option<&Bound<'_, PyAny>>,
) -> PyResult<PySubscription> {
    let scope = parse_scope(scope).map_err(failed)?;
    let sink = sink(to)?;
    let mut watch = Watch::of(uri, random_uuid());
    watch.depth = depth;
    watch.scope = scope;
    watch.data_object_types = types;
    watch.include_object_data = with_data;
    let uuid = watch.request_uuid;

    let guard = session.borrow(py);
    let owner: &PySession = &guard;
    let destination = Arc::clone(&sink.destination);
    let outcome = py.detach(|| owner.with_live("subscribe", |live| live.subscribe_to(&watch, destination)));
    let route = match outcome.map_err(failed)? {
        Err(client) => return Err(failed(Failure::from(client))),
        Ok(Err(refusal)) => return Err(refused(refusal)),
        Ok(Ok(route)) => route,
    };
    let opened = Opened {
        kind_ending: Ending::Notifications(uuid, route),
        id: Some(uuid_text(&uuid)),
        uri: Some(uri.to_string()),
        channels: Vec::new(),
        refused: Vec::new(),
    };
    Ok(subscription(py, session, sink, opened))
}

/// Subscribe to channels (ChannelSubscribe, 21): `channels` are the `ChannelSubscribeInfo` JSON
/// texts. **The route of protocol 21 hears every channel event of the session**, whichever call
/// subscribed it (the store names channels by id, not by a subscription). A store that accepts none
/// raises; one that accepts some leaves the others in `Subscription.refused`.
pub fn subscribe_channels(
    py: Python<'_>,
    session: &Py<PySession>,
    channels: &[String],
    to: Option<&Bound<'_, PyAny>>,
) -> PyResult<PySubscription> {
    let asked = streams::channels_from_json(channels).map_err(failed)?;
    let sink = sink(to)?;
    let guard = session.borrow(py);
    let owner: &PySession = &guard;
    let destination = Arc::clone(&sink.destination);
    let outcome = py.detach(|| {
        owner.with_live("subscribe_channels", |live| {
            live.subscribe_channels_to(&asked, destination)
        })
    });
    let came = outcome
        .map_err(failed)?
        .map_err(|client| failed(Failure::from(client)))?;
    let opened = streams::channels_opened(&asked, came.route, came.outcomes).map_err(failed)?;
    let opened = Opened {
        kind_ending: Ending::Channels(opened.accepted.clone(), opened.route),
        id: None,
        uri: None,
        channels: opened.accepted,
        refused: opened.refused,
    };
    Ok(subscription(py, session, sink, opened))
}

/// Ask a producer to stream (ChannelStreaming, 1, `StartStreaming`): what it streams (channel
/// metadata, data, truncations) goes to `to`. The message expects no answer, so nothing here says
/// the producer took it up: the first arrival does.
pub fn start_streaming(
    py: Python<'_>,
    session: &Py<PySession>,
    to: Option<&Bound<'_, PyAny>>,
) -> PyResult<PySubscription> {
    let sink = sink(to)?;
    let guard = session.borrow(py);
    let owner: &PySession = &guard;
    let destination = Arc::clone(&sink.destination);
    let outcome =
        py.detach(|| owner.with_live("start_streaming", |live| live.start_streaming_to(destination)));
    let route = outcome
        .map_err(failed)?
        .map_err(|client| failed(Failure::from(client)))?;
    let opened = Opened {
        kind_ending: Ending::Streaming(route),
        id: None,
        uri: None,
        channels: Vec::new(),
        refused: Vec::new(),
    };
    Ok(subscription(py, session, sink, opened))
}

/// Subscribe to the parts of the growing data object at `uri` (GrowingObjectNotification, 7): the
/// route is the subscription's request uuid, which the store repeats in each notification. A session
/// without protocol 7 is refused by the library, by name.
pub fn subscribe_parts(
    py: Python<'_>,
    session: &Py<PySession>,
    uri: &str,
    with_data: bool,
    format: &str,
    to: Option<&Bound<'_, PyAny>>,
) -> PyResult<PySubscription> {
    let sink = sink(to)?;
    let mut wanted = PartSubscription::of(uri, random_uuid());
    wanted.include_object_data = with_data;
    wanted.format = format.to_string();
    let uuid = wanted.request_uuid;
    let guard = session.borrow(py);
    let owner: &PySession = &guard;
    let destination = Arc::clone(&sink.destination);
    let outcome = py.detach(|| {
        owner.with_live("subscribe_parts", |live| {
            live.subscribe_parts_to(&wanted, destination)
        })
    });
    let route = match outcome.map_err(failed)? {
        Err(client) => return Err(failed(Failure::from(client))),
        Ok(Err(refusal)) => return Err(refused(refusal)),
        Ok(Ok(route)) => route,
    };
    let opened = Opened {
        kind_ending: Ending::Parts(uuid, route),
        id: Some(uuid_text(&uuid)),
        uri: Some(uri.to_string()),
        channels: Vec::new(),
        refused: Vec::new(),
    };
    Ok(subscription(py, session, sink, opened))
}

/// The session's own events: the authorization running out (`authorization_expiring`), a renewal
/// accepted (`reauthorized`) or refused (`authorization_refused`), a request that timed out
/// (`timed_out`), a fault the server sent (`fault`), the session closed (`closed`, with its
/// `reason`) - `Filter::Session`, delivered as a subscription's arrivals are: `{"received",
/// "event", ...}`. Nothing is asked of the server: the route only listens, and ending it removes
/// the route. The stream ends when the session does.
pub fn session_events(
    py: Python<'_>,
    session: &Py<PySession>,
    to: Option<&Bound<'_, PyAny>>,
) -> PyResult<PySubscription> {
    let sink = sink(to)?;
    let guard = session.borrow(py);
    let owner: &PySession = &guard;
    let destination = Arc::clone(&sink.destination);
    let route = py
        .detach(|| owner.with_live("events", |live| live.route(Filter::Session, destination)))
        .map_err(failed)?;
    let opened = Opened {
        kind_ending: Ending::Session(route),
        id: None,
        uri: None,
        channels: Vec::new(),
        refused: Vec::new(),
    };
    Ok(subscription(py, session, sink, opened))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nothing_is_a_queue() {
        assert_eq!(choose(None, false, false), Ok(Target::Queue));
    }

    #[test]
    fn a_path_is_a_file_even_when_it_is_also_callable() {
        assert_eq!(
            choose(Some(PathBuf::from("out.jsonl")), false, true),
            Ok(Target::File(PathBuf::from("out.jsonl")))
        );
        assert_eq!(
            choose(Some(PathBuf::from("out.jsonl")), true, true),
            Ok(Target::File(PathBuf::from("out.jsonl")))
        );
    }

    #[test]
    fn a_callable_is_a_callable() {
        assert_eq!(choose(None, true, true), Ok(Target::Callable));
    }

    #[test]
    fn anything_else_is_refused_by_name() {
        let message = choose(None, false, true).unwrap_err();
        assert!(message.contains("`to` must be"), "{message}");
    }
}
