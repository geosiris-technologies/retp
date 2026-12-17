//! A native ETP session that never waits actively.
//!
//! The blocking [`Client`](crate::Client) reads the WebSocket only while a
//! call runs: between two calls nothing is read, and a notification waits in
//! the socket until the next call. A [`LiveSession`] is the other way round.
//! One task, on a thread of its own, owns the socket and sleeps in the
//! operating system until one of three things happens:
//!
//! - a message arrives (it is given to the engine, and what arrived unasked
//!   is pushed to the destinations chosen by the user);
//! - something must be sent (a request from any thread);
//! - the next deadline of the engine is due (the keepalive `Ping`, a
//!   response timeout).
//!
//! There is no polling and no sleep loop: the task is woken by the socket,
//! by its queue, or by a timer set at the engine's next deadline, and the
//! thread of a caller waiting in [`LiveSession::block_on`] is parked until
//! its future is woken.
//!
//! # How it relates to the other clients
//!
//! The session is an [`AsyncClient`] (the engine driven
//! from outside, the one a browser front end drives with `onmessage` and a
//! timer) driven here by a tokio task instead of by JavaScript.
//! [`LiveSession::client`] gives that client, which is a
//! [`Caller`](crate::Caller): every operation of the crate runs on it
//! unchanged. The blocking `Client` stays for scripts that ask and wait; the
//! live session is for programs that must hear the server between their own
//! requests.
//!
//! # What arrives unasked
//!
//! [`LiveSession::route`] sends what a [`Filter`] selects to a
//! [`Destination`]: a JSON Lines file, the console, a callback or a queue.
//! Destinations are called on a dispatcher thread, never on the session task,
//! so a slow destination never delays an answer nor the keepalive. The queue
//! between them is bounded ([`LiveSettings::queue`]): when it is full the
//! newest arrivals are dropped and counted ([`LiveSession::dropped`]).
//!
//! Channels (protocols 21 and 1) are routed the same way, and have their calls that subscribe
//! **and** route, in the order that loses nothing: [`LiveSession::subscribe_channels_to`] and
//! [`LiveSession::start_streaming_to`]. The session stays free for other requests while they
//! wait: nothing holds it, unlike `channel_events`, which reads on the client it is given. The
//! parts of a growing data object (protocol 7) are routed by the subscription's uuid
//! ([`Filter::PartSubscription`]), with [`LiveSession::subscribe_parts_to`]: the live route of
//! what `PartWatcher` waits for on the client it holds.
//!
//! What no route selects stays where [`AsyncClient`]
//! keeps it. Note that an arrival taken from a protocol that is routed, but
//! that no route of that protocol selects (a [`Filter::Subscription`] for
//! another subscription), is not kept.
//!
//! ```no_run
//! use std::sync::Arc;
//! use retp_client::live::{Console, Filter, LiveSession, LiveSettings};
//! use retp_client::native::Connect;
//!
//! fn watch(connect: Connect) -> Result<(), retp_client::ClientError> {
//!     let session = LiveSession::connect(connect, LiveSettings::default())?;
//!     // Everything the store notifies is printed as it arrives.
//!     session.route(Filter::Protocol(5), Arc::new(Console::stdout()));
//!     // Requests go on from this thread meanwhile.
//!     session.block_on(session.client().ping())?;
//!     session.close("done")
//! }
//! ```

mod blocking;
mod channels;
mod parts;
mod task;
mod watch;
mod ws;

pub mod destination;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime};

use retp_proto::connection::Resumable;
use retp_proto::credentials::Credentials;
use retp_proto::probe::{self, HandshakeSettings};
use retp_proto::wire::EtpError;
use retp_types::datatypes::Uuid;

pub use channels::ChannelsSubscribed;
pub use destination::{Callback, Console, Destination, JsonLines, Queue, as_json, as_line};

use crate::native::Connect;
use crate::source::{self, CredentialSource, Fresh, Refused};
use crate::{AsyncClient, ClientError, SystemClock, TransportError};

/// The sub-protocol of the store notifications (`StoreNotification`).
const NOTIFICATION_PROTOCOL: i32 = 5;
/// The sub-protocol of the notifications of growing data objects' parts (`GrowingObjectNotification`).
const PART_NOTIFICATION_PROTOCOL: i32 = 7;

/// What arrives unasked, routed to a destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Filter {
    /// Everything that arrives unasked for this sub-protocol (5: StoreNotification, 7: parts of
    /// growing objects, 1 and 21: channels, ...).
    Protocol(i32),
    /// The notifications of one subscription (protocol 5), by the subscription's request uuid.
    Subscription(Uuid),
    /// The notifications of one subscription to parts (protocol 7), by the subscription's request
    /// uuid (`PartSubscription::request_uuid`).
    PartSubscription(Uuid),
    /// The session's own events: a fault the server sent, the authorization running out,
    /// a request timed out, the session closed.
    Session,
}

impl Filter {
    /// The sub-protocol the client must keep apart for this filter.
    fn protocol(&self) -> Option<i32> {
        match self {
            Filter::Protocol(p) => Some(*p),
            Filter::Subscription(_) => Some(NOTIFICATION_PROTOCOL),
            Filter::PartSubscription(_) => Some(PART_NOTIFICATION_PROTOCOL),
            Filter::Session => None,
        }
    }
}

/// A route, to remove it.
///
/// A route carries the identity of the live session that made it, next to its own number: the
/// numbers restart at 1 in each session, so a route kept past a reconnection would otherwise
/// name a **different** route of the new session. A session refuses a route that is not its own
/// (see [`LiveSession::owns`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RouteId {
    /// The routing table (so the live session) that numbered the route.
    owner: u64,
    /// The number within that table, from 1.
    number: u64,
}

/// Bounds of the live session.
#[derive(Debug, Clone)]
pub struct LiveSettings {
    /// How many arrivals wait for the destinations before the newest are dropped and counted.
    pub queue: usize,
    /// The keepalive period; `None` keeps the engine's default.
    pub keepalive: Option<Duration>,
    /// How many requests a plural read keeps in flight (`Caller::at_once`).
    pub at_once: usize,
}

impl Default for LiveSettings {
    fn default() -> Self {
        Self {
            queue: 1024,
            keepalive: None,
            at_once: 4,
        }
    }
}

/// A native ETP session driven by its own task: requests from any thread, what arrives unasked
/// pushed to destinations as it arrives, no polling.
pub struct LiveSession {
    client: AsyncClient<SystemClock>,
    routing: Arc<task::Routing>,
    shared: Arc<task::Shared>,
    threads: Option<task::Threads>,
    at_once: usize,
    /// Where the credentials come from, when the session was opened from a source
    /// ([`LiveSession::connect_with_source`]); called on the thread of whoever renews.
    source: Option<Arc<dyn CredentialSource>>,
}

/// How one attempt to open a session with a source's credentials ended.
enum Attempt {
    Open(Box<LiveSession>),
    /// HTTP 401 on the WebSocket upgrade: the source is told, once.
    Refused(Vec<String>),
    Failed(ClientError),
}

impl LiveSession {
    /// Open the connection as `native::connect` does, start the session task on a thread of its
    /// own (a current-thread tokio runtime), and return once the session is open (or refused).
    pub fn connect(connect: Connect, settings: LiveSettings) -> Result<LiveSession, ClientError> {
        Self::open(connect, settings, None)
    }

    /// [`LiveSession::connect`], asking back over the new connection the
    /// session `lost`, which another connection held - OSDU's `ResumeSession`
    /// (protocol 2400, an extension, ADR-0003). A server that gives it back
    /// opens the same session; one that refuses, or does not speak 2400, is
    /// asked a new session at once on the same connection. Which one it was,
    /// and why, is [`AsyncClient::came`] of [`LiveSession::client`].
    ///
    /// `connect` is what `lost` was opened with - the same offer and handlers
    /// -, and its credentials are this connection's own: the new connection
    /// is authorized for itself, and nothing of the lost session's
    /// authorization is carried over (OSDU's issue #232).
    pub fn connect_resuming(
        connect: Connect,
        lost: Resumable,
        settings: LiveSettings,
    ) -> Result<LiveSession, ClientError> {
        Self::open(connect, settings, Some(lost))
    }

    /// [`LiveSession::connect`] with credentials from a [`CredentialSource`] in place of
    /// `endpoint.credentials` (which is overwritten): the application keeps its token and its
    /// timing, and renews the open session with [`LiveSession::renew`].
    ///
    /// `make` gives the [`Connect`] of one attempt - it is called again for the second attempt,
    /// since the handlers of the first went with it. An HTTP 401 on the WebSocket upgrade goes to
    /// [`CredentialSource::refused`] **once** (with the witness of the credentials that were
    /// refused), and the credentials it gives are tried; a second 401 is
    /// [`ClientError::HandshakeRefused`], and so is any other status (a 403 is not retried: more
    /// credentials of the same kind will not widen a scope, RFC 6750 section 3.1).
    ///
    /// The source is called on **this thread**, never on the session's task: it may block.
    pub fn connect_with_source(
        source: Arc<dyn CredentialSource>,
        mut make: impl FnMut() -> Connect,
        settings: LiveSettings,
    ) -> Result<LiveSession, ClientError> {
        let mut attempt = |fresh: &Fresh| {
            let mut connect = make();
            connect.endpoint.credentials = Some(fresh.credentials.clone());
            match Self::open(connect, settings.clone(), None) {
                Ok(session) => Attempt::Open(Box::new(session)),
                Err(ClientError::HandshakeRefused {
                    status: 401,
                    challenges,
                }) => Attempt::Refused(challenges),
                Err(other) => Attempt::Failed(other),
            }
        };
        let first = source::begin(&*source, true)?;
        let mut session = match attempt(&first) {
            Attempt::Open(session) => session,
            Attempt::Failed(why) => return Err(why),
            Attempt::Refused(challenges) => {
                let second = source::again(&*source, first, Refused::Handshake { challenges })?;
                match attempt(&second) {
                    Attempt::Open(session) => session,
                    Attempt::Failed(why) => return Err(why),
                    Attempt::Refused(challenges) => {
                        return Err(ClientError::HandshakeRefused {
                            status: 401,
                            challenges,
                        });
                    }
                }
            }
        };
        session.source = Some(source);
        Ok(*session)
    }

    fn open(
        connect: Connect,
        settings: LiveSettings,
        lost: Option<Resumable>,
    ) -> Result<LiveSession, ClientError> {
        let handshake_settings = HandshakeSettings {
            max_message: connect.max_message,
            max_frame: None,
            authorization: connect.endpoint.credentials.clone(),
        };
        let handshake = probe::handshake(
            &connect.endpoint.url,
            connect.endpoint.handshake,
            &handshake_settings,
        )
        .map_err(|why| ClientError::Transport(TransportError::new(why.to_string())))?;
        let handshake = connect
            .endpoint
            .adapt(handshake)
            .map_err(crate::native::refused_header)?;

        // The client is started here, so the handlers stay on this thread
        // until the client (which is `Send`) carries them: the first message
        // only waits in the queue until the task has the socket.
        let (out_tx, out_rx) = tokio::sync::mpsc::unbounded_channel();
        let sink = Box::new(task::QueueSink(out_tx));
        let client = match lost {
            None => AsyncClient::start(
                sink,
                SystemClock,
                connect.offer,
                connect.handlers,
                connect.endpoint.credentials,
            )?,
            Some(lost) => AsyncClient::resume(
                sink,
                SystemClock,
                connect.offer,
                connect.handlers,
                connect.endpoint.credentials,
                lost,
            )?,
        };
        if let Some(period) = settings.keepalive {
            client.set_keepalive(Some(period));
        }

        let routing = Arc::new(task::Routing::new());
        let shared = Arc::new(task::Shared::default());
        let (failed_tx, failed_rx) = std::sync::mpsc::channel();
        let threads = task::start(
            handshake,
            connect.endpoint.certificates,
            client.clone(),
            out_rx,
            routing.clone(),
            shared.clone(),
            settings.queue,
            failed_tx,
        )
        .map_err(|why| {
            ClientError::Transport(TransportError::new(format!("starting the live session: {why}")))
        })?;

        let session = LiveSession {
            client,
            routing,
            shared,
            threads: Some(threads),
            at_once: settings.at_once.max(1),
            source: None,
        };
        match task::block_on(session.client.opened()) {
            Ok(()) => Ok(session),
            // The session is dropped here: it closes and joins its threads.
            Err(why) => Err(match failed_rx.try_recv() {
                Ok(transport) => ClientError::from(transport),
                Err(_) => why,
            }),
        }
    }

    /// The client: requests from any thread, `Caller` for every operation of the crate.
    pub fn client(&self) -> &AsyncClient<SystemClock> {
        &self.client
    }

    /// Renew the authorization of this open session with `credentials` (ETP 1.2 §3.13.5 point
    /// 1.b, p.90): an `Authorize`, and the wait for the answer (§5.3.7, p.123). The session is the
    /// same one afterwards. Do it before the authorization the server holds runs out; **when** is
    /// the application's - it knows when its token changes - and `EAUTHORIZATION_EXPIRING`
    /// (`Event::AuthorizationExpiring`, a [`Filter::Session`] event) is only a warning.
    ///
    /// A refusal is [`ClientError::AuthorizationNeeded`] with the server's challenges, and the
    /// session is still open. The answer is also an event for [`Filter::Session`]:
    /// `Event::Reauthorized` or `Event::AuthorizationRefused`. Not to be called from a
    /// [`Destination`]: that thread would wait for the session.
    pub fn reauthorize(&self, credentials: &Credentials) -> Result<(), ClientError> {
        task::block_on(self.client.reauthorize(credentials))
    }

    /// [`LiveSession::reauthorize`] with the credentials of the source this session was opened from
    /// ([`LiveSession::connect_with_source`]). A refusal goes back to the source once, with the
    /// witness of the credentials that were refused; a second refusal, or a source that gives up,
    /// is [`ClientError::AuthorizationNeeded`]. Gives when the accepted credentials end, if the
    /// source said.
    ///
    /// The source is called on **the thread that calls this**, never on the session's task. A
    /// session opened without a source refuses by name ([`ClientError::Invalid`]).
    pub fn renew(&self) -> Result<Option<SystemTime>, ClientError> {
        let Some(source) = &self.source else {
            return Err(ClientError::Invalid(EtpError::EINVALID_STATE.with_detail(
                "this live session was opened without a credential source: use `reauthorize` with credentials",
            )));
        };
        task::block_on(self.client.reauthorize_with(&**source))
    }

    /// Run an operation (any future, typically an `async` operation over `Caller` on
    /// `self.client().clone()`) from synchronous code: the calling thread parks until the future
    /// is woken - no polling, no runtime needed by the caller.
    pub fn block_on<F: std::future::Future>(&self, operation: F) -> F::Output {
        task::block_on(operation)
    }

    /// Route what `filter` selects to `to`. `Filter::Protocol(p)` and `Filter::Subscription(_)`
    /// also make the client keep protocol `p` (5 for a subscription) apart (`subscribe`).
    pub fn route(&self, filter: Filter, to: Arc<dyn Destination>) -> RouteId {
        if let Some(protocol) = filter.protocol() {
            self.client.subscribe(protocol);
        }
        self.routing.add(filter, to)
    }

    /// Whether `route` was made by **this** live session. A route of another session (an older
    /// one, before a reconnection, say) is not found here: [`LiveSession::unroute`] leaves the
    /// routes of this session alone for it, and the `unsubscribe_*_from` and `stop_streaming_from`
    /// calls refuse it by name ([`ClientError::Invalid`]) before sending anything.
    pub fn owns(&self, route: RouteId) -> bool {
        self.routing.owns(route)
    }

    /// The refusal of a route this session did not make.
    pub(super) fn refuse_foreign(&self, route: RouteId) -> Result<(), ClientError> {
        if self.owns(route) {
            Ok(())
        } else {
            Err(ClientError::Invalid(EtpError::EINVALID_STATE.with_detail(
                "this route was made by another live session (an earlier connection): it is not this session's to end",
            )))
        }
    }

    /// Stop routing. A route another session made is ignored (it names none of this session's).
    pub fn unroute(&self, route: RouteId) {
        if let Some(protocol) = self.routing.remove(route) {
            self.client.unsubscribe(protocol);
        }
    }

    /// How many arrivals were dropped because the destinations' queue was full.
    pub fn dropped(&self) -> u64 {
        self.shared.dropped.load(Ordering::Relaxed)
    }

    /// End the session: `CloseSession`, the socket closed, the task and the dispatcher stopped,
    /// their threads joined.
    pub fn close(mut self, reason: &str) -> Result<(), ClientError> {
        self.finish(reason)
    }

    /// Close the session and join the threads; a second call does nothing.
    fn finish(&mut self, reason: &str) -> Result<(), ClientError> {
        let Some(threads) = self.threads.take() else {
            return Ok(());
        };
        // `CloseSession` first, then the sink's close: the task writes both.
        self.client.close(reason);
        let task = threads.task.join();
        let dispatcher = threads.dispatcher.join();
        if task.is_err() || dispatcher.is_err() {
            return Err(ClientError::Transport(TransportError::new(
                "a thread of the live session panicked",
            )));
        }
        Ok(())
    }
}

impl Drop for LiveSession {
    fn drop(&mut self) {
        let _ = self.finish("the live session was dropped");
    }
}
