//! The pyo3 dressing of GrowingObject (6): what a Python caller writes becomes the types of
//! [`crate::growing`], and what comes back becomes dictionaries - **conversion, and nothing else**.
//!
//! Behind the `python` feature, like `bindings.rs`, whose `Session` class calls these functions
//! (pyo3 takes one `#[pymethods]` block per class, so the methods are declared there and their
//! bodies are here). Everything that can be wrong lives in [`crate::growing`].
//!
//! - A part is a uid and its bytes: `bytes`, `bytearray`, or `str` (taken as UTF-8).
//! - Parts go in as a dictionary `{uid: data}` and come back the same way (insertion order is the
//!   order they arrived in).
//! - An interval is the ETP Avro JSON encoding of an `IndexInterval` (a dictionary, or its JSON
//!   text), which `retp.md_interval` makes.
//! - A write takes an iterable: `None` from it means "nothing yet" (the writer listens and asks
//!   again), the end of the iterable ends the write.

use std::sync::{Arc, Mutex};

use pyo3::exceptions::{PyException, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};
use retp_client::growing::rows::NewPart;
use retp_client::growing::writer::{Polled, SourceFault};

use crate::bindings::{Incomplete, PySession, errors_into_py, failed, failure_into_py, incomplete, loads};
use crate::growing::{
    Feed, HeaderIn, HeaderRow, LineFeed, RowChoices, WriteChoices, WriteSummary, md_interval_json, new_part,
};
use crate::session::Outcomes;

/// A dictionary (or its JSON text already) becomes JSON text, as the bridge's channels do.
fn json_text(py: Python<'_>, object: &Bound<'_, PyAny>) -> PyResult<String> {
    match object.extract::<String>() {
        Ok(text) => Ok(text),
        Err(_) => py.import("json")?.call_method1("dumps", (object,))?.extract(),
    }
}

/// The bytes of a part: `bytes`, `bytearray` or `str` (UTF-8). Anything else is refused by name.
fn data_from_py(value: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    if let Ok(bytes) = value.cast::<PyBytes>() {
        return Ok(bytes.as_bytes().to_vec());
    }
    if let Ok(text) = value.extract::<String>() {
        return Ok(text.into_bytes());
    }
    value.extract::<Vec<u8>>().map_err(|_| {
        PyValueError::new_err(format!(
            "a part's data is bytes or str, not {}",
            value.get_type().name().map(|n| n.to_string()).unwrap_or_default()
        ))
    })
}

/// `{uid: data}` into parts, in the order the dictionary holds them.
fn parts_from_py(parts: &Bound<'_, PyAny>) -> PyResult<Vec<(String, Vec<u8>)>> {
    let parts = parts
        .cast::<PyDict>()
        .map_err(|_| PyValueError::new_err("parts is a dictionary {uid: bytes or str}"))?;
    parts
        .iter()
        .map(|(uid, data)| {
            let uid = uid
                .extract::<String>()
                .map_err(|_| PyValueError::new_err("a part's uid is a str"))?;
            Ok((uid, data_from_py(&data)?))
        })
        .collect()
}

/// Parts back: `{uid: bytes}`.
fn parts_into_py<'py>(py: Python<'py>, parts: &[(String, Vec<u8>)]) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    for (uid, data) in parts {
        out.set_item(uid, PyBytes::new(py, data))?;
    }
    Ok(out)
}

/// `(found, errors)` of a keyed answer whose values become Python objects by `convert`.
fn keyed_into_py<'py, T>(
    py: Python<'py>,
    outcomes: &Outcomes<T>,
    convert: impl Fn(Python<'py>, &T) -> PyResult<Bound<'py, PyAny>>,
) -> PyResult<(Bound<'py, PyDict>, Bound<'py, PyDict>)> {
    let found = PyDict::new(py);
    for (key, value) in &outcomes.done {
        found.set_item(key, convert(py, value)?)?;
    }
    Ok((found, errors_into_py(py, &outcomes.failed)?))
}

/// `([key, ...], errors)`: what the store took, in the order asked.
fn taken_into_py<'py>(
    py: Python<'py>,
    outcomes: &Outcomes<()>,
) -> PyResult<(Vec<String>, Bound<'py, PyDict>)> {
    let done = outcomes.done.iter().map(|(key, _)| key.clone()).collect();
    Ok((done, errors_into_py(py, &outcomes.failed)?))
}

fn header_into_py<'py>(py: Python<'py>, row: &HeaderRow) -> PyResult<Bound<'py, PyAny>> {
    let out = PyDict::new(py);
    out.set_item("uri", &row.uri)?;
    out.set_item("format", &row.format)?;
    out.set_item("data", PyBytes::new(py, &row.data))?;
    out.set_item("resource", loads(py, &row.resource)?)?;
    Ok(out.into_any())
}

/// A header to put: `{"uri", "data", "name"?, "format"?}`.
fn header_from_py(item: &Bound<'_, PyAny>) -> PyResult<HeaderIn> {
    let item = item.cast::<PyDict>().map_err(|_| {
        PyValueError::new_err("a header is a dictionary {\"uri\", \"data\", \"name\"?, \"format\"?}")
    })?;
    let text = |key: &str, default: Option<&str>| -> PyResult<String> {
        match item.get_item(key)? {
            Some(value) if !value.is_none() => value.extract::<String>(),
            _ => default
                .map(str::to_string)
                .ok_or_else(|| PyValueError::new_err(format!("a header needs \"{key}\""))),
        }
    };
    let data = item
        .get_item("data")?
        .ok_or_else(|| PyValueError::new_err("a header needs \"data\""))?;
    Ok(HeaderIn {
        uri: text("uri", None)?,
        name: text("name", Some(""))?,
        format: text("format", Some("xml"))?,
        data: data_from_py(&data)?,
    })
}

/// An interval as JSON text, from a dictionary or text.
fn interval_text(py: Python<'_>, interval: &Bound<'_, PyAny>) -> PyResult<String> {
    json_text(py, interval)
}

// ---------------------------------------------------------------------------
// The operations
// ---------------------------------------------------------------------------

pub fn parts_metadata<'py>(
    this: &PySession,
    py: Python<'py>,
    uris: Vec<String>,
) -> PyResult<(Bound<'py, PyDict>, Bound<'py, PyDict>)> {
    let outcomes = py
        .detach(|| this.with_session(|session| session.parts_metadata(&uris)))
        .map_err(failed)?;
    keyed_into_py(py, &outcomes, |py, json| loads(py, json))
}

pub fn growing_headers<'py>(
    this: &PySession,
    py: Python<'py>,
    uris: Vec<String>,
    format: &str,
) -> PyResult<(Bound<'py, PyDict>, Bound<'py, PyDict>)> {
    let outcomes = py
        .detach(|| this.with_session(|session| session.growing_headers(&uris, format)))
        .map_err(failed)?;
    keyed_into_py(py, &outcomes, header_into_py)
}

pub fn put_growing_headers<'py>(
    this: &PySession,
    py: Python<'py>,
    headers: Vec<Bound<'py, PyAny>>,
) -> PyResult<(Vec<String>, Bound<'py, PyDict>)> {
    let headers = headers.iter().map(header_from_py).collect::<PyResult<Vec<_>>>()?;
    let outcomes = py
        .detach(|| this.with_session(|session| session.put_growing_headers(&headers)))
        .map_err(failed)?;
    taken_into_py(py, &outcomes)
}

pub fn get_parts<'py>(
    this: &PySession,
    py: Python<'py>,
    uri: &str,
    uids: Vec<String>,
    format: &str,
) -> PyResult<(Bound<'py, PyDict>, Bound<'py, PyDict>)> {
    let outcomes = py
        .detach(|| this.with_session(|session| session.get_parts(uri, &uids, format)))
        .map_err(failed)?;
    keyed_into_py(py, &outcomes, |py, data| Ok(PyBytes::new(py, data).into_any()))
}

pub fn get_parts_by_range<'py>(
    this: &PySession,
    py: Python<'py>,
    uri: &str,
    interval: &Bound<'py, PyAny>,
    overlapping: bool,
    format: &str,
) -> PyResult<Bound<'py, PyDict>> {
    let interval = interval_text(py, interval)?;
    let range = py
        .detach(|| {
            this.with_session(|session| session.get_parts_by_range(uri, &interval, overlapping, format))
        })
        .map_err(failed)?;
    let parts = parts_into_py(py, &range.parts)?;
    // An answer the server ended with an error is not the whole range: the parts that came are
    // real and stay in the report, but the call does not return them as if it were complete.
    if let Some(why) = &range.ended_by {
        let report = PyDict::new(py);
        report.set_item("parts", &parts)?;
        report.set_item("ended_by", failure_into_py(py, why)?)?;
        return Err(incomplete::<Incomplete>(py, why.message.clone(), &report));
    }
    Ok(parts)
}

pub fn put_parts<'py>(
    this: &PySession,
    py: Python<'py>,
    uri: &str,
    parts: &Bound<'py, PyAny>,
    format: &str,
) -> PyResult<(Vec<String>, Bound<'py, PyDict>)> {
    let parts = parts_from_py(parts)?;
    let outcomes = py
        .detach(|| this.with_session(|session| session.put_parts(uri, &parts, format)))
        .map_err(failed)?;
    taken_into_py(py, &outcomes)
}

pub fn delete_parts<'py>(
    this: &PySession,
    py: Python<'py>,
    uri: &str,
    uids: Vec<String>,
) -> PyResult<(Vec<String>, Bound<'py, PyDict>)> {
    let outcomes = py
        .detach(|| this.with_session(|session| session.delete_parts(uri, &uids)))
        .map_err(failed)?;
    taken_into_py(py, &outcomes)
}

pub fn replace_parts_by_range<'py>(
    this: &PySession,
    py: Python<'py>,
    uri: &str,
    interval: &Bound<'py, PyAny>,
    parts: Option<&Bound<'py, PyAny>>,
    overlapping: bool,
    format: &str,
) -> PyResult<()> {
    let interval = interval_text(py, interval)?;
    let parts = match parts {
        Some(parts) if !parts.is_none() => parts_from_py(parts)?,
        _ => Vec::new(),
    };
    py.detach(|| {
        this.with_session(|session| {
            session.replace_parts_by_range(uri, &interval, overlapping, &parts, format)
        })
    })
    .map_err(failed)
}

pub fn parts_changes<'py>(
    this: &PySession,
    py: Python<'py>,
    uris: Vec<String>,
    since: i64,
    latest_only: bool,
) -> PyResult<(Bound<'py, PyDict>, Bound<'py, PyDict>)> {
    let outcomes = py
        .detach(|| this.with_session(|session| session.parts_changes(&uris, since, latest_only)))
        .map_err(failed)?;
    keyed_into_py(py, &outcomes, |py, json| loads(py, json))
}

// ---------------------------------------------------------------------------
// The writer
// ---------------------------------------------------------------------------

/// The choices of a write, from the keywords of `write_parts` and `write_rows`.
#[allow(clippy::too_many_arguments)]
pub fn write_choices(
    format: &str,
    batch_size: usize,
    batch_wait: f64,
    period: f64,
    idle_timeout: Option<f64>,
    max_parts: Option<usize>,
    max_duration: Option<f64>,
    poll: f64,
    keep_going: bool,
    journal: Option<String>,
    resume: bool,
) -> WriteChoices {
    WriteChoices {
        format: format.to_string(),
        batch_size,
        batch_wait,
        period,
        idle_timeout,
        max_parts,
        max_duration,
        poll,
        keep_going,
        journal,
        resume,
    }
}

/// The choices of a row source.
#[allow(clippy::too_many_arguments)]
pub fn row_choices(
    parts: &str,
    rows: &str,
    md_uom: &str,
    angle_uom: &str,
    station_type: &str,
    end_line: Option<String>,
    created_at: Option<i64>,
) -> RowChoices {
    RowChoices {
        parts: parts.to_string(),
        rows: rows.to_string(),
        md_uom: md_uom.to_string(),
        angle_uom: angle_uom.to_string(),
        station_type: station_type.to_string(),
        end_line,
        created_at,
    }
}

/// One item an iterable of parts gave: `None` is nothing yet, a dictionary `{"uid", "data",
/// "index"?}` or a pair `(uid, data)` is a part.
fn polled_part(item: &Bound<'_, PyAny>) -> Result<Polled<NewPart>, String> {
    if item.is_none() {
        return Ok(Polled::Nothing);
    }
    let (uid, data, index) = if let Ok(dict) = item.cast::<PyDict>() {
        let uid = dict.get_item("uid").map_err(|e| e.to_string())?;
        let data = dict.get_item("data").map_err(|e| e.to_string())?;
        let index = dict.get_item("index").map_err(|e| e.to_string())?;
        let (Some(uid), Some(data)) = (uid, data) else {
            return Err("a part is {\"uid\", \"data\", \"index\"?} or (uid, data)".to_string());
        };
        let index = match index {
            Some(value) if !value.is_none() => Some(value.extract::<f64>().map_err(|e| e.to_string())?),
            _ => None,
        };
        (uid, data, index)
    } else if let Ok((uid, data)) = item.extract::<(Bound<'_, PyAny>, Bound<'_, PyAny>)>() {
        (uid, data, None)
    } else {
        return Err("a part is {\"uid\", \"data\", \"index\"?} or (uid, data)".to_string());
    };
    let uid = uid
        .extract::<String>()
        .map_err(|_| "a part's uid is a str".to_string())?;
    let data = data_from_py(&data).map_err(|e| e.to_string())?;
    new_part(uid, data, index)
        .map(Polled::Item)
        .map_err(|failure| failure.message)
}

/// `Session.write_parts`: the parts an iterable gives, sent as the library's `GrowingWriter` sends
/// them. The GIL is released while the writer waits and while it sends; it is taken to ask the
/// iterable for each item. An iterable that raises ends the write as a `failed` stop, with its
/// words in `detail`, and what was sent before it counted.
pub fn write_parts<'py>(
    this: &PySession,
    py: Python<'py>,
    uri: &str,
    parts: &Bound<'py, PyAny>,
    choices: WriteChoices,
) -> PyResult<Bound<'py, PyDict>> {
    let iterator = parts.try_iter()?.unbind();
    let interrupted = Interruption::default();
    let kept = interrupted.clone();
    let summary = py
        .detach(|| {
            let mut source = Feed(move || {
                Python::attach(|py| match iterator.bind(py).clone().next() {
                    None => Ok(Polled::End),
                    Some(Err(why)) => Err(SourceFault::Io(kept.fault_of(py, why))),
                    Some(Ok(item)) => polled_part(&item).map_err(SourceFault::Io),
                })
            });
            this.with_session(|session| session.write_parts(uri, &mut source, &choices))
        })
        .map_err(failed);
    interrupted.reraise()?;
    written(py, &summary?)
}

/// `Session.write_rows`: the lines an iterable gives, parsed as the library parses rows.
pub fn write_rows<'py>(
    this: &PySession,
    py: Python<'py>,
    uri: &str,
    lines: &Bound<'py, PyAny>,
    rows: RowChoices,
    choices: WriteChoices,
) -> PyResult<Bound<'py, PyDict>> {
    let iterator = lines.try_iter()?.unbind();
    let interrupted = Interruption::default();
    let kept = interrupted.clone();
    let source = LineFeed(move || {
        Python::attach(|py| match iterator.bind(py).clone().next() {
            None => Ok(Polled::End),
            Some(Err(why)) => Err(std::io::Error::other(kept.fault_of(py, why))),
            Some(Ok(item)) if item.is_none() => Ok(Polled::Nothing),
            Some(Ok(item)) => item
                .extract::<String>()
                .map(Polled::Item)
                .map_err(|_| std::io::Error::other("a row is a str")),
        })
    });
    let summary = py
        .detach(|| this.with_session(|session| session.write_rows(uri, source, &rows, &choices)))
        .map_err(failed);
    interrupted.reraise()?;
    written(py, &summary?)
}

/// What a source (the Python iterable) raised that is **not an `Exception`**: a
/// `KeyboardInterrupt`, a `SystemExit`. An `Exception` ends the write as a `failed` stop with its
/// words, in the report; the others must reach the caller as they are, so the writer is stopped
/// (the source answers it with a fault) and the exception is raised again once the write is over.
/// Turning a Ctrl-C into a `failed` stop and a returned report would swallow it.
#[derive(Clone, Default)]
struct Interruption(Arc<Mutex<Option<PyErr>>>);

impl Interruption {
    /// The words of the writer's fault for `why`, keeping `why` to raise when it is not an
    /// `Exception`.
    fn fault_of(&self, py: Python<'_>, why: PyErr) -> String {
        let words = why.to_string();
        if !why.is_instance_of::<PyException>(py) {
            *self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(why);
        }
        words
    }

    /// Raise the kept exception, if there is one.
    fn reraise(&self) -> PyResult<()> {
        match self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
        {
            Some(why) => Err(why),
            None => Ok(()),
        }
    }
}

/// A write's report as a dictionary; one that is not complete is raised as `Incomplete`, with the
/// same dictionary in `.report`.
fn written<'py>(py: Python<'py>, summary: &WriteSummary) -> PyResult<Bound<'py, PyDict>> {
    let report = summary_into_py(py, summary)?;
    if summary.complete {
        Ok(report)
    } else {
        Err(incomplete::<Incomplete>(py, summary.incomplete_words(), &report))
    }
}

fn summary_into_py<'py>(py: Python<'py>, summary: &WriteSummary) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item("sent", summary.sent)?;
    out.set_item("acknowledged", summary.acknowledged)?;
    out.set_item("refused", summary.refused)?;
    out.set_item("skipped", summary.skipped)?;
    out.set_item("batches", summary.batches)?;
    out.set_item("stopped", summary.stopped)?;
    out.set_item("detail", &summary.detail)?;
    match &summary.refusal {
        Some((uid, failure)) => {
            let refusal = failure_into_py(py, failure)?;
            refusal.set_item("uid", uid)?;
            out.set_item("refusal", refusal)?;
        }
        None => out.set_item("refusal", py.None())?,
    }
    out.set_item("complete", summary.complete)?;
    Ok(out)
}

/// `retp.md_interval(min, max, uom, depth_datum="")`: an interval of measured depths as a
/// dictionary in the ETP Avro JSON encoding (`retp_client::growing::md_interval`), both ends
/// included.
#[pyfunction]
#[pyo3(signature = (min, max, uom, depth_datum = ""))]
pub fn md_interval<'py>(
    py: Python<'py>,
    min: f64,
    max: f64,
    uom: &str,
    depth_datum: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let text = md_interval_json(min, max, uom, depth_datum).map_err(failed)?;
    loads(py, &text)
}
