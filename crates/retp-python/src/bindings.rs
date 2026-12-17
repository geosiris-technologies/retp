//! The pyo3 dressing - **conversion, and nothing else**.
//!
//! Behind the `python` feature. This file is only reachable after a
//! `maturin develop`: `cargo test` never runs it, which is exactly why it
//! decides nothing. Everything that can be wrong lives in [`crate::session`].
//!
//! The pyo3/numpy 0.29 calls follow `energyml-python`'s `bindings.rs`
//! (`detach`, `Bound`, `into_pyarray`). `scripts/wheel-smoke.py` calls into
//! this file through an installed wheel, with no server.

use numpy::{IntoPyArray, PyReadonlyArrayDyn};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use energyml_etp_store::pack::{Packed, Saved, Wanted};
use energyml_storage::array::ArrayValues as StoredValues;
use pyo3::create_exception;
use pyo3::exceptions::{PyDeprecationWarning, PyException, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};
use retp_client::arrays::Decoded;
use retp_client::login::Choice;
use retp_client::notifications::uuid_text;
use retp_client::resume::Came;
use retp_client::{CredentialSource, Transaction};

use crate::describe::{NegotiatedInfo, ProtocolRow, ServerInfo, Values, code_name};
use crate::lifecycle::{exit_outcome, live_of, lock_session};
use crate::named::{NamedCall, open_named};
use crate::session::{
    ArrayEvent, ArrayInfos, ArrayRead, ArrayToPut, ChangesRow, ChannelRecords, ConnectOptions, CustomValue,
    DataspaceRow, DownloadSummary, Failure, IslandRow, Kind, Objects, Outcomes, PrefetchRow, PushChoices,
    PushEvent, PushFormat, PushPlan, PushReport, PutValues, ResourceRow, Resources, Session,
    SupportedTypeRow, parse_active_status, parse_split, pause_of, plan_epc, push_format,
};
use crate::tokens::{Ask, FnSource, Given, lasts_of};
use energyml_etp_store::push::{Cause, Diagnosis};

// The exception tree. One class per thing a caller does differently (see
// `session::Kind`), all under `RetpError`.
create_exception!(
    _core,
    RetpError,
    PyException,
    "Base class of every failure of the retp bridge."
);
create_exception!(
    _core,
    Unsupported,
    RetpError,
    "The case is not supported; the message names it."
);
create_exception!(
    _core,
    SessionRefused,
    RetpError,
    "The session could not be opened."
);
create_exception!(
    _core,
    AuthorizationNeeded,
    RetpError,
    "The server wants credentials."
);
create_exception!(
    _core,
    ConnectionLost,
    RetpError,
    "The connection is gone: open a new session."
);
create_exception!(
    _core,
    OutcomeUnknown,
    ConnectionLost,
    "The connection fell while a request was out: whether it was applied is unknown."
);
create_exception!(
    _core,
    NotSent,
    RetpError,
    "The request was not sent; the session is untouched."
);
create_exception!(
    _core,
    SessionBusy,
    NotSent,
    "The session is serving another request, from another thread: one at a time per session."
);
create_exception!(
    _core,
    ServerError,
    RetpError,
    "The server answered with an error (attribute `code`)."
);
create_exception!(_core, TimedOut, RetpError, "No answer in time.");
create_exception!(
    _core,
    AnswerRefused,
    RetpError,
    "The answer arrived and could not be taken."
);
create_exception!(
    _core,
    LocalError,
    RetpError,
    "An object or a package could not be read or written locally."
);
create_exception!(
    _core,
    Incomplete,
    RetpError,
    "A call did not go through in full: what it did is real, and the whole of it is in the attribute `report`."
);
create_exception!(
    _core,
    PushIncomplete,
    Incomplete,
    "A push did not go through in full (attribute `report`)."
);

/// An `Incomplete` (or a subclass of it) carrying `report`: the one door by which a call that did
/// not go through in full raises, whatever the call.
pub(crate) fn incomplete<E: pyo3::type_object::PyTypeInfo>(
    py: Python<'_>,
    message: String,
    report: &Bound<'_, PyDict>,
) -> PyErr {
    let error = PyErr::new::<E, _>(message);
    // `report` is a plain attribute of a Python exception object: it cannot fail to be set.
    let _ = error.value(py).setattr("report", report);
    error
}

/// The error of a listing a server cut short: `{key: items, "ended_by": failure}`, what arrived
/// kept in the report, never returned as if it were the whole list.
fn listing_cut_short(py: Python<'_>, why: &Failure, report: Bound<'_, PyDict>) -> PyResult<PyErr> {
    report.set_item("ended_by", failure_into_py(py, why)?)?;
    Ok(incomplete::<Incomplete>(py, why.message.clone(), &report))
}

/// A failure of the session layer becomes the exception of its kind.
pub(crate) fn failed(failure: Failure) -> PyErr {
    let Failure { kind, message, code } = failure;
    let error = match kind {
        Kind::BadArgument => return PyValueError::new_err(message),
        Kind::Unsupported => Unsupported::new_err(message),
        Kind::SessionRefused => SessionRefused::new_err(message),
        Kind::AuthorizationNeeded => AuthorizationNeeded::new_err(message),
        Kind::ConnectionLost => ConnectionLost::new_err(message),
        Kind::OutcomeUnknown => OutcomeUnknown::new_err(message),
        Kind::NotSent => NotSent::new_err(message),
        Kind::Busy => SessionBusy::new_err(message),
        Kind::Server => ServerError::new_err(message),
        Kind::TimedOut => TimedOut::new_err(message),
        Kind::AnswerRefused => AnswerRefused::new_err(message),
        Kind::Local => LocalError::new_err(message),
        Kind::Other => RetpError::new_err(message),
    };
    // A `ServerError` always has `code`, `name` and `description` (each `None` when the server
    // gave no code, or one the specification does not define): an attribute that is sometimes
    // missing is a trap. What the code is called is the library's (`EtpError::from_code`).
    if code.is_some() || kind == Kind::Server {
        let named = code.and_then(code_name);
        Python::attach(|py| {
            let value = error.value(py);
            let _ = value.setattr("code", code);
            let _ = value.setattr("name", named.map(|(name, _)| name));
            let _ = value.setattr("description", named.map(|(_, description)| description));
        });
    }
    error
}

/// `{"kind": "ServerError", "code": 11, "name": "ENOT_FOUND", "description": "...", "message":
/// "..."}`: `kind` the name of the exception class the same failure raises from a singular call
/// (`Kind::exception_name`); `name` and `description` what the ETP specification calls `code`
/// (`None` when there is no code, or none the specification defines).
pub(crate) fn failure_into_py<'py>(py: Python<'py>, failure: &Failure) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    let named = failure.code.and_then(code_name);
    out.set_item("kind", failure.kind.exception_name())?;
    out.set_item("code", failure.code)?;
    out.set_item("name", named.map(|(name, _)| name))?;
    out.set_item("description", named.map(|(_, description)| description))?;
    out.set_item("message", &failure.message)?;
    Ok(out)
}

/// An EnergyML JSON text becomes a dictionary through Python's own `json`:
/// rebuilding it key by key through pyo3 would be a second implementation of
/// the conversion (`energyml-rust`'s bridge does the same).
pub(crate) fn loads<'py>(py: Python<'py>, text: &str) -> PyResult<Bound<'py, PyAny>> {
    py.import("json")?.call_method1("loads", (text,))
}

/// A dictionary (or JSON text already) becomes JSON text.
fn dumps(py: Python<'_>, object: &Bound<'_, PyAny>) -> PyResult<String> {
    match object.extract::<String>() {
        Ok(text) => Ok(text),
        Err(_) => py.import("json")?.call_method1("dumps", (object,))?.extract(),
    }
}

fn dataspace_into_py<'py>(py: Python<'py>, one: &DataspaceRow) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item("uri", &one.uri)?;
    out.set_item("path", &one.path)?;
    out.set_item("store_last_write", one.store_last_write)?;
    out.set_item("store_created", one.store_created)?;
    let custom = PyDict::new(py);
    for (key, json) in &one.custom_data {
        custom.set_item(key, loads(py, json)?)?;
    }
    out.set_item("custom_data", custom)?;
    out.set_item("notes", &one.notes)?;
    Ok(out)
}

/// A listed resource as a dictionary: `{"uri", "name", "source_count", "target_count",
/// "last_changed", "store_last_write", "store_created", "alternate_uris", "active_status",
/// "custom_data", "notes"}`.
fn resource_into_py<'py>(py: Python<'py>, one: &ResourceRow) -> PyResult<Bound<'py, PyDict>> {
    let row = PyDict::new(py);
    row.set_item("uri", &one.uri)?;
    row.set_item("name", &one.name)?;
    row.set_item("source_count", one.source_count)?;
    row.set_item("target_count", one.target_count)?;
    row.set_item("last_changed", one.last_changed)?;
    row.set_item("store_last_write", one.store_last_write)?;
    row.set_item("store_created", one.store_created)?;
    row.set_item("alternate_uris", &one.alternate_uris)?;
    row.set_item("active_status", one.active_status)?;
    row.set_item("custom_data", json_rows_into_py(py, &one.custom_data)?)?;
    row.set_item("notes", &one.notes)?;
    Ok(row)
}

/// `(key, JSON text)` rows as a dictionary, each value parsed by Python's own `json`.
fn json_rows_into_py<'py>(py: Python<'py>, rows: &[(String, String)]) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    for (key, json) in rows {
        out.set_item(key, loads(py, json)?)?;
    }
    Ok(out)
}

fn resources_into_py<'py>(py: Python<'py>, listed: &Resources) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    let resources = PyList::empty(py);
    for one in &listed.resources {
        resources.append(resource_into_py(py, one)?)?;
    }
    let edges = PyList::empty(py);
    for edge in &listed.edges {
        let row = PyDict::new(py);
        row.set_item("source_uri", &edge.source_uri)?;
        row.set_item("target_uri", &edge.target_uri)?;
        row.set_item("relationship_kind", &edge.relationship_kind)?;
        edges.append(row)?;
    }
    out.set_item("resources", resources)?;
    out.set_item("edges", edges)?;
    Ok(out)
}

/// Islands as `{"state", "uris", "objects", "arrays", "bytes", "units",
/// "cycles"}`, and `"destinations"` in a plan.
fn islands_into_py<'py>(py: Python<'py>, islands: &[IslandRow]) -> PyResult<Bound<'py, PyList>> {
    let out = PyList::empty(py);
    for island in islands {
        let row = PyDict::new(py);
        row.set_item("state", island.state)?;
        row.set_item("uris", &island.uris)?;
        row.set_item("objects", island.objects)?;
        row.set_item("arrays", island.arrays)?;
        row.set_item("bytes", island.bytes)?;
        row.set_item("units", &island.units)?;
        row.set_item("cycles", &island.cycles)?;
        if let Some(destinations) = &island.destinations {
            row.set_item("destinations", destinations)?;
        }
        out.append(row)?;
    }
    Ok(out)
}

/// Skipped objects as `{"uri", "why"}`.
fn skipped_into_py<'py>(py: Python<'py>, skipped: &[(String, &'static str)]) -> PyResult<Bound<'py, PyList>> {
    let out = PyList::empty(py);
    for (uri, why) in skipped {
        let row = PyDict::new(py);
        row.set_item("uri", uri)?;
        row.set_item("why", *why)?;
        out.append(row)?;
    }
    Ok(out)
}

/// A cause as `{"kind", ...}`: `count` for the counted ones, `space`, `named`
/// (a list of `{"from_type", "from_uuid", "to_type", "to_uuid", "xpath"}`)
/// and `more` too for a missing reference, `containers` for a missing array
/// container.
fn cause_into_py<'py>(py: Python<'py>, cause: &Cause) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item("kind", cause.name())?;
    match cause {
        Cause::MissingReference {
            count,
            space,
            named,
            more,
        } => {
            out.set_item("count", count)?;
            out.set_item("space", space)?;
            let list = PyList::empty(py);
            for one in named {
                let row = PyDict::new(py);
                row.set_item("from_type", &one.from_type)?;
                row.set_item("from_uuid", &one.from_uuid)?;
                row.set_item("to_type", &one.to_type)?;
                row.set_item("to_uuid", &one.to_uuid)?;
                row.set_item("xpath", &one.xpath)?;
                list.append(row)?;
            }
            out.set_item("named", list)?;
            out.set_item("more", more)?;
        }
        Cause::OrphanReference { count } | Cause::MissingArray { count } | Cause::OrphanArray { count } => {
            out.set_item("count", count)?;
        }
        Cause::MissingArrayContainer { containers } => out.set_item("containers", containers)?,
        Cause::Unknown => {}
    }
    Ok(out)
}

/// A stop as `{"island", "kind", "message", "code", "cause", "candidates"}`.
fn stop_into_py<'py>(py: Python<'py>, stop: &Diagnosis) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item("island", stop.island)?;
    out.set_item("kind", stop.kind.name())?;
    out.set_item("message", &stop.message)?;
    out.set_item("code", stop.code)?;
    match &stop.cause {
        Some(cause) => out.set_item("cause", cause_into_py(py, cause)?)?,
        None => out.set_item("cause", py.None())?,
    }
    out.set_item("candidates", &stop.candidates)?;
    Ok(out)
}

/// A plan as `{"dataspace", "islands", "left_out", "dangling", "skipped"}`.
fn plan_into_py<'py>(py: Python<'py>, plan: &PushPlan) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item("dataspace", &plan.dataspace)?;
    out.set_item("islands", islands_into_py(py, &plan.islands)?)?;
    out.set_item("left_out", &plan.left_out)?;
    out.set_item("dangling", &plan.dangling)?;
    out.set_item("skipped", skipped_into_py(py, &plan.skipped)?)?;
    Ok(out)
}

fn report_into_py<'py>(py: Python<'py>, report: &PushReport) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item("islands", islands_into_py(py, &report.islands)?)?;
    out.set_item("sent", report.sent)?;
    out.set_item("complete", report.complete)?;
    out.set_item("left_out", &report.left_out)?;
    out.set_item("dangling", &report.dangling)?;
    out.set_item("without_transactions", report.without_transactions)?;
    out.set_item("stopped", &report.stopped)?;
    match &report.stop {
        Some(stop) => out.set_item("stop", stop_into_py(py, stop)?)?,
        None => out.set_item("stop", py.None())?,
    }
    out.set_item("refusals", refusals_into_py(py, &report.refusals)?)?;
    out.set_item("skipped", skipped_into_py(py, &report.skipped)?)?;
    let splits = PyList::empty(py);
    for split in &report.splits {
        let row = PyDict::new(py);
        row.set_item("island", split.island)?;
        row.set_item("uris", &split.uris)?;
        row.set_item("into", split.into)?;
        row.set_item("why", &split.why)?;
        row.set_item("refusals", refusals_into_py(py, &split.refusals)?)?;
        splits.append(row)?;
    }
    out.set_item("splits", splits)?;
    out.set_item("reconnections", report.reconnections)?;
    let reopened = PyList::empty(py);
    for came in &report.reopened {
        let row = PyDict::new(py);
        let (resumed, refused) = match came {
            Came::Resumed => (true, None),
            Came::Fresh { refused } => (false, refused.as_deref()),
        };
        row.set_item("resumed", resumed)?;
        row.set_item("refused", refused)?;
        reopened.append(row)?;
    }
    out.set_item("reopened", reopened)?;
    let warnings = PyList::empty(py);
    for (name, message) in &report.warnings {
        let row = PyDict::new(py);
        row.set_item("name", name)?;
        row.set_item("message", message)?;
        warnings.append(row)?;
    }
    let conflicts = PyList::empty(py);
    for conflict in &report.conflicts {
        let row = PyDict::new(py);
        row.set_item("uri", &conflict.uri)?;
        row.set_item("taken", conflict.taken)?;
        row.set_item("store", conflict.store)?;
        conflicts.append(row)?;
    }
    out.set_item("conflicts", conflicts)?;
    out.set_item("warnings", warnings)?;
    Ok(out)
}

/// Refusals as `{"uri", "array", "code", "message", "cause"}`.
fn refusals_into_py<'py>(
    py: Python<'py>,
    refusals: &[energyml_etp_store::push::Refusal],
) -> PyResult<Bound<'py, PyList>> {
    let out = PyList::empty(py);
    for refused in refusals {
        let row = PyDict::new(py);
        row.set_item("uri", &refused.uri)?;
        row.set_item("array", &refused.array)?;
        row.set_item("code", refused.code)?;
        row.set_item("message", &refused.message)?;
        row.set_item("cause", cause_into_py(py, &refused.cause())?)?;
        out.append(row)?;
    }
    Ok(out)
}

/// An array's values into numpy, **flat**, by copy (the reason is
/// `energyml-rust`'s: a view would outlive the memory it looks at).
fn values_into_py(py: Python<'_>, values: Decoded) -> PyResult<Py<PyAny>> {
    Ok(match values {
        Decoded::F64(v) => v.into_pyarray(py).into_any().unbind(),
        Decoded::F32(v) => v.into_pyarray(py).into_any().unbind(),
        Decoded::I64(v) => v.into_pyarray(py).into_any().unbind(),
        Decoded::I32(v) => v.into_pyarray(py).into_any().unbind(),
        Decoded::I16(v) => v.into_pyarray(py).into_any().unbind(),
        Decoded::I8(v) => v.into_pyarray(py).into_any().unbind(),
        Decoded::U64(v) => v.into_pyarray(py).into_any().unbind(),
        Decoded::U32(v) => v.into_pyarray(py).into_any().unbind(),
        Decoded::U16(v) => v.into_pyarray(py).into_any().unbind(),
        Decoded::U8(v) => v.into_pyarray(py).into_any().unbind(),
        Decoded::Booleans(v) => v.into_pyarray(py).into_any().unbind(),
        // `session::Session::read_array` already refuses strings; this arm
        // stays a refusal in case that ever changes.
        Decoded::Strings(_) => {
            return Err(Unsupported::new_err(
                "string arrays do not cross as numpy arrays in this bridge yet",
            ));
        }
    })
}

/// A numpy array's values, flat and row-major, with its shape: the shape is the array's
/// dimensions, and the values go to `energyml_etp_store`'s one door (`session::wire_array`),
/// which checks them. The dtype is **exactly** one the wire has (`float64` ... `uint8`, `bool`):
/// numpy does not convert silently here, and a string array does not cross yet (G9).
fn values_from_py(values: &Bound<'_, PyAny>) -> PyResult<(Vec<i64>, PutValues)> {
    macro_rules! numbers {
        ($t:ty, $variant:ident) => {
            if let Ok(array) = values.extract::<PyReadonlyArrayDyn<'_, $t>>() {
                let view = array.as_array();
                let shape = view.shape().iter().map(|d| *d as i64).collect();
                let flat = view.iter().copied().collect();
                return Ok((shape, PutValues::Numbers(StoredValues::$variant(flat))));
            }
        };
    }
    numbers!(f64, F64);
    numbers!(f32, F32);
    numbers!(i64, I64);
    numbers!(i32, I32);
    numbers!(i16, I16);
    numbers!(i8, I8);
    numbers!(u64, U64);
    numbers!(u32, U32);
    numbers!(u16, U16);
    numbers!(u8, U8);
    if let Ok(array) = values.extract::<PyReadonlyArrayDyn<'_, bool>>() {
        let view = array.as_array();
        let shape = view.shape().iter().map(|d| *d as i64).collect();
        return Ok((shape, PutValues::Booleans(view.iter().copied().collect())));
    }
    Err(PyTypeError::new_err(
        "values must be a numpy array of float64, float32, int64, int32, int16, int8, uint64, uint32, \
         uint16, uint8 or bool (string arrays do not cross yet)",
    ))
}

/// The name numpy gives a dtype (`float64`), from a dtype, a type or a name.
fn dtype_name(py: Python<'_>, dtype: &Bound<'_, PyAny>) -> PyResult<String> {
    py.import("numpy")?
        .call_method1("dtype", (dtype,))?
        .getattr("name")?
        .extract()
}

/// A package saved to disk: `{"epc": path, "arrays": [paths], "objects", "left_out", "taken"}`.
fn saved_into_py<'py>(py: Python<'py>, packed: &Packed, saved: &Saved) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item("epc", saved.epc.to_string_lossy().into_owned())?;
    let files: Vec<String> = saved
        .arrays
        .iter()
        .map(|file| file.to_string_lossy().into_owned())
        .collect();
    out.set_item("arrays", files)?;
    out.set_item("objects", packed.objects)?;
    out.set_item("left_out", &packed.left_out)?;
    let taken = PyDict::new(py);
    for (uri, when) in &packed.taken {
        taken.set_item(uri, when)?;
    }
    out.set_item("taken", taken)?;
    Ok(out)
}

/// What a directory download did.
fn download_into_py<'py>(py: Python<'py>, report: &DownloadSummary) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item("listed", report.listed)?;
    out.set_item("written", report.written)?;
    out.set_item("already_there", report.already_there)?;
    out.set_item("failed", errors_into_py(py, &report.failed)?)?;
    out.set_item("unnamed", &report.unnamed)?;
    match &report.listing_cut_short {
        Some(failure) => out.set_item("listing_cut_short", failure_into_py(py, failure)?)?,
        None => out.set_item("listing_cut_short", py.None())?,
    }
    out.set_item("setbacks", &report.setbacks)?;
    out.set_item("complete", report.complete)?;
    Ok(out)
}

/// `{uri: failure}` for the URIs of a plural call that did not go through.
pub(crate) fn errors_into_py<'py>(
    py: Python<'py>,
    failed: &[(String, Failure)],
) -> PyResult<Bound<'py, PyDict>> {
    let errors = PyDict::new(py);
    for (uri, failure) in failed {
        errors.set_item(uri, failure_into_py(py, failure)?)?;
    }
    Ok(errors)
}

/// `([uri, ...], errors)`: the URIs the store took, in the order asked.
fn taken_into_py<'py>(
    py: Python<'py>,
    outcomes: &Outcomes<String>,
) -> PyResult<(Vec<String>, Bound<'py, PyDict>)> {
    let done = outcomes.done.iter().map(|(uri, _)| uri.clone()).collect();
    Ok((done, errors_into_py(py, &outcomes.failed)?))
}

fn supported_type_into_py<'py>(py: Python<'py>, one: &SupportedTypeRow) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item("data_object_type", &one.data_object_type)?;
    out.set_item("object_count", one.object_count)?;
    out.set_item("relationship_kind", &one.relationship_kind)?;
    Ok(out)
}

/// A stored array's values into numpy, flat, by copy - as [`values_into_py`].
fn stored_values_into_py(py: Python<'_>, values: StoredValues) -> PyResult<Py<PyAny>> {
    Ok(match values {
        StoredValues::F64(v) => v.into_pyarray(py).into_any().unbind(),
        StoredValues::F32(v) => v.into_pyarray(py).into_any().unbind(),
        StoredValues::I64(v) => v.into_pyarray(py).into_any().unbind(),
        StoredValues::I32(v) => v.into_pyarray(py).into_any().unbind(),
        StoredValues::I16(v) => v.into_pyarray(py).into_any().unbind(),
        StoredValues::I8(v) => v.into_pyarray(py).into_any().unbind(),
        StoredValues::U64(v) => v.into_pyarray(py).into_any().unbind(),
        StoredValues::U32(v) => v.into_pyarray(py).into_any().unbind(),
        StoredValues::U16(v) => v.into_pyarray(py).into_any().unbind(),
        StoredValues::U8(v) => v.into_pyarray(py).into_any().unbind(),
        // `ArrayValues` is `#[non_exhaustive]`: a kind of values a later
        // `energyml-storage` adds is refused by name, not dropped.
        other => {
            return Err(Unsupported::new_err(format!(
                "{} arrays do not cross as numpy arrays in this bridge yet",
                other.element_type()
            )));
        }
    })
}

/// A packed dataspace: `{"epc": bytes, "objects", "arrays": [...], "left_out",
/// "taken"}`.
fn packed_into_py(py: Python<'_>, packed: Packed) -> PyResult<Bound<'_, PyDict>> {
    let out = PyDict::new(py);
    out.set_item("epc", PyBytes::new(py, &packed.epc))?;
    out.set_item("objects", packed.objects)?;
    let arrays = PyList::empty(py);
    for array in packed.arrays {
        let row = PyDict::new(py);
        row.set_item("file", &array.file)?;
        row.set_item("path", &array.path)?;
        row.set_item("dimensions", &array.dimensions)?;
        row.set_item("values", stored_values_into_py(py, array.values)?)?;
        arrays.append(row)?;
    }
    out.set_item("arrays", arrays)?;
    out.set_item("left_out", &packed.left_out)?;
    let taken = PyDict::new(py);
    for (uri, when) in &packed.taken {
        taken.set_item(uri, when)?;
    }
    out.set_item("taken", taken)?;
    Ok(out)
}

/// A transaction a store opened (`Session.start_transaction`). Hand it back to
/// `Session.commit_transaction` or `Session.rollback_transaction`: nothing
/// else ends it, and nothing ends it on its own.
#[pyclass(name = "Transaction", frozen)]
pub struct PyTransaction {
    inner: Transaction,
}

#[pymethods]
impl PyTransaction {
    /// The uuid the store gave it, as text.
    #[getter]
    fn uuid(&self) -> String {
        uuid_text(&self.inner.uuid)
    }

    /// The dataspace URIs it spans.
    #[getter]
    fn dataspaces(&self) -> Vec<String> {
        self.inner.dataspaces.clone()
    }

    /// Whether it only reads.
    #[getter]
    fn read_only(&self) -> bool {
        self.inner.read_only
    }

    fn __repr__(&self) -> String {
        format!(
            "Transaction(uuid={}, dataspaces={:?}, read_only={})",
            uuid_text(&self.inner.uuid),
            self.inner.dataspaces,
            self.inner.read_only
        )
    }
}

/// An open session with an ETP server.
///
/// Use it as a context manager so that the session is closed:
///
///     with retp.connect("wss://host/etp", token=token) as session:
///         print(session.dataspaces())
// A `#[pyclass]` must be `Sync`, and a `Session` is `Send` but not `Sync` (the
// client holds its protocol handlers as `Box<dyn Handler>`). The mutex makes it
// shareable. Every method takes `&self` and the mutex by `try_lock`: a second
// thread calling while a request is out gets `SessionBusy`, by name, instead of
// pyo3's "Already borrowed" (and is never made to wait holding the GIL). What
// never changes after `connect` is kept outside the mutex, so that the getters
// answer while a request is out.
#[pyclass(name = "Session")]
pub struct PySession {
    inner: Mutex<Session>,
    url: String,
    writing: bool,
    warnings: Vec<String>,
}

impl PySession {
    fn new(session: Session) -> Self {
        PySession {
            url: session.url().to_string(),
            writing: session.writing(),
            warnings: session.warnings().to_vec(),
            inner: Mutex::new(session),
        }
    }

    /// The session, or `Kind::Busy` when another thread holds it, or
    /// `Kind::ConnectionLost` when a panic left it half way through a call
    /// (`lifecycle::lock_session`).
    fn session(&self) -> Result<MutexGuard<'_, Session>, Failure> {
        lock_session(&self.inner, false)
    }

    /// The session to end it: a poisoned one is taken too, since ending it is
    /// all that is asked of it.
    fn session_for_closing(&self) -> Result<MutexGuard<'_, Session>, Failure> {
        lock_session(&self.inner, true)
    }

    /// Run `f` on the session, taken as `session()` takes it (GrowingObject's bodies are in
    /// `growing_py.rs`).
    pub(crate) fn with_session<R>(
        &self,
        f: impl FnOnce(&mut Session) -> Result<R, Failure>,
    ) -> Result<R, Failure> {
        let mut guard = self.session()?;
        f(&mut guard)
    }

    /// Run `f` on the live session; refused by name on any other (REST).
    /// `what` names the caller in the refusal.
    pub(crate) fn with_live<R>(
        &self,
        what: &str,
        f: impl FnOnce(&retp_client::live::LiveSession) -> R,
    ) -> Result<R, Failure> {
        let session = self.session()?;
        let live = live_of(session.is_closed(), session.live(), what)?;
        Ok(f(live))
    }
}

/// A session that is dropped without `close()` or `with` (the garbage collector
/// holds the GIL when it runs this) is closed **with the GIL released**: the
/// live session joins its threads when it goes, and the thread that delivers a
/// subscription's callback may be waiting for the GIL, which the thread that
/// destroys the session would be holding - a deadlock. Closing first empties the
/// session, so that what is dropped afterwards joins nothing.
impl Drop for PySession {
    fn drop(&mut self) {
        let session = match self.inner.get_mut() {
            Ok(session) => session,
            Err(poisoned) => poisoned.into_inner(),
        };
        Python::attach(|py| {
            py.detach(|| {
                let _ = session.close();
            })
        });
    }
}

#[pymethods]
impl PySession {
    /// The URL the session was opened on.
    #[getter]
    fn url(&self) -> String {
        self.url.clone()
    }

    /// Whether the session announced that it writes.
    #[getter]
    fn writing(&self) -> bool {
        self.writing
    }

    /// What the library had to say about the connection: plain text, an
    /// unchecked certificate.
    #[getter]
    fn warnings(&self) -> Vec<String> {
        self.warnings.clone()
    }

    /// A Ping and its Pong; the round trip in seconds.
    fn ping(&self, py: Python<'_>) -> PyResult<f64> {
        py.detach(|| self.session()?.ping()).map_err(failed)
    }

    /// What the session agreed with the server (`Remote::negotiated`): the protocols and the role
    /// this client plays in each, the data object types and formats, the compression, the largest
    /// message, the capabilities. A dictionary; over REST, what the client serves, with no
    /// `session_id`.
    #[getter]
    fn negotiated<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let info = py.detach(|| self.session()?.negotiated()).map_err(failed)?;
        negotiated_into_py(py, &info)
    }

    /// Renew the authorization from the token source the session was opened with
    /// (`connect(token_source=...)`): the source is asked for a token, on this thread, and sent as
    /// an `Authorize`. Returns how long the accepted token lasts, in seconds from now, when the
    /// source said; `None` otherwise. **When to renew is the caller's**: watch `events()` for
    /// `authorization_expiring`.
    fn renew(&self, py: Python<'_>) -> PyResult<Option<f64>> {
        py.detach(|| self.session()?.renew()).map_err(failed)
    }

    /// Listen to the session's own events - `authorization_expiring`, `reauthorized`,
    /// `authorization_refused`, `timed_out`, `fault`, `closed` - as a subscription's arrivals are
    /// delivered: to `to` (a path, a callable) or by iterating the returned subscription, whose
    /// `kind` is `"session"`. Nothing is sent to the server.
    #[pyo3(signature = (*, to = None))]
    fn events(
        slf: Py<Self>,
        py: Python<'_>,
        to: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<crate::notifications::PySubscription> {
        crate::notifications::session_events(py, &slf, to)
    }

    /// What changed in a dataspace since `since` (a store time in microseconds, the
    /// `store_last_write` of the last thing seen): `{"written": [resources], "deleted": [{"uri",
    /// "deleted_time", "custom_data", "notes"}]}`. Strictly after `since`.
    #[pyo3(signature = (dataspace, since, *, types = None))]
    fn changes_since<'py>(
        &self,
        py: Python<'py>,
        dataspace: &str,
        since: i64,
        types: Option<Vec<String>>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let types = types.unwrap_or_default();
        let changes = py
            .detach(|| self.session()?.changes_since(dataspace, since, &types))
            .map_err(failed)?;
        changes_into_py(py, &changes)
    }

    /// Objects, the ones they reference and their arrays' metadata in one request (the Reservoir
    /// DDMS REST API's prefetch; REST sessions only): `{"objects": {uri: object}, "arrays": {uri:
    /// [array info]}, "without_json": {uri: xml}, "missing": [uri]}`. `arrays=False` leaves the
    /// arrays out.
    #[pyo3(signature = (uris, *, arrays = true))]
    fn prefetch<'py>(
        &self,
        py: Python<'py>,
        uris: Vec<String>,
        arrays: bool,
    ) -> PyResult<Bound<'py, PyDict>> {
        let found = py
            .detach(|| self.session()?.prefetch(&uris, arrays))
            .map_err(failed)?;
        prefetch_into_py(py, &found)
    }

    /// Subscribe to the changes of `uri` (StoreNotification). `to` is where they go as they
    /// arrive: a path (one JSON line each), a callable (called with a dict), or nothing - then
    /// iterate the returned subscription. Requests go on meanwhile.
    #[pyo3(signature = (uri, *, depth = 1, scope = "targetsOrSelf", types = None, with_data = false, to = None))]
    #[allow(clippy::too_many_arguments)]
    fn subscribe(
        slf: Py<Self>,
        py: Python<'_>,
        uri: &str,
        depth: i32,
        scope: &str,
        types: Option<Vec<String>>,
        with_data: bool,
        to: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<crate::notifications::PySubscription> {
        crate::notifications::subscribe(
            py,
            &slf,
            uri,
            depth,
            scope,
            types.unwrap_or_default(),
            with_data,
            to,
        )
    }

    /// End the session. Closing twice does nothing.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| self.session_for_closing()?.close()).map_err(failed)
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    /// Close. When the block is leaving on an exception, a close that fails (a
    /// session another thread is using, say) is not raised: it would replace
    /// the exception the caller has to see, and the session stays as it is.
    #[pyo3(signature = (*args))]
    fn __exit__(&self, py: Python<'_>, args: &Bound<'_, pyo3::types::PyTuple>) -> PyResult<bool> {
        let in_flight = args.get_item(0).is_ok_and(|kind| !kind.is_none());
        let closed = py.detach(|| self.session_for_closing()?.close());
        exit_outcome(in_flight, closed).map_err(failed)?;
        Ok(false)
    }

    /// The dataspaces of the store, as dictionaries.
    ///
    /// A list the server cut short with an error raises `Incomplete`, with what arrived in
    /// `.report["dataspaces"]` and the error in `.report["ended_by"]`: it is never returned as
    /// if it were the whole list.
    fn dataspaces<'py>(&self, py: Python<'py>) -> PyResult<Vec<Bound<'py, PyDict>>> {
        let listing = py.detach(|| self.session()?.dataspaces()).map_err(failed)?;
        let rows = listing
            .items
            .iter()
            .map(|one| dataspace_into_py(py, one))
            .collect::<PyResult<Vec<_>>>()?;
        if let Some(why) = &listing.ended_by {
            let report = PyDict::new(py);
            report.set_item("dataspaces", PyList::new(py, &rows)?)?;
            return Err(listing_cut_short(py, why, report)?);
        }
        Ok(rows)
    }

    /// The resources under a dataspace (a path like `demo`, or a URI) or an
    /// object: `{"resources": [...], "edges": [...]}`.
    ///
    /// `scope` is one of the five ETP names: self, sources, targets,
    /// sourcesOrSelf, targetsOrSelf.
    ///
    /// A list the server cut short with an error raises `Incomplete`, with what arrived in
    /// `.report` (`"resources"`, `"edges"`) and the error in `.report["ended_by"]`.
    #[pyo3(signature = (dataspace = "", *, depth = 1, scope = "targets", types = None, edges = false, count = false, active_status = None))]
    // The keyword arguments of one Python call, as ETP's GetResources has them: a
    // struct would make the Python side spell a builder for what is one call.
    #[allow(clippy::too_many_arguments)]
    fn resources<'py>(
        &self,
        py: Python<'py>,
        dataspace: &str,
        depth: i32,
        scope: &str,
        types: Option<Vec<String>>,
        edges: bool,
        count: bool,
        active_status: Option<String>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let types = types.unwrap_or_default();
        let active = parse_active_status(active_status.as_deref()).map_err(failed)?;
        let listed = py
            .detach(|| {
                self.session()?
                    .resources(dataspace, depth, scope, types, edges, count, active)
            })
            .map_err(failed)?;
        let report = resources_into_py(py, &listed.items)?;
        if let Some(why) = &listed.ended_by {
            return Err(listing_cut_short(py, why, report)?);
        }
        Ok(report)
    }

    /// One object: `(object, notes)`. `object` is a dictionary carrying its
    /// `$type`; `notes` is a list of strings, what the tolerant reading had to
    /// assume to read it (a type read under another name, a field defaulted or
    /// repaired), **empty when it assumed nothing**. Raises when the object cannot
    /// be had.
    fn get_object<'py>(&self, py: Python<'py>, uri: &str) -> PyResult<(Bound<'py, PyAny>, Vec<String>)> {
        let uris = vec![uri.to_string()];
        let Objects {
            mut found,
            failed: mut bad,
        } = py.detach(|| self.session()?.get_objects(&uris)).map_err(failed)?;
        if let Some((_, failure)) = bad.pop() {
            return Err(failed(failure));
        }
        match found.pop() {
            Some((_, fetched)) => Ok((loads(py, &fetched.json)?, fetched.notes)),
            None => Err(AnswerRefused::new_err(
                "the server answered nothing for this object",
            )),
        }
    }

    /// Objects by URI: `(objects, errors, notes)`. `objects` maps a URI to its
    /// dictionary; `errors` maps a URI to `{"kind", "code", "message"}`, `kind`
    /// the name of an exception class (`"ServerError"`, `"Unsupported"`...); `notes`
    /// maps a URI to the list of strings the tolerant reading had to assume to read
    /// that object, and holds **only the URIs that had any** (an object read
    /// without assumption has no entry). A URI that failed is in `errors`, never
    /// silently missing.
    fn get_objects<'py>(
        &self,
        py: Python<'py>,
        uris: Vec<String>,
    ) -> PyResult<(Bound<'py, PyDict>, Bound<'py, PyDict>, Bound<'py, PyDict>)> {
        let answered = py.detach(|| self.session()?.get_objects(&uris)).map_err(failed)?;
        let objects = PyDict::new(py);
        for (uri, fetched) in &answered.found {
            objects.set_item(uri, loads(py, &fetched.json)?)?;
        }
        let errors = PyDict::new(py);
        for (uri, failure) in &answered.failed {
            errors.set_item(uri, failure_into_py(py, failure)?)?;
        }
        let notes = PyDict::new(py);
        for (uri, said) in answered.notes() {
            notes.set_item(uri, said)?;
        }
        Ok((objects, errors, notes))
    }

    /// Put objects (dictionaries carrying `$type`, or their JSON text) into a
    /// dataspace. Returns the push report; raises `PushIncomplete` (with the
    /// report as its `report` attribute) when the push did not go through in
    /// full. Needs a session opened with `writing=True`. The keywords are
    /// `push_epc`'s.
    #[pyo3(signature = (dataspace, objects, *, objects_per_island = None, bytes_per_island = None, only = None, well_known = false, one_by_one = false, format = None, json = None, skip_present = false, journal = None, split = None, split_limit = None, reconnect = 0, reconnect_pause = None, resume_session = false, strip_obj_prefix_fallback = false, expected = None, overwrite = false, progress = None))]
    #[allow(clippy::too_many_arguments)]
    fn put_objects<'py>(
        &self,
        py: Python<'py>,
        dataspace: &str,
        objects: Vec<Bound<'py, PyAny>>,
        objects_per_island: Option<usize>,
        bytes_per_island: Option<u64>,
        only: Option<Vec<String>>,
        well_known: bool,
        one_by_one: bool,
        format: Option<String>,
        json: Option<bool>,
        skip_present: bool,
        journal: Option<PathBuf>,
        split: Option<String>,
        split_limit: Option<u32>,
        reconnect: u32,
        reconnect_pause: Option<f64>,
        resume_session: bool,
        strip_obj_prefix_fallback: bool,
        expected: Option<BTreeMap<String, i64>>,
        overwrite: bool,
        progress: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let texts = objects
            .iter()
            .map(|one| dumps(py, one))
            .collect::<PyResult<Vec<_>>>()?;
        let format = push_format_of(py, format.as_deref(), json)?;
        let choices = PushChoices {
            objects: objects_per_island,
            bytes: bytes_per_island,
            only,
            well_known,
            one_by_one,
            json: format.json,
            skip_present,
            journal,
            split: parse_split(split.as_deref()).map_err(failed)?,
            split_limit,
            strip_obj_prefix_fallback,
            reconnect,
            reconnect_pause: pause_of(reconnect_pause).map_err(failed)?,
            resume_session,
            expected,
            overwrite,
        };
        let mut tell = Telling::new(progress.as_ref(), push_event_row);
        let report = py.detach(|| {
            self.session()?
                .put_objects_with(dataspace, &texts, &choices, &mut |event| tell.say(event))
        });
        tell.reraise()?;
        pushed(py, report.map_err(failed)?)
    }

    /// Send the EPC file at `path` (objects and arrays) into a dataspace. The
    /// file is read by Rust: to move an `energyml.rust.Epc`, save it first.
    ///
    /// The keywords are the command line's `push-epc` options:
    /// `objects_per_island` and `bytes_per_island` bound an island (`--objects`,
    /// `--bytes`); `only` sends these objects alone, each by URI or uuid
    /// (`--only`); `well_known` sends the official dictionary's PropertyKinds
    /// the package references without holding (`--well-known`); `one_by_one`
    /// sends the arrays one per message (`--one-by-one`); `format` is `"xml"` (the
    /// default) or `"json"`, JSON Energistics, what the Reservoir DDMS REST API takes (`--json`).
    /// The older `json=True` still works, with a `DeprecationWarning`, and is refused together
    /// with `format`. `path` is a `str` or any path-like object.
    ///
    /// To start again where a push stopped: `skip_present` leaves out what
    /// the dataspace holds already (`--skip-present`); `journal`, a file path,
    /// records each committed island and leaves out what it records
    /// (`--journal`); `split` ("halve" or "single") sends an island the store
    /// refuses again in pieces, at most `split_limit` times over
    /// (`--split`, `--split-limit`); `reconnect` opens a new session, at most
    /// that many times in a row, when the connection falls, after
    /// `reconnect_pause` seconds that double (`--reconnect`,
    /// `--reconnect-pause`); with `resume_session`, each new connection
    /// first asks the server to give the lost session back (OSDU's
    /// `ResumeSession`, an extension a server may not support; off by
    /// default), and a new session is opened when it will not
    /// (`--resume-session`).
    /// The report's `reopened` says, for each new session, whether it was
    /// `resumed`, and why a resume was `refused`.
    ///
    /// `strip_obj_prefix_fallback` is for a Reservoir DDMS that stores RESQML
    /// 2.0.1 without the `obj_` prefix (open-etp-server at M26) and refuses a
    /// reference that keeps it as missing: after a commit refused for missing
    /// references that the references leaving the package do not explain, the
    /// island is sent again, once, with the prefix removed from an EML 2.0
    /// `ContentType` (`type=obj_X`) and from a `resqml20.obj_X` / `eml20.obj_X`
    /// `QualifiedType`, nothing else; if the count does not go down the
    /// original references are put back (`--strip-obj-prefix-fallback`, off by
    /// default). The report's `warnings` says it, `[{"name": "obj_prefix_fallback",
    /// "message"}]`.
    ///
    /// The report's `refusals` lists each object or array the store refused,
    /// `{"uri", "array", "code", "message", "cause"}`, `code` the ETP error
    /// code. `stopped` says why the push stopped in a sentence; `stop` says
    /// it sorted, `None` or `{"island", "kind", "message", "code", "cause",
    /// "candidates"}`: `kind` one of `refused`, `failed`, `timeout`,
    /// `gave_up`, `journal`; `message` the store's own words for a refusal,
    /// without the hint `stopped` may add; `cause` (a refusal only) what
    /// those words name when open-etp-server is documented to use them -
    /// `{"kind": "missing_reference", "count", "space", "named", "more"}`
    /// (`named` the references a server that names them lists, each
    /// `{"from_type", "from_uuid", "to_type", "to_uuid", "xpath"}`, `more` how
    /// many it counted and did not name),
    /// `orphan_reference`, `missing_array`, `orphan_array` (with `count`),
    /// `missing_array_container` (with `containers`) - or
    /// `{"kind": "unknown"}`; `candidates`, for a missing reference, the
    /// `dangling` pairs leaving the stopped island: this side's deduction,
    /// empty when the server named them (`cause["named"]`). `plan_push` says beforehand which islands
    /// a push sends.
    #[pyo3(signature = (path, dataspace, *, objects_per_island = None, bytes_per_island = None, only = None, well_known = false, one_by_one = false, format = None, json = None, skip_present = false, journal = None, split = None, split_limit = None, reconnect = 0, reconnect_pause = None, resume_session = false, strip_obj_prefix_fallback = false, expected = None, overwrite = false, progress = None))]
    #[allow(clippy::too_many_arguments)]
    fn push_epc<'py>(
        &self,
        py: Python<'py>,
        path: PathBuf,
        dataspace: &str,
        objects_per_island: Option<usize>,
        bytes_per_island: Option<u64>,
        only: Option<Vec<String>>,
        well_known: bool,
        one_by_one: bool,
        format: Option<String>,
        json: Option<bool>,
        skip_present: bool,
        journal: Option<PathBuf>,
        split: Option<String>,
        split_limit: Option<u32>,
        reconnect: u32,
        reconnect_pause: Option<f64>,
        resume_session: bool,
        strip_obj_prefix_fallback: bool,
        expected: Option<BTreeMap<String, i64>>,
        overwrite: bool,
        progress: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let format = push_format_of(py, format.as_deref(), json)?;
        let choices = PushChoices {
            objects: objects_per_island,
            bytes: bytes_per_island,
            only,
            well_known,
            one_by_one,
            json: format.json,
            skip_present,
            journal,
            split: parse_split(split.as_deref()).map_err(failed)?,
            split_limit,
            strip_obj_prefix_fallback,
            reconnect,
            reconnect_pause: pause_of(reconnect_pause).map_err(failed)?,
            resume_session,
            expected,
            overwrite,
        };
        let path = path_text(&path, "path")?;
        let mut tell = Telling::new(progress.as_ref(), push_event_row);
        let report = py.detach(|| {
            self.session()?
                .push_epc_with(&path, dataspace, &choices, &mut |event| tell.say(event))
        });
        tell.reraise()?;
        pushed(py, report.map_err(failed)?)
    }

    /// Renew the authorization with a new bearer token (without its scheme),
    /// before the one the server holds runs out. Over ETP the session stays
    /// the same one; a refusal raises `AuthorizationNeeded` and the session is
    /// still open. Over REST, every request from now on carries the new token.
    fn reauthorize(&self, py: Python<'_>, token: String) -> PyResult<()> {
        py.detach(|| self.session()?.reauthorize(&token)).map_err(failed)
    }

    /// The metadata of arrays of one object: `(found, errors)`, `found` a list
    /// of `{"path", "dimensions", "logical", "transport",
    /// "preferred_subarray_dimensions"}`.
    fn array_metadata<'py>(
        &self,
        py: Python<'py>,
        uri: &str,
        paths: Vec<String>,
    ) -> PyResult<(Vec<Bound<'py, PyDict>>, Bound<'py, PyDict>)> {
        let ArrayInfos { found, failed: bad } = py
            .detach(|| self.session()?.array_metadata(uri, &paths))
            .map_err(failed)?;
        let mut rows = Vec::new();
        for one in &found {
            let row = PyDict::new(py);
            row.set_item("path", &one.path)?;
            row.set_item("dimensions", &one.dimensions)?;
            row.set_item("logical", &one.logical)?;
            row.set_item("transport", &one.transport)?;
            row.set_item(
                "preferred_subarray_dimensions",
                &one.preferred_subarray_dimensions,
            )?;
            rows.push(row);
        }
        let errors = PyDict::new(py);
        for (path, failure) in &bad {
            errors.set_item(path, failure_into_py(py, failure)?)?;
        }
        Ok((rows, errors))
    }

    /// One array as `(values, dimensions)`: `values` a flat numpy array in the
    /// array's logical type, row-major (`values.reshape(dimensions)` is the
    /// caller's line). With `start` and `count` (one entry per dimension), only
    /// that block - ETP's subarray.
    #[pyo3(signature = (uri, path, *, start = None, count = None, progress = None))]
    fn read_array(
        &self,
        py: Python<'_>,
        uri: &str,
        path: &str,
        start: Option<Vec<u64>>,
        count: Option<Vec<u64>>,
        progress: Option<Py<PyAny>>,
    ) -> PyResult<(Py<PyAny>, Vec<u64>)> {
        let region = match (start, count) {
            (Some(start), Some(count)) => Some((start, count)),
            (None, None) => None,
            _ => return Err(PyValueError::new_err("give both start and count, or neither")),
        };
        let mut tell = Telling::new(progress.as_ref(), array_event_row);
        let read = py.detach(|| {
            self.session()?
                .read_array_with(uri, path, region, &mut |event| tell.say(event))
        });
        tell.reraise()?;
        let ArrayRead { dimensions, values } = read.map_err(failed)?;
        Ok((values_into_py(py, values)?, dimensions))
    }

    /// Put arrays of one resource: `arrays` maps each array's path in the resource to a numpy
    /// array (float64, float32, int64 ... uint8 or bool; its shape is the array's dimensions).
    /// Returns `(done, errors)`: the paths the store took, and `{path: {"kind", "code",
    /// "message"}}` for the ones it did not (an array whose values do not fill its dimensions
    /// never leaves). An array too big for one message is declared and sent block by block, by the
    /// library; `one_by_one` sends each in its own message. Needs a session opened with
    /// `writing=True`.
    #[pyo3(signature = (uri, arrays, *, one_by_one = false, progress = None))]
    fn put_arrays<'py>(
        &self,
        py: Python<'py>,
        uri: &str,
        arrays: &Bound<'py, PyDict>,
        one_by_one: bool,
        progress: Option<Py<PyAny>>,
    ) -> PyResult<(Vec<String>, Bound<'py, PyDict>)> {
        let mut items = Vec::with_capacity(arrays.len());
        for (path, values) in arrays.iter() {
            let (dimensions, values) = values_from_py(&values)?;
            items.push(ArrayToPut {
                path: path.extract::<String>()?,
                dimensions,
                values,
            });
        }
        let mut tell = Telling::new(progress.as_ref(), array_event_row);
        let outcomes = py.detach(|| {
            self.session()?
                .put_arrays_with(uri, items, one_by_one, &mut |event| tell.say(event))
        });
        tell.reraise()?;
        let outcomes = outcomes.map_err(failed)?;
        let done = outcomes.done.iter().map(|(path, ())| path.clone()).collect();
        Ok((done, errors_into_py(py, &outcomes.failed)?))
    }

    /// Declare an array before its blocks are written (`PutUninitializedDataArrays`): its path, its
    /// `dimensions` and its element type `dtype` (a numpy dtype, type or name), no value;
    /// `preferred` is the block shape the writer would like it read by. Raises on a refusal.
    /// Needs `writing=True`.
    #[pyo3(signature = (uri, path, dimensions, dtype, *, preferred = None))]
    fn declare_array(
        &self,
        py: Python<'_>,
        uri: &str,
        path: &str,
        dimensions: Vec<u64>,
        dtype: &Bound<'_, PyAny>,
        preferred: Option<Vec<u64>>,
    ) -> PyResult<()> {
        let dtype = dtype_name(py, dtype)?;
        py.detach(|| {
            self.session()?
                .declare_array(uri, path, dimensions, &dtype, preferred.unwrap_or_default())
        })
        .map_err(failed)
    }

    /// Put one block of an array (`PutDataSubarrays`): `values` is a numpy array whose shape is the
    /// block's, `start` where it begins in the array (one entry per dimension). With `declared`
    /// (the array's dimensions), a block that goes outside is refused before it leaves. Raises on a
    /// refusal. Needs `writing=True`.
    #[pyo3(signature = (uri, path, start, values, *, declared = None))]
    fn put_subarray(
        &self,
        py: Python<'_>,
        uri: &str,
        path: &str,
        start: Vec<u64>,
        values: &Bound<'_, PyAny>,
        declared: Option<Vec<u64>>,
    ) -> PyResult<()> {
        let (dimensions, values) = values_from_py(values)?;
        py.detach(|| {
            self.session()?
                .put_subarray(uri, path, start, &dimensions, values, declared)
        })
        .map_err(failed)
    }

    /// Subscribe to channels (ChannelSubscribe): `channels` are `ChannelSubscribeInfo` dictionaries
    /// (or their JSON text) in the ETP Avro JSON encoding: `channelId`, `startIndex`,
    /// `dataChanges`, `requestLatestIndexCount`. What the store says on its own (new values,
    /// replacements, truncations) goes to `to`, as for `subscribe`. The route of protocol 21 hears
    /// every channel event of the session. A store that accepts no channel raises `ServerError`;
    /// one that accepts some leaves the others in `Subscription.refused`.
    #[pyo3(signature = (channels, *, to = None))]
    fn subscribe_channels(
        slf: Py<Self>,
        py: Python<'_>,
        channels: Vec<Bound<'_, PyAny>>,
        to: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<crate::notifications::PySubscription> {
        let texts = channels
            .iter()
            .map(|one| dumps(py, one))
            .collect::<PyResult<Vec<_>>>()?;
        crate::notifications::subscribe_channels(py, &slf, &texts, to)
    }

    /// Ask a producer to stream (ChannelStreaming, `StartStreaming`, a message with no answer): what
    /// it streams goes to `to`. `close()` on the returned subscription sends `StopStreaming`.
    #[pyo3(signature = (*, to = None))]
    fn start_streaming(
        slf: Py<Self>,
        py: Python<'_>,
        to: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<crate::notifications::PySubscription> {
        crate::notifications::start_streaming(py, &slf, to)
    }

    /// Subscribe to the parts of the growing data object at `uri` (GrowingObjectNotification):
    /// the parts that appear, change, are deleted or replaced go to `to`, as for `subscribe`.
    /// `with_data` asks each notification to carry the parts' data; `format` is one the session
    /// agreed. A session without protocol 7 is refused by name.
    #[pyo3(signature = (uri, *, with_data = false, format = "xml", to = None))]
    fn subscribe_parts(
        slf: Py<Self>,
        py: Python<'_>,
        uri: &str,
        with_data: bool,
        format: &str,
        to: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<crate::notifications::PySubscription> {
        crate::notifications::subscribe_parts(py, &slf, uri, with_data, format, to)
    }

    /// A dataspace into a directory, one file per object, reconnecting when the connection falls
    /// (`retp etp download`). The files already there are the journal: call it again and it goes on
    /// where it stopped (`overwrite=True` writes them again). Returns `{"listed", "written",
    /// "already_there", "failed", "unnamed", "listing_cut_short", "setbacks", "complete"}` when
    /// the download is complete. One that is not (an object the store answered with an error, a
    /// listing cut short, a listed URI that names no object) raises `Incomplete`, with that same
    /// dictionary in `.report`; a run that stops raises too, and the files written stay.
    ///
    /// `batch_size` is how many objects one request asks for; `reconnect` is how many new
    /// sessions the run may open in a row when the connection falls, 0 never (as `push`'s).
    #[pyo3(signature = (dataspace, directory, *, types = None, format = "xml", batch_size = 50, overwrite = false, reconnect = 3))]
    #[allow(clippy::too_many_arguments)]
    fn download<'py>(
        &self,
        py: Python<'py>,
        dataspace: &str,
        directory: PathBuf,
        types: Option<Vec<String>>,
        format: &str,
        batch_size: usize,
        overwrite: bool,
        reconnect: u32,
    ) -> PyResult<Bound<'py, PyDict>> {
        let directory = path_text(&directory, "directory")?;
        let summary = py
            .detach(|| {
                self.session()?.download(
                    dataspace,
                    &directory,
                    types.unwrap_or_default(),
                    format,
                    batch_size,
                    overwrite,
                    reconnect,
                )
            })
            .map_err(failed)?;
        let report = download_into_py(py, &summary)?;
        if !summary.complete {
            return Err(incomplete::<Incomplete>(py, summary.incomplete_words(), &report));
        }
        Ok(report)
    }

    /// Delete objects by URI: `(deleted, errors)`. `deleted` maps each URI
    /// the store deleted to the list of URIs it says it deleted with it
    /// (contained objects included); `errors` maps a URI it did not delete to
    /// `{"kind", "code", "message"}` (`kind` an exception class name). `prune_contained` asks the store to drop
    /// the contained objects the deletion would orphan. Needs a session opened
    /// with `writing=True`.
    #[pyo3(signature = (uris, *, prune_contained = false))]
    fn delete_objects<'py>(
        &self,
        py: Python<'py>,
        uris: Vec<String>,
        prune_contained: bool,
    ) -> PyResult<(Bound<'py, PyDict>, Bound<'py, PyDict>)> {
        let outcomes = py
            .detach(|| self.session()?.delete_objects(&uris, prune_contained))
            .map_err(failed)?;
        let deleted = PyDict::new(py);
        for (uri, with_it) in &outcomes.done {
            deleted.set_item(uri, with_it)?;
        }
        Ok((deleted, errors_into_py(py, &outcomes.failed)?))
    }

    /// Create or replace dataspaces, each given by its path (`demo`) or URI:
    /// `(created, errors)`, `created` the URIs the store took, in the order
    /// given. `custom_data` goes with each (an OSDU store reads its ACLs and
    /// legal tags there: `owners`, `viewers`, `legaltags`, and on some deployments
    /// `otherRelevantDataCountries`): a list of strings
    /// goes as that list; a string as the command line's `--custom KEY=VALUE`
    /// reads it, `"a,b"` a list of strings and any other text one string.
    /// Needs a session opened with `writing=True`.
    #[pyo3(signature = (dataspaces, *, custom_data = None))]
    fn put_dataspaces<'py>(
        &self,
        py: Python<'py>,
        dataspaces: Vec<String>,
        custom_data: Option<std::collections::BTreeMap<String, Bound<'py, PyAny>>>,
    ) -> PyResult<(Vec<String>, Bound<'py, PyDict>)> {
        let custom = custom_data
            .unwrap_or_default()
            .into_iter()
            .map(|(key, value)| Ok((key, custom_value(&value)?)))
            .collect::<PyResult<Vec<(String, CustomValue)>>>()?;
        let outcomes = py
            .detach(|| self.session()?.put_dataspaces(&dataspaces, &custom))
            .map_err(failed)?;
        taken_into_py(py, &outcomes)
    }

    /// Delete dataspaces, each given by its path or URI: `(deleted, errors)`,
    /// in the order given. Needs a session opened with `writing=True`.
    fn delete_dataspaces<'py>(
        &self,
        py: Python<'py>,
        dataspaces: Vec<String>,
    ) -> PyResult<(Vec<String>, Bound<'py, PyDict>)> {
        let outcomes = py
            .detach(|| self.session()?.delete_dataspaces(&dataspaces))
            .map_err(failed)?;
        taken_into_py(py, &outcomes)
    }

    /// Open a transaction over dataspaces (paths or URIs; none means the
    /// store's default). Returns a `Transaction`, ended only by
    /// `commit_transaction` or `rollback_transaction`. A store that refuses
    /// raises `ServerError`; a store without transactions raises
    /// `Unsupported`. Needs a session opened with `writing=True`.
    #[pyo3(signature = (dataspaces = None, *, read_only = false, message = ""))]
    fn start_transaction(
        &self,
        py: Python<'_>,
        dataspaces: Option<Vec<String>>,
        read_only: bool,
        message: &str,
    ) -> PyResult<PyTransaction> {
        let dataspaces = dataspaces.unwrap_or_default();
        let inner = py
            .detach(|| self.session()?.start_transaction(&dataspaces, read_only, message))
            .map_err(failed)?;
        Ok(PyTransaction { inner })
    }

    /// Commit a transaction: everything written in it becomes visible, or
    /// none of it. A refusal raises `ServerError`, and then the writes are not
    /// in the store; a connection lost meanwhile raises `OutcomeUnknown`.
    fn commit_transaction(&self, py: Python<'_>, transaction: PyRef<'_, PyTransaction>) -> PyResult<()> {
        let transaction = transaction.inner.clone();
        py.detach(|| self.session()?.commit_transaction(&transaction))
            .map_err(failed)
    }

    /// Roll a transaction back: nothing written in it stays. A refusal raises
    /// `ServerError`, and then its writes may still be there.
    fn rollback_transaction(&self, py: Python<'_>, transaction: PyRef<'_, PyTransaction>) -> PyResult<()> {
        let transaction = transaction.inner.clone();
        py.detach(|| self.session()?.rollback_transaction(&transaction))
            .map_err(failed)
    }

    /// The data object types under a dataspace (a path or a URI) or an
    /// object, as dictionaries: `data_object_type`, `object_count` (when
    /// `count`), `relationship_kind`. `scope` is `targets` or `sources`;
    /// `empty` also lists the types the store supports and holds none of. A list the server
    /// cut short with an error raises `Incomplete`, with what arrived in `.report["types"]` and
    /// the error in `.report["ended_by"]`.
    #[pyo3(signature = (dataspace = "", *, scope = "targets", count = false, empty = false))]
    fn supported_types<'py>(
        &self,
        py: Python<'py>,
        dataspace: &str,
        scope: &str,
        count: bool,
        empty: bool,
    ) -> PyResult<Vec<Bound<'py, PyDict>>> {
        let listing = py
            .detach(|| self.session()?.supported_types(dataspace, scope, count, empty))
            .map_err(failed)?;
        let rows = listing
            .items
            .iter()
            .map(|one| supported_type_into_py(py, one))
            .collect::<PyResult<Vec<_>>>()?;
        if let Some(why) = &listing.ended_by {
            let report = PyDict::new(py);
            report.set_item("types", PyList::new(py, &rows)?)?;
            return Err(listing_cut_short(py, why, report)?);
        }
        Ok(rows)
    }

    /// The channels at these URIs (a log, a channel set, a channel):
    /// `(found, errors)`. `found` maps a URI to its `ChannelMetadataRecord`,
    /// a dictionary in the ETP Avro JSON encoding (`id`, `channelName`,
    /// `uom`, `indexes`...); the `id` is what a range asks for.
    fn channel_metadata<'py>(
        &self,
        py: Python<'py>,
        uris: Vec<String>,
    ) -> PyResult<(Bound<'py, PyDict>, Bound<'py, PyDict>)> {
        let ChannelRecords { found, failed: bad } = py
            .detach(|| self.session()?.channel_metadata(&uris))
            .map_err(failed)?;
        let records = PyDict::new(py);
        for (uri, json) in &found {
            records.set_item(uri, loads(py, json)?)?;
        }
        Ok((records, errors_into_py(py, &bad)?))
    }

    /// Channel values over index intervals: each range a dictionary (or its
    /// JSON text) in the ETP Avro JSON encoding of `ChannelRangeInfo`
    /// (`channelIds`, `interval`, `secondaryIntervals`); the answer a list of
    /// `DataItem` dictionaries in the same encoding. A refusal raises
    /// `ServerError`.
    fn get_ranges<'py>(
        &self,
        py: Python<'py>,
        ranges: Vec<Bound<'py, PyAny>>,
    ) -> PyResult<Vec<Bound<'py, PyAny>>> {
        let texts = ranges
            .iter()
            .map(|one| dumps(py, one))
            .collect::<PyResult<Vec<_>>>()?;
        let items = py.detach(|| self.session()?.get_ranges(&texts)).map_err(failed)?;
        items.iter().map(|json| loads(py, json)).collect()
    }

    /// A dataspace (a path or a URI) as an EPC, in memory: `{"epc": bytes,
    /// "objects", "arrays", "left_out", "taken"}`. `arrays` lists the arrays
    /// the objects name, each `{"file", "path", "dimensions", "values"}`
    /// (`values` a flat numpy array), for the caller to write into the HDF5
    /// file the package names; `left_out` says what could not be taken;
    /// `taken` maps each listed URI to its `storeLastWrite`. `types` and
    /// `uris` narrow what is taken; `references` also takes what the kept
    /// objects reference, while the dataspace holds it.
    ///
    /// With `path`, the package is written to disk instead: the archive at `path`, each array
    /// into the HDF5 file the package names for it, beside the archive (a file name that leaves
    /// the archive's folder is refused with `LocalError`, and nothing is written). It returns
    /// `{"epc": path, "arrays": [files written], "objects", "left_out", "taken"}`.
    #[pyo3(signature = (dataspace = "", *, types = None, uris = None, arrays = true, references = false, path = None))]
    #[allow(clippy::too_many_arguments)]
    fn download_epc<'py>(
        &self,
        py: Python<'py>,
        dataspace: &str,
        types: Option<Vec<String>>,
        uris: Option<Vec<String>>,
        arrays: bool,
        references: bool,
        path: Option<PathBuf>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let wanted = Wanted {
            types: types.unwrap_or_default(),
            uris: uris.unwrap_or_default(),
            arrays,
            references,
        };
        if let Some(path) = path {
            let path = path
                .to_str()
                .ok_or_else(|| PyValueError::new_err("path is not a valid text path"))?
                .to_string();
            let (packed, saved) = py
                .detach(|| self.session()?.download_epc_to(dataspace, &wanted, &path))
                .map_err(failed)?;
            return saved_into_py(py, &packed, &saved);
        }
        let packed = py
            .detach(|| self.session()?.download_epc(dataspace, &wanted))
            .map_err(failed)?;
        packed_into_py(py, packed)
    }

    // ---- GrowingObject (6): the bodies are in `growing_py.rs`, the rules in `growing.rs` ----

    /// The index of the parts of each growing data object (`GetPartsMetadata`): `(found, errors)`,
    /// `found` mapping a URI to its `PartsMetadataInfo` as a dictionary in the ETP Avro JSON
    /// encoding (`uri`, `name`, `index`, `customData`).
    fn parts_metadata<'py>(
        &self,
        py: Python<'py>,
        uris: Vec<String>,
    ) -> PyResult<(Bound<'py, PyDict>, Bound<'py, PyDict>)> {
        crate::growing_py::parts_metadata(self, py, uris)
    }

    /// Each growing data object without its parts (`GetGrowingDataObjectsHeader`), in an agreed
    /// `format`: `(found, errors)`, `found` mapping a URI to `{"uri", "format", "data": bytes,
    /// "resource": dict}`.
    #[pyo3(signature = (uris, *, format = "xml"))]
    fn growing_headers<'py>(
        &self,
        py: Python<'py>,
        uris: Vec<String>,
        format: &str,
    ) -> PyResult<(Bound<'py, PyDict>, Bound<'py, PyDict>)> {
        crate::growing_py::growing_headers(self, py, uris, format)
    }

    /// Add growing data objects, or replace their whole header (`PutGrowingDataObjectsHeader`):
    /// `headers` is a list of `{"uri", "data", "name"?, "format"?}` (`data` bytes or str, the
    /// object **without parts**; `format` defaults to `xml`). Returns `(written, errors)`; a store
    /// that holds the object already answers `EUPDATEGROWINGOBJECT_DENIED` (23) for a header that
    /// carries parts. Needs `writing=True`.
    fn put_growing_headers<'py>(
        &self,
        py: Python<'py>,
        headers: Vec<Bound<'py, PyAny>>,
    ) -> PyResult<(Vec<String>, Bound<'py, PyDict>)> {
        crate::growing_py::put_growing_headers(self, py, headers)
    }

    /// Parts of the growing data object at `uri`, by uid (`GetParts`): `(found, errors)`, `found`
    /// mapping a uid to its bytes.
    #[pyo3(signature = (uri, uids, *, format = "xml"))]
    fn get_parts<'py>(
        &self,
        py: Python<'py>,
        uri: &str,
        uids: Vec<String>,
        format: &str,
    ) -> PyResult<(Bound<'py, PyDict>, Bound<'py, PyDict>)> {
        crate::growing_py::get_parts(self, py, uri, uids, format)
    }

    /// The parts of the growing data object at `uri` within `interval` (`GetPartsByRange`), an
    /// `IndexInterval` dictionary or JSON text (`retp.md_interval` makes one), in the order they
    /// arrived, `{uid: bytes}`. An answer the server cut short (`ERESPONSECOUNT_EXCEEDED`, say)
    /// raises `Incomplete`: the parts that came are real, in `.report["parts"]`, and the error is
    /// in `.report["ended_by"]`; the range is **not** whole. `overlapping` brings a part that
    /// only overlaps the interval.
    #[pyo3(signature = (uri, interval, *, overlapping = false, format = "xml"))]
    fn get_parts_by_range<'py>(
        &self,
        py: Python<'py>,
        uri: &str,
        interval: &Bound<'py, PyAny>,
        overlapping: bool,
        format: &str,
    ) -> PyResult<Bound<'py, PyDict>> {
        crate::growing_py::get_parts_by_range(self, py, uri, interval, overlapping, format)
    }

    /// Add or replace parts of the growing data object at `uri` (`PutParts`, an upsert, one
    /// message): `parts` is `{uid: bytes or str}`. Returns `(written, errors)`. Needs
    /// `writing=True`.
    #[pyo3(signature = (uri, parts, *, format = "xml"))]
    fn put_parts<'py>(
        &self,
        py: Python<'py>,
        uri: &str,
        parts: &Bound<'py, PyAny>,
        format: &str,
    ) -> PyResult<(Vec<String>, Bound<'py, PyDict>)> {
        crate::growing_py::put_parts(self, py, uri, parts, format)
    }

    /// Delete parts of the growing data object at `uri`, by uid (`DeleteParts`): `(deleted,
    /// errors)`. The object itself goes with `delete_objects`. Needs `writing=True`.
    fn delete_parts<'py>(
        &self,
        py: Python<'py>,
        uri: &str,
        uids: Vec<String>,
    ) -> PyResult<(Vec<String>, Bound<'py, PyDict>)> {
        crate::growing_py::delete_parts(self, py, uri, uids)
    }

    /// Delete the parts within `interval` and put `parts` in their place, atomically
    /// (`ReplacePartsByRange`): all of it or nothing, and a refusal raises `ServerError`. `parts`
    /// empty or None deletes the range. Needs `writing=True`.
    #[pyo3(signature = (uri, interval, parts = None, *, overlapping = false, format = "xml"))]
    fn replace_parts_by_range<'py>(
        &self,
        py: Python<'py>,
        uri: &str,
        interval: &Bound<'py, PyAny>,
        parts: Option<&Bound<'py, PyAny>>,
        overlapping: bool,
        format: &str,
    ) -> PyResult<()> {
        crate::growing_py::replace_parts_by_range(self, py, uri, interval, parts, overlapping, format)
    }

    /// The intervals of each growing data object that changed since `since` (UTC microseconds),
    /// by URI (`GetChangeAnnotations`): `(found, errors)`, `found` mapping a URI to its
    /// `ChangeResponseInfo` dictionary. An append at the end makes no annotation: compare the end
    /// of `parts_metadata` as well.
    #[pyo3(signature = (uris, since, *, latest_only = false))]
    fn parts_changes<'py>(
        &self,
        py: Python<'py>,
        uris: Vec<String>,
        since: i64,
        latest_only: bool,
    ) -> PyResult<(Bound<'py, PyDict>, Bound<'py, PyDict>)> {
        crate::growing_py::parts_changes(self, py, uris, since, latest_only)
    }

    /// Write the parts an iterable gives to the growing data object at `uri`, in batches
    /// (`GrowingWriter`), until the iterable ends or a bound is reached. Each item is `{"uid",
    /// "data", "index"?}` or `(uid, data)`; `None` means nothing yet (the writer listens, then
    /// asks again). The header must exist (`put_growing_headers`). Returns `{"sent",
    /// "acknowledged", "refused", "skipped", "batches", "stopped", "detail", "refusal",
    /// "complete"}` when the write is complete. One that stopped for another reason than a bound
    /// or the end of the iterable (a refused part, a failed source) or had a part refused raises
    /// `Incomplete`, with that dictionary in `.report`: what was sent before is real. `journal`
    /// records each part and its answer; with `resume=True` the parts it records acknowledged
    /// are left out. Seconds are floats. Needs `writing=True`.
    #[pyo3(signature = (uri, parts, *, format = "xml", batch_size = 1, batch_wait = 0.0, period = 0.0, idle_timeout = None, max_parts = None, max_duration = None, poll = 0.2, keep_going = false, journal = None, resume = false))]
    #[allow(clippy::too_many_arguments)]
    fn write_parts<'py>(
        &self,
        py: Python<'py>,
        uri: &str,
        parts: &Bound<'py, PyAny>,
        format: &str,
        batch_size: usize,
        batch_wait: f64,
        period: f64,
        idle_timeout: Option<f64>,
        max_parts: Option<usize>,
        max_duration: Option<f64>,
        poll: f64,
        keep_going: bool,
        journal: Option<PathBuf>,
        resume: bool,
    ) -> PyResult<Bound<'py, PyDict>> {
        let choices = crate::growing_py::write_choices(
            format,
            batch_size,
            batch_wait,
            period,
            idle_timeout,
            max_parts,
            max_duration,
            poll,
            keep_going,
            journal_text(journal)?,
            resume,
        );
        crate::growing_py::write_parts(self, py, uri, parts, choices)
    }

    /// Write rows (lines of text an iterable gives) as parts: `row_format` is `"jsonl"` (one JSON
    /// object per line, or one line of XML) or `"csv"` (the first line names the columns);
    /// `part_format` is `"xml"` (the row carries the part) or `"trajectory-station"` (the row
    /// carries `md`, `incl`, `azi`, and the station's XML is built with `md_uom`, `angle_uom`,
    /// `station_type`). `end_line` ends the source; `created_at` fixes the `Creation` of the
    /// stations (UTC microseconds). The rest is `write_parts`'s, and so is the answer (and the
    /// `Incomplete` it raises). Needs `writing=True`.
    #[pyo3(signature = (uri, lines, *, row_format = "jsonl", part_format = "xml", md_uom = "m", angle_uom = "dega", station_type = "MD INCL and AZI", end_line = None, created_at = None, format = "xml", batch_size = 1, batch_wait = 0.0, period = 0.0, idle_timeout = None, max_parts = None, max_duration = None, poll = 0.2, keep_going = false, journal = None, resume = false))]
    #[allow(clippy::too_many_arguments)]
    fn write_rows<'py>(
        &self,
        py: Python<'py>,
        uri: &str,
        lines: &Bound<'py, PyAny>,
        row_format: &str,
        part_format: &str,
        md_uom: &str,
        angle_uom: &str,
        station_type: &str,
        end_line: Option<String>,
        created_at: Option<i64>,
        format: &str,
        batch_size: usize,
        batch_wait: f64,
        period: f64,
        idle_timeout: Option<f64>,
        max_parts: Option<usize>,
        max_duration: Option<f64>,
        poll: f64,
        keep_going: bool,
        journal: Option<PathBuf>,
        resume: bool,
    ) -> PyResult<Bound<'py, PyDict>> {
        let choices = crate::growing_py::write_choices(
            format,
            batch_size,
            batch_wait,
            period,
            idle_timeout,
            max_parts,
            max_duration,
            poll,
            keep_going,
            journal_text(journal)?,
            resume,
        );
        let rows = crate::growing_py::row_choices(
            part_format,
            row_format,
            md_uom,
            angle_uom,
            station_type,
            end_line,
            created_at,
        );
        crate::growing_py::write_rows(self, py, uri, lines, rows, choices)
    }

    fn __repr__(&self) -> String {
        format!("Session({:?}, writing={})", self.url, self.writing)
    }
}

/// A path as text (the library takes paths as strings; a path that is not text is refused by
/// name). `what` names the argument.
fn path_text(path: &std::path::Path, what: &str) -> PyResult<String> {
    path.to_str()
        .map(str::to_string)
        .ok_or_else(|| PyValueError::new_err(format!("{what} is not a valid text path")))
}

/// A journal path as text.
fn journal_text(path: Option<PathBuf>) -> PyResult<Option<String>> {
    path.map(|path| path_text(&path, "journal")).transpose()
}

/// A `customData` value from Python: a string, or a list (or tuple) of
/// strings. Anything else is refused by name rather than turned into text.
fn custom_value(value: &Bound<'_, PyAny>) -> PyResult<CustomValue> {
    if let Ok(text) = value.extract::<String>() {
        return Ok(CustomValue::Text(text));
    }
    match value.extract::<Vec<String>>() {
        Ok(list) => Ok(CustomValue::List(list)),
        Err(_) => Err(PyValueError::new_err(format!(
            "a customData value is a string or a list of strings, not {}",
            value.get_type().name()?
        ))),
    }
}

/// The canonical URI of a data object (ETP v1.2 section 25.3.7):
/// `eml:///dataspace('path')/qualified.Type(uuid)`, a quote in the dataspace
/// or in the version written twice. `dataspace` is a path, a dataspace URI,
/// or `""` for the default dataspace; `version` names the object's version
/// (`(uuid=...,version='...')`). The uuid is lowercased; a type, a uuid or a
/// dataspace that does not read is refused (`ValueError`).
#[pyfunction]
#[pyo3(signature = (dataspace, qualified_type, uuid, *, version = None))]
fn uri(dataspace: &str, qualified_type: &str, uuid: &str, version: Option<&str>) -> PyResult<String> {
    crate::session::object_uri(dataspace, qualified_type, uuid, version).map_err(failed)
}

/// What `Session.push_epc` would send, with **no session**: the EPC at `path`
/// read and planned as the push plans it (`energyml_etp_store::push::dry_run`),
/// nothing asked of any server, nothing written.
///
/// The keywords are `push_epc`'s, with the same defaults, for what decides
/// the plan: `objects_per_island`, `bytes_per_island`, `only`, `well_known`,
/// `format` (`json=` is deprecated), `journal` (read, never written: what it records is left
/// out). `path` is a `str` or any path-like object.
/// `skip_present` needs the destination and is refused (`ValueError`).
///
/// Returns `{"dataspace", "islands", "left_out", "dangling", "skipped"}`;
/// each island is a row of `push_epc`'s report (`"state"` is `"planned"`)
/// with its destination URIs in `"destinations"`, in the order of `"uris"`
/// (the source's). An island's `"cycles"` lists its objects that reference
/// each other, sent together whatever the budget.
#[pyfunction]
#[pyo3(signature = (path, dataspace, *, objects_per_island = None, bytes_per_island = None, only = None, well_known = false, format = None, json = None, skip_present = false, journal = None))]
#[allow(clippy::too_many_arguments)]
fn plan_push<'py>(
    py: Python<'py>,
    path: PathBuf,
    dataspace: &str,
    objects_per_island: Option<usize>,
    bytes_per_island: Option<u64>,
    only: Option<Vec<String>>,
    well_known: bool,
    format: Option<String>,
    json: Option<bool>,
    skip_present: bool,
    journal: Option<PathBuf>,
) -> PyResult<Bound<'py, PyDict>> {
    let format = push_format_of(py, format.as_deref(), json)?;
    let choices = PushChoices {
        objects: objects_per_island,
        bytes: bytes_per_island,
        only,
        well_known,
        json: format.json,
        skip_present,
        journal,
        ..PushChoices::default()
    };
    let path = path_text(&path, "path")?;
    let plan = py
        .detach(|| plan_epc(&path, dataspace, &choices))
        .map_err(failed)?;
    plan_into_py(py, &plan)
}

/// `format=` and the deprecated `json=` of a push, read by `session::push_format`; the deprecated
/// one is said as a Python `DeprecationWarning` (which a caller may turn into an error).
fn push_format_of(py: Python<'_>, format: Option<&str>, json: Option<bool>) -> PyResult<PushFormat> {
    let chosen = push_format(format, json).map_err(failed)?;
    if chosen.deprecated_json {
        PyErr::warn(
            py,
            py.get_type::<PyDeprecationWarning>().as_any(),
            c"`json=` is deprecated: use format=\"json\" (or format=\"xml\")",
            1,
        )?;
    }
    Ok(chosen)
}

/// A push's report, raising when it is not complete.
fn pushed(py: Python<'_>, report: PushReport) -> PyResult<Bound<'_, PyDict>> {
    let as_dict = report_into_py(py, &report)?;
    if report.complete {
        return Ok(as_dict);
    }
    let why = match (&report.stopped, report.left_out.len()) {
        (Some(stopped), 0) => stopped.clone(),
        (Some(stopped), n) => format!("{stopped}; and {n} object(s) were left out"),
        (None, n) => format!("{n} object(s) were left out"),
    };
    Err(incomplete::<PushIncomplete>(
        py,
        format!(
            "the push did not go through in full: {why} ({} of {} island(s) committed)",
            report.sent,
            report.islands.len()
        ),
        &as_dict,
    ))
}

/// Connect to an ETP server and open a session.
///
/// `token` is an OAuth 2.0 bearer token, without its scheme. It is handed to
/// the Rust client and kept nowhere else: not in `repr`, not in `url`, not in
/// an exception message. Without a token, the other logins of the command
/// line: `user` and `password` (HTTP Basic, or the password grant at
/// `token_url` or Azure AD's `azure_tenant`), `client_id` and `client_secret`
/// (client credentials at a token endpoint), `cognito_region` (AWS Cognito,
/// with a user, a password and a client id). **With a `url`, no environment variable is read**:
/// what the session logs in with is what the call says. With `server=`, the catalogue's secrets
/// are read, by the references the entry holds (an environment variable or a file).
///
/// A `url` that carries credentials (`wss://user:pass@host`) is refused by name (`ValueError`).
///
/// `rest=True` talks to the Reservoir DDMS REST API at `url`
/// (`https://.../api/reservoir-ddms/v2`) instead of an ETP WebSocket.
///
/// **`headers`** adds HTTP headers to the opening request (`{"name": "value"}`); a header the
/// client sets itself, or one that is malformed, is refused by name, and the value of a sensitive
/// one (`Authorization`, `Cookie`, `X-Api-Key`...) is never shown in an error.
///
/// **`token_source`** replaces `token`: a callable the library asks for a token when it opens the
/// session, sends a REST request or `renew()` is called. It is called with `None` (a token is
/// wanted) or `"refused"` (the server refused the last one: give another, or raise to give up) and
/// answers a token, or `(token, seconds)` with how long it lasts. It is called on the thread that
/// needs the token, with the GIL held for the call only.
///
/// **`server="name"`** opens a server of the command line's catalogue (`retp.toml` of the user's
/// configuration directory, secrets by reference: an environment variable or a file): `url`, the
/// login and the keywords of the login are the entry's, and are refused here. A server marked
/// `protected` takes `writing=True` only when `confirm` is its own name. `rest` left at `None` is
/// the entry's transport.
#[pyfunction]
#[pyo3(signature = (url = None, token = None, *, partition = None, insecure = false, writing = false, types = None, keepalive = None, at_once = None, rest = None, user = None, password = None, token_url = None, azure_tenant = None, cognito_region = None, client_id = None, client_secret = None, oauth_scope = None, headers = None, token_source = None, server = None, confirm = None))]
#[allow(clippy::too_many_arguments)]
fn connect(
    py: Python<'_>,
    url: Option<String>,
    token: Option<String>,
    partition: Option<String>,
    insecure: bool,
    writing: bool,
    types: Option<Vec<String>>,
    keepalive: Option<u64>,
    at_once: Option<usize>,
    rest: Option<bool>,
    user: Option<String>,
    password: Option<String>,
    token_url: Option<String>,
    azure_tenant: Option<String>,
    cognito_region: Option<String>,
    client_id: Option<String>,
    client_secret: Option<String>,
    oauth_scope: Option<String>,
    headers: Option<BTreeMap<String, String>>,
    token_source: Option<Py<PyAny>>,
    server: Option<String>,
    confirm: Option<String>,
) -> PyResult<PySession> {
    let headers: Vec<(String, String)> = headers.unwrap_or_default().into_iter().collect();
    if let Some(name) = server {
        let logins = [
            ("url", url.is_some()),
            ("token", token.is_some()),
            ("token_source", token_source.is_some()),
            ("user", user.is_some()),
            ("password", password.is_some()),
            ("token_url", token_url.is_some()),
            ("azure_tenant", azure_tenant.is_some()),
            ("cognito_region", cognito_region.is_some()),
            ("client_id", client_id.is_some()),
            ("client_secret", client_secret.is_some()),
            ("oauth_scope", oauth_scope.is_some()),
        ];
        if let Some((word, _)) = logins.iter().find(|(_, given)| *given) {
            return Err(failed(Failure::bad_argument(format!(
                "`{word}` and `server` together: the catalogue's entry holds the URL and the login, give the server's name alone"
            ))));
        }
        let call = NamedCall {
            name,
            confirm,
            writing,
            rest,
            insecure,
            headers,
            partition,
            types: types.unwrap_or_default(),
            keepalive,
            at_once,
        };
        let inner = py.detach(|| open_named(call)).map_err(failed)?;
        return Ok(PySession::new(inner));
    }
    if confirm.is_some() {
        return Err(PyValueError::new_err(
            "`confirm` goes with `server`: it is the name of a protected catalogue server",
        ));
    }
    let Some(url) = url else {
        return Err(PyValueError::new_err(
            "give the server's `url`, or the `server` name of a catalogue entry",
        ));
    };
    let options = ConnectOptions {
        url,
        token,
        login: Choice {
            token: None,
            user,
            password,
            token_url,
            azure_tenant,
            cognito_region,
            client_id,
            client_secret,
            oauth_scope,
        },
        rest: rest.unwrap_or(false),
        partition,
        insecure,
        writing,
        types: types.unwrap_or_default(),
        keepalive_seconds: keepalive,
        at_once,
        headers,
        token_source: token_source.map(token_source_of),
    };
    let inner = py.detach(|| Session::open(options)).map_err(failed)?;
    Ok(PySession::new(inner))
}

/// What an ETP server announces before any session, from its capabilities document (a plain HTTP
/// request, no WebSocket): its application and version, the protocols, data object types, formats,
/// compression and capabilities. `url` is the WebSocket URL; the keywords are `connect`'s, for the
/// request that reads it. A dictionary; a refusal is `SessionRefused` (the server answered
/// otherwise), `AnswerRefused` (the document is not one) or `ValueError`-like `BadArgument`.
/// `"warnings"` is a list of what `connect` would warn of for the same arguments (plain text, a
/// certificate that was not checked).
#[pyfunction]
#[pyo3(signature = (url, token = None, *, partition = None, insecure = false, user = None, password = None, token_url = None, azure_tenant = None, cognito_region = None, client_id = None, client_secret = None, oauth_scope = None, headers = None))]
#[allow(clippy::too_many_arguments)]
fn probe<'py>(
    py: Python<'py>,
    url: String,
    token: Option<String>,
    partition: Option<String>,
    insecure: bool,
    user: Option<String>,
    password: Option<String>,
    token_url: Option<String>,
    azure_tenant: Option<String>,
    cognito_region: Option<String>,
    client_id: Option<String>,
    client_secret: Option<String>,
    oauth_scope: Option<String>,
    headers: Option<BTreeMap<String, String>>,
) -> PyResult<Bound<'py, PyDict>> {
    let options = ConnectOptions {
        url,
        token,
        login: Choice {
            token: None,
            user,
            password,
            token_url,
            azure_tenant,
            cognito_region,
            client_id,
            client_secret,
            oauth_scope,
        },
        rest: false,
        partition,
        insecure,
        writing: false,
        types: Vec::new(),
        keepalive_seconds: None,
        at_once: None,
        headers: headers.unwrap_or_default().into_iter().collect(),
        token_source: None,
    };
    let (info, warnings) = py.detach(|| crate::describe::probe(options)).map_err(failed)?;
    let out = server_info_into_py(py, &info)?;
    // What `connect` would say of this connection (plain text, an unchecked certificate): a
    // probe with `insecure=True` says so, rather than dropping it.
    out.set_item("warnings", warnings)?;
    Ok(out)
}

/// The compiled core of `retp`.
///
/// Everything is exported flat from here, and `python/retp/*.py` arranges it
/// into named modules (the reason is `energyml-rust`'s: the arrangement lives
/// in Python because that is where it can be read).
#[pymodule]
fn _core(module: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = module.py();
    module.add_class::<PySession>()?;
    module.add_class::<crate::notifications::PySubscription>()?;
    module.add_class::<PyTransaction>()?;
    module.add_function(wrap_pyfunction!(connect, module)?)?;
    module.add_function(wrap_pyfunction!(probe, module)?)?;
    module.add_function(wrap_pyfunction!(uri, module)?)?;
    module.add_function(wrap_pyfunction!(plan_push, module)?)?;
    module.add_function(wrap_pyfunction!(crate::growing_py::md_interval, module)?)?;
    module.add("RetpError", py.get_type::<RetpError>())?;
    module.add("Unsupported", py.get_type::<Unsupported>())?;
    module.add("SessionRefused", py.get_type::<SessionRefused>())?;
    module.add("AuthorizationNeeded", py.get_type::<AuthorizationNeeded>())?;
    module.add("ConnectionLost", py.get_type::<ConnectionLost>())?;
    module.add("OutcomeUnknown", py.get_type::<OutcomeUnknown>())?;
    module.add("NotSent", py.get_type::<NotSent>())?;
    module.add("SessionBusy", py.get_type::<SessionBusy>())?;
    module.add("ServerError", py.get_type::<ServerError>())?;
    module.add("TimedOut", py.get_type::<TimedOut>())?;
    module.add("AnswerRefused", py.get_type::<AnswerRefused>())?;
    module.add("LocalError", py.get_type::<LocalError>())?;
    module.add("Incomplete", py.get_type::<Incomplete>())?;
    module.add("PushIncomplete", py.get_type::<PushIncomplete>())?;
    Ok(())
}

// ===========================================================================
// Wave 3, session: progress callbacks, the negotiated session, tokens, probe
// ===========================================================================

/// What a progress callback is called with: a dictionary with an `"event"` key and the event's
/// own, built under the GIL.
type RowBuilder<E> = for<'py> fn(Python<'py>, &E) -> PyResult<Bound<'py, PyDict>>;

/// A Python callable that is told how a long operation goes.
///
/// The operation runs with the GIL released, so each call attaches to the interpreter for the
/// call alone. **A callable that raises an `Exception` is printed (`sys.excepthook`'s way) and not
/// called again; the operation goes on**: a progress display that breaks is no reason to lose a
/// push half done. What is **not** an `Exception` (a `KeyboardInterrupt`, a `SystemExit`) is not
/// the display breaking but the caller asking to stop: it is kept, the callable is not called
/// again, and [`Telling::reraise`] raises it once the operation is over (the library has no way
/// to stop a push in the middle of an island, so the call returns when the operation does).
/// With no callable, nothing is built.
struct Telling<'a, E> {
    callable: Option<&'a Py<PyAny>>,
    row: RowBuilder<E>,
    stopped: bool,
    interrupted: Option<PyErr>,
}

impl<'a, E> Telling<'a, E> {
    fn new(callable: Option<&'a Py<PyAny>>, row: RowBuilder<E>) -> Self {
        Telling {
            callable,
            row,
            stopped: false,
            interrupted: None,
        }
    }

    /// Raise what the callable raised that is not an `Exception`, if it did.
    fn reraise(&mut self) -> PyResult<()> {
        match self.interrupted.take() {
            Some(why) => Err(why),
            None => Ok(()),
        }
    }

    fn say(&mut self, event: E) {
        let Some(callable) = self.callable else { return };
        if self.stopped {
            return;
        }
        let row = self.row;
        let outcome = Python::attach(|py| {
            let told = row(py, &event).and_then(|dict| callable.call1(py, (dict,)).map(|_| ()));
            match told {
                Err(error) if !error.is_instance_of::<PyException>(py) => Err(Some(error)),
                Err(error) => {
                    error.print(py);
                    Err(None)
                }
                Ok(()) => Ok(()),
            }
        });
        if let Err(interrupted) = outcome {
            self.stopped = true;
            self.interrupted = interrupted;
        }
    }
}

/// A push's event: `{"event": "planned", "islands", "objects"}`, `{"event": "sent", "island",
/// "of"}`, `{"event": "split", "island", "into"}` or `{"event": "setback", "message"}`.
fn push_event_row<'py>(py: Python<'py>, event: &PushEvent) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item("event", event.name())?;
    match event {
        PushEvent::Planned { islands, objects } => {
            out.set_item("islands", islands)?;
            out.set_item("objects", objects)?;
        }
        PushEvent::Sent { island, of } => {
            out.set_item("island", island)?;
            out.set_item("of", of)?;
        }
        PushEvent::Split { island, into } => {
            out.set_item("island", island)?;
            out.set_item("into", into)?;
        }
        PushEvent::Setback(message) => out.set_item("message", message)?,
    }
    Ok(out)
}

/// An array's event: `{"event": "planned", "path", "blocks", "bytes"}`, `{"event": "read",
/// "done", "total"}` or `{"event": "written", "path", "done", "of"}`.
fn array_event_row<'py>(py: Python<'py>, event: &ArrayEvent) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item("event", event.name())?;
    match event {
        ArrayEvent::Planned { path, blocks, bytes } => {
            out.set_item("path", path)?;
            out.set_item("blocks", blocks)?;
            out.set_item("bytes", bytes)?;
        }
        ArrayEvent::Read { done, total } => {
            out.set_item("done", done)?;
            out.set_item("total", total)?;
        }
        ArrayEvent::Written { path, done, of } => {
            out.set_item("path", path)?;
            out.set_item("done", done)?;
            out.set_item("of", of)?;
        }
    }
    Ok(out)
}

/// The values of a `describe::Values` as a dictionary, each parsed by Python's `json`.
fn values_into_dict<'py>(py: Python<'py>, values: &Values) -> PyResult<Bound<'py, PyDict>> {
    json_rows_into_py(py, &values.rows)
}

fn protocol_into_py<'py>(py: Python<'py>, one: &ProtocolRow) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item("protocol", one.protocol)?;
    out.set_item("name", &one.name)?;
    out.set_item("role", &one.role)?;
    out.set_item("version", one.version)?;
    out.set_item("capabilities", values_into_dict(py, &one.capabilities)?)?;
    Ok(out)
}

fn negotiated_into_py<'py>(py: Python<'py>, one: &NegotiatedInfo) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item("session_id", &one.session_id)?;
    out.set_item("server_application", &one.server_application)?;
    out.set_item("server_version", &one.server_version)?;
    let protocols = PyList::empty(py);
    for protocol in &one.protocols {
        protocols.append(protocol_into_py(py, protocol)?)?;
    }
    out.set_item("protocols", protocols)?;
    out.set_item("data_objects", &one.data_objects)?;
    out.set_item("formats", &one.formats)?;
    out.set_item("compression", &one.compression)?;
    out.set_item("max_message", one.max_message)?;
    out.set_item("header_extensions", one.header_extensions)?;
    out.set_item("capabilities", values_into_dict(py, &one.capabilities)?)?;
    out.set_item("ignored", &one.ignored)?;
    out.set_item("deviations", &one.deviations)?;
    out.set_item("server_time", one.server_time)?;
    out.set_item("earliest_retained_change", one.earliest_retained_change)?;
    Ok(out)
}

fn server_info_into_py<'py>(py: Python<'py>, one: &ServerInfo) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item("url", &one.url)?;
    out.set_item("application_name", &one.application_name)?;
    out.set_item("application_version", &one.application_version)?;
    out.set_item("contact", one.contact.to_vec())?;
    out.set_item("encodings", &one.encodings)?;
    out.set_item("formats", &one.formats)?;
    out.set_item("compression", &one.compression)?;
    let protocols = PyList::empty(py);
    for protocol in &one.protocols {
        protocols.append(protocol_into_py(py, protocol)?)?;
    }
    out.set_item("protocols", protocols)?;
    out.set_item("data_objects", &one.data_objects)?;
    out.set_item("capabilities", values_into_dict(py, &one.capabilities)?)?;
    Ok(out)
}

fn changes_into_py<'py>(py: Python<'py>, one: &ChangesRow) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    let written = PyList::empty(py);
    for resource in &one.written {
        written.append(resource_into_py(py, resource)?)?;
    }
    let deleted = PyList::empty(py);
    for gone in &one.deleted {
        let row = PyDict::new(py);
        row.set_item("uri", &gone.uri)?;
        row.set_item("deleted_time", gone.deleted_time)?;
        row.set_item("custom_data", json_rows_into_py(py, &gone.custom_data)?)?;
        row.set_item("notes", &gone.notes)?;
        deleted.append(row)?;
    }
    out.set_item("written", written)?;
    out.set_item("deleted", deleted)?;
    Ok(out)
}

fn prefetch_into_py<'py>(py: Python<'py>, one: &PrefetchRow) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    let objects = PyDict::new(py);
    for (uri, json) in &one.objects {
        objects.set_item(uri, loads(py, json)?)?;
    }
    let arrays = PyDict::new(py);
    for (uri, info) in &one.arrays {
        let row = PyDict::new(py);
        row.set_item("path", &info.path)?;
        row.set_item("dimensions", &info.dimensions)?;
        row.set_item("logical", &info.logical)?;
        row.set_item("transport", &info.transport)?;
        row.set_item(
            "preferred_subarray_dimensions",
            &info.preferred_subarray_dimensions,
        )?;
        match arrays.get_item(uri)? {
            Some(list) => list.cast_into::<PyList>()?.append(row)?,
            None => {
                let list = PyList::empty(py);
                list.append(row)?;
                arrays.set_item(uri, list)?;
            }
        }
    }
    let without_json = PyDict::new(py);
    for (uri, xml) in &one.without_json {
        without_json.set_item(uri, xml)?;
    }
    out.set_item("objects", objects)?;
    out.set_item("arrays", arrays)?;
    out.set_item("without_json", without_json)?;
    out.set_item("missing", &one.missing)?;
    Ok(out)
}

/// The Python callable of a token source as a library source: asked with `None` when a token is
/// wanted and `"refused"` after the server refused the last one; it answers a token (a string) or
/// `(token, seconds)` where `seconds` is how long the token lasts; it raises to give up.
///
/// The exception's text is kept as the reason, so **a callable must not put a token in it**; the
/// token itself is never printed, logged nor shown in an error.
fn token_source_of(callable: Py<PyAny>) -> Arc<dyn CredentialSource> {
    Arc::new(FnSource::new(move |ask: Ask| {
        Python::attach(|py| {
            let argument: Option<&str> = match ask {
                Ask::Token => None,
                Ask::Refused => Some("refused"),
            };
            let answer = callable.call1(py, (argument,)).map_err(|error| {
                format!(
                    "the token source raised {}: {}",
                    error
                        .get_type(py)
                        .name()
                        .map(|n| n.to_string())
                        .unwrap_or_default(),
                    error.value(py)
                )
            })?;
            let answer = answer.bind(py);
            if let Ok(token) = answer.extract::<String>() {
                return Ok(Given { token, lasts: None });
            }
            let (token, seconds): (String, Option<f64>) = answer.extract().map_err(|_| {
                "the token source must answer a token (a str) or (token, seconds)".to_string()
            })?;
            let lasts = seconds.map(lasts_of).transpose()?;
            Ok(Given { token, lasts })
        })
    }))
}
