//! How a session and a subscription end, and how a session is locked - the decisions that
//! the pyo3 layer would otherwise take where no test can see them.
//!
//! `bindings.rs` and `notifications.rs` only run after a `maturin develop`; what they have to
//! decide is written here as plain Rust over generic cells, so that `cargo test` runs it with
//! no interpreter:
//!
//! - [`lock_session`]: the one door to a session's lock (a busy session and a poisoned one are
//!   refused by name);
//! - [`end_once`]: ending a subscription marks it ended only when the ending was attempted;
//! - [`exit_outcome`]: what leaving a `with` block does with a failed close.

use std::sync::{Mutex, MutexGuard, TryLockError};

use crate::session::{Failure, Kind};

/// The lock of a session, taken without ever waiting (the GIL may be held by the caller).
///
/// - Another thread holds it: [`Kind::Busy`], by name.
/// - A thread panicked while holding it: the session may be half way through an operation
///   (a push that reconnects, for one), so it is **refused by name**
///   ([`Kind::ConnectionLost`]: open a new session) instead of being used as if nothing had
///   happened. `for_closing` lets the one caller that only ends the session through anyway.
pub fn lock_session<T>(cell: &Mutex<T>, for_closing: bool) -> Result<MutexGuard<'_, T>, Failure> {
    match cell.try_lock() {
        Ok(guard) => Ok(guard),
        Err(TryLockError::Poisoned(poisoned)) if for_closing => Ok(poisoned.into_inner()),
        Err(TryLockError::Poisoned(_)) => Err(Failure {
            kind: Kind::ConnectionLost,
            message: "this session is unusable: a call on it panicked half way, so its state cannot be \
                      trusted; close it and open a new one"
                .to_string(),
            code: None,
        }),
        Err(TryLockError::WouldBlock) => Err(Failure {
            kind: Kind::Busy,
            message: "this session is serving another request: a session takes one request at a time; \
                      open one session per thread"
                .to_string(),
            code: None,
        }),
    }
}

/// What an attempt to end something came to.
pub enum Attempt<E> {
    /// The request never left (the session was busy, or not a live one): nothing happened,
    /// the thing is still open.
    NotMade(E),
    /// The request was made; this is its outcome. Whatever it is, the library has dealt with the
    /// thing on this side (`LiveSession::unsubscribe_from` removes the route "whatever the
    /// server answers").
    Made(Result<(), E>),
}

/// What a call to end a subscription came to, from what the session layer answered: the outer
/// failure is the session's (it could not be used), the inner the ending's own.
///
/// A session that is **gone** ([`Kind::ConnectionLost`]: closed, or unusable after a panic) is a
/// request that cannot be made *and* a subscription that is dead: it counts as made, so the
/// subscription is marked closed and the caller is told the connection is lost - instead of
/// leaving a subscription "open" on a session that no longer exists, which no later `close()`
/// could ever end. Any other refusal (a busy session) leaves it open to try again.
pub fn attempt_of(outcome: Result<Result<(), Failure>, Failure>) -> Attempt<Failure> {
    match outcome {
        Err(gone) if gone.kind == Kind::ConnectionLost => Attempt::Made(Err(gone)),
        Err(not_made) => Attempt::NotMade(not_made),
        Ok(made) => Attempt::Made(made),
    }
}

/// End what `cell` holds, once: `None` in the cell means it is ended already, and `end` is not
/// called. The cell is cleared **after** the attempt, and only if the attempt was made - so a
/// busy session leaves the subscription open, and a second `close()` tries again, instead of
/// reporting a closed subscription that is still live.
pub fn end_once<T: Clone, E>(cell: &Mutex<Option<T>>, end: impl FnOnce(T) -> Attempt<E>) -> Result<(), E> {
    let state = cell
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    let Some(state) = state else {
        return Ok(());
    };
    match end(state) {
        Attempt::NotMade(error) => Err(error),
        Attempt::Made(result) => {
            *cell.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
            result
        }
    }
}

/// What `__exit__` reports. `in_flight`: the `with` block is leaving on an exception. A close
/// that failed then is **not** raised: it would replace the exception the caller needs to see
/// (Python only chains it). A close that failed after a block that went well is raised.
pub fn exit_outcome(in_flight: bool, closed: Result<(), Failure>) -> Result<(), Failure> {
    if in_flight { Ok(()) } else { closed }
}

/// The live session a subscription call needs, or why there is none: a session that was
/// **closed** is [`Kind::ConnectionLost`] (open a new one; a subscription made on it ended with
/// it), and a session that is open but is not a live one (REST) is [`needs_live`]'s refusal.
/// The two were one `Unsupported` refusal naming REST, which told the caller of a closed session
/// something false.
pub fn live_of<'a, T>(closed: bool, live: Option<&'a T>, what: &str) -> Result<&'a T, Failure> {
    if closed {
        return Err(Failure {
            kind: Kind::ConnectionLost,
            message: format!("{what}: the session is closed (open a new one)"),
            code: None,
        });
    }
    live.ok_or_else(|| needs_live(what))
}

/// The refusal of a subscription call on a session that is not a live one (REST).
pub fn needs_live(what: &str) -> Failure {
    Failure {
        kind: Kind::Unsupported,
        message: format!("{what} needs an ETP WebSocket session: the REST API sends no notifications"),
        code: None,
    }
}
