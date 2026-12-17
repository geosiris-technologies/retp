//! How a session is locked and how things end (`retp_python::lifecycle`): the decisions the
//! pyo3 layer takes, tested here because that layer only runs under an interpreter.

use std::sync::{Arc, Mutex};

use retp_python::lifecycle::{
    Attempt, attempt_of, end_once, exit_outcome, live_of, lock_session, needs_live,
};
use retp_python::session::{Failure, Kind};

#[test]
fn a_locked_session_is_refused_as_busy_not_waited_for() {
    let cell = Mutex::new(1);
    let _held = cell.lock().unwrap();
    let busy = lock_session(&cell, false).unwrap_err();
    assert_eq!(busy.kind, Kind::Busy);
    assert!(busy.message.contains("one request at a time"), "{}", busy.message);
    // Closing does not wait either.
    assert_eq!(lock_session(&cell, true).unwrap_err().kind, Kind::Busy);
}

#[test]
fn a_session_a_panic_left_half_way_is_refused_by_name_but_can_still_be_closed() {
    let cell = Arc::new(Mutex::new(7));
    let poisoner = Arc::clone(&cell);
    let _ = std::thread::spawn(move || {
        let _guard = poisoner.lock().unwrap();
        panic!("a call panicked while it held the session");
    })
    .join();
    let refused = lock_session(&cell, false).unwrap_err();
    assert_eq!(refused.kind, Kind::ConnectionLost);
    assert!(refused.message.contains("open a new one"), "{}", refused.message);
    assert_eq!(*lock_session(&cell, true).expect("closing is allowed"), 7);
}

#[test]
fn ending_what_was_not_attempted_leaves_it_open_and_a_second_try_goes_through() {
    let cell = Mutex::new(Some(5u32));
    let first: Result<(), &str> = end_once(&cell, |_| Attempt::NotMade("session busy"));
    assert_eq!(first, Err("session busy"));
    assert_eq!(*cell.lock().unwrap(), Some(5), "still open: nothing was done");
    let mut seen = None;
    let second: Result<(), &str> = end_once(&cell, |state| {
        seen = Some(state);
        Attempt::Made(Ok(()))
    });
    assert_eq!(second, Ok(()));
    assert_eq!(seen, Some(5));
    assert_eq!(*cell.lock().unwrap(), None);
}

#[test]
fn an_ending_that_was_made_closes_even_when_the_answer_is_a_refusal() {
    let cell = Mutex::new(Some(1u8));
    let outcome: Result<(), &str> = end_once(&cell, |_| Attempt::Made(Err("the server said no")));
    assert_eq!(outcome, Err("the server said no"));
    assert_eq!(
        *cell.lock().unwrap(),
        None,
        "the route is gone whatever the server answered"
    );
}

#[test]
fn ending_twice_does_nothing_the_second_time() {
    let cell = Mutex::new(Some(1u8));
    let _ = end_once::<_, &str>(&cell, |_| Attempt::Made(Ok(())));
    let mut called = false;
    let second: Result<(), &str> = end_once(&cell, |_| {
        called = true;
        Attempt::Made(Ok(()))
    });
    assert_eq!(second, Ok(()));
    assert!(!called);
}

#[test]
fn a_failed_close_does_not_replace_the_exception_the_block_is_leaving_on() {
    let busy = || {
        Err(Failure {
            kind: Kind::Busy,
            message: "busy".into(),
            code: None,
        })
    };
    assert_eq!(exit_outcome(true, busy()), Ok(()));
    assert_eq!(exit_outcome(false, busy()).unwrap_err().kind, Kind::Busy);
    assert_eq!(exit_outcome(false, Ok(())), Ok(()));
}

#[test]
fn the_refusal_on_a_session_that_is_not_live_names_the_caller() {
    let failure = needs_live("ending a subscription");
    assert_eq!(failure.kind, Kind::Unsupported);
    assert!(
        failure
            .message
            .starts_with("ending a subscription needs an ETP WebSocket session"),
        "{}",
        failure.message
    );
    assert!(needs_live("subscribe").message.starts_with("subscribe needs"));
}

/// A subscription call on a session that was closed says the connection is gone - it used to say
/// "the REST API sends no notifications", which was false.
/// Break: ignore `closed` in `live_of` - the first assertion fails (`Unsupported`).
#[test]
fn a_closed_session_is_a_lost_connection_not_a_rest_one() {
    let none: Option<&u8> = None;
    let closed = live_of(true, none, "ending a subscription").unwrap_err();
    assert_eq!(closed.kind, Kind::ConnectionLost);
    assert!(closed.message.contains("closed"), "{}", closed.message);
    let rest = live_of(false, none, "subscribe").unwrap_err();
    assert_eq!(rest.kind, Kind::Unsupported);
    assert_eq!(*live_of(false, Some(&7u8), "subscribe").unwrap(), 7);
}

/// Ending a subscription of a session that is gone marks it closed (and raises), a busy session
/// leaves it open to try again.
/// Break: send a `ConnectionLost` to `Attempt::NotMade` in `attempt_of` - the subscription stays
/// "open" for ever and the cell assertion fails.
#[test]
fn ending_on_a_gone_session_counts_as_made_and_on_a_busy_one_does_not() {
    let gone = |kind| {
        Err::<Result<(), Failure>, Failure>(Failure {
            kind,
            message: "x".into(),
            code: None,
        })
    };
    let cell = Mutex::new(Some(3u8));
    let outcome = end_once(&cell, |_| attempt_of(gone(Kind::ConnectionLost)));
    assert_eq!(outcome.unwrap_err().kind, Kind::ConnectionLost);
    assert_eq!(*cell.lock().unwrap(), None, "closed: its session is gone");

    let cell = Mutex::new(Some(3u8));
    let outcome = end_once(&cell, |_| attempt_of(gone(Kind::Busy)));
    assert_eq!(outcome.unwrap_err().kind, Kind::Busy);
    assert_eq!(*cell.lock().unwrap(), Some(3), "busy: still open");
}
