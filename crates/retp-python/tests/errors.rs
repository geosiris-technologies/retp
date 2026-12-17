//! How the Rust client's failures are named for Python.
//!
//! The classification is checked against a second source: `ClientError`'s own
//! `is_connection_lost`, which the library defines. The bridge must agree with
//! it on every variant, or a Python caller would reconnect (or not) against
//! the library's own advice.

use retp_client::{ClientError, TransportError};
use retp_proto::negotiate::OfferRefusal;
use retp_proto::wire::EtpError;
use retp_python::session::{Failure, Kind};

/// Every variant of `ClientError` that can be built here, with the kind the
/// bridge must give it.
fn cases() -> Vec<(ClientError, Kind)> {
    vec![
        (ClientError::Offer(OfferRefusal::CoreListed), Kind::SessionRefused),
        (
            ClientError::Transport(TransportError::new("connection refused")),
            Kind::ConnectionLost,
        ),
        (
            ClientError::Refused(EtpError::EUNSUPPORTED_PROTOCOL.with_detail("no")),
            Kind::SessionRefused,
        ),
        (
            ClientError::AuthorizationNeeded {
                challenges: vec!["Bearer realm=\"x\"".into()],
            },
            Kind::AuthorizationNeeded,
        ),
        (
            ClientError::HandshakeRefused {
                status: 403,
                challenges: vec![],
            },
            Kind::SessionRefused,
        ),
        (ClientError::Closed { reason: "bye".into() }, Kind::ConnectionLost),
        (
            ClientError::Invalid(EtpError::EINVALID_ARGUMENT.with_detail("not canonical")),
            Kind::NotSent,
        ),
        (
            ClientError::TimedOut {
                request: 7,
                incident: EtpError::ETIMED_OUT.with_detail("slow"),
            },
            Kind::TimedOut,
        ),
        (
            ClientError::AnswerRefused {
                request: 7,
                incident: EtpError::EINVALID_MESSAGE.with_detail("garbled"),
            },
            Kind::AnswerRefused,
        ),
        (
            ClientError::Interrupted {
                request: 9,
                sent: true,
                confirmed: false,
                why: TransportError::new("reset"),
            },
            Kind::OutcomeUnknown,
        ),
    ]
}

#[test]
fn every_client_error_gets_the_kind_a_caller_acts_on() {
    for (error, kind) in cases() {
        let shown = format!("{error:?}");
        assert_eq!(Failure::from(error).kind, kind, "{shown}");
    }
}

#[test]
fn the_bridge_agrees_with_the_library_on_what_is_a_lost_connection() {
    // A second source for the same fact: the library's own predicate.
    for (error, _) in cases() {
        let lost = error.is_connection_lost();
        let shown = format!("{error:?}");
        let kind = Failure::from(error).kind;
        assert_eq!(
            lost,
            matches!(kind, Kind::ConnectionLost | Kind::OutcomeUnknown),
            "{shown}: the library says lost = {lost}, the bridge says {kind:?}"
        );
    }
}

#[test]
fn the_library_s_words_are_kept() {
    let error = ClientError::Closed {
        reason: "the server went away".into(),
    };
    let expected = error.to_string();
    assert_eq!(Failure::from(error).message, expected);
}

#[test]
fn an_unknown_outcome_says_it_is_unknown() {
    let (error, _) = cases().pop().expect("the last case is Interrupted");
    let failure = Failure::from(error);
    assert_eq!(failure.kind, Kind::OutcomeUnknown);
    assert!(
        failure.message.contains("unknown"),
        "a retry of a write may write twice; the message must say so: {}",
        failure.message
    );
}

#[test]
fn the_kind_written_in_an_errors_dictionary_is_the_name_of_the_exception() {
    // Written out, from the exception classes of `bindings.rs` and `python/retp/errors.py`, not
    // derived from the code under test: a renamed variant must not rename what Python sees.
    let expected = [
        (Kind::BadArgument, "ValueError"),
        (Kind::Unsupported, "Unsupported"),
        (Kind::SessionRefused, "SessionRefused"),
        (Kind::AuthorizationNeeded, "AuthorizationNeeded"),
        (Kind::ConnectionLost, "ConnectionLost"),
        (Kind::OutcomeUnknown, "OutcomeUnknown"),
        (Kind::NotSent, "NotSent"),
        (Kind::Busy, "SessionBusy"),
        (Kind::Server, "ServerError"),
        (Kind::TimedOut, "TimedOut"),
        (Kind::AnswerRefused, "AnswerRefused"),
        (Kind::Local, "LocalError"),
        (Kind::Other, "RetpError"),
    ];
    assert_eq!(expected.len(), Kind::ALL.len());
    for kind in Kind::ALL {
        let (_, name) = expected
            .iter()
            .find(|(one, _)| *one == kind)
            .unwrap_or_else(|| panic!("{kind:?} is missing from the expected table"));
        assert_eq!(kind.exception_name(), *name, "{kind:?}");
    }
    // The names that the old `Debug` text got wrong.
    assert_ne!(Kind::Server.exception_name(), format!("{:?}", Kind::Server));
    assert_ne!(Kind::Busy.exception_name(), format!("{:?}", Kind::Busy));
}

#[test]
fn reading_notes_are_given_for_the_objects_that_have_some_and_only_those() {
    use retp_python::session::{Fetched, Objects};
    let objects = Objects {
        found: vec![
            (
                "eml:///a".to_string(),
                Fetched {
                    json: "{}".into(),
                    notes: vec!["type read as resqml22.X".into(), "field defaulted".into()],
                },
            ),
            (
                "eml:///b".to_string(),
                Fetched {
                    json: "{}".into(),
                    notes: vec![],
                },
            ),
        ],
        failed: vec![],
    };
    let notes = objects.notes();
    assert_eq!(notes.len(), 1, "the clean object has no entry: {notes:?}");
    assert_eq!(notes[0].0, "eml:///a");
    assert_eq!(notes[0].1.len(), 2);
}

#[test]
fn every_kind_name_written_in_an_errors_dictionary_is_an_exception_the_stub_declares() {
    // Two sources for the same fact: the table of `Kind::exception_name`, and the hand-written
    // stub the editors read (`wheel-smoke.py` then checks the stub against the compiled module).
    let stub = include_str!("../python/retp/_core.pyi");
    for kind in Kind::ALL {
        let name = kind.exception_name();
        if name == "ValueError" {
            continue; // Python's own
        }
        assert!(
            stub.contains(&format!("class {name}(")),
            "{kind:?} is written as `{name}`, which `_core.pyi` does not declare"
        );
    }
}
