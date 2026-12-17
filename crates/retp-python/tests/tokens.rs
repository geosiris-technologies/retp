//! The token source of `retp.connect(token_source=...)`, as plain Rust: what it asks, what it
//! refuses, what it never says. The Python callable is the closure the binding gives it.
//!
//! Each test says the line that breaks it.

use std::sync::Mutex;
use std::time::Duration;

use retp_client::{CredentialSource, Refused, Witness};
use retp_python::tokens::{Ask, FnSource, Given, lasts_of};

/// The source is asked for a token, and says how long it lasts when the callable did. Breaks if
/// `valid_until` is filled from nothing (the second source) or left empty (the first).
#[test]
fn a_token_comes_with_its_lifetime_when_the_callable_gave_one() {
    let with = FnSource::new(|_| {
        Ok(Given {
            token: "abc.def".into(),
            lasts: Some(Duration::from_secs(60)),
        })
    });
    assert!(with.credentials().expect("a token").valid_until.is_some());
    let without = FnSource::new(|_| {
        Ok(Given {
            token: "abc.def".into(),
            lasts: None,
        })
    });
    assert!(without.credentials().expect("a token").valid_until.is_none());
}

/// A token that is not a bearer token (a space, the scheme pasted with it) is refused, and the
/// refusal does not contain it. Breaks if the message is built from the token.
#[test]
fn a_token_that_is_not_a_bearer_token_is_refused_without_being_shown() {
    let source = FnSource::new(|_| {
        Ok(Given {
            token: "Bearer s3cret value".into(),
            lasts: None,
        })
    });
    let refusal = source.credentials().err().expect("refused");
    assert!(!refusal.to_string().contains("s3cret"), "{refusal}");
}

/// What the callable says when it cannot give a token is the reason, as it said it. Breaks if
/// the closure's error is replaced by a generic one.
#[test]
fn a_callable_that_gives_up_says_why() {
    let source = FnSource::new(|_| Err("the vault is locked".to_string()));
    let refusal = source.credentials().err().expect("no token");
    assert!(refusal.to_string().contains("the vault is locked"), "{refusal}");
}

/// After the server refused a token, the callable is asked again **with the refusal named**, so
/// that it fetches a new token instead of giving the same one; the first ask is a plain ask.
/// Breaks if `refused` asks `Ask::Token` (the callable could not tell).
#[test]
fn a_refused_token_is_asked_again_and_the_callable_is_told() {
    let seen = Mutex::new(Vec::new());
    let source = FnSource::new(|ask| {
        seen.lock().unwrap().push(ask);
        Ok(Given {
            token: "fresh.token".into(),
            lasts: None,
        })
    });
    source.credentials().expect("first");
    let why = Refused::Rest {
        challenges: vec!["Bearer".into()],
    };
    source.refused(Witness::none(), &why).expect("a new token");
    assert_eq!(*seen.lock().unwrap(), vec![Ask::Token, Ask::Refused]);
}

/// A callable that gives up after a refusal gives up the same way: the refusal stands. Breaks if
/// `refused` turns an error into credentials.
#[test]
fn giving_up_after_a_refusal_is_giving_up() {
    let source = FnSource::new(|ask| match ask {
        Ask::Token => Ok(Given {
            token: "t0".into(),
            lasts: None,
        }),
        Ask::Refused => Err("no other token".to_string()),
    });
    let why = Refused::Authorize { challenges: vec![] };
    let gave_up = source.refused(Witness::none(), &why).err().expect("gave up");
    assert!(gave_up.to_string().contains("no other token"), "{gave_up}");
}

/// A lifetime is a duration: negative, infinite and NaN are refused by name. Breaks if `lasts_of`
/// maps them to zero or panics.
#[test]
fn a_lifetime_that_is_no_duration_is_refused() {
    assert_eq!(lasts_of(1.5).unwrap(), Duration::from_millis(1500));
    for bad in [-1.0, f64::NAN, f64::INFINITY] {
        assert!(lasts_of(bad).is_err(), "{bad}");
    }
}
