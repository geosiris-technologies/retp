//! A token source: the plain-Rust half of `retp.connect(token_source=...)`.
//!
//! The library asks a [`CredentialSource`] for credentials when it opens a session, sends a REST
//! request or renews an open session (`retp_client::source`). A Python caller hands a callable;
//! this file is the source that calls it, generic over **how** it is called so that the suite runs
//! it with a closure and no interpreter (`bindings.rs` puts the Python call in the closure).
//!
//! What it decides, and what it does not:
//!
//! - **It does not decide when to renew.** The library does not either (the timing is the
//!   application's, `retp_client::source`): `Session.renew()` is the door, and the source only
//!   answers.
//! - **A token is checked as a bearer token** (`Credentials::bearer`), and a refusal names the
//!   rule, never the token.
//! - **After the server refused a token, the source is asked again** ([`Ask::Refused`]): the
//!   callable is told, so that it fetches a new token instead of giving the same one. A callable
//!   that raises gives up, and the refusal stands as the server said it.
//! - **The witness is not used** (`Witness::none()`): the callable keeps whatever state it needs.

use std::fmt;
use std::time::{Duration, SystemTime};

use retp_client::{CredentialSource, Fresh, GaveUp, Refused, SourceError, Witness};
use retp_proto::credentials::Credentials;

/// Why the source is asked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ask {
    /// Credentials for one opening, one REST request or one renewal.
    Token,
    /// The server refused the token the source gave last: another is wanted, or none.
    Refused,
}

/// A token the callable gave, with how long it lasts when it said.
///
/// No `Debug` of the token: `Debug` shows how long it lasts, nothing more.
pub struct Given {
    /// The bearer token, without its scheme.
    pub token: String,
    /// How long it lasts from now, when the callable knows.
    pub lasts: Option<Duration>,
}

impl fmt::Debug for Given {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Given")
            .field("lasts", &self.lasts)
            .finish_non_exhaustive()
    }
}

/// A [`CredentialSource`] over a function: `call(Ask)` gives a token, or says in words why it
/// cannot. The words are for a person to read; **they must not hold a token**.
pub struct FnSource<F> {
    call: F,
}

impl<F> FnSource<F> {
    /// A source that asks `call`.
    pub fn new(call: F) -> Self {
        FnSource { call }
    }
}

impl<F> FnSource<F>
where
    F: Fn(Ask) -> Result<Given, String>,
{
    /// Ask, and make credentials of the answer.
    fn give(&self, ask: Ask) -> Result<Fresh, String> {
        let given = (self.call)(ask)?;
        let credentials = Credentials::bearer(&given.token)
            .map_err(|why| format!("the token the source gave is refused: {why}"))?;
        Ok(Fresh {
            credentials,
            witness: Witness::none(),
            valid_until: given.lasts.map(|lasts| SystemTime::now() + lasts),
        })
    }
}

impl<F> CredentialSource for FnSource<F>
where
    F: Fn(Ask) -> Result<Given, String> + Send + Sync,
{
    fn credentials(&self) -> Result<Fresh, SourceError> {
        self.give(Ask::Token).map_err(SourceError)
    }

    fn refused(&self, _witness: Witness, _why: &Refused) -> Result<Fresh, GaveUp> {
        self.give(Ask::Refused).map_err(GaveUp)
    }
}

/// How long a token lasts, from the number of seconds a callable gave: refused by name when it is
/// negative, infinite or not a number (a token that lasts "for ever" is `None`, not infinity).
pub fn lasts_of(seconds: f64) -> Result<Duration, String> {
    Duration::try_from_secs_f64(seconds).map_err(|why| {
        format!("the token source gave {seconds} as how long the token lasts: not a duration ({why})")
    })
}
