//! The buttons of the checks that follow the Energistics certification suite:
//! failed authentication, the writes of Store (4), and this crate's own
//! defects (the OpenSession's MUSTs, the timestamps at creation,
//! GetDeletedResources on a URI that is not one, ChangePropagationPeriod).
//!
//! As in the rest of this crate, **a check that cannot fail proves nothing**:
//! each test presses one button - a rule the store breaks without the session
//! refusing it - and reads the finding that must turn red. The conformant
//! store comes first: every check passes on it, so that a red one is the
//! button's.
//!
//! The buttons live apart from `Knobs`: they are held in this thread's state
//! (each test runs its store on its own thread), set by [`press`] and put
//! back by the guard it returns. The store's own `handle` calls [`serve`]
//! before its arms; `serve` answers what a button breaks, and notes what the
//! store holds (timestamps of each object, what was deleted), and otherwise
//! leaves the arms to answer as they always did.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use retp_avro::{Avro, EtpMessage, Reader, Role, Writer};
use retp_client::memory::{ManualClock, MemoryTransport};
use retp_client::{Transport, TransportError};
use retp_conformance::certification_writes::authorize_checks;
use retp_conformance::{Finding, Verdict};
use retp_proto::connection::{Authorization, Connection, Handler};
use retp_proto::negotiate::{Offer, ProtocolOffer};
use retp_proto::wire::EtpError;
use retp_types::datatypes::{MessageHeader, SupportedDataObject, Uuid};
use retp_types::protocol::core::ProtocolException;

use super::{Knobs, Open, Store, T0};

// ===========================================================================
// A transport that changes what the server sends
// ===========================================================================

/// A transport whose messages from the server pass through `rewrite`: `None`
/// is a connection that falls.
struct Rewriting<T> {
    inner: T,
    rewrite: Box<dyn FnMut(Vec<u8>) -> Option<Vec<u8>> + Send>,
}

impl<T: Transport> Transport for Rewriting<T> {
    fn send(&mut self, message: &[u8]) -> Result<(), TransportError> {
        self.inner.send(message)
    }

    fn receive(&mut self, wait: Duration) -> Result<Option<Vec<u8>>, TransportError> {
        match self.inner.receive(wait)? {
            Some(bytes) => match (self.rewrite)(bytes) {
                Some(changed) => Ok(Some(changed)),
                None => Err(TransportError::new("the connection fell")),
            },
            None => Ok(None),
        }
    }

    fn close(&mut self) {
        self.inner.close()
    }
}

/// The message in `bytes`, if it is an `M`, read, changed and written again;
/// `None` for any other message.
fn retouch<M: EtpMessage>(bytes: &[u8], change: &mut dyn FnMut(&mut M)) -> Option<Vec<u8>> {
    let mut input = Reader::new(bytes);
    let header = MessageHeader::read(&mut input).ok()?;
    if header.protocol != M::PROTOCOL || header.message_type != M::MESSAGE_TYPE {
        return None;
    }
    let mut body = M::read(&mut input).ok()?;
    change(&mut body);
    let mut out = Writer::new();
    header.write(&mut out);
    body.write(&mut out);
    Some(out.finish())
}

fn data_objects() -> Vec<SupportedDataObject> {
    ["resqml20.*", "eml20.*"]
        .iter()
        .map(|t| SupportedDataObject {
            qualified_type: t.to_string(),
            data_object_capabilities: BTreeMap::new(),
        })
        .collect()
}

// ===========================================================================
// Failed authentication
// ===========================================================================

fn challenge() -> Vec<String> {
    vec!["Bearer realm=\"fake\"".to_string()]
}

/// What judges an Authorize: the token `good`, and the challenges otherwise.
fn picky(challenges: Vec<String>) -> Option<Box<dyn retp_proto::connection::Authorizer>> {
    Some(Box::new(move |header: &str, _now: i64| {
        if header == "Bearer good" {
            Authorization::Granted { expires_at: None }
        } else {
            Authorization::Challenge(challenges.clone())
        }
    }))
}

fn untouched(bytes: Vec<u8>) -> Option<Vec<u8>> {
    Some(bytes)
}

/// The exception's code, written as another.
fn code_28(bytes: Vec<u8>) -> Option<Vec<u8>> {
    let touched = retouch::<ProtocolException>(&bytes, &mut |exception| {
        if let Some(info) = exception.error.as_mut() {
            info.code = EtpError::EAUTHORIZATION_EXPIRING.code();
        }
    });
    Some(touched.unwrap_or(bytes))
}

fn code_denied(bytes: Vec<u8>) -> Option<Vec<u8>> {
    let touched = retouch::<ProtocolException>(&bytes, &mut |exception| {
        if let Some(info) = exception.error.as_mut() {
            info.code = EtpError::EREQUEST_DENIED.code();
        }
    });
    Some(touched.unwrap_or(bytes))
}

/// The connection falls on any exception.
fn falls_on_exceptions(bytes: Vec<u8>) -> Option<Vec<u8>> {
    match retouch::<ProtocolException>(&bytes, &mut |_| {}) {
        Some(_) => None,
        None => Some(bytes),
    }
}

/// The three checks, against a server that judges with `authorizer` (none: it
/// asks for nothing), on connections whose messages go through `rewrite`.
fn authorizing(
    authorizer: fn() -> Option<Box<dyn retp_proto::connection::Authorizer>>,
    rewrite: fn(Vec<u8>) -> Option<Vec<u8>>,
    advertised: Option<Vec<String>>,
) -> Vec<Finding> {
    let clock = ManualClock::new(T0);
    let mut connect = || -> Result<Rewriting<MemoryTransport>, String> {
        let mut offer = Offer::new("a fake store", "0.1", Uuid([2; 16]));
        offer.data_objects = data_objects();
        let handlers: Vec<Box<dyn Handler>> = vec![Box::new(Store {
            protocol: 3,
            knobs: Knobs::default(),
            made: Arc::new(Mutex::new(BTreeMap::new())),
            open: Arc::new(Mutex::new(Open::default())),
            arrays: Arc::new(Mutex::new(BTreeMap::new())),
        })];
        let server = Connection::server(offer, handlers, authorizer(), Uuid([0xAB; 16]), T0).unwrap();
        Ok(Rewriting {
            inner: MemoryTransport::new(server, clock.clone()),
            rewrite: Box::new(rewrite),
        })
    };
    let mut ours = Offer::new("the suite's tests", "0.1", Uuid([1; 16]));
    ours.data_objects = data_objects();
    let ours = ours.protocol(ProtocolOffer::v12(3, Role::Customer)).unwrap();
    authorize_checks(&mut connect, &clock, &ours, advertised.as_deref())
}

fn found(findings: &[Finding], id: &str) -> Finding {
    findings
        .iter()
        .find(|one| one.id == id)
        .unwrap_or_else(|| panic!("no finding {id}: {findings:?}"))
        .clone()
}

fn verdicts(findings: &[Finding]) -> [Verdict; 3] {
    [
        found(findings, "core.authorize.required").verdict,
        found(findings, "core.authorize.bad-token").verdict,
        found(findings, "core.authorize.challenges").verdict,
    ]
}

#[test]
fn a_server_that_judges_authorizations_passes_the_three_checks() {
    let findings = authorizing(|| picky(challenge()), untouched, Some(challenge()));
    assert_eq!(verdicts(&findings), [Verdict::Pass; 3], "{findings:?}");
}

/// A server that grants whatever it is sent: the token that is not one is
/// accepted, and so is the Authorize with nothing in it.
#[test]
fn a_server_that_accepts_any_token_is_a_failure() {
    let findings = authorizing(
        || {
            Some(Box::new(|_: &str, _: i64| Authorization::Granted { expires_at: None })
                as Box<dyn retp_proto::connection::Authorizer>)
        },
        untouched,
        Some(challenge()),
    );
    assert_eq!(found(&findings, "core.authorize.bad-token").verdict, Verdict::Fail, "{findings:?}");
    // It still refuses a RequestSession sent with no Authorize at all.
    assert_eq!(found(&findings, "core.authorize.required").verdict, Verdict::Pass, "{findings:?}");
}

#[test]
fn a_refusal_without_challenges_is_a_failure() {
    let findings = authorizing(|| picky(Vec::new()), untouched, Some(challenge()));
    assert_eq!(
        verdicts(&findings),
        [Verdict::Pass, Verdict::Pass, Verdict::Fail],
        "{findings:?}"
    );
}

/// Two sources of the same fact: the challenges of the session against the
/// AuthorizationDetails of the `.well-known` document.
#[test]
fn challenges_that_differ_from_the_well_known_document_are_a_failure() {
    let findings = authorizing(
        || picky(challenge()),
        untouched,
        Some(vec!["Bearer realm=\"somewhere else\"".to_string()]),
    );
    assert_eq!(found(&findings, "core.authorize.challenges").verdict, Verdict::Fail, "{findings:?}");
    assert!(
        found(&findings, "core.authorize.challenges").said.contains("somewhere else"),
        "{findings:?}"
    );
    // The same challenges, said in another order, are the same information.
    let two = vec!["Bearer realm=\"a\"".to_string(), "Basic realm=\"b\"".to_string()];
    let reversed: Vec<String> = two.iter().rev().cloned().collect();
    let findings = authorizing(
        || picky(vec!["Bearer realm=\"a\"".to_string(), "Basic realm=\"b\"".to_string()]),
        untouched,
        Some(reversed),
    );
    assert_eq!(found(&findings, "core.authorize.challenges").verdict, Verdict::Pass, "{findings:?}");
}

/// The specification writes 28 in §5.2.1.1 and 27 in its table of codes: 28 is
/// tolerated, and the finding says why.
#[test]
fn the_code_the_text_prints_is_tolerated_and_says_why() {
    let findings = authorizing(|| picky(challenge()), code_28, Some(challenge()));
    let required = found(&findings, "core.authorize.required");
    assert_eq!(required.verdict, Verdict::Tolerated, "{findings:?}");
    assert!(required.said.contains("27") && required.said.contains("28"), "{}", required.said);
    assert_eq!(found(&findings, "core.authorize.bad-token").verdict, Verdict::Tolerated, "{findings:?}");
}

#[test]
fn another_error_than_authorization_required_is_a_failure() {
    let findings = authorizing(|| picky(challenge()), code_denied, Some(challenge()));
    assert_eq!(found(&findings, "core.authorize.required").verdict, Verdict::Fail, "{findings:?}");
    assert_eq!(found(&findings, "core.authorize.bad-token").verdict, Verdict::Fail, "{findings:?}");
}

#[test]
fn a_socket_closed_without_the_exception_is_a_failure() {
    let findings = authorizing(|| picky(challenge()), falls_on_exceptions, Some(challenge()));
    assert_eq!(found(&findings, "core.authorize.required").verdict, Verdict::Fail, "{findings:?}");
}

/// A server that asks for no authorization has nothing to refuse: the three
/// say so, and none is a failure.
#[test]
fn a_server_that_asks_for_nothing_is_not_applicable() {
    let findings = authorizing(|| None, untouched, None);
    assert_eq!(verdicts(&findings), [Verdict::NotApplicable; 3], "{findings:?}");
}
