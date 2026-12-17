//! Checks that the Energistics certification suite makes and this crate did
//! not: failed authentication, the writes of Store (4), and this crate's own
//! defects.
//!
//! Three groups, each in its own function, so that the rest of the crate only
//! has a line to call them:
//!
//! - `authorize_checks`: what a server answers to a client that has not
//!   authorized, or authorized with a token that is not one (§5.2.1.1,
//!   §5.3.7). They need a wire of their own, as `crate::raw` does: the
//!   client's `Connection` swallows the very exception these are about.
//! - `run`: the writes of Store (4), in the suite's own dataspace, with
//!   objects of the suite's own (uuids that start with `samples::PREFIX`).
//! - `open_session_findings` and `deleted_invalid_uri`: this crate's own
//!   defects. A fault of the `OpenSession` that the client takes as meant
//!   (`retp-proto`'s deviations) is **still a fault of the server**: the
//!   client's tolerance is a choice about what to keep working, and does not
//!   decide what the report says.

use std::collections::BTreeMap;
use std::time::Duration;

use retp_avro::{Avro, EtpMessage, Reader, Writer};
use retp_client::{Clock, Transport};
use retp_proto::negotiate::Offer;
use retp_proto::wire::EtpError;
use retp_types::datatypes::MessageHeader;
use retp_types::protocol::core::{Authorize, AuthorizeResponse, ProtocolException};

use crate::{Finding, Verdict};

/// One rule of the writes, with what a finding of it says.
struct Rule {
    id: &'static str,
    section: &'static str,
    text: &'static str,
    protocol: i32,
}

impl Rule {
    fn finding(&self, verdict: Verdict, said: impl Into<String>) -> Finding {
        Finding::new(self.id, self.section, self.text, Some(self.protocol), verdict, said)
    }
}

/// `ENOT_FOUND (11)`, or `code 99`.
fn named(code: i32) -> String {
    EtpError::from_code(code)
        .map(|e| format!("{} ({code})", e.name()))
        .unwrap_or_else(|| format!("code {code}"))
}


// ===========================================================================
// Failed authentication
// ===========================================================================

/// How long one answer may wait, in microseconds.
const PATIENCE: i64 = 10_000_000;
/// How long one read of the socket waits.
const POLL: Duration = Duration::from_millis(100);
/// The FIN bit of the message flags (§3.5.4.1): these messages are whole.
const FIN: i32 = 0x02;

/// The three rules of a client that has not authorized, or not rightly.
///
/// `connect` opens a **new** WebSocket without credentials each time it is
/// called - the attributes in the query string, as a front end sends them -
/// and each check gets one of its own: a server may drop the connection on
/// the first refusal. `advertised` is the `AuthorizationDetails` of the
/// `.well-known` document, when it could be read: the challenges of the
/// session are confronted with it, two sources of the same fact, of which
/// one is outside the session.
pub fn authorize_checks<T: Transport, C: Clock>(
    connect: &mut dyn FnMut() -> Result<T, String>,
    clock: &C,
    offer: &Offer,
    advertised: Option<&[String]>,
) -> Vec<Finding> {
    let required = authorize_required(connect, clock, offer);
    // A server that asks for nothing (it opened a session without credentials), or
    // that refuses the upgrade itself, has no ETP authorization to get wrong.
    if required.verdict == Verdict::NotApplicable {
        let said = format!("not applicable, as core.authorize.required: {}", required.said);
        return vec![
            required,
            AUTH_BAD_TOKEN.finding(Verdict::NotApplicable, said.clone()),
            AUTH_CHALLENGES.finding(Verdict::NotApplicable, said),
        ];
    }
    vec![
        required,
        authorize_bad_token(connect, clock, offer),
        authorize_challenges(connect, clock, advertised),
    ]
}

const AUTH_REQUIRED: Rule = Rule {
    id: "core.authorize.required",
    section: "§5.2.1.1 2.b (p. 106)",
    text: "A server that requires authorization MUST answer a RequestSession sent without it with the error EAUTHORIZATION_REQUIRED",
    protocol: 0,
};
const AUTH_BAD_TOKEN: Rule = Rule {
    id: "core.authorize.bad-token",
    section: "§5.2.1.1 3.c (p. 106), §5.3.7 (p. 123)",
    text: "An Authorize with credentials that are not valid MUST be answered with an AuthorizeResponse with success false, and the session is not opened",
    protocol: 0,
};
const AUTH_CHALLENGES: Rule = Rule {
    id: "core.authorize.challenges",
    section: "§5.2.1.1 4.b (p. 107)",
    text: "An Authorize without credentials MUST be answered with success false and the challenges, the same information as the AuthorizationDetails of the server's capabilities",
    protocol: 0,
};

/// The explanation of the code, which the specification gives twice.
const CODE_NOTE: &str = "the text of §5.2.1.1 (p. 106) writes EAUTHORIZATION_REQUIRED (28), while the code table of §24 gives EAUTHORIZATION_REQUIRED = 27 and 28 = EAUTHORIZATION_EXPIRING: the specification contradicts itself, so the code the text prints is tolerated";

/// What the server said, of the messages that matter here.
enum Heard {
    Exception {
        header: MessageHeader,
        code: i32,
        message: String,
    },
    Authorized {
        header: MessageHeader,
        success: bool,
        challenges: Vec<String>,
    },
    Opened,
    Closed(String),
    Silent,
}

/// A message of the first protocol, framed as the wire frames it.
fn send<T: Transport, M: EtpMessage>(transport: &mut T, id: i64, message: &M) -> Result<(), String> {
    let header = MessageHeader {
        protocol: M::PROTOCOL,
        message_type: M::MESSAGE_TYPE,
        correlation_id: 0,
        message_id: id,
        message_flags: FIN,
    };
    let mut writer = Writer::new();
    header.write(&mut writer);
    message.write(&mut writer);
    transport.send(&writer.finish()).map_err(|why| why.to_string())
}

/// The first message that answers: an exception, an AuthorizeResponse, an
/// OpenSession - anything else is not what is waited for.
fn hear<T: Transport, C: Clock>(transport: &mut T, clock: &C) -> Heard {
    let started = clock.now();
    loop {
        match transport.receive(POLL) {
            Ok(Some(bytes)) => {
                if let Some(heard) = read(&bytes) {
                    return heard;
                }
            }
            Ok(None) => {
                if clock.now() - started > PATIENCE {
                    return Heard::Silent;
                }
            }
            Err(why) => return Heard::Closed(why.to_string()),
        }
    }
}

fn read(bytes: &[u8]) -> Option<Heard> {
    let mut input = Reader::new(bytes);
    let header = MessageHeader::read(&mut input).ok()?;
    match (header.protocol, header.message_type) {
        (0, 1000) => {
            let exception = ProtocolException::read(&mut input).ok()?;
            let info = exception.error.or_else(|| exception.errors.into_values().next())?;
            Some(Heard::Exception {
                header,
                code: info.code,
                message: info.message,
            })
        }
        (0, 7) => {
            let response = AuthorizeResponse::read(&mut input).ok()?;
            Some(Heard::Authorized {
                header,
                success: response.success,
                challenges: response.challenges,
            })
        }
        (0, 2) => Some(Heard::Opened),
        _ => None,
    }
}

/// Why no second WebSocket could be had: refused for want of credentials at
/// the HTTP level, which leaves the ETP rules nothing to apply to, or something
/// else, which this does not guess at.
fn no_socket(rule: &Rule, why: &str) -> Finding {
    let lower = why.to_ascii_lowercase();
    if ["401", "403", "unauthorized", "forbidden"].iter().any(|w| lower.contains(w)) {
        rule.finding(
            Verdict::NotApplicable,
            format!("the server refuses the WebSocket upgrade without credentials (HTTP-level authentication): there is no ETP session to refuse - {why}"),
        )
    } else {
        rule.finding(
            Verdict::NotChecked,
            format!("a second WebSocket without credentials could not be opened: {why}"),
        )
    }
}

/// An exception of the code asked for (27), or the one the text prints (28).
fn required_code(rule: &Rule, code: i32, message: &str, what: &str) -> Finding {
    if code == EtpError::EAUTHORIZATION_REQUIRED.code() {
        rule.finding(Verdict::Pass, format!("{what}: EAUTHORIZATION_REQUIRED (27)"))
    } else if code == EtpError::EAUTHORIZATION_EXPIRING.code() {
        rule.finding(
            Verdict::Tolerated,
            format!("{what}: code 28 instead of 27 - {CODE_NOTE}"),
        )
    } else {
        rule.finding(
            Verdict::Fail,
            format!("{what}: {} ({message}) instead of EAUTHORIZATION_REQUIRED (27)", named(code)),
        )
    }
}

fn authorize_required<T: Transport, C: Clock>(
    connect: &mut dyn FnMut() -> Result<T, String>,
    clock: &C,
    offer: &Offer,
) -> Finding {
    let rule = &AUTH_REQUIRED;
    let mut transport = match connect() {
        Ok(transport) => transport,
        Err(why) => return no_socket(rule, &why),
    };
    let finding = match send(&mut transport, 1, &offer.request_session(clock.now(), 0)) {
        Err(why) => rule.finding(Verdict::NotChecked, format!("the RequestSession could not be sent: {why}")),
        Ok(()) => match hear(&mut transport, clock) {
            Heard::Exception { header, code, message } => {
                if header.correlation_id != 1 {
                    rule.finding(
                        Verdict::Fail,
                        format!(
                            "the exception ({}) is not correlated to the RequestSession (correlationId {}, expected 1)",
                            named(code),
                            header.correlation_id
                        ),
                    )
                } else {
                    required_code(rule, code, &message, "RequestSession without Authorize")
                }
            }
            Heard::Opened => rule.finding(
                Verdict::NotApplicable,
                "the server opened a session without credentials: it asks for none",
            ),
            Heard::Authorized { .. } => rule.finding(
                Verdict::Fail,
                "an AuthorizeResponse came for a RequestSession, instead of the exception",
            ),
            Heard::Closed(why) => rule.finding(
                Verdict::Fail,
                format!("the socket was closed without a ProtocolException: {why}"),
            ),
            Heard::Silent => rule.finding(Verdict::Fail, "no answer to the RequestSession within the patience"),
        },
    };
    transport.close();
    finding
}

fn authorize_bad_token<T: Transport, C: Clock>(
    connect: &mut dyn FnMut() -> Result<T, String>,
    clock: &C,
    offer: &Offer,
) -> Finding {
    let rule = &AUTH_BAD_TOKEN;
    let mut transport = match connect() {
        Ok(transport) => transport,
        Err(why) => return no_socket(rule, &why),
    };
    let bad = Authorize {
        authorization: "Bearer retp-conformance.this-is-not-a-token".into(),
        supplemental_authorization: BTreeMap::new(),
    };
    let finding = match send(&mut transport, 1, &bad) {
        Err(why) => rule.finding(Verdict::NotChecked, format!("the Authorize could not be sent: {why}")),
        Ok(()) => match hear(&mut transport, clock) {
            Heard::Authorized { header, success, .. } => {
                if success {
                    rule.finding(
                        Verdict::Fail,
                        "AuthorizeResponse with success true for a token that is not one",
                    )
                } else if header.correlation_id != 1 {
                    rule.finding(
                        Verdict::Fail,
                        format!(
                            "the AuthorizeResponse is not correlated to the Authorize (correlationId {}, expected 1)",
                            header.correlation_id
                        ),
                    )
                } else {
                    // Refused, as it must be: and the session is not opened after it.
                    match send(&mut transport, 3, &offer.request_session(clock.now(), 0)) {
                        Err(why) => rule.finding(
                            Verdict::NotChecked,
                            format!("the AuthorizeResponse said success false, and the RequestSession after it could not be sent: {why}"),
                        ),
                        Ok(()) => match hear(&mut transport, clock) {
                            Heard::Exception { code, message, .. } => {
                                required_code(rule, code, &message, "AuthorizeResponse success false, then RequestSession")
                            }
                            Heard::Opened => rule.finding(
                                Verdict::Fail,
                                "a session was opened after an Authorize that was refused",
                            ),
                            Heard::Closed(_) | Heard::Silent => rule.finding(
                                Verdict::Fail,
                                "AuthorizeResponse success false, then no answer to the RequestSession",
                            ),
                            Heard::Authorized { .. } => rule.finding(
                                Verdict::Fail,
                                "an AuthorizeResponse came for the RequestSession, instead of the exception",
                            ),
                        },
                    }
                }
            }
            Heard::Exception { code, message, .. } => rule.finding(
                Verdict::Fail,
                format!("{} ({message}) instead of an AuthorizeResponse (§5.3.7)", named(code)),
            ),
            Heard::Opened => rule.finding(Verdict::Fail, "an OpenSession came for an Authorize"),
            Heard::Closed(why) => rule.finding(
                Verdict::Fail,
                format!("the socket was closed without an AuthorizeResponse: {why}"),
            ),
            Heard::Silent => rule.finding(Verdict::Fail, "no AuthorizeResponse within the patience"),
        },
    };
    transport.close();
    finding
}

fn authorize_challenges<T: Transport, C: Clock>(
    connect: &mut dyn FnMut() -> Result<T, String>,
    clock: &C,
    advertised: Option<&[String]>,
) -> Finding {
    let rule = &AUTH_CHALLENGES;
    let mut transport = match connect() {
        Ok(transport) => transport,
        Err(why) => return no_socket(rule, &why),
    };
    let empty = Authorize {
        authorization: String::new(),
        supplemental_authorization: BTreeMap::new(),
    };
    let finding = match send(&mut transport, 1, &empty) {
        Err(why) => rule.finding(Verdict::NotChecked, format!("the Authorize could not be sent: {why}")),
        Ok(()) => match hear(&mut transport, clock) {
            Heard::Authorized { success, challenges, .. } => {
                let sorted = |list: &[String]| {
                    let mut out: Vec<String> = list.iter().map(|c| c.trim().to_string()).collect();
                    out.sort();
                    out
                };
                if success {
                    rule.finding(Verdict::Fail, "AuthorizeResponse with success true for an Authorize without credentials")
                } else if challenges.is_empty() {
                    rule.finding(Verdict::Fail, "AuthorizeResponse with success false, and no challenge")
                } else {
                    match advertised {
                        Some(details) if sorted(details) != sorted(&challenges) => rule.finding(
                            Verdict::Fail,
                            format!(
                                "the challenges {challenges:?} are not the AuthorizationDetails of the .well-known document, {details:?}"
                            ),
                        ),
                        Some(_) => rule.finding(
                            Verdict::Pass,
                            format!("success false, and the challenges {challenges:?} are the AuthorizationDetails of the .well-known document"),
                        ),
                        None => rule.finding(
                            Verdict::Pass,
                            format!("success false, and the challenges {challenges:?}; not compared with the .well-known document, whose AuthorizationDetails could not be read"),
                        ),
                    }
                }
            }
            Heard::Exception { code, message, .. } => rule.finding(
                Verdict::Fail,
                format!("{} ({message}) instead of an AuthorizeResponse (§5.3.7)", named(code)),
            ),
            Heard::Opened => rule.finding(Verdict::Fail, "an OpenSession came for an Authorize"),
            Heard::Closed(why) => rule.finding(
                Verdict::Fail,
                format!("the socket was closed without an AuthorizeResponse: {why}"),
            ),
            Heard::Silent => rule.finding(Verdict::Fail, "no AuthorizeResponse within the patience"),
        },
    };
    transport.close();
    finding
}

