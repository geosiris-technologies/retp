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
use retp_client::{Clock, Transport, put_data_objects};
use retp_proto::capabilities::{Problem, names};
use retp_proto::negotiate::{Deviation, Negotiated, Offer};
use retp_proto::wire::{Body, Delivery, EtpError, Exception};
use retp_types::datatypes::MessageHeader;
use retp_types::datatypes::object::{DataObject, PutResponse, Resource};
use retp_types::dispatch::Message;
use retp_types::protocol::core::{Authorize, AuthorizeResponse, ProtocolException};
use retp_types::protocol::discovery::GetDeletedResources;
use retp_types::protocol::store::{DeleteDataObjects, GetDataObjects, PutDataObjects};

use crate::checks::{ask, delete_ours, exception_of, feature, note_kept, resources_of, store_made, timed};
use crate::{Finding, Report, Seen, Session, Verdict, samples};

/// How long a store may need before a change shows in another request: the
/// pause between two writes of the same object, so that a clock of one second's
/// resolution still moves (§3.3.2.2 ChangePropagationPeriod).
const SETTLE: Duration = Duration::from_millis(1100);

/// What a malformed URI is, to every check here.
const MALFORMED: &str = "eml://invalidUri";

/// One rule of the writes, with what a finding of it says.
struct Rule {
    id: &'static str,
    section: &'static str,
    text: &'static str,
    protocol: i32,
}

impl Rule {
    fn finding(&self, verdict: Verdict, said: impl Into<String>) -> Finding {
        Finding::new(
            self.id,
            self.section,
            self.text,
            Some(self.protocol),
            verdict,
            said,
        )
    }
}

const PUT_MIXED: Rule = Rule {
    id: "write.object.put.mixed",
    section: "§9.2.1.2 2-3 (p. 182)",
    text: "When a PutDataObjects holds objects that cannot be written, the store MUST write the others, answer for them in the response map, and send a map ProtocolException with the appropriate error for each key it refused (EINVALID_URI for a malformed URI)",
    protocol: 4,
};
const PUT_RESPONSE: Rule = Rule {
    id: "write.object.put-response",
    section: "§9.3.3 (p. 198)",
    text: "The PutResponse of an object that is not a container MUST be an empty record: no contained object created, deleted, joined or unjoined",
    protocol: 4,
};
const ROUND_TRIP: Rule = Rule {
    id: "write.object.round-trip",
    section: "§9.2.1.2 2.b.ii, 2.c.i.1 (p. 182)",
    text: "The store MUST NOT change what it was given: Creation and LastUpdate, like every other field, come back as they were sent",
    protocol: 4,
};
const UPSERT: Rule = Rule {
    id: "write.object.upsert",
    section: "§9.1.1 (p. 178), §9.2.1.2 2.b (p. 182)",
    text: "Putting an object that exists replaces it (an upsert): the new version is read back, storeCreated is unchanged and storeLastWrite moves forward",
    protocol: 4,
};
const DELETE_ERRORS: Rule = Rule {
    id: "write.object.delete.errors",
    section: "§9.2.1.3 3 (p. 183)",
    text: "DeleteDataObjects of a URI that is not there, or that is malformed, MUST be answered with a map ProtocolException keyed as the request: ENOT_FOUND (11), EINVALID_URI (9)",
    protocol: 4,
};
const LISTS_DELETED: Rule = Rule {
    id: "discovery.deleted.lists-deleted",
    section: "§8.2.1.2 a (p. 164)",
    text: "GetDeletedResources MUST return the resources deleted more recently than the ChangeRetentionPeriod: a data object just deleted is among them",
    protocol: 3,
};

// ===========================================================================
// This crate's own defects: what the OpenSession said
// ===========================================================================

/// The findings the `OpenSession` gives: each fault of the server that the
/// client took as meant (`Negotiated::deviations`), and the capabilities whose
/// values the specification bounds.
///
/// **A MUST that the client tolerates is a `Fail` here.** The client keeps a
/// session going with a server that makes small mistakes, on purpose; the
/// report is the place where the mistake is said. Each finding says that the
/// client tolerated it, and that the session went on.
pub(crate) fn open_session_findings(negotiated: &Negotiated, rest: bool) -> Vec<Finding> {
    let mut out = Vec::new();
    for deviation in &negotiated.deviations {
        out.push(match broken_must(deviation) {
            Some(finding) => finding,
            None => Finding::new(
                "core.open-session.deviation",
                "§5.3.2",
                deviation.rule,
                None,
                Verdict::Tolerated,
                format!("{} - taken as: {}", deviation.what, deviation.taken_as),
            ),
        });
    }
    if !rest {
        out.push(change_propagation_period(negotiated));
    }
    out
}

/// A deviation of the OpenSession that breaks a MUST of §5.3.2 (p. 118), as a
/// failure - or the one that is only written for RequestSession, as tolerated.
///
/// The deviations are told apart by their wording, which is `retp-proto`'s
/// (`negotiate.rs`); the self-check tests open a session with each of them, so
/// that a change of wording shows there.
fn broken_must(deviation: &Deviation) -> Option<Finding> {
    let what = deviation.what.as_str();
    let tolerated = format!(
        "{what}. This client tolerates it ({}), so the session went on; the server breaks the rule all the same",
        deviation.taken_as
    );
    if what.starts_with("the OpenSession lists Core") {
        return Some(Finding::new(
            "core.open-session.core-listed",
            "§5.3.2 (p. 118), §5.2.1.1 step 9.b.iv",
            "OpenSession.supportedProtocols MUST NOT list Core (protocol 0): Core is always spoken",
            None,
            Verdict::Fail,
            tolerated,
        ));
    }
    if what.starts_with("the OpenSession offers") && what.contains("which was not requested") {
        return Some(Finding::new(
            "core.open-session.unrequested-protocol",
            "§5.3.2 (p. 118), §5.2.2 row 5.2",
            "The server MUST NOT offer to support any protocol the client did not request",
            None,
            Verdict::Fail,
            tolerated,
        ));
    }
    if what.contains("gives role") {
        return Some(Finding::new(
            "core.open-session.role-changed",
            "§5.3.2 (p. 118), §5.2.2 row 5.2",
            "The server MUST NOT change the role the client requested for a protocol",
            None,
            Verdict::Fail,
            tolerated,
        ));
    }
    if what.contains("more than once") {
        return Some(Finding::new(
            "core.open-session.duplicate-protocol",
            "§5.3.1 (RequestSession.requestedProtocols)",
            "A protocol is listed once. The specification writes this for RequestSession; it has no such MUST for the OpenSession, so it is reported as tolerated",
            None,
            Verdict::Tolerated,
            format!("{what}. This client keeps the last entry and the session went on"),
        ));
    }
    None
}

/// `ChangePropagationPeriod`, when the server announces it: an integer from 1
/// to 600 seconds (§3.3.2.2, p. 41). The client clamps what is out of bounds
/// (`Capabilities::read`) and says so in `problems`; this reads them.
fn change_propagation_period(negotiated: &Negotiated) -> Finding {
    const ID: &str = "core.open-session.change-propagation-period";
    const SECTION: &str = "§3.3.2.2 (p. 41)";
    const RULE: &str =
        "ChangePropagationPeriod, when announced, is an integer number of seconds from 1 to 600";
    let theirs = &negotiated.theirs;
    for problem in theirs.problems() {
        match problem {
            Problem::OutOfBounds { name, sent, used } if name == names::CHANGE_PROPAGATION_PERIOD => {
                return Finding::new(
                    ID,
                    SECTION,
                    RULE,
                    None,
                    Verdict::Fail,
                    format!(
                        "the server announces {sent} s; this client reads it as {used} s and the session went on"
                    ),
                );
            }
            Problem::WrongType { name, .. } if name == names::CHANGE_PROPAGATION_PERIOD => {
                return Finding::new(
                    ID,
                    SECTION,
                    RULE,
                    None,
                    Verdict::Fail,
                    "the server announces it as something other than a long; this client ignores it and the session went on",
                );
            }
            _ => {}
        }
    }
    match theirs
        .sent(names::CHANGE_PROPAGATION_PERIOD)
        .then(|| theirs.long(names::CHANGE_PROPAGATION_PERIOD))
        .flatten()
    {
        Some(seconds) => Finding::new(ID, SECTION, RULE, None, Verdict::Pass, format!("{seconds} s")),
        None => Finding::new(
            ID,
            SECTION,
            RULE,
            None,
            Verdict::NotChecked,
            "the server does not announce ChangePropagationPeriod",
        ),
    }
}

// ===========================================================================
// This crate's own defects: GetDeletedResources on a dataspace that is not one
// ===========================================================================

/// GetDeletedResources on a dataspace URI that is not valid: EINVALID_URI (9)
/// (§8.2.1.2, p. 165). The certification suite's three tests of it are refused
/// by its own client before they are sent.
pub(crate) fn deleted_invalid_uri<K: Session>(client: &mut K, seen: &mut Seen, report: &mut Report) {
    const ID: &str = "discovery.deleted.invalid-uri";
    const SECTION: &str = "§8.2.1.2 (p. 165)";
    const RULE: &str = "If GetDeletedResources names a dataspace URI that is not valid, the store MUST send error EINVALID_URI (9)";
    if client.is_rest() {
        report.findings.push(Finding::new(
            ID,
            SECTION,
            RULE,
            Some(3),
            Verdict::NotApplicable,
            "REST: no GetDeletedResources of this kind",
        ));
        return;
    }
    if !client.session().protocols.contains_key(&3) {
        report.findings.push(Finding::new(
            ID,
            SECTION,
            RULE,
            Some(3),
            Verdict::NotApplicable,
            "protocol 3 was not agreed for this session",
        ));
        return;
    }
    let request = GetDeletedResources {
        dataspace_uri: "this is not a uri".into(),
        delete_time_filter: None,
        data_object_types: Vec::new(),
    };
    report.findings.push(match ask(client, seen, &request) {
        Ok(answer) => {
            let (keyed, whole) = errors_of(&answer);
            let codes: Vec<i32> = keyed.values().copied().chain(whole).collect();
            let positive = answer
                .iter()
                .any(|d| d.exception().is_none() && matches!(d.body, Body::Message(_)));
            if codes.contains(&EtpError::EINVALID_URI.code()) {
                Finding::new(ID, SECTION, RULE, Some(3), Verdict::Pass, "EINVALID_URI (9)")
            } else if codes.is_empty() && positive {
                Finding::new(
                    ID,
                    SECTION,
                    RULE,
                    Some(3),
                    Verdict::Fail,
                    "answered as if it were fine, instead of EINVALID_URI (9)",
                )
            } else if codes.is_empty() {
                Finding::new(
                    ID,
                    SECTION,
                    RULE,
                    Some(3),
                    Verdict::Fail,
                    "neither answered nor refused",
                )
            } else {
                Finding::new(
                    ID,
                    SECTION,
                    RULE,
                    Some(3),
                    Verdict::Fail,
                    format!(
                        "{} instead of EINVALID_URI (9)",
                        codes.iter().map(|c| named(*c)).collect::<Vec<_>>().join(", ")
                    ),
                )
            }
        }
        Err(retp_client::ClientError::Invalid(incident)) => Finding::new(
            ID,
            SECTION,
            RULE,
            Some(3),
            Verdict::NotChecked,
            format!("the client would not send it: {}", incident.message()),
        ),
        Err(why) => Finding::new(
            ID,
            SECTION,
            RULE,
            Some(3),
            Verdict::Fail,
            format!("not answered: {why}"),
        ),
    });
}

/// The error codes a response carried: by key (a map ProtocolException), and
/// those of a single, terminating one.
fn errors_of(answer: &[Delivery]) -> (BTreeMap<String, i32>, Vec<i32>) {
    let mut keyed = BTreeMap::new();
    let mut whole = Vec::new();
    for delivery in answer {
        match delivery.exception() {
            Some(Exception::Map(map)) => keyed.extend(map.into_iter().map(|(key, info)| (key, info.code))),
            Some(Exception::Single(one)) => whole.push(one.code),
            None => {}
        }
    }
    (keyed, whole)
}

/// `ENOT_FOUND (11)`, or `code 99`.
fn named(code: i32) -> String {
    EtpError::from_code(code)
        .map(|e| format!("{} ({code})", e.name()))
        .unwrap_or_else(|| format!("code {code}"))
}

// ===========================================================================
// The writes of Store (4)
// ===========================================================================

/// The writes of Store (4) in the suite's dataspace `space`: a PutResponse,
/// the round trip of an object's fields, an upsert, a put where one key is
/// malformed, a delete of what is not there, and the tombstone of what is.
///
/// Called by `write_checks`, in the dataspace the suite created, when Store
/// (4) is agreed and a resqml20 object can be written. Only objects of the
/// suite's own are written, and only they are deleted (`delete_ours`); nothing
/// is written when the store added objects of its own to the dataspace.
pub(crate) fn run<K: Session>(
    client: &mut K,
    seen: &mut Seen,
    report: &mut Report,
    space: &str,
    discovery: bool,
    can_write: bool,
) {
    const ALL: [&Rule; 6] = [
        &PUT_RESPONSE,
        &ROUND_TRIP,
        &UPSERT,
        &PUT_MIXED,
        &DELETE_ERRORS,
        &LISTS_DELETED,
    ];
    let all = |report: &mut Report, verdict: Verdict, said: &str| {
        for rule in ALL {
            report.findings.push(rule.finding(verdict, said));
        }
    };
    if client.is_rest() {
        all(report, Verdict::NotApplicable, "REST: no such messages");
        return;
    }
    if !can_write {
        all(
            report,
            Verdict::NotChecked,
            "needs Store (4) and a resqml20 type to write",
        );
        return;
    }
    // The store's own objects beside ours: nothing is written then, as in the
    // main run - they reference what is written, and are not ours to delete.
    if discovery {
        let made = store_made(client, seen, space, &[]);
        if !made.is_empty() {
            all(
                report,
                Verdict::NotChecked,
                &format!(
                    "the dataspace holds {} object(s) the suite did not write (e.g. {:?}): nothing more was written",
                    made.len(),
                    made.iter().take(2).collect::<Vec<_>>()
                ),
            );
            return;
        }
    }

    let uuid_a = fresh_uuid();
    let uuid_b = fresh_uuid();
    let first_title = "retp-conformance, first version";
    let (uri_a, object_a) = written(space, &uuid_a, first_title);

    // --- The first put: its PutResponse (#22) ---------------------------------
    let put = timed(seen, "PutDataObjects", || {
        put_data_objects(client, std::slice::from_ref(&object_a), false)
    });
    let accepted: Result<PutResponse, String> = match &put {
        Ok(answers) => match answers.get(&uri_a) {
            Some(Ok(response)) => Ok(response.clone()),
            Some(Err(why)) => Err(format!("refused: {} ({})", why.message, why.code)),
            None => Err("neither put nor refused".to_string()),
        },
        Err(why) => Err(format!("not answered: {why}")),
    };
    let sent_a = accepted.is_ok();
    report.findings.push(match &accepted {
        Ok(response) => {
            let full: Vec<String> = [
                (
                    "createdContainedObjectUris",
                    &response.created_contained_object_uris,
                ),
                (
                    "deletedContainedObjectUris",
                    &response.deleted_contained_object_uris,
                ),
                (
                    "joinedContainedObjectUris",
                    &response.joined_contained_object_uris,
                ),
                (
                    "unjoinedContainedObjectUris",
                    &response.unjoined_contained_object_uris,
                ),
            ]
            .iter()
            .filter(|(_, list)| !list.is_empty())
            .map(|(name, list)| format!("{name}: {list:?}"))
            .collect();
            if full.is_empty() {
                PUT_RESPONSE.finding(Verdict::Pass, format!("{uri_a}: an empty PutResponse"))
            } else {
                PUT_RESPONSE.finding(
                    Verdict::Fail,
                    format!(
                        "{uri_a} is not a container, and its PutResponse is not empty: {}",
                        full.join("; ")
                    ),
                )
            }
        }
        Err(why) => PUT_RESPONSE.finding(Verdict::NotChecked, format!("{uri_a}: {why}")),
    });

    // --- Round trip of the fields (#23) -------------------------------------------
    if sent_a {
        let back = read_xml(client, seen, &uri_a);
        report.findings.push(match back {
            Some(xml) => {
                let sent = String::from_utf8_lossy(&object_a.data).to_string();
                let changed: Vec<String> = ["Creation", "LastUpdate", "GeneticBoundaryKind"]
                    .iter()
                    .filter_map(|field| {
                        let before = text_of(&sent, field);
                        let after = text_of(&xml, field);
                        (before != after).then(|| {
                            format!(
                                "{field}: sent {:?}, read back {:?}",
                                before.unwrap_or_default(),
                                after.unwrap_or_else(|| "(absent)".to_string())
                            )
                        })
                    })
                    .collect();
                if changed.is_empty() {
                    ROUND_TRIP.finding(
                        Verdict::Pass,
                        "Creation, LastUpdate and GeneticBoundaryKind read back as sent",
                    )
                } else {
                    ROUND_TRIP.finding(Verdict::Fail, changed.join("; "))
                }
            }
            None => ROUND_TRIP.finding(Verdict::NotChecked, format!("{uri_a} could not be read back")),
        });
    } else {
        report
            .findings
            .push(ROUND_TRIP.finding(Verdict::NotChecked, "the object was not put"));
    }

    // --- Upsert (#24) -------------------------------------------------------------
    let before = if sent_a && discovery {
        stamps_of(client, seen, space, &uuid_a)
    } else {
        None
    };
    if sent_a {
        if before.is_some() {
            std::thread::sleep(SETTLE);
        }
        let second_title = "retp-conformance, second version";
        let (_, object_second) = written(space, &uuid_a, second_title);
        let again = timed(seen, "PutDataObjects", || {
            put_data_objects(client, std::slice::from_ref(&object_second), false)
        });
        let refused = match &again {
            Ok(answers) => match answers.get(&uri_a) {
                Some(Ok(_)) => None,
                Some(Err(why)) => Some(format!("refused: {} ({})", why.message, why.code)),
                None => Some("neither put nor refused".to_string()),
            },
            Err(why) => Some(format!("not answered: {why}")),
        };
        report.findings.push(match refused {
            Some(why) => UPSERT.finding(
                Verdict::Fail,
                format!("putting {uri_a} again was {why}: an object that exists is replaced"),
            ),
            None => match read_xml(client, seen, &uri_a) {
                None => UPSERT.finding(Verdict::NotChecked, format!("{uri_a} could not be read after the second put")),
                Some(xml) if text_of(&xml, "Title").as_deref() != Some(second_title) => UPSERT.finding(
                    Verdict::Fail,
                    format!(
                        "the second put was accepted, and the first version is still there (Title {:?})",
                        text_of(&xml, "Title").unwrap_or_default()
                    ),
                ),
                Some(_) => match (before, stamps_of(client, seen, space, &uuid_a)) {
                    (Some((created, last)), Some((created_now, last_now))) => {
                        if created_now != created {
                            UPSERT.finding(
                                Verdict::Fail,
                                format!("storeCreated changed from {created} to {created_now}: it is the creation, and an upsert is not one"),
                            )
                        } else if last_now <= last {
                            UPSERT.finding(
                                Verdict::Fail,
                                format!("storeLastWrite did not move: {last} before the second put, {last_now} after"),
                            )
                        } else {
                            UPSERT.finding(
                                Verdict::Pass,
                                format!("new version read back; storeCreated {created} kept; storeLastWrite {last} then {last_now}"),
                            )
                        }
                    }
                    _ => UPSERT.finding(
                        Verdict::NotChecked,
                        "the new version was read back, but the timestamps could not be observed (Discovery did not list the object)",
                    ),
                },
            },
        });
    } else {
        report
            .findings
            .push(UPSERT.finding(Verdict::NotChecked, "the object was not put"));
    }

    // --- A put with one key that is malformed (#20) -------------------------------
    let (uri_b, object_b) = written(space, &uuid_b, "retp-conformance, mixed put");
    let malformed = DataObject {
        resource: Resource {
            uri: MALFORMED.into(),
            name: "retp-conformance".into(),
            ..Default::default()
        },
        format: "xml".into(),
        blob_id: None,
        data: object_b.data.clone(),
    };
    let mixed = PutDataObjects {
        data_objects: [("1".to_string(), object_b.clone()), ("2".to_string(), malformed)]
            .into_iter()
            .collect(),
        prune_contained_objects: false,
    };
    let mut b_written = false;
    report.findings.push(match ask(client, seen, &mixed) {
        Ok(answer) => {
            let (keyed, whole) = errors_of(&answer);
            let success: Vec<String> = answer
                .iter()
                .filter_map(|d| match &d.body {
                    Body::Message(Message::PutDataObjectsResponse(r)) => Some(r.success.keys().cloned().collect::<Vec<_>>()),
                    _ => None,
                })
                .flatten()
                .collect();
            b_written = success.iter().any(|k| k == "1");
            let refused_code = keyed.get("2").copied();
            if !whole.is_empty() && success.is_empty() {
                PUT_MIXED.finding(
                    Verdict::Fail,
                    format!(
                        "a terminating exception ({}) instead of a map: the valid object went with the malformed one",
                        whole.iter().map(|c| named(*c)).collect::<Vec<_>>().join(", ")
                    ),
                )
            } else if success.iter().any(|k| k == "2") {
                PUT_MIXED.finding(Verdict::Fail, format!("the object with the malformed URI {MALFORMED} was written"))
            } else if !b_written {
                PUT_MIXED.finding(
                    Verdict::Fail,
                    format!(
                        "the valid object {uri_b} was not written beside the malformed one (written {success:?}, errors {:?})",
                        keyed.iter().map(|(k, c)| format!("{k}: {}", named(*c))).collect::<Vec<_>>()
                    ),
                )
            } else {
                match refused_code {
                    Some(code) if code == EtpError::EINVALID_URI.code() => PUT_MIXED.finding(
                        Verdict::Pass,
                        "the valid object was written, and the malformed URI drew EINVALID_URI (9) under its own key",
                    ),
                    Some(code) => PUT_MIXED.finding(
                        Verdict::Fail,
                        format!("the malformed URI drew {} instead of EINVALID_URI (9)", named(code)),
                    ),
                    None => PUT_MIXED.finding(
                        Verdict::Fail,
                        "the malformed URI was neither written nor refused: its key is lost",
                    ),
                }
            }
        }
        Err(retp_client::ClientError::Invalid(incident)) => PUT_MIXED.finding(
            Verdict::NotChecked,
            format!("the client would not send it: {}", incident.message()),
        ),
        Err(why) => PUT_MIXED.finding(Verdict::Fail, format!("not answered: {why}")),
    });

    // --- Delete: what is not there (#21), then what was (#25) ---------------------
    // What the store may have added since: if it did, nothing is deleted.
    let strange = if discovery {
        store_made(client, seen, space, &[])
    } else {
        Vec::new()
    };
    if !strange.is_empty() {
        note_kept(report, space, &strange);
        for rule in [&DELETE_ERRORS, &LISTS_DELETED] {
            report.findings.push(rule.finding(
                Verdict::NotChecked,
                format!(
                    "the store added {} object(s) of its own while the suite wrote: nothing was deleted",
                    strange.len()
                ),
            ));
        }
        return;
    }
    let gone_a = if sent_a {
        deleted(client, seen, space, &uri_a)
    } else {
        Err("the object was not put".to_string())
    };
    if b_written {
        // Only so that nothing is left; the answer is the main run's to judge.
        let _ = deleted(client, seen, space, &uri_b);
    }
    match &gone_a {
        Err(why) => {
            report.findings.push(DELETE_ERRORS.finding(
                Verdict::NotChecked,
                format!("the object to delete twice could not be deleted once: {why}"),
            ));
            report
                .findings
                .push(LISTS_DELETED.finding(Verdict::NotChecked, format!("no object was deleted: {why}")));
        }
        Ok(()) => {
            // The same URI again, and a malformed one, in one request: each key
            // answered under its own.
            let request = DeleteDataObjects {
                uris: [
                    ("1".to_string(), uri_a.clone()),
                    ("2".to_string(), MALFORMED.to_string()),
                ]
                .into_iter()
                .collect(),
                prune_contained_objects: false,
            };
            report.findings.push(match ask(client, seen, &request) {
                Ok(answer) => {
                    let (keyed, whole) = errors_of(&answer);
                    let success: Vec<String> = answer
                        .iter()
                        .filter_map(|d| match &d.body {
                            Body::Message(Message::DeleteDataObjectsResponse(r)) => {
                                Some(r.deleted_uris.keys().cloned().collect::<Vec<_>>())
                            }
                            _ => None,
                        })
                        .flatten()
                        .collect();
                    let expect = |key: &str, code: EtpError| match keyed.get(key) {
                        Some(got) if *got == code.code() => Ok(()),
                        Some(got) => Err(format!("key {key}: {} instead of {}", named(*got), named(code.code()))),
                        None if success.iter().any(|k| k == key) => {
                            Err(format!("key {key}: answered as a success, instead of {}", named(code.code())))
                        }
                        None => Err(format!("key {key}: neither answered nor refused, instead of {}", named(code.code()))),
                    };
                    if !whole.is_empty() && keyed.is_empty() {
                        DELETE_ERRORS.finding(
                            Verdict::Fail,
                            format!(
                                "a terminating exception ({}) instead of a map keyed as the request",
                                whole.iter().map(|c| named(*c)).collect::<Vec<_>>().join(", ")
                            ),
                        )
                    } else {
                        let faults: Vec<String> = [
                            expect("1", EtpError::ENOT_FOUND),
                            expect("2", EtpError::EINVALID_URI),
                        ]
                        .into_iter()
                        .filter_map(Result::err)
                        .collect();
                        if faults.is_empty() {
                            DELETE_ERRORS.finding(
                                Verdict::Pass,
                                "the object already deleted drew ENOT_FOUND (11), the malformed URI EINVALID_URI (9), each under its key",
                            )
                        } else {
                            DELETE_ERRORS.finding(Verdict::Fail, faults.join("; "))
                        }
                    }
                }
                Err(retp_client::ClientError::Invalid(incident)) => DELETE_ERRORS.finding(
                    Verdict::NotChecked,
                    format!("the client would not send it: {}", incident.message()),
                ),
                Err(why) => DELETE_ERRORS.finding(Verdict::Fail, format!("not answered: {why}")),
            });

            // The tombstone of the object deleted first.
            report.findings.push(if discovery {
                let mut listed = tombstones(client, seen, space);
                if !matches!(&listed, Ok(uris) if uris.iter().any(|u| u.contains(&uuid_a))) {
                    // A change may take a moment to show (§3.3.2.2).
                    std::thread::sleep(SETTLE);
                    listed = tombstones(client, seen, space);
                }
                match listed {
                    Ok(uris) if uris.iter().any(|u| u.contains(&uuid_a)) => LISTS_DELETED.finding(
                        Verdict::Pass,
                        format!(
                            "{uri_a} is among the {} deleted resource(s) of the dataspace",
                            uris.len()
                        ),
                    ),
                    Ok(uris) => LISTS_DELETED.finding(
                        Verdict::Fail,
                        format!(
                            "{uri_a} was deleted, and the {} deleted resource(s) listed do not include it",
                            uris.len()
                        ),
                    ),
                    Err(why) => LISTS_DELETED.finding(Verdict::Fail, why),
                }
            } else {
                LISTS_DELETED.finding(Verdict::NotChecked, "Discovery (3) was not agreed")
            });
        }
    }
}

/// An object of the suite's own: a feature with a LastUpdate, titled `title`.
/// The same uuid and the same title give the same bytes.
fn written(space: &str, uuid: &str, title: &str) -> (String, DataObject) {
    let (uri, mut object) = feature(space, uuid);
    let xml = String::from_utf8_lossy(&object.data)
        .replace(
            "<eml:Title>retp-conformance</eml:Title>",
            &format!("<eml:Title>{title}</eml:Title>"),
        )
        .replace(
            "<eml:Format>retp-conformance</eml:Format>",
            "<eml:Format>retp-conformance</eml:Format><eml:LastUpdate>2026-09-18T00:00:00Z</eml:LastUpdate>",
        );
    object.data = xml.into_bytes();
    object.resource.name = title.to_string();
    (uri, object)
}

/// A uuid that starts with the suite's prefix, and that nothing else made.
fn fresh_uuid() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let micros = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as u64)
        .unwrap_or(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!(
        "{}-{:012x}",
        samples::PREFIX,
        (micros ^ (n << 44)) & 0xffff_ffff_ffff
    )
}

/// The XML a store holds for `uri`, read plainly.
fn read_xml<K: Session>(client: &mut K, seen: &mut Seen, uri: &str) -> Option<String> {
    let request = GetDataObjects {
        uris: [("1".to_string(), uri.to_string())].into_iter().collect(),
        format: "xml".into(),
    };
    let answer = ask(client, seen, &request).ok()?;
    answer.iter().find_map(|d| match &d.body {
        Body::Message(Message::GetDataObjectsResponse(r)) => r
            .data_objects
            .get("1")
            .map(|object| String::from_utf8_lossy(&object.data).to_string()),
        _ => None,
    })
}

/// The text of the first element called `local` (whatever its prefix).
fn text_of(xml: &str, local: &str) -> Option<String> {
    let needle = format!("{local}>");
    for (at, _) in xml.match_indices(&needle) {
        let before = &xml[..at];
        let open = before.rfind('<')?;
        let name = &before[open + 1..];
        // An opening tag: no slash, and only a prefix before the name.
        if name.starts_with('/')
            || !name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == ':' || c == '_')
        {
            continue;
        }
        if !(name.is_empty() || name.ends_with(':')) {
            continue;
        }
        let rest = &xml[at + needle.len()..];
        return Some(rest[..rest.find('<').unwrap_or(rest.len())].to_string());
    }
    None
}

/// `(storeCreated, storeLastWrite)` of the object with `uuid` in `space`.
fn stamps_of<K: Session>(client: &mut K, seen: &mut Seen, space: &str, uuid: &str) -> Option<(i64, i64)> {
    let answer = ask(client, seen, &resources_of(space, 1)).ok()?;
    answer.iter().find_map(|d| match &d.body {
        Body::Message(Message::GetResourcesResponse(r)) => r
            .resources
            .iter()
            .find(|resource| resource.uri.contains(uuid))
            .map(|resource| (resource.store_created, resource.store_last_write)),
        _ => None,
    })
}

/// Delete an object the suite wrote: `Ok` when the store said so.
fn deleted<K: Session>(client: &mut K, seen: &mut Seen, space: &str, uri: &str) -> Result<(), String> {
    match delete_ours(client, seen, space, uri) {
        Ok(answers) => match answers.get(uri) {
            Some(Ok(_)) => Ok(()),
            Some(Err(why)) => Err(format!("refused: {} ({})", why.message, why.code)),
            None => Err("neither deleted nor refused".to_string()),
        },
        Err(why) => Err(format!("not answered: {why}")),
    }
}

/// The URIs GetDeletedResources lists for `space`.
fn tombstones<K: Session>(client: &mut K, seen: &mut Seen, space: &str) -> Result<Vec<String>, String> {
    let request = GetDeletedResources {
        dataspace_uri: space.to_string(),
        delete_time_filter: None,
        data_object_types: Vec::new(),
    };
    match ask(client, seen, &request) {
        Ok(answer) => match exception_of(&answer) {
            Some(said) => Err(format!("GetDeletedResources was refused: {said}")),
            None => Ok(answer
                .iter()
                .filter_map(|d| match &d.body {
                    Body::Message(Message::GetDeletedResourcesResponse(r)) => Some(
                        r.deleted_resources
                            .iter()
                            .map(|d| d.uri.clone())
                            .collect::<Vec<_>>(),
                    ),
                    _ => None,
                })
                .flatten()
                .collect()),
        },
        Err(why) => Err(format!("GetDeletedResources was not answered: {why}")),
    }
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
            let info = exception
                .error
                .or_else(|| exception.errors.into_values().next())?;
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
    if ["401", "403", "unauthorized", "forbidden"]
        .iter()
        .any(|w| lower.contains(w))
    {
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
            format!(
                "{what}: {} ({message}) instead of EAUTHORIZATION_REQUIRED (27)",
                named(code)
            ),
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
    let finding = match send(&mut transport, 2, &offer.request_session(clock.now(), 0)) {
        Err(why) => rule.finding(
            Verdict::NotChecked,
            format!("the RequestSession could not be sent: {why}"),
        ),
        Ok(()) => match hear(&mut transport, clock) {
            Heard::Exception {
                header,
                code,
                message,
            } => {
                if header.correlation_id != 2 {
                    rule.finding(
                        Verdict::Fail,
                        format!(
                            "the exception ({}) is not correlated to the RequestSession (correlationId {}, expected 2)",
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
            Heard::Silent => rule.finding(
                Verdict::Fail,
                "no answer to the RequestSession within the patience",
            ),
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
    let finding = match send(&mut transport, 2, &bad) {
        Err(why) => rule.finding(
            Verdict::NotChecked,
            format!("the Authorize could not be sent: {why}"),
        ),
        Ok(()) => match hear(&mut transport, clock) {
            Heard::Authorized { header, success, .. } => {
                if success {
                    rule.finding(
                        Verdict::Fail,
                        "AuthorizeResponse with success true for a token that is not one",
                    )
                } else if header.correlation_id != 2 {
                    rule.finding(
                        Verdict::Fail,
                        format!(
                            "the AuthorizeResponse is not correlated to the Authorize (correlationId {}, expected 2)",
                            header.correlation_id
                        ),
                    )
                } else {
                    // Refused, as it must be: and the session is not opened after it.
                    match send(&mut transport, 4, &offer.request_session(clock.now(), 0)) {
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
                format!(
                    "{} ({message}) instead of an AuthorizeResponse (§5.3.7)",
                    named(code)
                ),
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
    let finding = match send(&mut transport, 2, &empty) {
        Err(why) => rule.finding(
            Verdict::NotChecked,
            format!("the Authorize could not be sent: {why}"),
        ),
        Ok(()) => match hear(&mut transport, clock) {
            Heard::Authorized {
                success, challenges, ..
            } => {
                let sorted = |list: &[String]| {
                    let mut out: Vec<String> = list.iter().map(|c| c.trim().to_string()).collect();
                    out.sort();
                    out
                };
                if success {
                    rule.finding(
                        Verdict::Fail,
                        "AuthorizeResponse with success true for an Authorize without credentials",
                    )
                } else if challenges.is_empty() {
                    rule.finding(
                        Verdict::Fail,
                        "AuthorizeResponse with success false, and no challenge",
                    )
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
                format!(
                    "{} ({message}) instead of an AuthorizeResponse (§5.3.7)",
                    named(code)
                ),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_text_of_an_element_is_found_whatever_its_prefix() {
        let xml =
            "<a:Citation><a:Title>one</a:Title><a:Creation>2026-01-01T00:00:00Z</a:Creation></a:Citation>";
        assert_eq!(text_of(xml, "Title").as_deref(), Some("one"));
        assert_eq!(text_of(xml, "Creation").as_deref(), Some("2026-01-01T00:00:00Z"));
        assert_eq!(text_of(xml, "LastUpdate"), None);
        // No prefix at all, and a closing tag is never taken for an opening one.
        assert_eq!(text_of("<Title>two</Title>", "Title").as_deref(), Some("two"));
        assert_eq!(text_of("</x:Title>", "Title"), None);
    }
}
