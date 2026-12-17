//! The read checks that ETP v1.2's own text makes mandatory and that a
//! server can get wrong without the session refusing it: the error a bad
//! request draws **by key**, the filters of Discovery, the deleted-resource
//! window, and three passive rules on what was received anyway.
//!
//! Everything here is a read - nothing is written, whatever the options. A
//! check that has nothing to observe says *not checked* and why, never
//! *pass*; a rule that needs a data object type the session did not
//! negotiate says so when every type is covered.
//!
//! The checks are in this module, not in `checks.rs`, so that what a store
//! is judged on here can be read in one place: [`run`] is the one entry,
//! called after the other reads; [`exception_shape`] and
//! [`session_ids_distinct`] are called where their evidence is at hand.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{SystemTime, UNIX_EPOCH};

use energyml_core::identifiers::EtpUri;
use retp_client::ClientError;
use retp_proto::capabilities::names;
use retp_proto::connection::Event;
use retp_proto::negotiate::Negotiated;
use retp_proto::wire::{Body, Delivery, EtpError, Exception};
use retp_types::datatypes::object::{ContextScopeKind, DataObject, Dataspace, Resource};
use retp_types::datatypes::{ErrorInfo, Uuid};
use retp_types::dispatch::Message;
use retp_types::protocol::discovery::GetDeletedResources;
use retp_types::protocol::store::GetDataObjects;

use crate::checks::{ask, expect_error, failed, not_applicable, resources_of};
use crate::{Finding, Report, Seen, Session, Verdict};

/// A uuid nobody holds: what *not found* is asked with.
const NOBODY: &str = "0f0e0d0c-0b0a-4908-8706-050403020100";

/// One real type name per release, in the order they are tried when the
/// suite needs a type the session **did** negotiate, or one it did **not**.
/// The names are real so that a store cannot answer *invalid URI* for them.
const KNOWN_TYPES: [&str; 11] = [
    "resqml20.obj_TectonicBoundaryFeature",
    "eml20.obj_EpcExternalPartReference",
    "resqml22.TectonicBoundaryFeature",
    "eml23.PropertyKind",
    "witsml20.Well",
    "witsml21.Well",
    "prodml20.FluidSystem",
    "prodml22.FluidSystem",
    "prodml23.FluidSystem",
    "eml21.PropertyKind",
    "eml22.PropertyKind",
];

/// 2001-09-09 in microseconds: any real instant of this century is above
/// it, and a count of milliseconds (about 1.8e12 today) is far below.
const MICROS_FLOOR: i64 = 1_000_000_000_000_000;
/// How far past now a stamp may be before it is a date in the future: a
/// day, for the clocks of two machines.
const MICROS_SLACK: i64 = 86_400 * 1_000_000;
/// What a store keeps of its deletions when it does not say
/// (`ChangeRetentionPeriod`, §3.3.2.2): 86 400 seconds.
const DEFAULT_RETENTION_SECONDS: i64 = 86_400;

fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

/// Whether the wildcard-or-type `pattern` of a negotiated list covers
/// `qualified_type` (`resqml20.*` covers `resqml20.obj_X`).
fn covers(pattern: &str, qualified_type: &str) -> bool {
    match pattern.strip_suffix('*') {
        Some(prefix) => qualified_type.starts_with(prefix),
        None => pattern == qualified_type,
    }
}

fn negotiated_covers(negotiated: &Negotiated, qualified_type: &str) -> bool {
    negotiated
        .data_objects
        .iter()
        .any(|one| covers(&one.qualified_type, qualified_type))
}

/// A real type name no negotiated entry covers, if there is one.
fn uncovered_type(negotiated: &Negotiated) -> Option<&'static str> {
    KNOWN_TYPES
        .iter()
        .copied()
        .find(|one| !negotiated_covers(negotiated, one))
}

/// A real type name the session negotiated, other than `avoid`.
fn covered_type(negotiated: &Negotiated, avoid: Option<&str>) -> Option<&'static str> {
    KNOWN_TYPES
        .iter()
        .copied()
        .find(|one| negotiated_covers(negotiated, one) && Some(*one) != avoid)
}

fn path_of(space: &str) -> Option<String> {
    EtpUri::parse(space).ok().and_then(|parsed| parsed.dataspace)
}

fn named(code: i32) -> String {
    EtpError::from_code(code)
        .map(|e| format!("{} ({code})", e.name()))
        .unwrap_or_else(|| format!("code {code}"))
}

/// Every error code an answer carried, keyed or not.
fn codes_of(answer: &[Delivery]) -> Vec<i32> {
    answer
        .iter()
        .filter_map(|d| d.exception())
        .flat_map(|e| match e {
            Exception::Single(info) => vec![info.code],
            Exception::Map(map) => map.values().map(|info| info.code).collect(),
        })
        .collect()
}

fn listed_in(answer: &[Delivery]) -> (Vec<Resource>, usize) {
    let mut resources = Vec::new();
    let mut messages = 0;
    for delivery in answer {
        if let Body::Message(Message::GetResourcesResponse(r)) = &delivery.body {
            resources.extend(r.resources.iter().cloned());
            messages += 1;
        }
    }
    (resources, messages)
}

fn hex(uuid: &Uuid) -> String {
    let h: String = uuid.0.iter().map(|b| format!("{b:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}

/// The reads, on `space` (the dataspace read), the `spaces` the store listed
/// and the `resources` Discovery listed in `space`.
pub fn run<K: Session>(
    client: &mut K,
    seen: &mut Seen,
    report: &mut Report,
    space: Option<&str>,
    spaces: &[Dataspace],
    resources: &[Resource],
) {
    let negotiated = client.session();
    let has = |protocol: i32| negotiated.protocols.contains_key(&protocol);
    let objects: Vec<&Resource> = resources
        .iter()
        .filter(|r| EtpUri::parse(&r.uri).ok().and_then(|u| u.uuid).is_some())
        .collect();

    // --- Store (4): the errors of a map, by key --------------------------------
    if has(4) {
        report
            .findings
            .push(invalid_uri_in_map(client, seen, objects.first().copied()));
        report
            .findings
            .push(unsupported_type(client, seen, &negotiated, space));
    } else {
        report
            .findings
            .push(not_applicable("store.get.invalid-uri", "§9", Some(4)));
        report
            .findings
            .push(not_applicable("store.get.unsupported-type", "§9", Some(4)));
    }

    // --- Discovery (3) -----------------------------------------------------------
    if has(3) {
        discovery(client, seen, report, &negotiated, space, &objects, resources);
    } else {
        for id in [
            "discovery.object-not-found",
            "discovery.type-filter.unsupported",
            "discovery.type-filter",
            "discovery.empty",
            "discovery.dataspace-scope",
            "discovery.deleted.future",
            "discovery.deleted.retention",
        ] {
            report.findings.push(not_applicable(id, "§8", Some(3)));
        }
    }

    // --- What was listed, whatever the protocol that listed it -------------------
    report
        .findings
        .push(timestamps_micros(spaces, resources, negotiated.peer_time));
}

// --- Store ----------------------------------------------------------------------------

/// What GetDataObjects answered, by key: the objects, the errors, and the
/// terminating error under `*`.
type ByKey = (BTreeMap<String, DataObject>, BTreeMap<String, ErrorInfo>);

fn get_by_key<K: Session>(
    client: &mut K,
    seen: &mut Seen,
    uris: BTreeMap<String, String>,
) -> Result<ByKey, ClientError> {
    let answer = ask(
        client,
        seen,
        &GetDataObjects {
            uris,
            format: "xml".into(),
        },
    )?;
    let mut got = BTreeMap::new();
    let mut errors = BTreeMap::new();
    for delivery in &answer {
        match (&delivery.body, delivery.exception()) {
            (Body::Message(Message::GetDataObjectsResponse(r)), _) => got.extend(r.data_objects.clone()),
            (_, Some(Exception::Map(map))) => errors.extend(map),
            (_, Some(Exception::Single(one))) => {
                errors.insert("*".to_string(), one);
            }
            _ => {}
        }
    }
    Ok((got, errors))
}

/// The key a map refused, and with what - as a sentence, `None` when the key
/// has the `expected` code.
fn key_fault(
    key: &str,
    expected: EtpError,
    got: &BTreeMap<String, DataObject>,
    errors: &BTreeMap<String, ErrorInfo>,
) -> Option<String> {
    match errors.get(key) {
        Some(error) if error.code == expected.code() => None,
        Some(error) => Some(format!(
            "key {key}: {} ({}) instead of {} ({})",
            error.message,
            named(error.code),
            expected.name(),
            expected.code()
        )),
        None => Some(if got.contains_key(key) {
            format!("key {key}: an object came back")
        } else if let Some(all) = errors.get("*") {
            format!(
                "a terminating error instead of one for key {key}: {} ({})",
                all.message,
                named(all.code)
            )
        } else {
            format!("key {key}: neither answered nor refused - the key vanished")
        }),
    }
}

fn invalid_uri_in_map<K: Session>(client: &mut K, seen: &mut Seen, listed: Option<&Resource>) -> Finding {
    const ID: &str = "store.get.invalid-uri";
    const SECTION: &str = "§9.2.1.1 §3, §3.7.3 §4, §24";
    const RULE: &str = "For the URIs it does not return, the store MUST send a map ProtocolException keyed as the request, EINVALID_URI (9) for a malformed URI - and still return the others";
    let mut uris: BTreeMap<String, String> = BTreeMap::new();
    if let Some(one) = listed {
        uris.insert("1".into(), one.uri.clone());
    }
    uris.insert("2".into(), "eml://invalidUri".into());
    match get_by_key(client, seen, uris) {
        Err(ClientError::Invalid(incident)) => Finding::new(
            ID,
            SECTION,
            RULE,
            Some(4),
            Verdict::NotChecked,
            format!("the client would not send it: {}", incident.message()),
        ),
        Err(why) => failed(ID, SECTION, RULE, Some(4), why),
        Ok((got, errors)) => {
            let mut faults = Vec::new();
            faults.extend(key_fault("2", EtpError::EINVALID_URI, &got, &errors));
            if let Some(one) = listed
                && !got.contains_key("1")
            {
                faults.push(format!(
                    "key 1 ({}) was not returned: {}",
                    one.uri,
                    errors
                        .get("1")
                        .map(|e| format!("{} ({})", e.message, e.code))
                        .unwrap_or_else(|| "no error either".into())
                ));
            }
            Finding::new(
                ID,
                SECTION,
                RULE,
                Some(4),
                if faults.is_empty() {
                    Verdict::Pass
                } else {
                    Verdict::Fail
                },
                if faults.is_empty() {
                    if listed.is_some() {
                        "key 1 returned, key 2 EINVALID_URI (9)".to_string()
                    } else {
                        "key 2 EINVALID_URI (9); no listed object to ask beside it".to_string()
                    }
                } else {
                    faults.join("; ")
                },
            )
        }
    }
}

fn unsupported_type<K: Session>(
    client: &mut K,
    seen: &mut Seen,
    negotiated: &Negotiated,
    space: Option<&str>,
) -> Finding {
    const ID: &str = "store.get.unsupported-type";
    const SECTION: &str = "§5.2.2, §9.2.2 §1.4.d.i";
    const RULE: &str = "A request for a data object type the session did not negotiate MUST be refused with EDATAOBJECTTYPE_NOTSUPPORTED (16)";
    let Some(space) = space else {
        return Finding::new(
            ID,
            SECTION,
            RULE,
            Some(4),
            Verdict::NotChecked,
            "no dataspace to look in",
        );
    };
    let Some(qualified) = uncovered_type(negotiated) else {
        return Finding::new(
            ID,
            SECTION,
            RULE,
            Some(4),
            Verdict::NotChecked,
            "every data object type is covered by a negotiated wildcard: there is no type to ask for that the session did not agree",
        );
    };
    let uri = EtpUri::object(path_of(space).as_deref(), qualified, NOBODY);
    let uris: BTreeMap<String, String> = [("1".to_string(), uri.clone())].into_iter().collect();
    match get_by_key(client, seen, uris) {
        Err(ClientError::Invalid(incident)) => Finding::new(
            ID,
            SECTION,
            RULE,
            Some(4),
            Verdict::NotChecked,
            format!("the client would not send it: {}", incident.message()),
        ),
        Err(why) => failed(ID, SECTION, RULE, Some(4), why),
        Ok((got, errors)) => match key_fault("1", EtpError::EDATAOBJECTTYPE_NOTSUPPORTED, &got, &errors) {
            None => Finding::new(
                ID,
                SECTION,
                RULE,
                Some(4),
                Verdict::Pass,
                format!("{qualified} (not negotiated): EDATAOBJECTTYPE_NOTSUPPORTED (16)"),
            ),
            Some(why) => Finding::new(ID, SECTION, RULE, Some(4), Verdict::Fail, format!("{uri}: {why}")),
        },
    }
}

// --- Discovery ------------------------------------------------------------------------

fn discovery<K: Session>(
    client: &mut K,
    seen: &mut Seen,
    report: &mut Report,
    negotiated: &Negotiated,
    space: Option<&str>,
    objects: &[&Resource],
    resources: &[Resource],
) {
    let Some(space) = space else {
        for (id, section) in [
            ("discovery.object-not-found", "§8.2.1"),
            ("discovery.type-filter.unsupported", "§8.2.2"),
            ("discovery.type-filter", "§8.2.1.1"),
            ("discovery.empty", "§8.2.1"),
            ("discovery.dataspace-scope", "§8.2.2"),
            ("discovery.deleted.future", "§8.2.1.2"),
            ("discovery.deleted.retention", "§8.2.1.2"),
        ] {
            report.findings.push(Finding::new(
                id,
                section,
                "A rule of Discovery",
                Some(3),
                Verdict::NotChecked,
                "no dataspace to look in",
            ));
        }
        return;
    };
    let path = path_of(space);
    let first_type = objects.first().and_then(|r| EtpUri::qualified_type_of(&r.uri));

    // #13: an object that is not there.
    const NOT_FOUND_RULE: &str =
        "If the dataspace or data object does not exist, the store MUST send error ENOT_FOUND (11)";
    match first_type.as_deref().or_else(|| covered_type(negotiated, None)) {
        Some(qualified) => {
            let absent = EtpUri::object(path.as_deref(), qualified, NOBODY);
            expect_error(
                client,
                seen,
                report,
                "discovery.object-not-found",
                "§8.2.1",
                NOT_FOUND_RULE,
                Some(3),
                &resources_of(&absent, 1),
                EtpError::ENOT_FOUND,
            );
        }
        None => report.findings.push(Finding::new(
            "discovery.object-not-found",
            "§8.2.1",
            NOT_FOUND_RULE,
            Some(3),
            Verdict::NotChecked,
            "no negotiated type to name an absent object with",
        )),
    }

    // #11: a filter on a type the session did not negotiate.
    const UNSUPPORTED_RULE: &str = "A dataObjectTypes filter on a type the session did not negotiate MUST be refused with EDATAOBJECTTYPE_NOTSUPPORTED (16)";
    match uncovered_type(negotiated) {
        Some(qualified) => {
            let mut request = resources_of(space, 1);
            request.context.data_object_types = vec![qualified.to_string()];
            expect_error(
                client,
                seen,
                report,
                "discovery.type-filter.unsupported",
                "§8.2.2",
                UNSUPPORTED_RULE,
                Some(3),
                &request,
                EtpError::EDATAOBJECTTYPE_NOTSUPPORTED,
            );
        }
        None => report.findings.push(Finding::new(
            "discovery.type-filter.unsupported",
            "§8.2.2",
            UNSUPPORTED_RULE,
            Some(3),
            Verdict::NotChecked,
            "every data object type is covered by a negotiated wildcard: there is no type to filter on that the session did not agree",
        )),
    }

    report
        .findings
        .push(type_filter(client, seen, space, first_type.as_deref(), resources));
    report.findings.push(empty_answer(
        client,
        seen,
        negotiated,
        objects.first().copied(),
        first_type.as_deref(),
    ));
    report.findings.push(dataspace_scope(client, seen, space));
    report.findings.push(deleted_future(client, seen, space));
    report
        .findings
        .push(deleted_retention(client, seen, negotiated, space));
}

fn type_filter<K: Session>(
    client: &mut K,
    seen: &mut Seen,
    space: &str,
    wanted: Option<&str>,
    listed: &[Resource],
) -> Finding {
    const ID: &str = "discovery.type-filter";
    const SECTION: &str = "§8.2.1.1 §1.b";
    const RULE: &str = "The store MUST first traverse the graph and then filter on dataObjectTypes: every resource returned is of a type asked for, and was in the unfiltered answer";
    let Some(wanted) = wanted else {
        return Finding::new(
            ID,
            SECTION,
            RULE,
            Some(3),
            Verdict::NotChecked,
            "no listed object to take a type from",
        );
    };
    let mut request = resources_of(space, 1);
    request.context.data_object_types = vec![wanted.to_string()];
    match ask(client, seen, &request) {
        Err(why) => failed(ID, SECTION, RULE, Some(3), why),
        Ok(answer) => {
            let codes = codes_of(&answer);
            if !codes.is_empty() {
                return Finding::new(
                    ID,
                    SECTION,
                    RULE,
                    Some(3),
                    Verdict::NotChecked,
                    format!(
                        "the filtered listing of {space} was refused ({}): nothing to compare",
                        codes.iter().map(|c| named(*c)).collect::<Vec<_>>().join(", ")
                    ),
                );
            }
            let (filtered, _) = listed_in(&answer);
            let before: BTreeSet<&str> = listed.iter().map(|r| r.uri.as_str()).collect();
            let other_type: Vec<&str> = filtered
                .iter()
                .filter(|r| EtpUri::qualified_type_of(&r.uri).as_deref() != Some(wanted))
                .map(|r| r.uri.as_str())
                .take(3)
                .collect();
            let not_before: Vec<&str> = filtered
                .iter()
                .filter(|r| !before.contains(r.uri.as_str()))
                .map(|r| r.uri.as_str())
                .take(3)
                .collect();
            let fine = other_type.is_empty() && not_before.is_empty();
            Finding::new(
                ID,
                SECTION,
                RULE,
                Some(3),
                if fine { Verdict::Pass } else { Verdict::Fail },
                if fine {
                    format!(
                        "{space}, filtered on {wanted}: {} resource(s), all of that type and all listed before",
                        filtered.len()
                    )
                } else {
                    format!(
                        "filtered on {wanted}: resources of another type {other_type:?}; resources absent from the unfiltered listing {not_before:?}"
                    )
                },
            )
        }
    }
}

fn empty_answer<K: Session>(
    client: &mut K,
    seen: &mut Seen,
    negotiated: &Negotiated,
    object: Option<&Resource>,
    object_type: Option<&str>,
) -> Finding {
    const ID: &str = "discovery.empty";
    const SECTION: &str = "§8.2.1";
    const RULE: &str = "A GetResources that finds nothing MUST be answered with one GetResourcesResponse, FIN set and resources empty - never with an error";
    let (Some(object), Some(own)) = (object, object_type) else {
        return Finding::new(
            ID,
            SECTION,
            RULE,
            Some(3),
            Verdict::NotChecked,
            "no listed object to ask from",
        );
    };
    let Some(other) = covered_type(negotiated, Some(own)) else {
        return Finding::new(
            ID,
            SECTION,
            RULE,
            Some(3),
            Verdict::NotChecked,
            "no negotiated type other than the object's own to filter on",
        );
    };
    let mut request = resources_of(&object.uri, 1);
    request.scope = ContextScopeKind::Self_;
    request.context.data_object_types = vec![other.to_string()];
    match ask(client, seen, &request) {
        Err(why) => failed(ID, SECTION, RULE, Some(3), why),
        Ok(answer) => {
            let codes = codes_of(&answer);
            let (found, messages) = listed_in(&answer);
            let finished = answer.last().is_some_and(|d| d.last);
            let fine = codes.is_empty() && messages == 1 && finished && found.is_empty();
            Finding::new(
                ID,
                SECTION,
                RULE,
                Some(3),
                if fine { Verdict::Pass } else { Verdict::Fail },
                if fine {
                    format!(
                        "{} (scope self, filter {other}): one message, FIN, no resource",
                        object.uri
                    )
                } else if !codes.is_empty() {
                    format!(
                        "{} (scope self, filter {other}): an error instead: {}",
                        object.uri,
                        codes.iter().map(|c| named(*c)).collect::<Vec<_>>().join(", ")
                    )
                } else {
                    format!(
                        "{} (scope self, filter {other}): {messages} message(s), FIN {}, {} resource(s)",
                        object.uri,
                        if finished { "set" } else { "missing" },
                        found.len()
                    )
                },
            )
        }
    }
}

fn dataspace_scope<K: Session>(client: &mut K, seen: &mut Seen, space: &str) -> Finding {
    const ID: &str = "discovery.dataspace-scope";
    const SECTION: &str = "§8.2.2 §9.a";
    const RULE: &str = "When discovering a dataspace URI, the scope and depth fields MUST be ignored";
    let mut sets: Vec<BTreeSet<String>> = Vec::new();
    for (scope, depth) in [(ContextScopeKind::Targets, 1), (ContextScopeKind::Sources, 9)] {
        let mut request = resources_of(space, depth);
        request.scope = scope;
        match ask(client, seen, &request) {
            Err(why) => return failed(ID, SECTION, RULE, Some(3), why),
            Ok(answer) => {
                let codes = codes_of(&answer);
                if !codes.is_empty() {
                    let size = codes.contains(&EtpError::ERESPONSECOUNT_EXCEEDED.code());
                    return Finding::new(
                        ID,
                        SECTION,
                        RULE,
                        Some(3),
                        if size { Verdict::NotChecked } else { Verdict::Fail },
                        format!(
                            "{space} with scope {scope:?} and depth {depth}: refused ({})",
                            codes.iter().map(|c| named(*c)).collect::<Vec<_>>().join(", ")
                        ),
                    );
                }
                sets.push(listed_in(&answer).0.into_iter().map(|r| r.uri).collect());
            }
        }
    }
    let same = sets[0] == sets[1];
    Finding::new(
        ID,
        SECTION,
        RULE,
        Some(3),
        if same { Verdict::Pass } else { Verdict::Fail },
        if same {
            format!(
                "{space}: the same {} resource(s) for (targets, 1) and (sources, 9)",
                sets[0].len()
            )
        } else {
            format!(
                "{space}: (targets, 1) listed {} resource(s), (sources, 9) listed {}",
                sets[0].len(),
                sets[1].len()
            )
        },
    )
}

fn deleted_future<K: Session>(client: &mut K, seen: &mut Seen, space: &str) -> Finding {
    const ID: &str = "discovery.deleted.future";
    const SECTION: &str = "§8.2.1.2";
    const RULE: &str =
        "A deleteTimeFilter in the future MUST be answered with deletedResources empty and FIN set";
    let request = GetDeletedResources {
        dataspace_uri: space.to_string(),
        delete_time_filter: Some(now_micros() + 30 * 86_400 * 1_000_000),
        data_object_types: Vec::new(),
    };
    match ask(client, seen, &request) {
        Err(why) => failed(ID, SECTION, RULE, Some(3), why),
        Ok(answer) => {
            let codes = codes_of(&answer);
            let mut deleted = 0;
            let mut messages = 0;
            for delivery in &answer {
                if let Body::Message(Message::GetDeletedResourcesResponse(r)) = &delivery.body {
                    deleted += r.deleted_resources.len();
                    messages += 1;
                }
            }
            let finished = answer.last().is_some_and(|d| d.last);
            let fine = codes.is_empty() && messages > 0 && finished && deleted == 0;
            Finding::new(
                ID,
                SECTION,
                RULE,
                Some(3),
                if fine { Verdict::Pass } else { Verdict::Fail },
                if fine {
                    format!("{space}, filter 30 days ahead: no deleted resource, FIN set")
                } else if !codes.is_empty() {
                    format!(
                        "{space}, filter 30 days ahead: refused ({})",
                        codes.iter().map(|c| named(*c)).collect::<Vec<_>>().join(", ")
                    )
                } else {
                    format!(
                        "{space}, filter 30 days ahead: {deleted} deleted resource(s) in {messages} message(s), FIN {}",
                        if finished { "set" } else { "missing" }
                    )
                },
            )
        }
    }
}

fn deleted_retention<K: Session>(
    client: &mut K,
    seen: &mut Seen,
    negotiated: &Negotiated,
    space: &str,
) -> Finding {
    const ID: &str = "discovery.deleted.retention";
    const SECTION: &str = "§8.2.1.2";
    const RULE: &str = "A deleteTimeFilter older than the store's ChangeRetentionPeriod MUST be refused with ERETENTION_PERIOD_EXCEEDED (5001)";
    let retention = negotiated
        .theirs
        .long(names::CHANGE_RETENTION_PERIOD)
        .unwrap_or(DEFAULT_RETENTION_SECONDS)
        .max(1);
    // An hour beyond the retention: out of the window whatever the store's
    // rounding.
    let filter = now_micros().saturating_sub(retention.saturating_add(3_600).saturating_mul(1_000_000));
    if filter <= 0 {
        return Finding::new(
            ID,
            SECTION,
            RULE,
            Some(3),
            Verdict::NotChecked,
            format!(
                "the retention period ({retention} s) reaches back past the Unix epoch: no instant outside it"
            ),
        );
    }
    let request = GetDeletedResources {
        dataspace_uri: space.to_string(),
        delete_time_filter: Some(filter),
        data_object_types: Vec::new(),
    };
    let mut report = Report::default();
    expect_error(
        client,
        seen,
        &mut report,
        ID,
        SECTION,
        RULE,
        Some(3),
        &request,
        EtpError::ERETENTION_PERIOD_EXCEEDED,
    );
    let mut finding = report.findings.pop().expect("expect_error pushes one finding");
    finding.said = format!(
        "{} (ChangeRetentionPeriod {retention} s{}, filter one hour beyond it)",
        finding.said,
        if negotiated.theirs.long(names::CHANGE_RETENTION_PERIOD).is_some() {
            ", as announced"
        } else {
            ", the default: none announced"
        }
    );
    finding
}

// --- Timestamps -----------------------------------------------------------------------

/// What a stamp that is not microseconds looks like.
fn looks_like(value: i64) -> &'static str {
    if value > MICROS_FLOOR {
        "a date in the future"
    } else if value > 1_000_000_000_000 {
        "milliseconds"
    } else if value > 1_000_000_000 {
        "seconds"
    } else {
        "too small for any instant of this century"
    }
}

/// `timestamps.micros` - §3.12.5.1: a timestamp is microseconds from the
/// Unix epoch. Read on the stamps of the dataspaces and the resources
/// listed, and on the `currentDateTime` of the OpenSession; a zero is *not
/// stated* and is not judged.
pub fn timestamps_micros(spaces: &[Dataspace], resources: &[Resource], peer_time: i64) -> Finding {
    let mut stamps: Vec<(String, i64)> = Vec::new();
    for space in spaces {
        stamps.push((format!("{} storeCreated", space.uri), space.store_created));
        stamps.push((format!("{} storeLastWrite", space.uri), space.store_last_write));
    }
    for resource in resources {
        stamps.push((format!("{} storeCreated", resource.uri), resource.store_created));
        stamps.push((
            format!("{} storeLastWrite", resource.uri),
            resource.store_last_write,
        ));
    }
    stamps.push(("OpenSession currentDateTime".to_string(), peer_time));
    let stated: Vec<&(String, i64)> = stamps.iter().filter(|(_, value)| *value != 0).collect();
    let ceiling = now_micros() + MICROS_SLACK;
    let wrong: Vec<String> = stated
        .iter()
        .filter(|(_, value)| *value < MICROS_FLOOR || *value > ceiling)
        .map(|(what, value)| format!("{what} = {value} ({})", looks_like(*value)))
        .take(5)
        .collect();
    Finding::new(
        "timestamps.micros",
        "§3.12.5.1",
        "A timestamp MUST be timestamp-micros: microseconds from the Unix Epoch",
        None,
        if stated.is_empty() {
            Verdict::NotChecked
        } else if wrong.is_empty() {
            Verdict::Pass
        } else {
            Verdict::Fail
        },
        if stated.is_empty() {
            "no timestamp stated".to_string()
        } else if wrong.is_empty() {
            format!(
                "{} stamp(s), each between 2001 and now, in microseconds",
                stated.len()
            )
        } else {
            format!("not microseconds: {}", wrong.join("; "))
        },
    )
}

// --- Passive ---------------------------------------------------------------------------

/// Count what `deliveries` held, for [`exception_shape`]: the wire refuses a
/// `ProtocolException` that fills both `error` and `errors` before it is a
/// delivery, so each one counted here is whole.
pub(crate) fn count_exceptions(seen: &mut Seen, deliveries: &[Delivery]) {
    seen.exceptions += deliveries
        .iter()
        .filter(|d| matches!(&d.body, Body::Message(Message::ProtocolException(_))))
        .count();
}

/// Note a session event that says a `ProtocolException` filled both fields:
/// the wire refuses it and raises a fault, which is all the client sees.
pub fn note_event(seen: &mut Seen, event: &Event) {
    if let Event::Fault(incident) = event {
        let text = incident.message();
        if text.contains("populates both") {
            seen.malformed_exceptions.push(text);
        }
    }
}

/// `wire.exception-shape` - §3.7.2.1 §4.c: a ProtocolException fills `error`
/// or `errors`, never both. Passive: over every exception received in the
/// run, and every refusal the wire raised for one.
pub fn exception_shape(seen: &Seen, rest: bool) -> Finding {
    const ID: &str = "wire.exception-shape";
    const SECTION: &str = "§3.7.2.1 §4.c";
    const RULE: &str =
        "A ProtocolException MUST fill `error` or `errors`, and MUST NOT use both in the same message";
    if rest {
        return Finding::new(
            ID,
            SECTION,
            RULE,
            None,
            Verdict::NotApplicable,
            "REST: no ETP message travels",
        );
    }
    if !seen.malformed_exceptions.is_empty() {
        return Finding::new(
            ID,
            SECTION,
            RULE,
            None,
            Verdict::Fail,
            format!(
                "{} ProtocolException(s) filled both `error` and `errors`: {}",
                seen.malformed_exceptions.len(),
                seen.malformed_exceptions.join("; ")
            ),
        );
    }
    if seen.exceptions == 0 {
        return Finding::new(
            ID,
            SECTION,
            RULE,
            None,
            Verdict::NotChecked,
            "no ProtocolException was received",
        );
    }
    Finding::new(
        ID,
        SECTION,
        RULE,
        None,
        Verdict::Pass,
        format!(
            "{} ProtocolException(s) received, each with `error` or `errors`, never both",
            seen.exceptions
        ),
    )
}

/// `core.open-session.session-id.distinct` - §5.2.2: the server assigns a
/// unique id to each session. Two sessions of one run, whose ids are given
/// by label, must not share one.
pub fn session_ids_distinct(sessions: &[(&str, Uuid)]) -> Finding {
    const ID: &str = "core.open-session.session-id.distinct";
    const SECTION: &str = "§5.2.2";
    const RULE: &str =
        "A server MUST assign a unique ID (a UUID) to an ETP session: two sessions do not share one";
    if sessions.len() < 2 {
        return Finding::new(
            ID,
            SECTION,
            RULE,
            None,
            Verdict::NotChecked,
            "fewer than two sessions were opened",
        );
    }
    let mut shared = Vec::new();
    for (n, (first, a)) in sessions.iter().enumerate() {
        for (second, b) in &sessions[n + 1..] {
            if a == b {
                shared.push(format!("{first} and {second} both have {}", hex(a)));
            }
        }
    }
    Finding::new(
        ID,
        SECTION,
        RULE,
        None,
        if shared.is_empty() {
            Verdict::Pass
        } else {
            Verdict::Fail
        },
        if shared.is_empty() {
            format!(
                "{} sessions, {} different ids ({})",
                sessions.len(),
                sessions.len(),
                sessions
                    .iter()
                    .map(|(label, _)| *label)
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        } else {
            shared.join("; ")
        },
    )
}
