//! A store double for the checks of `certification_reads`: Discovery (3) and
//! Store (4) over three objects of one dataspace, with a knob per rule a
//! store can break without the session refusing it.
//!
//! As in the rest of this suite, each test turns one knob and reads the
//! finding that must go red; the double computes what it answers on its own
//! (the retention window, the type families it negotiated), never through
//! the code it judges. One test per check also shows it **passing** on the
//! conformant double - a check that cannot fail proves nothing, and one that
//! cannot pass is no use.

use std::collections::BTreeMap;

use energyml_core::identifiers::EtpUri;
use retp_avro::{Avro, Role};
use retp_client::memory::{ManualClock, MemoryTransport};
use retp_client::{Client, Settings, reading_client};
use retp_conformance::certification_reads::{exception_shape, note_event, run, session_ids_distinct};
use retp_conformance::{Report, Seen, Session, Verdict};
use retp_proto::connection::{Connection, Declined, Handled, Handler, Responder};
use retp_proto::negotiate::{Offer, ProtocolOffer};
use retp_proto::wire::{Body, Delivery, EtpError, Outgoing};
use retp_types::datatypes::object::{DataObject, Dataspace, DeletedResource, Resource};
use retp_types::datatypes::{SupportedDataObject, Uuid};
use retp_types::dispatch::Message;
use retp_types::protocol::core::ProtocolException;
use retp_types::protocol::discovery::{GetDeletedResourcesResponse, GetResourcesResponse};
use retp_types::protocol::store::GetDataObjectsResponse;

use super::{S, SPACE, T0, verdict};

/// What the double negotiates, unless a test says otherwise.
const TYPES: [&str; 2] = ["resqml20.*", "eml20.*"];

/// The three objects of the dataspace.
const OBJECTS: [&str; 3] = [
    "eml:///dataspace('demo')/resqml20.obj_GeneticBoundaryFeature(aa000000-0000-4000-8000-000000000001)",
    "eml:///dataspace('demo')/resqml20.obj_PointSetRepresentation(bb000000-0000-4000-8000-000000000002)",
    "eml:///dataspace('demo')/eml20.obj_EpcExternalPartReference(cc000000-0000-4000-8000-000000000003)",
];

/// The retention the double keeps its deletions for, in seconds - the
/// default of §3.3.2.2, which it does not announce.
const RETENTION: i64 = 86_400;

/// How the double may misbehave.
#[derive(Debug, Clone, Copy, Default)]
struct Knobs {
    /// A map with a malformed URI is answered with one terminating error,
    /// and the valid keys are lost with it.
    invalid_uri_ends_request: bool,
    /// A type that was not negotiated is ENOT_FOUND, as any absent object.
    unsupported_is_not_found: bool,
    /// GetResources on an absent object answers an empty array.
    absent_object_empty: bool,
    /// A dataObjectTypes filter on a type that was not negotiated answers an
    /// empty array.
    unsupported_filter_empty: bool,
    /// GetResources ignores dataObjectTypes.
    filter_ignored: bool,
    /// A filter that leaves nothing is answered with ENOT_FOUND.
    empty_is_an_error: bool,
    /// On a dataspace, scope `sources` lists nothing.
    scope_matters: bool,
    /// A deleteTimeFilter older than the retention is answered, empty.
    retention_ignored: bool,
    /// A deleteTimeFilter in the future lists a deleted resource.
    future_lists: bool,
    /// Timestamps are counted in milliseconds.
    millisecond_stamps: bool,
    /// An absent object is answered with a ProtocolException that fills both
    /// `error` and `errors`.
    both_fields: bool,
}

fn covered(qualified: &str) -> bool {
    TYPES.iter().any(|one| match one.strip_suffix('*') {
        Some(prefix) => qualified.starts_with(prefix),
        None => *one == qualified,
    })
}

fn stamps(knobs: Knobs) -> (i64, i64) {
    if knobs.millisecond_stamps {
        (T0 / 1000, (T0 + S) / 1000)
    } else {
        (T0, T0 + S)
    }
}

fn resource(uri: &str, knobs: Knobs) -> Resource {
    let (created, written) = stamps(knobs);
    Resource {
        uri: uri.to_string(),
        name: "an object".into(),
        store_created: created,
        store_last_write: written,
        ..Default::default()
    }
}

/// The dataspace as the double lists it.
fn fake_space(knobs: Knobs) -> Dataspace {
    let (created, written) = stamps(knobs);
    Dataspace {
        uri: SPACE.into(),
        path: "demo".into(),
        store_created: created,
        store_last_write: written,
        ..Default::default()
    }
}

/// The resources as the double lists them.
fn fake_resources(knobs: Knobs) -> Vec<Resource> {
    OBJECTS.iter().map(|uri| resource(uri, knobs)).collect()
}

struct ReadStore {
    protocol: i32,
    knobs: Knobs,
}

fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64
}

impl Handler for ReadStore {
    fn offer(&self) -> ProtocolOffer {
        ProtocolOffer::v12(self.protocol, Role::Store)
    }

    fn handle(&mut self, delivery: &Delivery, responder: &mut Responder<'_>) -> Result<Handled, Declined> {
        let Body::Message(message) = &delivery.body else {
            return Err(Declined("no private protocol".into()));
        };
        let knobs = self.knobs;
        match message {
            Message::GetResources(request) => {
                let uri = &request.context.uri;
                let types = &request.context.data_object_types;
                let answer = |responder: &mut Responder<'_>, resources: Vec<Resource>| {
                    let out = responder
                        .wire()
                        .respond(delivery, &GetResourcesResponse { resources })
                        .unwrap();
                    responder.send(out);
                };
                if let Some(bad) = types.iter().find(|t| !covered(t)) {
                    if knobs.unsupported_filter_empty {
                        answer(responder, Vec::new());
                    } else {
                        let out = responder.wire().refuse(
                            delivery,
                            &EtpError::EDATAOBJECTTYPE_NOTSUPPORTED.with_detail(bad.clone()),
                        );
                        responder.send(out);
                    }
                    return Ok(Handled::Answered);
                }
                let keep = |one: &str| {
                    types.is_empty() || EtpUri::qualified_type_of(one).is_some_and(|q| types.contains(&q))
                };
                let object = uri
                    .rsplit('/')
                    .next()
                    .is_some_and(|last| last.contains('(') && !last.starts_with("dataspace("));
                if object {
                    if !OBJECTS.contains(&uri.as_str()) {
                        if knobs.absent_object_empty {
                            answer(responder, Vec::new());
                        } else if knobs.both_fields {
                            let incident = EtpError::ENOT_FOUND.with_detail(uri.clone());
                            let refused = responder.wire().refuse(delivery, &incident);
                            let info = incident.error_info();
                            let both = ProtocolException {
                                error: Some(info.clone()),
                                errors: BTreeMap::from([("1".to_string(), info)]),
                            };
                            let mut bytes = refused.header.to_avro();
                            bytes.extend(both.to_avro());
                            responder.send(Outgoing {
                                header: refused.header,
                                bytes,
                            });
                        } else {
                            let out = responder
                                .wire()
                                .refuse(delivery, &EtpError::ENOT_FOUND.with_detail(uri.clone()));
                            responder.send(out);
                        }
                        return Ok(Handled::Answered);
                    }
                    // The object's graph is empty; scope `self` is the object.
                    let own: Vec<&str> = match request.scope {
                        retp_types::datatypes::object::ContextScopeKind::Self_ => vec![uri.as_str()],
                        _ => Vec::new(),
                    };
                    let listed: Vec<Resource> = own
                        .iter()
                        .copied()
                        .filter(|u| keep(*u))
                        .map(|u| resource(u, knobs))
                        .collect();
                    if listed.is_empty() && knobs.empty_is_an_error {
                        let out = responder
                            .wire()
                            .refuse(delivery, &EtpError::ENOT_FOUND.with_detail("nothing"));
                        responder.send(out);
                    } else {
                        answer(responder, listed);
                    }
                    return Ok(Handled::Answered);
                }
                if uri != SPACE && uri != "eml:///" {
                    let out = responder
                        .wire()
                        .refuse(delivery, &EtpError::ENOT_FOUND.with_detail(uri.clone()));
                    responder.send(out);
                    return Ok(Handled::Answered);
                }
                let everything: Vec<&str> = if knobs.scope_matters
                    && request.scope == retp_types::datatypes::object::ContextScopeKind::Sources
                {
                    Vec::new()
                } else {
                    OBJECTS.to_vec()
                };
                let listed: Vec<Resource> = everything
                    .iter()
                    .copied()
                    .filter(|one| knobs.filter_ignored || keep(*one))
                    .map(|u| resource(u, knobs))
                    .collect();
                answer(responder, listed);
            }
            Message::GetDeletedResources(request) => {
                let now = now_micros();
                let deleted = match request.delete_time_filter {
                    Some(filter) if filter < now - RETENTION * 1_000_000 && !knobs.retention_ignored => {
                        let out = responder.wire().refuse(
                            delivery,
                            &EtpError::ERETENTION_PERIOD_EXCEEDED.with_detail("older than the retention"),
                        );
                        responder.send(out);
                        return Ok(Handled::Answered);
                    }
                    Some(filter) if filter > now && knobs.future_lists => vec![DeletedResource {
                        uri: OBJECTS[0].to_string(),
                        deleted_time: now,
                        ..Default::default()
                    }],
                    _ => Vec::new(),
                };
                let out = responder
                    .wire()
                    .respond(
                        delivery,
                        &GetDeletedResourcesResponse {
                            deleted_resources: deleted,
                        },
                    )
                    .unwrap();
                responder.send(out);
            }
            Message::GetDataObjects(request) => {
                if knobs.invalid_uri_ends_request && request.uris.values().any(|u| !u.starts_with("eml:///"))
                {
                    let out = responder
                        .wire()
                        .refuse(delivery, &EtpError::EINVALID_URI.with_detail("a malformed URI"));
                    responder.send(out);
                    return Ok(Handled::Answered);
                }
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.uris.keys().cloned());
                let mut found = BTreeMap::new();
                for (key, uri) in &request.uris {
                    let qualified = EtpUri::qualified_type_of(uri);
                    if !uri.starts_with("eml:///") {
                        reply
                            .failed(key.clone(), &EtpError::EINVALID_URI.with_detail(uri.clone()))
                            .unwrap();
                    } else if qualified.as_deref().is_some_and(|q| !covered(q)) {
                        let error = if knobs.unsupported_is_not_found {
                            EtpError::ENOT_FOUND
                        } else {
                            EtpError::EDATAOBJECTTYPE_NOTSUPPORTED
                        };
                        reply
                            .failed(key.clone(), &error.with_detail(uri.clone()))
                            .unwrap();
                    } else if OBJECTS.contains(&uri.as_str()) {
                        reply.answered(key.clone()).unwrap();
                        found.insert(
                            key.clone(),
                            DataObject {
                                data: b"<x/>".to_vec(),
                                format: "xml".into(),
                                ..Default::default()
                            },
                        );
                    } else {
                        reply
                            .failed(key.clone(), &EtpError::ENOT_FOUND.with_detail(uri.clone()))
                            .unwrap();
                    }
                }
                let out = responder
                    .wire()
                    .last(&mut reply, &GetDataObjectsResponse { data_objects: found })
                    .unwrap();
                responder.send_all(out);
            }
            _ => return Err(Declined("not served".into())),
        }
        Ok(Handled::Answered)
    }
}

/// A session with the double, which negotiates `types`, and gives `id` to the session.
fn session(knobs: Knobs, types: &[&str], id: Uuid) -> Client<MemoryTransport, ManualClock> {
    let mut offer = Offer::new("a fake store", "0.1", Uuid([2; 16]));
    offer.data_objects = types
        .iter()
        .map(|t| SupportedDataObject {
            qualified_type: t.to_string(),
            data_object_capabilities: BTreeMap::new(),
        })
        .collect();
    let handlers: Vec<Box<dyn Handler>> = [3, 4]
        .iter()
        .map(|p| Box::new(ReadStore { protocol: *p, knobs }) as Box<dyn Handler>)
        .collect();
    let server = Connection::server(offer, handlers, None, id, T0).unwrap();
    let clock = ManualClock::new(T0);
    let wanted: Vec<String> = types.iter().map(|t| t.to_string()).collect();
    let (offer, handlers) = reading_client("the suite's tests", "0.1", Uuid([1; 16]), &wanted);
    Client::open(
        MemoryTransport::new(server, clock.clone()),
        clock,
        offer,
        handlers,
        None,
        Settings::default(),
    )
    .unwrap()
}

/// The checks of `certification_reads`, then what `run_with` does at the end
/// of a run for the passive one.
fn reads(knobs: Knobs, types: &[&str]) -> Report {
    let mut client = session(knobs, types, Uuid([0xAB; 16]));
    let spaces = vec![fake_space(knobs)];
    let resources = fake_resources(knobs);
    let mut seen = Seen::default();
    let mut report = Report::default();
    run(
        &mut client,
        &mut seen,
        &mut report,
        Some(SPACE),
        &spaces,
        &resources,
    );
    for event in client.unsolicited() {
        note_event(&mut seen, &event);
    }
    report.findings.push(exception_shape(&seen, false));
    let _ = client.close("done");
    report
}

/// Every check of the module, by id.
const IDS: [&str; 11] = [
    "store.get.invalid-uri",
    "store.get.unsupported-type",
    "discovery.object-not-found",
    "discovery.type-filter.unsupported",
    "discovery.type-filter",
    "discovery.empty",
    "discovery.dataspace-scope",
    "discovery.deleted.future",
    "discovery.deleted.retention",
    "timestamps.micros",
    "wire.exception-shape",
];

/// A store that follows the rules passes every check - which is the half of
/// each test below that says the check can pass at all.
/// Break: make any check's `Verdict::Pass` branch unreachable - this test
/// names it.
#[test]
fn a_conformant_store_passes_the_certification_reads() {
    let report = reads(Knobs::default(), &TYPES);
    for id in IDS {
        assert_eq!(verdict(&report, id), Verdict::Pass, "{id}: {report}");
    }
}

/// §9.2.1.1 §3 and §3.7.3 §4: the error of a bad key is keyed, and the good
/// keys are still returned.
/// Break: in `invalid_uri_in_map`, drop the `key 1` test.
#[test]
fn a_malformed_uri_that_ends_the_whole_request_is_a_failure() {
    let report = reads(
        Knobs {
            invalid_uri_ends_request: true,
            ..Default::default()
        },
        &TYPES,
    );
    assert_eq!(
        verdict(&report, "store.get.invalid-uri"),
        Verdict::Fail,
        "{report}"
    );
}

/// §5.2.2: the code of a type the session did not negotiate is 16, not 11.
/// Break: in `unsupported_type`, accept ENOT_FOUND.
#[test]
fn a_type_not_negotiated_answered_not_found_is_a_failure() {
    let report = reads(
        Knobs {
            unsupported_is_not_found: true,
            ..Default::default()
        },
        &TYPES,
    );
    assert_eq!(
        verdict(&report, "store.get.unsupported-type"),
        Verdict::Fail,
        "{report}"
    );
}

/// §8.2.1: an object that is not there is ENOT_FOUND, not an empty listing.
#[test]
fn an_absent_object_listed_as_empty_is_a_failure() {
    let report = reads(
        Knobs {
            absent_object_empty: true,
            ..Default::default()
        },
        &TYPES,
    );
    assert_eq!(
        verdict(&report, "discovery.object-not-found"),
        Verdict::Fail,
        "{report}"
    );
}

/// §8.2.2: a filter on a type that was not negotiated is refused with 16.
#[test]
fn a_filter_on_a_type_not_negotiated_answered_empty_is_a_failure() {
    let report = reads(
        Knobs {
            unsupported_filter_empty: true,
            ..Default::default()
        },
        &TYPES,
    );
    assert_eq!(
        verdict(&report, "discovery.type-filter.unsupported"),
        Verdict::Fail,
        "{report}"
    );
}

/// §8.2.1.1 §1.b: a filter that is ignored lists objects of other types.
#[test]
fn a_type_filter_that_is_ignored_is_a_failure() {
    let report = reads(
        Knobs {
            filter_ignored: true,
            ..Default::default()
        },
        &TYPES,
    );
    assert_eq!(
        verdict(&report, "discovery.type-filter"),
        Verdict::Fail,
        "{report}"
    );
}

/// §8.2.1: nothing found is an empty answer, not an error.
#[test]
fn nothing_found_answered_with_an_error_is_a_failure() {
    let report = reads(
        Knobs {
            empty_is_an_error: true,
            ..Default::default()
        },
        &TYPES,
    );
    assert_eq!(verdict(&report, "discovery.empty"), Verdict::Fail, "{report}");
}

/// §8.2.2 §9.a: the scope of a dataspace listing is ignored.
#[test]
fn a_scope_that_changes_what_a_dataspace_lists_is_a_failure() {
    let report = reads(
        Knobs {
            scope_matters: true,
            ..Default::default()
        },
        &TYPES,
    );
    assert_eq!(
        verdict(&report, "discovery.dataspace-scope"),
        Verdict::Fail,
        "{report}"
    );
}

/// §8.2.1.2: a window older than the retention is 5001.
#[test]
fn a_deleted_window_older_than_the_retention_answered_is_a_failure() {
    let report = reads(
        Knobs {
            retention_ignored: true,
            ..Default::default()
        },
        &TYPES,
    );
    assert_eq!(
        verdict(&report, "discovery.deleted.retention"),
        Verdict::Fail,
        "{report}"
    );
}

/// §8.2.1.2: nothing was deleted after a date in the future.
#[test]
fn a_deleted_window_in_the_future_that_lists_something_is_a_failure() {
    let report = reads(
        Knobs {
            future_lists: true,
            ..Default::default()
        },
        &TYPES,
    );
    assert_eq!(
        verdict(&report, "discovery.deleted.future"),
        Verdict::Fail,
        "{report}"
    );
}

/// §3.12.5.1: microseconds, not milliseconds.
#[test]
fn timestamps_in_milliseconds_are_a_failure() {
    let report = reads(
        Knobs {
            millisecond_stamps: true,
            ..Default::default()
        },
        &TYPES,
    );
    assert_eq!(verdict(&report, "timestamps.micros"), Verdict::Fail, "{report}");
}

/// §3.7.2.1 §4.c: an exception with both fields is refused by the wire and
/// reaches the checker as a fault, which the check reads.
#[test]
fn an_exception_with_both_error_and_errors_is_a_failure() {
    let report = reads(
        Knobs {
            both_fields: true,
            ..Default::default()
        },
        &TYPES,
    );
    assert_eq!(
        verdict(&report, "wire.exception-shape"),
        Verdict::Fail,
        "{report}"
    );
}

/// Without a single exception there is nothing to judge.
#[test]
fn without_any_exception_the_shape_is_not_checked() {
    assert_eq!(
        exception_shape(&Seen::default(), false).verdict,
        Verdict::NotChecked
    );
    assert_eq!(
        exception_shape(&Seen::default(), true).verdict,
        Verdict::NotApplicable
    );
}

/// §5.2.2: two sessions with one id are a failure; two ids are not.
#[test]
fn two_sessions_with_the_same_id_are_a_failure() {
    let ids = |a: Uuid, b: Uuid| {
        let first = session(Knobs::default(), &TYPES, a);
        let second = session(Knobs::default(), &TYPES, b);
        let found = session_ids_distinct(&[
            ("the first", first.session().session_id),
            ("the second", second.session().session_id),
        ]);
        let _ = first.close("done");
        let _ = second.close("done");
        found
    };
    assert_eq!(ids(Uuid([1; 16]), Uuid([2; 16])).verdict, Verdict::Pass);
    assert_eq!(ids(Uuid([3; 16]), Uuid([3; 16])).verdict, Verdict::Fail);
    assert_eq!(
        session_ids_distinct(&[("only", Uuid([1; 16]))]).verdict,
        Verdict::NotChecked
    );
}

/// When every type is covered by a negotiated wildcard, there is no type to
/// ask for that the session did not agree: both checks say so, and do not pass.
#[test]
fn when_every_type_is_negotiated_the_unsupported_type_checks_are_not_checked() {
    let every = [
        "eml20.*",
        "eml21.*",
        "eml22.*",
        "eml23.*",
        "resqml20.*",
        "resqml22.*",
        "witsml20.*",
        "witsml21.*",
        "prodml20.*",
        "prodml22.*",
        "prodml23.*",
    ];
    let report = reads(Knobs::default(), &every);
    for id in ["store.get.unsupported-type", "discovery.type-filter.unsupported"] {
        assert_eq!(verdict(&report, id), Verdict::NotChecked, "{id}: {report}");
    }
}
