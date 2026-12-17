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

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use retp_avro::{Avro, EtpMessage, Reader, Role, Writer};
use retp_client::memory::{ManualClock, MemoryTransport};
use retp_client::{Client, Settings, Transport, TransportError, writing_client};
use retp_conformance::certification_writes::authorize_checks;
use retp_conformance::checks::run;
use retp_conformance::{Finding, Options, Report, Verdict};
use retp_proto::connection::{Authorization, Connection, Handler, Responder};
use retp_proto::negotiate::{Offer, ProtocolOffer, v12};
use retp_proto::wire::{Delivery, EtpError};
use retp_types::datatypes::object::{DeletedResource, PutResponse, Resource};
use retp_types::datatypes::{
    ArrayOfString, DataValue, DataValueItem, MessageHeader, SupportedDataObject, SupportedProtocol, Uuid,
};
use retp_types::dispatch::Message;
use retp_types::protocol::core::{OpenSession, ProtocolException};
use retp_types::protocol::discovery::{
    GetDeletedResources, GetDeletedResourcesResponse, GetResources, GetResourcesResponse,
};
use retp_types::protocol::store::{
    DeleteDataObjects, DeleteDataObjectsResponse, PutDataObjects, PutDataObjectsResponse,
};

use super::{DEFAULT, Knobs, Made, Open, S, Store, T0, apply, space_of, verdict};

/// What a store can break about the writes, without the session refusing it.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Writes {
    /// A put that holds a malformed URI writes that object too.
    accepts_malformed_put: bool,
    /// A put that holds a malformed URI refuses every key of it.
    refuses_mixed_put: bool,
    /// The PutResponse of a plain object names a contained object.
    put_response_not_empty: bool,
    /// The store rewrites the LastUpdate it was given.
    rewrites_last_update: bool,
    /// A put of an object that exists is acknowledged, and changes nothing.
    loses_upsert: bool,
    /// An upsert leaves storeLastWrite where it was.
    freezes_last_write: bool,
    /// An object is created with storeLastWrite a second after storeCreated.
    unequal_creation_stamps: bool,
    /// A delete of what is not there is a success.
    delete_absent_succeeds: bool,
    /// A delete of a malformed URI is ENOT_FOUND.
    malformed_delete_not_found: bool,
    /// What is deleted is not listed by GetDeletedResources.
    forgets_tombstones: bool,
    /// GetDeletedResources of a URI that is not a dataspace's is answered.
    lenient_deleted_uri: bool,
}

thread_local! {
    static BUTTONS: Cell<Writes> = Cell::new(Writes::default());
    /// `(storeCreated, storeLastWrite)` of the objects put, by URI.
    static STAMPS: RefCell<BTreeMap<String, (i64, i64)>> = const { RefCell::new(BTreeMap::new()) };
    /// `(dataspace, uri, when)` of the objects deleted.
    static TOMBS: RefCell<Vec<(String, String, i64)>> = const { RefCell::new(Vec::new()) };
    static TICK: Cell<i64> = const { Cell::new(0) };
}

/// Puts the buttons back when the test is done: a test thread may be reused.
struct Pressed;

impl Drop for Pressed {
    fn drop(&mut self) {
        BUTTONS.with(|buttons| buttons.set(Writes::default()));
    }
}

fn press(writes: Writes) -> Pressed {
    BUTTONS.with(|buttons| buttons.set(writes));
    STAMPS.with(|stamps| stamps.borrow_mut().clear());
    TOMBS.with(|tombs| tombs.borrow_mut().clear());
    Pressed
}

/// A moment later than any before it, in the store's own time.
fn tick() -> i64 {
    TICK.with(|tick| {
        let next = tick.get() + 1;
        tick.set(next);
        T0 + next * S
    })
}

/// Whether the URI is one the store may take: what starts with `eml:///`.
fn valid(uri: &str) -> bool {
    uri.starts_with("eml:///")
}

/// What the store does about a request, when a button is pressed - or notes
/// what it will do. `true` when the answer was sent.
pub(super) fn serve(
    store: &Store,
    delivery: &Delivery,
    message: &Message,
    responder: &mut Responder<'_>,
) -> bool {
    let buttons = BUTTONS.with(Cell::get);
    match message {
        Message::PutDataObjects(request) => put(store, buttons, delivery, request, responder),
        Message::DeleteDataObjects(request) => remove(store, buttons, delivery, request, responder),
        Message::GetResources(request) => list(store, delivery, request, responder),
        Message::GetDeletedResources(request) => tombstones(store, buttons, delivery, request, responder),
        _ => false,
    }
}

/// Note the timestamps of an object just put.
fn stamp(store: &Store, buttons: Writes, uri: &str, existed: bool) {
    let now = tick();
    STAMPS.with(|stamps| {
        let mut stamps = stamps.borrow_mut();
        let entry = match (existed, stamps.get(uri).copied()) {
            (true, Some((created, last))) => (created, if buttons.freezes_last_write { last } else { now }),
            _ => (
                now,
                if store.knobs.clock_backwards {
                    now - S
                } else if buttons.unequal_creation_stamps {
                    now + S
                } else {
                    now
                },
            ),
        };
        stamps.insert(uri.to_string(), entry);
    });
}

fn put(
    store: &Store,
    buttons: Writes,
    delivery: &Delivery,
    request: &PutDataObjects,
    responder: &mut Responder<'_>,
) -> bool {
    let in_transaction = store.open.lock().unwrap().uuid.is_some();
    let invalid = request
        .data_objects
        .values()
        .any(|object| !valid(&object.resource.uri));
    let own =
        invalid || buttons.put_response_not_empty || buttons.loses_upsert || buttons.rewrites_last_update;
    if in_transaction || !own {
        // The arms put it; here is only when.
        if !in_transaction {
            let made = store.made.lock().unwrap();
            for object in request.data_objects.values() {
                let uri = &object.resource.uri;
                if let Some(held) = made.get(&space_of(uri)) {
                    stamp(store, buttons, uri, held.contains_key(uri));
                }
            }
        }
        return false;
    }
    let mut reply = responder
        .wire()
        .begin_response(delivery)
        .for_keys(request.data_objects.keys().cloned());
    let mut success = BTreeMap::new();
    let mut made = store.made.lock().unwrap();
    for (key, object) in &request.data_objects {
        let uri = object.resource.uri.clone();
        if invalid && buttons.refuses_mixed_put {
            reply
                .failed(
                    key.clone(),
                    &EtpError::EREQUEST_DENIED.with_detail("one key is malformed: nothing is written"),
                )
                .unwrap();
            continue;
        }
        if !valid(&uri) && !buttons.accepts_malformed_put {
            reply
                .failed(key.clone(), &EtpError::EINVALID_URI.with_detail(uri.clone()))
                .unwrap();
            continue;
        }
        let existed = made
            .get(&space_of(&uri))
            .is_some_and(|held| held.contains_key(&uri));
        let response = if buttons.put_response_not_empty {
            PutResponse {
                created_contained_object_uris: vec![format!("{uri}/child")],
                ..Default::default()
            }
        } else {
            PutResponse::default()
        };
        if existed && buttons.loses_upsert {
            reply.answered(key.clone()).unwrap();
            success.insert(key.clone(), response);
            continue;
        }
        let mut object = object.clone();
        if buttons.rewrites_last_update {
            object.data = String::from_utf8_lossy(&object.data)
                .replace("2026-09-18T00:00:00Z", "2030-01-01T00:00:00Z")
                .into_bytes();
        }
        if apply(&mut made, &uri, &object) {
            stamp(store, buttons, &uri, existed);
            reply.answered(key.clone()).unwrap();
            success.insert(key.clone(), response);
        } else {
            reply
                .failed(
                    key.clone(),
                    &EtpError::ENOT_FOUND.with_detail(format!("{uri}: no such dataspace")),
                )
                .unwrap();
        }
    }
    drop(made);
    let out = responder
        .wire()
        .last(&mut reply, &PutDataObjectsResponse { success })
        .unwrap();
    responder.send_all(out);
    true
}

fn note_deleted(uri: &str) {
    let when = tick();
    TOMBS.with(|tombs| tombs.borrow_mut().push((space_of(uri), uri.to_string(), when)));
}

fn remove(
    store: &Store,
    buttons: Writes,
    delivery: &Delivery,
    request: &DeleteDataObjects,
    responder: &mut Responder<'_>,
) -> bool {
    let invalid = request.uris.values().any(|uri| !valid(uri));
    if !invalid && !buttons.delete_absent_succeeds {
        // The arms delete it; here is only what will be gone.
        if !buttons.forgets_tombstones {
            let made = store.made.lock().unwrap();
            for uri in request.uris.values() {
                if made.values().any(|held| held.contains_key(uri)) {
                    note_deleted(uri);
                }
            }
        }
        return false;
    }
    let mut reply = responder
        .wire()
        .begin_response(delivery)
        .for_keys(request.uris.keys().cloned());
    let mut deleted_uris = BTreeMap::new();
    let mut made = store.made.lock().unwrap();
    for (key, uri) in &request.uris {
        if !valid(uri) {
            let code = if buttons.malformed_delete_not_found {
                EtpError::ENOT_FOUND
            } else {
                EtpError::EINVALID_URI
            };
            reply.failed(key.clone(), &code.with_detail(uri.clone())).unwrap();
            continue;
        }
        let mut gone = false;
        for held in made.values_mut() {
            gone |= held.remove(uri).is_some();
        }
        if gone {
            if !buttons.forgets_tombstones {
                note_deleted(uri);
            }
            reply.answered(key.clone()).unwrap();
            deleted_uris.insert(
                key.clone(),
                ArrayOfString {
                    values: vec![uri.clone()],
                },
            );
        } else if buttons.delete_absent_succeeds {
            reply.answered(key.clone()).unwrap();
            deleted_uris.insert(key.clone(), ArrayOfString { values: Vec::new() });
        } else {
            reply
                .failed(key.clone(), &EtpError::ENOT_FOUND.with_detail(uri.clone()))
                .unwrap();
        }
    }
    drop(made);
    let out = responder
        .wire()
        .last(&mut reply, &DeleteDataObjectsResponse { deleted_uris })
        .unwrap();
    responder.send_all(out);
    true
}

/// The listing of a dataspace the suite made, each object with the
/// timestamps it was given when it was put.
fn list(store: &Store, delivery: &Delivery, request: &GetResources, responder: &mut Responder<'_>) -> bool {
    let uri = &request.context.uri;
    if uri == DEFAULT || (store.knobs.cannot_read_null_filter && request.active_status_filter.is_none()) {
        return false;
    }
    let made = store.made.lock().unwrap();
    let Some(held) = made.get(uri.as_str()) else {
        return false;
    };
    let fallback = store.stamps();
    let resources: Vec<Resource> = STAMPS.with(|stamps| {
        let stamps = stamps.borrow();
        held.keys()
            .map(|key| {
                let (created, written) = stamps.get(key).copied().unwrap_or(fallback);
                Resource {
                    uri: if store.knobs.misspelt_uris {
                        key.replace("eml:///", "etp://")
                    } else {
                        key.clone()
                    },
                    name: "made".into(),
                    store_created: created,
                    store_last_write: written,
                    ..Default::default()
                }
            })
            .collect()
    });
    drop(made);
    let out = responder
        .wire()
        .respond(delivery, &GetResourcesResponse { resources })
        .unwrap();
    responder.send(out);
    true
}

fn tombstones(
    store: &Store,
    buttons: Writes,
    delivery: &Delivery,
    request: &GetDeletedResources,
    responder: &mut Responder<'_>,
) -> bool {
    let space = &request.dataspace_uri;
    if !valid(space) && !buttons.lenient_deleted_uri {
        let out = responder
            .wire()
            .refuse(delivery, &EtpError::EINVALID_URI.with_detail(space.clone()));
        responder.send(out);
        return true;
    }
    if store.knobs.refuses_deleted {
        return false;
    }
    let deleted_resources: Vec<DeletedResource> = TOMBS.with(|tombs| {
        tombs
            .borrow()
            .iter()
            .filter(|(of, _, at)| of == space && request.delete_time_filter.is_none_or(|from| *at >= from))
            .map(|(_, uri, at)| DeletedResource {
                uri: uri.clone(),
                deleted_time: *at,
                custom_data: BTreeMap::new(),
            })
            .collect()
    });
    if deleted_resources.is_empty() {
        return false;
    }
    let out = responder
        .wire()
        .respond(delivery, &GetDeletedResourcesResponse { deleted_resources })
        .unwrap();
    responder.send(out);
    true
}

// ===========================================================================
// The writes
// ===========================================================================

fn with(buttons: Writes) -> Report {
    let _pressed = press(buttons);
    super::report(Knobs::default(), true)
}

const WRITES: [&str; 6] = [
    "write.object.put-response",
    "write.object.round-trip",
    "write.object.upsert",
    "write.object.put.mixed",
    "write.object.delete.errors",
    "discovery.deleted.lists-deleted",
];

/// Every check passes on a store that follows the rules, and the one that is
/// red after a button is the button's: the others stay green.
fn only_red(report: &Report, red: &str) {
    for id in WRITES {
        let expected = if id == red { Verdict::Fail } else { Verdict::Pass };
        assert_eq!(verdict(report, id), expected, "{id}: {report}");
    }
}

#[test]
fn a_conformant_store_passes_the_writes_of_the_certification_suite() {
    let report = with(Writes::default());
    assert!(!report.has_failures(), "{report}");
    for id in WRITES {
        assert_eq!(verdict(&report, id), Verdict::Pass, "{id}: {report}");
    }
    for id in ["write.object.timestamps", "discovery.deleted.invalid-uri"] {
        assert_eq!(verdict(&report, id), Verdict::Pass, "{id}: {report}");
    }
}

#[test]
fn a_put_response_that_names_a_contained_object_is_a_failure() {
    let report = with(Writes {
        put_response_not_empty: true,
        ..Default::default()
    });
    only_red(&report, "write.object.put-response");
}

#[test]
fn a_last_update_the_store_rewrites_is_a_failure() {
    let report = with(Writes {
        rewrites_last_update: true,
        ..Default::default()
    });
    only_red(&report, "write.object.round-trip");
    let said = &report
        .findings
        .iter()
        .find(|one| one.id == "write.object.round-trip")
        .unwrap()
        .said;
    assert!(said.contains("LastUpdate"), "{said}");
}

#[test]
fn an_upsert_the_store_loses_is_a_failure() {
    let report = with(Writes {
        loses_upsert: true,
        ..Default::default()
    });
    assert_eq!(verdict(&report, "write.object.upsert"), Verdict::Fail, "{report}");
}

#[test]
fn an_upsert_that_leaves_the_last_write_where_it_was_is_a_failure() {
    let report = with(Writes {
        freezes_last_write: true,
        ..Default::default()
    });
    only_red(&report, "write.object.upsert");
}

#[test]
fn a_put_that_writes_a_malformed_uri_is_a_failure() {
    let report = with(Writes {
        accepts_malformed_put: true,
        ..Default::default()
    });
    assert_eq!(
        verdict(&report, "write.object.put.mixed"),
        Verdict::Fail,
        "{report}"
    );
}

#[test]
fn a_put_that_refuses_the_valid_objects_with_the_malformed_one_is_a_failure() {
    let report = with(Writes {
        refuses_mixed_put: true,
        ..Default::default()
    });
    assert_eq!(
        verdict(&report, "write.object.put.mixed"),
        Verdict::Fail,
        "{report}"
    );
}

#[test]
fn a_delete_of_what_is_not_there_that_succeeds_is_a_failure() {
    let report = with(Writes {
        delete_absent_succeeds: true,
        ..Default::default()
    });
    only_red(&report, "write.object.delete.errors");
}

#[test]
fn a_delete_of_a_malformed_uri_that_is_not_found_is_a_failure() {
    let report = with(Writes {
        malformed_delete_not_found: true,
        ..Default::default()
    });
    only_red(&report, "write.object.delete.errors");
}

#[test]
fn a_deleted_object_that_is_not_listed_as_deleted_is_a_failure() {
    let report = with(Writes {
        forgets_tombstones: true,
        ..Default::default()
    });
    only_red(&report, "discovery.deleted.lists-deleted");
}

/// The suite's own defects: a creation with two timestamps passed `>=`.
#[test]
fn an_object_created_with_two_timestamps_is_a_failure() {
    let report = with(Writes {
        unequal_creation_stamps: true,
        ..Default::default()
    });
    assert_eq!(
        verdict(&report, "write.object.timestamps"),
        Verdict::Fail,
        "{report}"
    );
}

#[test]
fn deleted_resources_of_a_uri_that_is_not_a_dataspace_is_a_failure_when_answered() {
    let report = with(Writes {
        lenient_deleted_uri: true,
        ..Default::default()
    });
    assert_eq!(
        verdict(&report, "discovery.deleted.invalid-uri"),
        Verdict::Fail,
        "{report}"
    );
}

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
// What the OpenSession said, and the client took as meant
// ===========================================================================

/// A full run against the store, with the OpenSession changed on its way.
fn opened_with(change: impl FnMut(&mut OpenSession) + Send + 'static) -> Report {
    let mut change = change;
    let mut offer = Offer::new("a fake store", "0.1", Uuid([2; 16]));
    offer.data_objects = data_objects();
    let made: Made = Arc::new(Mutex::new(
        [(DEFAULT.to_string(), BTreeMap::new())].into_iter().collect(),
    ));
    let open = Arc::new(Mutex::new(Open::default()));
    let arrays = Arc::new(Mutex::new(BTreeMap::new()));
    let handlers: Vec<Box<dyn Handler>> = [3, 4, 9, 18, 24, 25]
        .iter()
        .map(|p| {
            Box::new(Store {
                protocol: *p,
                knobs: Knobs::default(),
                made: Arc::clone(&made),
                open: Arc::clone(&open),
                arrays: Arc::clone(&arrays),
            }) as Box<dyn Handler>
        })
        .collect();
    let server = Connection::server(offer, handlers, None, Uuid([0xAB; 16]), T0).unwrap();
    let clock = ManualClock::new(T0);
    let (offer, handlers) = writing_client(
        "the suite's tests",
        "0.1",
        Uuid([1; 16]),
        &["resqml20.*".to_string(), "eml20.*".to_string()],
    );
    let transport = Rewriting {
        inner: MemoryTransport::new(server, clock.clone()),
        rewrite: Box::new(move |bytes: Vec<u8>| {
            let touched = retouch::<OpenSession>(&bytes, &mut change);
            Some(touched.unwrap_or(bytes))
        }),
    };
    let mut client = Client::open(transport, clock, offer, handlers, None, Settings::default()).unwrap();
    let report = run(&mut client, &Options::default(), "memory://fake");
    client.close("done").unwrap();
    report
}

fn entry(protocol: i32, role: &str) -> SupportedProtocol {
    SupportedProtocol {
        protocol,
        protocol_version: v12(),
        role: role.into(),
        protocol_capabilities: BTreeMap::new(),
    }
}

fn absent(report: &Report, id: &str) -> bool {
    report.findings.iter().all(|one| one.id != id)
}

fn said(report: &Report, id: &str) -> String {
    report
        .findings
        .iter()
        .find(|one| one.id == id)
        .unwrap()
        .said
        .clone()
}

#[test]
fn a_conformant_open_session_has_none_of_the_open_session_failures() {
    let report = opened_with(|_| {});
    for id in [
        "core.open-session.core-listed",
        "core.open-session.unrequested-protocol",
        "core.open-session.role-changed",
        "core.open-session.duplicate-protocol",
    ] {
        assert!(absent(&report, id), "{id}: {report}");
    }
    assert_eq!(
        verdict(&report, "core.open-session.change-propagation-period"),
        Verdict::NotChecked,
        "{report}"
    );
}

/// The MUST NOT of §5.3.2 (p. 118): Core is not listed. The client tolerates
/// it, and the report says so: a failure.
#[test]
fn a_core_listed_in_the_open_session_is_a_failure_the_client_tolerated() {
    let report = opened_with(|open| open.supported_protocols.push(entry(0, "server")));
    assert_eq!(
        verdict(&report, "core.open-session.core-listed"),
        Verdict::Fail,
        "{report}"
    );
    assert!(
        said(&report, "core.open-session.core-listed").contains("tolerates"),
        "{report}"
    );
    // And the session went on: the rest of the run was made.
    assert_eq!(verdict(&report, "core.ping-pong"), Verdict::Pass, "{report}");
}

#[test]
fn a_protocol_that_was_not_requested_is_a_failure_the_client_tolerated() {
    let report = opened_with(|open| open.supported_protocols.push(entry(12, "store")));
    assert_eq!(
        verdict(&report, "core.open-session.unrequested-protocol"),
        Verdict::Fail,
        "{report}"
    );
    assert_eq!(verdict(&report, "core.ping-pong"), Verdict::Pass, "{report}");
}

#[test]
fn a_changed_role_is_a_failure_the_client_tolerated() {
    let report = opened_with(|open| {
        for one in open
            .supported_protocols
            .iter_mut()
            .filter(|one| one.protocol == 3)
        {
            one.role = "producer".into();
        }
    });
    assert_eq!(
        verdict(&report, "core.open-session.role-changed"),
        Verdict::Fail,
        "{report}"
    );
    assert_eq!(verdict(&report, "core.ping-pong"), Verdict::Pass, "{report}");
}

/// A protocol listed twice is overwritten without a word by the negotiation:
/// now said, and tolerated (the rule is written for the RequestSession).
#[test]
fn a_protocol_listed_twice_is_said_and_tolerated() {
    let report = opened_with(|open| {
        let twice = open
            .supported_protocols
            .iter()
            .find(|one| one.protocol == 3)
            .cloned();
        open.supported_protocols.extend(twice);
    });
    assert_eq!(
        verdict(&report, "core.open-session.duplicate-protocol"),
        Verdict::Tolerated,
        "{report}"
    );
    assert_eq!(verdict(&report, "core.ping-pong"), Verdict::Pass, "{report}");
}

fn announcing(seconds: i64) -> Report {
    opened_with(move |open| {
        open.endpoint_capabilities.insert(
            "ChangePropagationPeriod".into(),
            DataValue {
                item: DataValueItem::Long(seconds),
            },
        );
    })
}

#[test]
fn a_change_propagation_period_out_of_its_bounds_is_a_failure() {
    for seconds in [0, 601, 3_600] {
        let report = announcing(seconds);
        assert_eq!(
            verdict(&report, "core.open-session.change-propagation-period"),
            Verdict::Fail,
            "{seconds}: {report}"
        );
    }
    for seconds in [1, 5, 600] {
        let report = announcing(seconds);
        assert_eq!(
            verdict(&report, "core.open-session.change-propagation-period"),
            Verdict::Pass,
            "{seconds}: {report}"
        );
    }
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
            Some(
                Box::new(|_: &str, _: i64| Authorization::Granted { expires_at: None })
                    as Box<dyn retp_proto::connection::Authorizer>,
            )
        },
        untouched,
        Some(challenge()),
    );
    assert_eq!(
        found(&findings, "core.authorize.bad-token").verdict,
        Verdict::Fail,
        "{findings:?}"
    );
    // It still refuses a RequestSession sent with no Authorize at all.
    assert_eq!(
        found(&findings, "core.authorize.required").verdict,
        Verdict::Pass,
        "{findings:?}"
    );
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
    assert_eq!(
        found(&findings, "core.authorize.challenges").verdict,
        Verdict::Fail,
        "{findings:?}"
    );
    assert!(
        found(&findings, "core.authorize.challenges")
            .said
            .contains("somewhere else"),
        "{findings:?}"
    );
    // The same challenges, said in another order, are the same information.
    let two = ["Bearer realm=\"a\"".to_string(), "Basic realm=\"b\"".to_string()];
    let reversed: Vec<String> = two.iter().rev().cloned().collect();
    let findings = authorizing(
        || {
            picky(vec![
                "Bearer realm=\"a\"".to_string(),
                "Basic realm=\"b\"".to_string(),
            ])
        },
        untouched,
        Some(reversed),
    );
    assert_eq!(
        found(&findings, "core.authorize.challenges").verdict,
        Verdict::Pass,
        "{findings:?}"
    );
}

/// The specification writes 28 in §5.2.1.1 and 27 in its table of codes: 28 is
/// tolerated, and the finding says why.
#[test]
fn the_code_the_text_prints_is_tolerated_and_says_why() {
    let findings = authorizing(|| picky(challenge()), code_28, Some(challenge()));
    let required = found(&findings, "core.authorize.required");
    assert_eq!(required.verdict, Verdict::Tolerated, "{findings:?}");
    assert!(
        required.said.contains("27") && required.said.contains("28"),
        "{}",
        required.said
    );
    assert_eq!(
        found(&findings, "core.authorize.bad-token").verdict,
        Verdict::Tolerated,
        "{findings:?}"
    );
}

#[test]
fn another_error_than_authorization_required_is_a_failure() {
    let findings = authorizing(|| picky(challenge()), code_denied, Some(challenge()));
    assert_eq!(
        found(&findings, "core.authorize.required").verdict,
        Verdict::Fail,
        "{findings:?}"
    );
    assert_eq!(
        found(&findings, "core.authorize.bad-token").verdict,
        Verdict::Fail,
        "{findings:?}"
    );
}

#[test]
fn a_socket_closed_without_the_exception_is_a_failure() {
    let findings = authorizing(|| picky(challenge()), falls_on_exceptions, Some(challenge()));
    assert_eq!(
        found(&findings, "core.authorize.required").verdict,
        Verdict::Fail,
        "{findings:?}"
    );
}

/// A server that asks for no authorization has nothing to refuse: the three
/// say so, and none is a failure.
#[test]
fn a_server_that_asks_for_nothing_is_not_applicable() {
    let findings = authorizing(|| None, untouched, None);
    assert_eq!(verdicts(&findings), [Verdict::NotApplicable; 3], "{findings:?}");
}
