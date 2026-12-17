//! GrowingObject (6) through the bridge's plain-Rust layer (`retp_python::growing`), on a client
//! whose other end is a store double in the same process (`retp_client::memory`): what the bridge
//! makes of each answer, with no socket and no interpreter.
//!
//! The double keeps parts in memory and follows ETP v1.2 chapter 11 as far as these tests need:
//! a keyed request gets one answer per key (section 3.7.3), a range read can be cut after
//! `MaxResponseCount` parts (§11.2.1.4 point 2.d), a replacement the interval does not cover is
//! refused whole (§11.2.1.8 point 2.b). The index of a part is the pair of attributes `min` and
//! `max` of the bytes the test writes: what a part *is* is the data model's business. Each test
//! names the line to break to make it fail.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

use retp_avro::{Avro, Role};
use retp_client::growing::md_interval;
use retp_client::growing::rows::NewPart;
use retp_client::growing::writer::{Polled, SourceFault};
use retp_client::memory::{ManualClock, MemoryTransport};
use retp_client::{Client, Settings, writing_client};
use retp_proto::connection::{Connection, Declined, Handled, Handler, Responder};
use retp_proto::negotiate::{Offer, ProtocolOffer};
use retp_proto::wire::{Body, Delivery, EtpError};
use retp_python::growing::{
    Feed, HeaderIn, LineFeed, RowChoices, WriteChoices, change_annotations, delete_parts, get_parts,
    get_parts_by_range, growing_headers, interval_from_json, md_interval_json, parts_metadata,
    put_growing_headers, put_parts, replace_parts_by_range, write_parts, write_rows,
};
use retp_python::session::Kind;
use retp_types::datatypes::channel_data::{ChannelIndexKind, IndexDirection, IndexMetadataRecord};
use retp_types::datatypes::object::{
    ChangeAnnotation, ChangeResponseInfo, DataObject, IndexInterval, ObjectPart, PartsMetadataInfo, Resource,
};
use retp_types::datatypes::{IndexValueItem, SupportedDataObject, Uuid};
use retp_types::dispatch::Message;
use retp_types::protocol::growing_object::{
    DeletePartsResponse, GetChangeAnnotationsResponse, GetGrowingDataObjectsHeaderResponse,
    GetPartsByRangeResponse, GetPartsMetadataResponse, GetPartsResponse, PutGrowingDataObjectsHeaderResponse,
    PutPartsResponse, ReplacePartsByRangeResponse,
};

const T0: i64 = 1_760_000_000_000_000;
const GROWN: &str = "eml:///witsml21.WellboreGeometry(6a000000-0000-4000-8000-000000000001)";

#[derive(Clone)]
struct Held {
    min: f64,
    max: f64,
    data: Vec<u8>,
}

/// What the store holds, and what it was sent.
#[derive(Default)]
struct State {
    objects: BTreeMap<String, BTreeMap<String, Held>>,
    /// How many `PutParts` arrived.
    puts: usize,
    /// The `sinceChangeTime` of the last `GetChangeAnnotations`.
    since: Option<i64>,
    /// `MaxResponseCount` of a range read.
    max_response: Option<usize>,
}

type Shared = Arc<Mutex<State>>;

fn state(shared: &Shared) -> MutexGuard<'_, State> {
    shared.lock().unwrap_or_else(|p| p.into_inner())
}

fn attribute(data: &[u8], name: &str) -> Option<f64> {
    let text = String::from_utf8_lossy(data);
    let start = text.find(&format!("{name}=\""))? + name.len() + 2;
    let end = text[start..].find('"')? + start;
    text[start..end].parse().ok()
}

fn held(part: &ObjectPart) -> Option<Held> {
    Some(Held {
        min: attribute(&part.data, "min")?,
        max: attribute(&part.data, "max")?,
        data: part.data.clone(),
    })
}

fn bound(value: &IndexValueItem) -> f64 {
    match value {
        IndexValueItem::Double(v) => *v,
        IndexValueItem::Long(v) => *v as f64,
        _ => f64::NAN,
    }
}

fn inside(h: &Held, interval: &IndexInterval, overlapping: bool) -> bool {
    let (start, end) = (bound(&interval.start_index.item), bound(&interval.end_index.item));
    if overlapping {
        h.max >= start && h.min <= end
    } else {
        h.min >= start && h.max <= end
    }
}

struct Store(Shared);

impl Handler for Store {
    fn offer(&self) -> ProtocolOffer {
        ProtocolOffer::v12(6, Role::Store)
    }

    fn handle(&mut self, delivery: &Delivery, responder: &mut Responder<'_>) -> Result<Handled, Declined> {
        let Body::Message(message) = &delivery.body else {
            return Err(Declined("no private protocol".into()));
        };
        let mut st = state(&self.0);
        match message {
            Message::PutGrowingDataObjectsHeader(request) => {
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.data_objects.keys().cloned());
                let mut success = BTreeMap::new();
                for (key, object) in &request.data_objects {
                    st.objects.entry(object.resource.uri.clone()).or_default();
                    reply.answered(key.clone()).unwrap();
                    success.insert(key.clone(), String::new());
                }
                let out = responder
                    .wire()
                    .last(&mut reply, &PutGrowingDataObjectsHeaderResponse { success })
                    .unwrap();
                responder.send_all(out);
            }
            Message::GetGrowingDataObjectsHeader(request) => {
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.uris.keys().cloned());
                let mut data_objects = BTreeMap::new();
                for (key, uri) in &request.uris {
                    if st.objects.contains_key(uri) {
                        reply.answered(key.clone()).unwrap();
                        data_objects.insert(
                            key.clone(),
                            DataObject {
                                resource: Resource {
                                    uri: uri.clone(),
                                    name: "the geometry".into(),
                                    ..Default::default()
                                },
                                format: "xml".into(),
                                data: b"<WellboreGeometry/>".to_vec(),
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
                    .last(&mut reply, &GetGrowingDataObjectsHeaderResponse { data_objects })
                    .unwrap();
                responder.send_all(out);
            }
            Message::PutParts(request) => {
                st.puts += 1;
                let Some(grown) = st.objects.get_mut(&request.uri) else {
                    let out = responder
                        .wire()
                        .refuse(delivery, &EtpError::ENOT_FOUND.with_detail(request.uri.clone()));
                    responder.send(out);
                    return Ok(Handled::Answered);
                };
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.parts.keys().cloned());
                let mut success = BTreeMap::new();
                for (key, part) in &request.parts {
                    match held(part) {
                        Some(h) => {
                            grown.insert(part.uid.clone(), h);
                            reply.answered(key.clone()).unwrap();
                            success.insert(key.clone(), String::new());
                        }
                        None => reply
                            .failed(key.clone(), &EtpError::EINVALID_OBJECT.with_detail("no index"))
                            .unwrap(),
                    }
                }
                let out = responder
                    .wire()
                    .last(&mut reply, &PutPartsResponse { success })
                    .unwrap();
                responder.send_all(out);
            }
            Message::GetParts(request) => {
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.uids.keys().cloned());
                let mut parts = BTreeMap::new();
                for (key, uid) in &request.uids {
                    match st.objects.get(&request.uri).and_then(|g| g.get(uid)) {
                        Some(h) => {
                            reply.answered(key.clone()).unwrap();
                            parts.insert(
                                key.clone(),
                                ObjectPart {
                                    uid: uid.clone(),
                                    data: h.data.clone(),
                                },
                            );
                        }
                        None => reply
                            .failed(key.clone(), &EtpError::ENOT_FOUND.with_detail(uid.clone()))
                            .unwrap(),
                    }
                }
                let response = GetPartsResponse {
                    uri: request.uri.clone(),
                    format: request.format.clone(),
                    parts,
                };
                let out = responder.wire().last(&mut reply, &response).unwrap();
                responder.send_all(out);
            }
            Message::GetPartsByRange(request) => {
                let mut found: Vec<(f64, ObjectPart)> = st
                    .objects
                    .get(&request.uri)
                    .map(|g| {
                        g.iter()
                            .filter(|(_, h)| {
                                inside(h, &request.index_interval, request.include_overlapping_intervals)
                            })
                            .map(|(uid, h)| {
                                (
                                    h.min,
                                    ObjectPart {
                                        uid: uid.clone(),
                                        data: h.data.clone(),
                                    },
                                )
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                found.sort_by(|a, b| a.0.total_cmp(&b.0));
                let parts: Vec<ObjectPart> = found.into_iter().map(|(_, p)| p).collect();
                let response = |parts: Vec<ObjectPart>| GetPartsByRangeResponse {
                    uri: request.uri.clone(),
                    format: request.format.clone(),
                    parts,
                };
                match st.max_response {
                    Some(most) if parts.len() > most => {
                        let mut reply = responder.wire().begin_response(delivery);
                        let out = responder
                            .wire()
                            .part(&mut reply, &response(parts[..most].to_vec()))
                            .unwrap();
                        responder.send(out);
                        let out = responder.wire().refuse(
                            delivery,
                            &EtpError::ERESPONSECOUNT_EXCEEDED
                                .with_detail(format!("MaxResponseCount {most}")),
                        );
                        responder.send(out);
                    }
                    _ => {
                        let out = responder.wire().respond(delivery, &response(parts)).unwrap();
                        responder.send(out);
                    }
                }
            }
            Message::DeleteParts(request) => {
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.uids.keys().cloned());
                let mut success = BTreeMap::new();
                for (key, uid) in &request.uids {
                    let gone = st
                        .objects
                        .get_mut(&request.uri)
                        .is_some_and(|g| g.remove(uid).is_some());
                    if gone {
                        reply.answered(key.clone()).unwrap();
                        success.insert(key.clone(), String::new());
                    } else {
                        reply
                            .failed(key.clone(), &EtpError::ENOT_FOUND.with_detail(uid.clone()))
                            .unwrap();
                    }
                }
                let out = responder
                    .wire()
                    .last(&mut reply, &DeletePartsResponse { success })
                    .unwrap();
                responder.send_all(out);
            }
            Message::ReplacePartsByRange(request) => {
                let covered = request
                    .parts
                    .iter()
                    .all(|p| held(p).is_some_and(|h| inside(&h, &request.delete_interval, false)));
                if !covered {
                    let out = responder.wire().refuse(
                        delivery,
                        &EtpError::EINVALID_OPERATION.with_detail("a replacement part is not covered"),
                    );
                    responder.send(out);
                    return Ok(Handled::Answered);
                }
                let grown = st.objects.entry(request.uri.clone()).or_default();
                grown.retain(|_, h| {
                    !inside(h, &request.delete_interval, request.include_overlapping_intervals)
                });
                for part in &request.parts {
                    grown.insert(part.uid.clone(), held(part).expect("covered"));
                }
                let out = responder
                    .wire()
                    .respond(delivery, &ReplacePartsByRangeResponse {})
                    .unwrap();
                responder.send(out);
            }
            Message::GetPartsMetadata(request) => {
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.uris.keys().cloned());
                let mut metadata = BTreeMap::new();
                for (key, uri) in &request.uris {
                    if st.objects.contains_key(uri) {
                        reply.answered(key.clone()).unwrap();
                        metadata.insert(
                            key.clone(),
                            PartsMetadataInfo {
                                uri: uri.clone(),
                                name: "sections".into(),
                                index: IndexMetadataRecord {
                                    index_kind: ChannelIndexKind::MeasuredDepth,
                                    interval: md_interval(1000.0, 4000.0, "ft", ""),
                                    direction: IndexDirection::Increasing,
                                    uom: "ft".into(),
                                    ..Default::default()
                                },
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
                    .last(&mut reply, &GetPartsMetadataResponse { metadata })
                    .unwrap();
                responder.send_all(out);
            }
            Message::GrowingObjectGetChangeAnnotations(request) => {
                st.since = Some(request.since_change_time);
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.uris.keys().cloned());
                let mut changes = BTreeMap::new();
                for (key, uri) in &request.uris {
                    if st.objects.contains_key(uri) {
                        reply.answered(key.clone()).unwrap();
                        changes.insert(
                            key.clone(),
                            ChangeResponseInfo {
                                response_timestamp: T0,
                                changes: [(
                                    uri.clone(),
                                    vec![ChangeAnnotation {
                                        change_time: request.since_change_time + 1,
                                        interval: md_interval(2000.0, 3000.0, "ft", ""),
                                    }],
                                )]
                                .into_iter()
                                .collect(),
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
                    .last(&mut reply, &GetChangeAnnotationsResponse { changes })
                    .unwrap();
                responder.send_all(out);
            }
            _ => return Err(Declined("not in this growing store".into())),
        }
        Ok(Handled::Answered)
    }
}

fn session(max_response: Option<usize>) -> (Client<MemoryTransport, ManualClock>, Shared) {
    let shared = Shared::default();
    state(&shared).max_response = max_response;
    let mut offer = Offer::new("the bridge's growing store", "0.1", Uuid([2; 16]));
    offer.data_objects = vec![SupportedDataObject {
        qualified_type: "witsml21.*".into(),
        data_object_capabilities: BTreeMap::new(),
    }];
    let server = Connection::server(
        offer,
        vec![Box::new(Store(shared.clone()))],
        None,
        Uuid([0xAB; 16]),
        T0,
    )
    .unwrap();
    let clock = ManualClock::new(T0);
    let (offer, handlers) = writing_client(
        "the bridge's tests",
        "0.1",
        Uuid([1; 16]),
        &["witsml21.*".to_string()],
    );
    let client = Client::open(
        MemoryTransport::new(server, clock.clone()),
        clock,
        offer,
        handlers,
        None,
        Settings::default(),
    )
    .unwrap();
    (client, shared)
}

fn texts(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| s.to_string()).collect()
}

fn section(uid: &str, min: f64, max: f64) -> (String, Vec<u8>) {
    (
        uid.to_string(),
        format!("<p uid=\"{uid}\" min=\"{min}\" max=\"{max}\"/>").into_bytes(),
    )
}

fn header() -> HeaderIn {
    HeaderIn {
        uri: GROWN.into(),
        name: "the geometry".into(),
        format: "xml".into(),
        data: b"<WellboreGeometry/>".to_vec(),
    }
}

/// A store holding the header and three sections, 1000-2000, 2000-3000 and 3000-4000.
fn three_sections(max_response: Option<usize>) -> (Client<MemoryTransport, ManualClock>, Shared) {
    let (mut client, shared) = session(max_response);
    let put = put_growing_headers(&mut client, &[header()]).unwrap();
    assert_eq!(put.done.len(), 1, "{put:?}");
    let parts = [
        section("a", 1000.0, 2000.0),
        section("b", 2000.0, 3000.0),
        section("c", 3000.0, 4000.0),
    ];
    let put = put_parts(&mut client, GROWN, &parts, "xml").unwrap();
    assert_eq!(put.done.len(), 3, "{put:?}");
    (client, shared)
}

/// A source of these parts, one per poll, then the end.
fn parts_source(parts: Vec<NewPart>) -> impl FnMut() -> Result<Polled<NewPart>, SourceFault> {
    let mut parts = parts.into_iter();
    move || Ok(parts.next().map_or(Polled::End, Polled::Item))
}

fn new_part(uid: &str, min: f64, max: f64) -> NewPart {
    NewPart {
        uid: uid.into(),
        index: Some(min),
        data: section(uid, min, max).1,
    }
}

fn fast() -> WriteChoices {
    WriteChoices {
        poll: 0.001,
        ..WriteChoices::default()
    }
}

// ---- the keyed operations --------------------------------------------------

/// A put says what became of each part **in the order given**: the part the store refused is in
/// `failed` with its code, the others in `done`.
/// Break: in `growing::put_parts`, answer `Ok(in_order(&uids, ...))` with `Outcomes { done: vec![],
/// failed: vec![] }` - both assertions fail.
#[test]
fn a_put_says_what_became_of_each_part_in_the_order_given() {
    let (mut client, _) = session(None);
    put_growing_headers(&mut client, &[header()]).unwrap();
    let parts = [
        section("b", 2000.0, 3000.0),
        ("bad".to_string(), b"<p uid=\"bad\"/>".to_vec()),
        section("a", 1000.0, 2000.0),
    ];
    let put = put_parts(&mut client, GROWN, &parts, "xml").unwrap();
    let written: Vec<&str> = put.done.iter().map(|(uid, _)| uid.as_str()).collect();
    assert_eq!(written, vec!["b", "a"]);
    assert_eq!(put.failed.len(), 1);
    assert_eq!(put.failed[0].0, "bad");
    assert_eq!(put.failed[0].1.kind, Kind::Server);
    assert_eq!(put.failed[0].1.code, Some(EtpError::EINVALID_OBJECT.code()));
}

/// A uid the store does not hold is its own error; the parts that were found are not lost with it,
/// and come back as the bytes written.
/// Break: in `growing::get_parts`, map every answer to `Err`... or drop the `.map(|part| part.data)`
/// for `Vec::new()` - the bytes assertion fails.
#[test]
fn a_missing_part_is_its_own_error_and_the_others_come_back() {
    let (mut client, _) = three_sections(None);
    let got = get_parts(&mut client, GROWN, &texts(&["c", "nowhere", "a"]), "xml").unwrap();
    let found: Vec<&str> = got.done.iter().map(|(uid, _)| uid.as_str()).collect();
    assert_eq!(found, vec!["c", "a"]);
    assert_eq!(got.done[0].1, section("c", 3000.0, 4000.0).1);
    assert_eq!(got.failed[0].0, "nowhere");
    assert_eq!(got.failed[0].1.code, Some(EtpError::ENOT_FOUND.code()));
}

/// A request that names a uid twice is refused before anything leaves: one key would carry two
/// questions.
/// Break: in `session::refuse_repeated`, drop the `seen.insert` check - the call goes out and the
/// assertion on the kind fails.
#[test]
fn a_uid_given_twice_is_refused_before_anything_is_sent() {
    let (mut client, _) = three_sections(None);
    let refused = get_parts(&mut client, GROWN, &texts(&["a", "a"]), "xml").unwrap_err();
    assert_eq!(refused.kind, Kind::BadArgument);
    let refused = delete_parts(&mut client, GROWN, &[]).unwrap_err();
    assert_eq!(refused.kind, Kind::BadArgument, "no uid at all is refused too");
}

/// A format the session did not agree is the library's refusal, kept as `NotSent`.
/// Break: in `growing::get_parts`, call the library with `"xml"` instead of `format` - the call
/// goes out, and this assertion fails.
#[test]
fn a_format_the_session_did_not_agree_is_not_sent() {
    let (mut client, _) = three_sections(None);
    let refused = get_parts(&mut client, GROWN, &texts(&["a"]), "yaml").unwrap_err();
    assert_eq!(refused.kind, Kind::NotSent, "{refused}");
}

/// A range read keeps the parts that came **and** the error that cut the answer short: the range
/// is not whole, and the caller is told.
/// Break: in `growing::get_parts_by_range`, set `ended_by: None` - the assertion on the code fails.
#[test]
fn a_range_cut_short_keeps_its_parts_and_says_why() {
    let (mut client, _) = three_sections(Some(2));
    let interval = md_interval_json(0.0, 5000.0, "ft", "").unwrap();
    let range = get_parts_by_range(&mut client, GROWN, &interval, false, "xml").unwrap();
    let uids: Vec<&str> = range.parts.iter().map(|(uid, _)| uid.as_str()).collect();
    assert_eq!(uids, vec!["a", "b"]);
    let why = range.ended_by.expect("the store stopped at MaxResponseCount");
    assert_eq!(why.code, Some(EtpError::ERESPONSECOUNT_EXCEEDED.code()));
}

/// `overlapping` reaches the store: 2500-3500 wholly holds nothing, and overlaps `b` and `c`.
/// Break: in `growing::get_parts_by_range`, pass `false` for `include_overlapping_intervals` - the
/// second read finds nothing.
#[test]
fn overlapping_reaches_the_store() {
    let (mut client, _) = three_sections(None);
    let interval = md_interval_json(2500.0, 3500.0, "ft", "").unwrap();
    let whole = get_parts_by_range(&mut client, GROWN, &interval, false, "xml").unwrap();
    assert!(whole.parts.is_empty() && whole.ended_by.is_none(), "{whole:?}");
    let touching = get_parts_by_range(&mut client, GROWN, &interval, true, "xml").unwrap();
    let uids: Vec<&str> = touching.parts.iter().map(|(uid, _)| uid.as_str()).collect();
    assert_eq!(uids, vec!["b", "c"]);
}

/// A replacement the store refuses is one error for the whole request, raised, and the parts it
/// would have replaced are still there; one it takes replaces the range.
/// Break: in `growing::replace_parts_by_range`, return `Ok(())` for a refusal - the first
/// `unwrap_err` panics.
#[test]
fn a_refused_replacement_is_raised_and_changes_nothing() {
    let (mut client, _) = three_sections(None);
    let interval = md_interval_json(1000.0, 3000.0, "ft", "").unwrap();
    // 3500-3600 is outside the interval: §11.2.1.8 point 2.b.
    let refused = replace_parts_by_range(
        &mut client,
        GROWN,
        &interval,
        false,
        &[section("x", 3500.0, 3600.0)],
        "xml",
    )
    .unwrap_err();
    assert_eq!(refused.kind, Kind::Server);
    assert_eq!(refused.code, Some(EtpError::EINVALID_OPERATION.code()));
    let all = md_interval_json(0.0, 9000.0, "ft", "").unwrap();
    let held = get_parts_by_range(&mut client, GROWN, &all, false, "xml").unwrap();
    assert_eq!(held.parts.len(), 3, "nothing was replaced");
    replace_parts_by_range(
        &mut client,
        GROWN,
        &interval,
        false,
        &[section("x", 1500.0, 1600.0)],
        "xml",
    )
    .unwrap();
    let held = get_parts_by_range(&mut client, GROWN, &all, false, "xml").unwrap();
    let uids: Vec<&str> = held.parts.iter().map(|(uid, _)| uid.as_str()).collect();
    assert_eq!(uids, vec!["x", "c"], "a and b were deleted, x put, c stayed");
}

/// Deleting says what became of each uid, in the order asked.
/// Break: in `growing::delete_parts`, call `in_order(&[], answers)` - `done` is empty.
#[test]
fn deleting_parts_says_what_became_of_each_uid() {
    let (mut client, _) = three_sections(None);
    let gone = delete_parts(&mut client, GROWN, &texts(&["b", "zzz"])).unwrap();
    assert_eq!(gone.done.len(), 1);
    assert_eq!(gone.done[0].0, "b");
    assert_eq!(gone.failed[0].0, "zzz");
}

/// The metadata of the parts crosses as the Avro JSON the library writes, and reads back as the
/// record the store sent.
/// Break: in `growing::parts_metadata`, map the answer to `String::new()` - the parse fails.
#[test]
fn the_parts_metadata_crosses_as_avro_json() {
    let (mut client, _) = three_sections(None);
    let got = parts_metadata(&mut client, &texts(&[GROWN, "eml:///witsml21.Trajectory(none)"])).unwrap();
    assert_eq!(got.done.len(), 1);
    let info = PartsMetadataInfo::from_json_str(&got.done[0].1).expect("the JSON of a PartsMetadataInfo");
    assert_eq!(info.name, "sections");
    assert_eq!(info.index.interval, md_interval(1000.0, 4000.0, "ft", ""));
    assert_eq!(got.failed.len(), 1);
}

/// The headers come back with their bytes and their resource; a header goes in with its name.
/// Break: in `growing::growing_headers`, give `data: Vec::new()` - the bytes assertion fails.
#[test]
fn a_header_comes_back_with_its_bytes_and_its_resource() {
    let (mut client, _) = three_sections(None);
    let got = growing_headers(&mut client, &texts(&[GROWN]), "xml").unwrap();
    let row = &got.done[0].1;
    assert_eq!(row.uri, GROWN);
    assert_eq!(row.data, b"<WellboreGeometry/>".to_vec());
    let resource = Resource::from_json_str(&row.resource).unwrap();
    assert_eq!(resource.name, "the geometry");
}

/// The time the caller gives reaches the store as it is, and the annotations come back as JSON.
/// Break: in `growing::change_annotations`, pass `0` for `since_change_time` - the first assertion
/// fails.
#[test]
fn the_change_time_reaches_the_store_and_the_annotations_come_back() {
    let (mut client, shared) = three_sections(None);
    let got = change_annotations(&mut client, &texts(&[GROWN]), T0 + 77, true).unwrap();
    assert_eq!(state(&shared).since, Some(T0 + 77));
    let info = ChangeResponseInfo::from_json_str(&got.done[0].1).unwrap();
    assert_eq!(info.changes[GROWN][0].change_time, T0 + 78);
}

/// An interval is the library's own: `md_interval_json` reads back as `md_interval`, and a text
/// that is not an interval is refused by name before anything is sent.
/// Break: in `md_interval_json`, swap `min` and `max` - the equality fails.
#[test]
fn an_interval_is_the_librarys_and_garbage_is_refused() {
    let text = md_interval_json(10.5, 20.0, "m", "kb").unwrap();
    assert_eq!(
        interval_from_json(&text).unwrap(),
        md_interval(10.5, 20.0, "m", "kb")
    );
    let refused = interval_from_json("{\"startIndex\": 1}").unwrap_err();
    assert_eq!(refused.kind, Kind::BadArgument);
    assert_eq!(
        md_interval_json(f64::NAN, 1.0, "m", "").unwrap_err().kind,
        Kind::BadArgument
    );
}

// ---- the writer ----------------------------------------------------------------

/// Five parts at three a batch... two a batch: three messages, all acknowledged, and the report
/// says complete.
/// Break: in `WriteChoices::options`, leave out `options.batch_size = self.batch_size` - five
/// messages are sent and the batches assertion fails.
#[test]
fn a_write_sends_the_parts_in_batches_and_says_it_is_complete() {
    let (mut client, shared) = session(None);
    put_growing_headers(&mut client, &[header()]).unwrap();
    let parts: Vec<NewPart> = (0..5)
        .map(|i| new_part(&format!("s{i}"), 100.0 * i as f64, 100.0 * i as f64 + 50.0))
        .collect();
    let mut source = Feed(parts_source(parts));
    let choices = WriteChoices {
        batch_size: 2,
        ..fast()
    };
    let report = write_parts(&mut client, GROWN, &mut source, &choices).unwrap();
    assert_eq!(
        (report.sent, report.acknowledged, report.refused),
        (5, 5, 0),
        "{report:?}"
    );
    assert_eq!(report.batches, 3);
    assert_eq!(report.stopped, "source_ended");
    assert!(report.complete);
    assert_eq!(state(&shared).puts, 3);
    assert_eq!(state(&shared).objects[GROWN].len(), 5);
}

/// A part the store refuses stops the write at it, by name, with the store's answer; with
/// `keep_going` the write goes on and ends cleanly - and is still **not complete**.
/// Break: in `write_parts`, set `complete: report.stopped.is_clean()` (no `is_complete`) - the
/// last assertion fails.
#[test]
fn a_refused_part_stops_the_write_or_leaves_it_incomplete() {
    let bad = || NewPart {
        uid: "bad".into(),
        index: None,
        data: b"<p uid=\"bad\"/>".to_vec(),
    };
    let parts = || vec![new_part("a", 0.0, 10.0), bad(), new_part("c", 20.0, 30.0)];

    let (mut client, _) = session(None);
    put_growing_headers(&mut client, &[header()]).unwrap();
    let report = write_parts(&mut client, GROWN, &mut Feed(parts_source(parts())), &fast()).unwrap();
    assert_eq!(report.stopped, "refused", "{report:?}");
    let (uid, why) = report.refusal.expect("the refusal is kept");
    assert_eq!(uid, "bad");
    assert_eq!(why.code, Some(EtpError::EINVALID_OBJECT.code()));
    assert!(!report.complete);

    let (mut client, _) = session(None);
    put_growing_headers(&mut client, &[header()]).unwrap();
    let choices = WriteChoices {
        keep_going: true,
        ..fast()
    };
    let report = write_parts(&mut client, GROWN, &mut Feed(parts_source(parts())), &choices).unwrap();
    assert_eq!(report.stopped, "source_ended", "{report:?}");
    assert_eq!((report.acknowledged, report.refused), (2, 1));
    assert!(!report.complete, "a clean stop after a refusal is not complete");
}

/// A source that fails ends the write as `failed`, with its words, and what was sent before
/// still counts.
/// Break: in `write_parts`, return `Err(Failure::local(..))` for a `Stop::Failed` - the unwrap
/// panics and the count is lost.
#[test]
fn a_failing_source_is_a_failed_stop_that_keeps_the_count() {
    let (mut client, _) = session(None);
    put_growing_headers(&mut client, &[header()]).unwrap();
    let mut items = vec![Ok(Polled::Item(new_part("a", 0.0, 10.0)))].into_iter();
    let mut source = Feed(move || match items.next() {
        Some(item) => item,
        None => Err(SourceFault::Io("the feed fell".into())),
    });
    let report = write_parts(&mut client, GROWN, &mut source, &fast()).unwrap();
    assert_eq!(report.stopped, "failed");
    assert!(
        report.detail.as_deref().unwrap().contains("the feed fell"),
        "{report:?}"
    );
    assert_eq!(
        report.acknowledged, 1,
        "the part taken before the failure was sent"
    );
    assert!(!report.complete);
}

/// What a write is asked for is read before anything is sent: nothing to batch, a time that is not
/// a number of seconds, a resume with no journal.
/// Break: in `WriteChoices::options`, delete the `batch_size == 0` check - the first assertion
/// fails (the library would loop on a batch of zero).
#[test]
fn what_a_write_is_asked_for_is_checked_before_anything_is_sent() {
    let bad = |choices: WriteChoices| choices.options().unwrap_err();
    assert_eq!(
        bad(WriteChoices {
            batch_size: 0,
            ..WriteChoices::default()
        })
        .kind,
        Kind::BadArgument
    );
    assert_eq!(
        bad(WriteChoices {
            period: -1.0,
            ..WriteChoices::default()
        })
        .kind,
        Kind::BadArgument
    );
    assert_eq!(
        bad(WriteChoices {
            poll: f64::NAN,
            ..WriteChoices::default()
        })
        .kind,
        Kind::BadArgument
    );
    assert_eq!(
        bad(WriteChoices {
            idle_timeout: Some(f64::INFINITY),
            ..WriteChoices::default()
        })
        .kind,
        Kind::BadArgument
    );
    let refused = bad(WriteChoices {
        resume: true,
        ..WriteChoices::default()
    });
    assert!(refused.message.contains("journal"), "{refused}");
    let options = WriteChoices {
        batch_size: 7,
        period: 1.5,
        ..WriteChoices::default()
    }
    .options()
    .unwrap();
    assert_eq!((options.batch_size, options.period.as_millis()), (7, 1500));
}

/// Rows are read by the library's parser: JSON Lines carrying the part's XML are sent as given, a
/// row that is not a part ends the write at its line, `end_line` ends the source.
/// Break: in `write_rows`, drop the `ending_at` call - the `END` line is parsed and the write
/// stops `failed` instead of `source_ended`.
#[test]
fn rows_are_parsed_by_the_library_and_a_bad_row_names_its_line() {
    let rows = |lines: Vec<&'static str>| {
        let mut lines = lines.into_iter();
        LineFeed(move || Ok(lines.next().map_or(Polled::End, |l| Polled::Item(l.to_string()))))
    };
    let (mut client, shared) = session(None);
    put_growing_headers(&mut client, &[header()]).unwrap();
    let good = r#"{"uid": "r1", "xml": "<p uid=\"r1\" min=\"1\" max=\"2\"/>"}"#;
    let choices = fast();
    let with_end = RowChoices {
        end_line: Some("END".into()),
        ..RowChoices::default()
    };
    let report = write_rows(
        &mut client,
        GROWN,
        rows(vec![good, "END", "never read"]),
        &with_end,
        &choices,
    )
    .unwrap();
    assert_eq!(report.stopped, "source_ended", "{report:?}");
    assert_eq!(report.acknowledged, 1);
    assert!(state(&shared).objects[GROWN].contains_key("r1"));

    let report = write_rows(
        &mut client,
        GROWN,
        rows(vec![good, "not json at all"]),
        &RowChoices::default(),
        &choices,
    )
    .unwrap();
    assert_eq!(report.stopped, "failed", "{report:?}");
    assert!(report.detail.as_deref().unwrap().contains("line 2"), "{report:?}");
}

/// A name the library's parser does not know is refused by name, listing the ones it does.
/// Break: in `RowChoices::parser`, map any `parts` to `PartsFrom::Xml` - the first assertion
/// fails.
#[test]
fn a_row_choice_the_library_does_not_know_is_refused_by_name() {
    let parts = RowChoices {
        parts: "well".into(),
        ..RowChoices::default()
    };
    let refused = parts.parser().unwrap_err();
    assert_eq!(refused.kind, Kind::BadArgument);
    assert!(refused.message.contains("trajectory-station"), "{refused}");
    let rows = RowChoices {
        rows: "xlsx".into(),
        ..RowChoices::default()
    };
    assert!(rows.parser().unwrap_err().message.contains("csv"));
    assert!(RowChoices::default().parser().is_ok());
}

/// What `Incomplete` says of a write that did not complete: the stop, its words, the counts.
/// Break: drop the `detail` from `incomplete_words` - the second assertion fails.
#[test]
fn an_incomplete_write_says_why_in_words() {
    let (mut client, _) = session(None);
    put_growing_headers(&mut client, &[header()]).unwrap();
    let mut items = vec![Ok(Polled::Item(new_part("a", 0.0, 10.0)))].into_iter();
    let mut source = Feed(move || match items.next() {
        Some(item) => item,
        None => Err(SourceFault::Io("the feed fell".into())),
    });
    let report = write_parts(&mut client, GROWN, &mut source, &fast()).unwrap();
    assert!(!report.complete);
    let words = report.incomplete_words();
    assert!(
        words.contains("stopped (failed)") && words.contains("the feed fell"),
        "{words}"
    );
    assert!(
        words.contains("1 sent") && words.contains("1 acknowledged"),
        "{words}"
    );
}
