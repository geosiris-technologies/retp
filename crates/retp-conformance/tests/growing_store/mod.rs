//! Two more store doubles, each with its knobs: one for ChannelSubscribe
//! (21), against `channels.ranges` and `channels.ids-stable`; one for Store
//! (4) and GrowingObject (6), against the `growing.*` checks.
//!
//! As in the rest of this file, a knob is a rule a store can break without
//! the session refusing it, and each test turns one and reads the finding
//! that must go red. The doubles compute what they answer on their own -
//! the overlap formulas included -, never through the code they judge.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use retp_avro::Role;
use retp_client::memory::{ManualClock, MemoryTransport};
use retp_client::{Client, Settings, reading_client, writing_client};
use retp_conformance::{Report, Seen, Verdict};
use retp_proto::connection::{Connection, Declined, Handled, Handler, Responder};
use retp_proto::negotiate::{Offer, ProtocolOffer};
use retp_proto::wire::{Body, Delivery, EtpError};
use retp_types::datatypes::channel_data::{
    ChannelIndexKind, ChannelMetadataRecord, DataItem, IndexDirection, IndexMetadataRecord,
};
use retp_types::datatypes::object::{
    DataObject, IndexInterval, ObjectPart, PartsMetadataInfo, PutResponse, Resource,
};
use retp_types::datatypes::{ArrayOfString, IndexValue, IndexValueItem, SupportedDataObject, Uuid};
use retp_types::dispatch::Message;
use retp_types::protocol::channel_subscribe::{GetChannelMetadataResponse, GetRangesResponse};
use retp_types::protocol::growing_object::{
    DeletePartsResponse, GetGrowingDataObjectsHeaderResponse, GetPartsByRangeResponse,
    GetPartsMetadataResponse, GetPartsResponse, PutGrowingDataObjectsHeaderResponse, PutPartsResponse,
    ReplacePartsByRangeResponse,
};
use retp_types::protocol::store::{
    DeleteDataObjectsResponse, GetDataObjectsResponse, PutDataObjectsResponse,
};

use super::{SPACE, T0, verdict};

/// A session with a server of these `handlers`, which agrees `witsml21.*`.
fn session(handlers: Vec<Box<dyn Handler>>, writing: bool) -> Client<MemoryTransport, ManualClock> {
    let mut offer = Offer::new("a fake store", "0.1", Uuid([2; 16]));
    offer.data_objects = vec![SupportedDataObject {
        qualified_type: "witsml21.*".into(),
        data_object_capabilities: BTreeMap::new(),
    }];
    let server = Connection::server(offer, handlers, None, Uuid([0xAB; 16]), T0).unwrap();
    let clock = ManualClock::new(T0);
    let types = ["witsml21.*".to_string()];
    let (offer, handlers) = if writing {
        writing_client("the suite's tests", "0.1", Uuid([1; 16]), &types)
    } else {
        reading_client("the suite's tests", "0.1", Uuid([1; 16]), &types)
    };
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

// --- ChannelSubscribe (21) ---------------------------------------------------------

/// The two channels the store holds, both indexed 100 to 200 m.
const CHANNELS: [&str; 2] = [
    "eml:///dataspace('demo')/witsml21.Channel(c1000000-0000-4000-8000-000000000001)",
    "eml:///dataspace('demo')/witsml21.Channel(c1000000-0000-4000-8000-000000000002)",
];

/// How the channel store may misbehave.
#[derive(Debug, Clone, Copy, Default)]
struct ChannelKnobs {
    /// GetRanges answers no data item at all, whatever is asked - the shape
    /// of a store that implements it as "always empty".
    empty_ranges: bool,
    /// A channel's id is its place in the request, counted afresh in each
    /// GetChannelMetadata - two requests give id 1 to two channels.
    per_request_ids: bool,
    /// The metadata declares an open interval: null ends.
    open_interval: bool,
}

struct ChannelStore {
    knobs: ChannelKnobs,
}

impl Handler for ChannelStore {
    fn offer(&self) -> ProtocolOffer {
        ProtocolOffer::v12(21, Role::Store)
    }

    fn handle(&mut self, delivery: &Delivery, responder: &mut Responder<'_>) -> Result<Handled, Declined> {
        let Body::Message(message) = &delivery.body else {
            return Err(Declined("no private protocol".into()));
        };
        match message {
            Message::GetChannelMetadata(request) => {
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.uris.keys().cloned());
                let mut metadata = BTreeMap::new();
                for (position, (key, uri)) in request.uris.iter().enumerate() {
                    let Some(at) = CHANNELS.iter().position(|c| c == uri) else {
                        reply
                            .failed(key.clone(), &EtpError::ENOT_FOUND.with_detail(uri.clone()))
                            .unwrap();
                        continue;
                    };
                    let id = if self.knobs.per_request_ids {
                        position as i64 + 1
                    } else {
                        at as i64 + 1
                    };
                    let end = |value: f64| IndexValue {
                        item: if self.knobs.open_interval {
                            IndexValueItem::Null
                        } else {
                            IndexValueItem::Double(value)
                        },
                    };
                    reply.answered(key.clone()).unwrap();
                    metadata.insert(
                        key.clone(),
                        ChannelMetadataRecord {
                            uri: uri.clone(),
                            id,
                            channel_name: format!("channel {}", at + 1),
                            indexes: vec![IndexMetadataRecord {
                                index_kind: ChannelIndexKind::MeasuredDepth,
                                interval: IndexInterval {
                                    start_index: end(100.0),
                                    end_index: end(200.0),
                                    uom: "m".into(),
                                    depth_datum: String::new(),
                                },
                                uom: "m".into(),
                                ..Default::default()
                            }],
                            ..Default::default()
                        },
                    );
                }
                let out = responder
                    .wire()
                    .last(&mut reply, &GetChannelMetadataResponse { metadata })
                    .unwrap();
                responder.send_all(out);
            }
            Message::GetRanges(request) => {
                let data: Vec<DataItem> = if self.knobs.empty_ranges {
                    Vec::new()
                } else {
                    request
                        .channel_ranges
                        .iter()
                        .flat_map(|range| {
                            range.channel_ids.iter().map(|id| DataItem {
                                channel_id: *id,
                                indexes: vec![range.interval.end_index.clone()],
                                ..Default::default()
                            })
                        })
                        .collect()
                };
                let out = responder
                    .wire()
                    .respond(delivery, &GetRangesResponse { data })
                    .unwrap();
                responder.send(out);
            }
            _ => return Err(Declined("not served".into())),
        }
        Ok(Handled::Answered)
    }
}

/// The reads of a store of two channels.
fn channel_report(knobs: ChannelKnobs) -> Report {
    let mut client = session(vec![Box::new(ChannelStore { knobs })], false);
    let resources: Vec<Resource> = CHANNELS
        .iter()
        .map(|uri| Resource {
            uri: uri.to_string(),
            ..Default::default()
        })
        .collect();
    let mut seen = Seen::default();
    let mut report = Report::default();
    retp_conformance::reads::run(&mut client, &mut seen, &mut report, Some(SPACE), &resources);
    client.close("done").unwrap();
    report
}

/// A store that answers its channels' ids the same each time, and a value
/// where the metadata says the channel ends, passes both checks.
/// Break: in `channel_reads`, drop the `ids_stable` push - this test panics
/// on the missing finding; or make the `own > 0` branch `Verdict::Fail`.
#[test]
fn a_store_with_stable_ids_and_data_where_it_says_passes_the_channel_reads() {
    let report = channel_report(ChannelKnobs::default());
    assert_eq!(verdict(&report, "channels.metadata"), Verdict::Pass, "{report}");
    assert_eq!(verdict(&report, "channels.ids-stable"), Verdict::Pass, "{report}");
    assert_eq!(verdict(&report, "channels.ranges"), Verdict::Pass, "{report}");
}

/// ETP v1.2 §19.2.1.1 step 4.a and §19.2.1.4 step 2.a: the metadata
/// carries a channel's latest index, so a GetRanges there that comes back
/// empty contradicts it. Before the fix this passed: no item of another
/// channel was all the check looked at.
/// Break: in `reads.rs`, make the `own == 0` branch `Verdict::Pass`.
#[test]
fn an_empty_range_where_the_metadata_declares_data_is_a_failure() {
    let report = channel_report(ChannelKnobs {
        empty_ranges: true,
        ..Default::default()
    });
    assert_eq!(verdict(&report, "channels.ranges"), Verdict::Fail, "{report}");
}

/// §19.2.1.1 step 2.c and §23.33.7: an id is the channel's for the session.
/// Ids counted per request swap when the channels are asked in reverse.
/// Break: in `ids_stable`, ask the second time in the same order
/// (`before.iter()` without `.rev()`) - both requests then count alike.
#[test]
fn ids_counted_per_request_are_a_failure() {
    let report = channel_report(ChannelKnobs {
        per_request_ids: true,
        ..Default::default()
    });
    assert_eq!(verdict(&report, "channels.ids-stable"), Verdict::Fail, "{report}");
}

/// §23.34.8: a null end « implies infinity » - nothing says where the data
/// is, so nothing is asked and nothing is judged.
/// Break: make `declared_interval` return the interval without looking at
/// its ends - the range is then asked at a null index and passes.
#[test]
fn an_open_interval_is_not_checked() {
    let report = channel_report(ChannelKnobs {
        open_interval: true,
        ..Default::default()
    });
    assert_eq!(
        verdict(&report, "channels.ranges"),
        Verdict::NotChecked,
        "{report}"
    );
}

// --- Store (4) and GrowingObject (6) ----------------------------------------------

/// How the growing store may misbehave.
#[derive(Debug, Clone, Copy, Default)]
struct GrowingKnobs {
    /// A part is a point at its `MdMin`, and `includeOverlappingIntervals`
    /// is ignored - what a store indexing parts by a guessed element does.
    ignores_overlap: bool,
    /// GetGrowingDataObjectsHeader returns the object with its parts.
    header_with_parts: bool,
    /// GetDataObjects returns the header without the parts PutParts added.
    no_compose: bool,
    /// A part in another unit than the header is taken.
    mixed_units: bool,
    /// ReplacePartsByRange takes a replacement the interval does not cover.
    uncovered_taken: bool,
    /// ReplacePartsByRange takes a replacement with the uid of a part that
    /// stays, overwriting it.
    uid_outside_taken: bool,
    /// A header with parts replaces an existing object's.
    updates_header_with_parts: bool,
    /// PutDataObjects of an existing growing object replaces it.
    rewrites_on_put: bool,
    /// DeleteParts answers for the part and keeps it.
    keeps_deleted_parts: bool,
}

/// A part, as the double reads it from its document.
#[derive(Debug, Clone)]
struct Section {
    min: f64,
    max: f64,
    uom: String,
    data: Vec<u8>,
}

/// An object the double holds.
#[derive(Debug, Clone, Default)]
struct Stored {
    /// The document, parts taken out for a growing object.
    header: Vec<u8>,
    /// The index unit a growing object's header declares.
    uom: String,
    parts: BTreeMap<String, Section>,
}

type Objects = Arc<Mutex<BTreeMap<String, Stored>>>;

struct GrowingStore {
    protocol: i32,
    knobs: GrowingKnobs,
    objects: Objects,
}

const OPEN: &str = "<witsml:WellboreGeometrySection";
const CLOSE: &str = "</witsml:WellboreGeometrySection>";

/// The text between the first `open` in `text` and the `close` after it.
fn between<'a>(text: &'a str, open: &str, close: &str) -> Option<&'a str> {
    let start = text.find(open)? + open.len();
    let end = text[start..].find(close)? + start;
    Some(&text[start..end])
}

/// A section's uid and index, as its document says.
fn section(data: &[u8]) -> Option<(String, Section)> {
    let text = String::from_utf8_lossy(data);
    Some((
        between(&text, "uid=\"", "\"")?.to_string(),
        Section {
            min: between(&text, "<eml:MdMin>", "</eml:MdMin>")?.parse().ok()?,
            max: between(&text, "<eml:MdMax>", "</eml:MdMax>")?.parse().ok()?,
            uom: between(&text, "<eml:Uom>", "</eml:Uom>")?.to_string(),
            data: data.to_vec(),
        },
    ))
}

/// A growing object's document, split: the header and the sections in it.
fn split(data: &[u8]) -> Stored {
    let mut text = String::from_utf8_lossy(data).to_string();
    let mut parts = BTreeMap::new();
    while let Some(start) = text.find(OPEN) {
        let Some(end) = text[start..].find(CLOSE).map(|e| e + start + CLOSE.len()) else {
            break;
        };
        if let Some((uid, held)) = section(&text.as_bytes()[start..end]) {
            parts.insert(uid, held);
        }
        text.replace_range(start..end, "");
    }
    let uom = between(&text, "<eml:Index>", "</eml:Index>")
        .and_then(|index| between(index, "<eml:Uom>", "</eml:Uom>"))
        .unwrap_or("")
        .to_string();
    Stored {
        header: text.into_bytes(),
        uom,
        parts,
    }
}

/// The object with its parts, put back before its `Wellbore` reference.
fn composed(stored: &Stored) -> Vec<u8> {
    let text = String::from_utf8_lossy(&stored.header).to_string();
    let parts: String = stored
        .parts
        .values()
        .map(|p| String::from_utf8_lossy(&p.data).to_string())
        .collect();
    match text.find("<witsml:Wellbore>") {
        Some(at) => format!("{}{parts}{}", &text[..at], &text[at..]).into_bytes(),
        None => format!("{text}{parts}").into_bytes(),
    }
}

fn growing(uri: &str) -> bool {
    uri.contains("WellboreGeometry")
}

fn number(value: &IndexValue) -> f64 {
    match value.item {
        IndexValueItem::Double(v) => v,
        IndexValueItem::Long(v) => v as f64,
        _ => f64::NAN,
    }
}

/// The double's own reading of ETP v1.2 §11.2.2.1.2: any overlap, or wholly
/// inside; both ends included.
fn affected(part: &Section, interval: &IndexInterval, overlapping: bool, points: bool) -> bool {
    let (start, end) = (number(&interval.start_index), number(&interval.end_index));
    if points {
        return part.min >= start && part.min <= end;
    }
    let inside = |v: f64| v >= start && v <= end;
    if overlapping {
        inside(part.min) || inside(part.max) || (part.min <= start && part.max >= end)
    } else {
        inside(part.min) && inside(part.max)
    }
}

impl Handler for GrowingStore {
    fn offer(&self) -> ProtocolOffer {
        ProtocolOffer::v12(self.protocol, Role::Store)
    }

    fn handle(&mut self, delivery: &Delivery, responder: &mut Responder<'_>) -> Result<Handled, Declined> {
        let Body::Message(message) = &delivery.body else {
            return Err(Declined("no private protocol".into()));
        };
        let knobs = self.knobs;
        let mut objects = self.objects.lock().unwrap();
        match message {
            // --- Store (4) ---------------------------------------------------
            Message::PutDataObjects(request) => {
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.data_objects.keys().cloned());
                let mut success = BTreeMap::new();
                for (key, object) in &request.data_objects {
                    let uri = object.resource.uri.clone();
                    // ETP v1.2 §9.2.2 row 21 point 4.a.
                    if growing(&uri) && objects.contains_key(&uri) && !knobs.rewrites_on_put {
                        reply
                            .failed(
                                key.clone(),
                                &EtpError::EUPDATEGROWINGOBJECT_DENIED.with_detail(uri),
                            )
                            .unwrap();
                        continue;
                    }
                    let stored = if growing(&uri) {
                        split(&object.data)
                    } else {
                        Stored {
                            header: object.data.clone(),
                            ..Default::default()
                        }
                    };
                    objects.insert(uri, stored);
                    reply.answered(key.clone()).unwrap();
                    success.insert(key.clone(), PutResponse::default());
                }
                let out = responder
                    .wire()
                    .last(&mut reply, &PutDataObjectsResponse { success })
                    .unwrap();
                responder.send_all(out);
            }
            Message::GetDataObjects(request) => {
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.uris.keys().cloned());
                let mut data_objects = BTreeMap::new();
                for (key, uri) in &request.uris {
                    match objects.get(uri) {
                        Some(stored) => {
                            reply.answered(key.clone()).unwrap();
                            let data = if knobs.no_compose {
                                stored.header.clone()
                            } else {
                                composed(stored)
                            };
                            data_objects.insert(
                                key.clone(),
                                DataObject {
                                    resource: Resource {
                                        uri: uri.clone(),
                                        ..Default::default()
                                    },
                                    format: "xml".into(),
                                    data,
                                    ..Default::default()
                                },
                            );
                        }
                        None => reply
                            .failed(key.clone(), &EtpError::ENOT_FOUND.with_detail(uri.clone()))
                            .unwrap(),
                    }
                }
                let out = responder
                    .wire()
                    .last(&mut reply, &GetDataObjectsResponse { data_objects })
                    .unwrap();
                responder.send_all(out);
            }
            Message::DeleteDataObjects(request) => {
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.uris.keys().cloned());
                let mut deleted_uris = BTreeMap::new();
                for (key, uri) in &request.uris {
                    if objects.remove(uri).is_some() {
                        reply.answered(key.clone()).unwrap();
                        deleted_uris.insert(
                            key.clone(),
                            ArrayOfString {
                                values: vec![uri.clone()],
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
                    .last(&mut reply, &DeleteDataObjectsResponse { deleted_uris })
                    .unwrap();
                responder.send_all(out);
            }
            // --- GrowingObject (6) ---------------------------------------------
            Message::PutGrowingDataObjectsHeader(request) => {
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.data_objects.keys().cloned());
                let mut success = BTreeMap::new();
                for (key, object) in &request.data_objects {
                    let uri = object.resource.uri.clone();
                    let incoming = split(&object.data);
                    match objects.get_mut(&uri) {
                        // §11.2.1.5 point 2.b.ii.
                        Some(_) if !incoming.parts.is_empty() && !knobs.updates_header_with_parts => {
                            reply
                                .failed(
                                    key.clone(),
                                    &EtpError::EUPDATEGROWINGOBJECT_DENIED.with_detail(uri),
                                )
                                .unwrap();
                            continue;
                        }
                        Some(stored) if knobs.updates_header_with_parts => *stored = incoming,
                        Some(stored) => {
                            stored.header = incoming.header;
                            stored.uom = incoming.uom;
                        }
                        None => {
                            objects.insert(uri, incoming);
                        }
                    }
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
                    match objects.get(uri) {
                        Some(stored) => {
                            reply.answered(key.clone()).unwrap();
                            let data = if knobs.header_with_parts {
                                composed(stored)
                            } else {
                                stored.header.clone()
                            };
                            data_objects.insert(
                                key.clone(),
                                DataObject {
                                    resource: Resource {
                                        uri: uri.clone(),
                                        ..Default::default()
                                    },
                                    format: "xml".into(),
                                    data,
                                    ..Default::default()
                                },
                            );
                        }
                        None => reply
                            .failed(key.clone(), &EtpError::ENOT_FOUND.with_detail(uri.clone()))
                            .unwrap(),
                    }
                }
                let out = responder
                    .wire()
                    .last(&mut reply, &GetGrowingDataObjectsHeaderResponse { data_objects })
                    .unwrap();
                responder.send_all(out);
            }
            Message::PutParts(request) => {
                let Some(stored) = objects.get_mut(&request.uri) else {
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
                    match section(&part.data) {
                        None => reply
                            .failed(
                                key.clone(),
                                &EtpError::EINVALID_OBJECT.with_detail("no MdInterval"),
                            )
                            .unwrap(),
                        // §11.2.2 row 13.3.c.
                        Some((_, held)) if held.uom != stored.uom && !knobs.mixed_units => reply
                            .failed(
                                key.clone(),
                                &EtpError::EINVALID_ARGUMENT.with_detail(format!(
                                    "`{}` is not the header's `{}`",
                                    held.uom, stored.uom
                                )),
                            )
                            .unwrap(),
                        Some((_, held)) => {
                            stored.parts.insert(part.uid.clone(), held);
                            reply.answered(key.clone()).unwrap();
                            success.insert(key.clone(), String::new());
                        }
                    }
                }
                let out = responder
                    .wire()
                    .last(&mut reply, &PutPartsResponse { success })
                    .unwrap();
                responder.send_all(out);
            }
            Message::GetParts(request) => {
                let stored = objects.get(&request.uri);
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.uids.keys().cloned());
                let mut parts = BTreeMap::new();
                for (key, uid) in &request.uids {
                    match stored.and_then(|s| s.parts.get(uid)) {
                        Some(held) => {
                            reply.answered(key.clone()).unwrap();
                            parts.insert(
                                key.clone(),
                                ObjectPart {
                                    uid: uid.clone(),
                                    data: held.data.clone(),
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
                let parts: Vec<ObjectPart> = objects
                    .get(&request.uri)
                    .map(|stored| {
                        stored
                            .parts
                            .iter()
                            .filter(|(_, held)| {
                                affected(
                                    held,
                                    &request.index_interval,
                                    request.include_overlapping_intervals,
                                    knobs.ignores_overlap,
                                )
                            })
                            .map(|(uid, held)| ObjectPart {
                                uid: uid.clone(),
                                data: held.data.clone(),
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let response = GetPartsByRangeResponse {
                    uri: request.uri.clone(),
                    format: request.format.clone(),
                    parts,
                };
                let out = responder.wire().respond(delivery, &response).unwrap();
                responder.send(out);
            }
            Message::DeleteParts(request) => {
                let mut stored = objects.get_mut(&request.uri);
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.uids.keys().cloned());
                let mut success = BTreeMap::new();
                for (key, uid) in &request.uids {
                    let held = stored.as_ref().is_some_and(|s| s.parts.contains_key(uid));
                    if held {
                        if !knobs.keeps_deleted_parts
                            && let Some(s) = stored.as_mut()
                        {
                            s.parts.remove(uid);
                        }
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
                let Some(stored) = objects.get_mut(&request.uri) else {
                    let out = responder
                        .wire()
                        .refuse(delivery, &EtpError::ENOT_FOUND.with_detail(request.uri.clone()));
                    responder.send(out);
                    return Ok(Handled::Answered);
                };
                let incoming: Vec<(String, Option<Section>)> = request
                    .parts
                    .iter()
                    .map(|p| (p.uid.clone(), section(&p.data).map(|(_, held)| held)))
                    .collect();
                let deleted: Vec<String> = stored
                    .parts
                    .iter()
                    .filter(|(_, held)| {
                        affected(
                            held,
                            &request.delete_interval,
                            request.include_overlapping_intervals,
                            false,
                        )
                    })
                    .map(|(uid, _)| uid.clone())
                    .collect();
                // §11.2.1.8 point 2.b.
                let uncovered = incoming.iter().any(|(_, held)| {
                    held.as_ref()
                        .is_none_or(|h| !affected(h, &request.delete_interval, false, false))
                });
                // Point 2.d.
                let collides = incoming
                    .iter()
                    .any(|(uid, _)| stored.parts.contains_key(uid) && !deleted.contains(uid));
                if (uncovered && !knobs.uncovered_taken) || (collides && !knobs.uid_outside_taken) {
                    let out = responder.wire().refuse(
                        delivery,
                        &EtpError::EINVALID_OPERATION.with_detail("not a replacement"),
                    );
                    responder.send(out);
                    return Ok(Handled::Answered);
                }
                for uid in deleted {
                    stored.parts.remove(&uid);
                }
                for (uid, held) in incoming {
                    if let Some(held) = held {
                        stored.parts.insert(uid, held);
                    }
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
                    match objects.get(uri) {
                        Some(stored) => {
                            reply.answered(key.clone()).unwrap();
                            metadata.insert(
                                key.clone(),
                                PartsMetadataInfo {
                                    uri: uri.clone(),
                                    name: "sections".into(),
                                    index: IndexMetadataRecord {
                                        index_kind: ChannelIndexKind::MeasuredDepth,
                                        direction: IndexDirection::Increasing,
                                        uom: stored.uom.clone(),
                                        ..Default::default()
                                    },
                                    ..Default::default()
                                },
                            );
                        }
                        None => reply
                            .failed(key.clone(), &EtpError::ENOT_FOUND.with_detail(uri.clone()))
                            .unwrap(),
                    }
                }
                let out = responder
                    .wire()
                    .last(&mut reply, &GetPartsMetadataResponse { metadata })
                    .unwrap();
                responder.send_all(out);
            }
            _ => return Err(Declined("not served".into())),
        }
        Ok(Handled::Answered)
    }
}

/// The growing checks against a store of Store (4) and GrowingObject (6),
/// and what the store holds afterwards.
fn growing_report(knobs: GrowingKnobs) -> (Report, BTreeMap<String, Stored>) {
    let objects: Objects = Arc::new(Mutex::new(BTreeMap::new()));
    let handlers: Vec<Box<dyn Handler>> = [4, 6]
        .iter()
        .map(|protocol| {
            Box::new(GrowingStore {
                protocol: *protocol,
                knobs,
                objects: Arc::clone(&objects),
            }) as Box<dyn Handler>
        })
        .collect();
    let mut client = session(handlers, true);
    let agreed = vec!["witsml21.*".to_string()];
    let mut seen = Seen::default();
    let mut report = Report::default();
    retp_conformance::growing::run(&mut client, &mut seen, &mut report, SPACE, &agreed);
    client.close("done").unwrap();
    let left = objects.lock().unwrap().clone();
    (report, left)
}

const GROWING_CHECKS: [&str; 14] = [
    "growing.header.put",
    "growing.parts.put",
    "growing.parts.get",
    "growing.metadata",
    "growing.header.get",
    "growing.store.compose",
    "growing.range.overlap",
    "growing.index.inconsistent",
    "growing.replace.uncovered",
    "growing.replace.uid-outside",
    "growing.header.update-with-parts",
    "growing.parts.delete",
    "growing.store.create-with-parts",
    "growing.store.update-denied",
];

/// A store that follows chapter 11 passes every growing check, and the
/// suite leaves nothing behind.
/// Break: in `growing::run`, skip the last `clean_up` - the store keeps
/// four objects and the second assertion fails.
#[test]
fn a_conformant_growing_store_passes_and_is_left_empty() {
    let (report, left) = growing_report(GrowingKnobs::default());
    for id in GROWING_CHECKS {
        assert_eq!(verdict(&report, id), Verdict::Pass, "{id}: {report}");
    }
    assert!(
        left.is_empty(),
        "left behind: {:?}",
        left.keys().collect::<Vec<_>>()
    );
}

/// One knob, one red finding. Each knob is the line of the double that
/// breaks a rule; the check that does not go red is not looking.
#[test]
fn each_growing_rule_broken_is_its_failure() {
    let knob = GrowingKnobs::default;
    for (knobs, id) in [
        (
            GrowingKnobs {
                ignores_overlap: true,
                ..knob()
            },
            "growing.range.overlap",
        ),
        (
            GrowingKnobs {
                header_with_parts: true,
                ..knob()
            },
            "growing.header.get",
        ),
        (
            GrowingKnobs {
                no_compose: true,
                ..knob()
            },
            "growing.store.compose",
        ),
        (
            GrowingKnobs {
                mixed_units: true,
                ..knob()
            },
            "growing.index.inconsistent",
        ),
        (
            GrowingKnobs {
                uncovered_taken: true,
                ..knob()
            },
            "growing.replace.uncovered",
        ),
        (
            GrowingKnobs {
                uid_outside_taken: true,
                ..knob()
            },
            "growing.replace.uid-outside",
        ),
        (
            GrowingKnobs {
                updates_header_with_parts: true,
                ..knob()
            },
            "growing.header.update-with-parts",
        ),
        (
            GrowingKnobs {
                rewrites_on_put: true,
                ..knob()
            },
            "growing.store.update-denied",
        ),
        (
            GrowingKnobs {
                keeps_deleted_parts: true,
                ..knob()
            },
            "growing.parts.delete",
        ),
    ] {
        let (report, _) = growing_report(knobs);
        assert_eq!(verdict(&report, id), Verdict::Fail, "{knobs:?} -> {id}: {report}");
    }
}

/// Without GrowingObject agreed, nothing is written and the report says
/// why, by name - never a pass.
/// Break: remove the `!has(6)` early return of `growing::run` - the checks
/// then run, fail, and the verdict is not `NotApplicable`.
#[test]
fn without_protocol_6_the_growing_checks_are_not_applicable() {
    let objects: Objects = Arc::new(Mutex::new(BTreeMap::new()));
    let store = GrowingStore {
        protocol: 4,
        knobs: GrowingKnobs::default(),
        objects: Arc::clone(&objects),
    };
    let mut client = session(vec![Box::new(store)], true);
    let mut seen = Seen::default();
    let mut report = Report::default();
    retp_conformance::growing::run(
        &mut client,
        &mut seen,
        &mut report,
        SPACE,
        &["witsml21.*".to_string()],
    );
    client.close("done").unwrap();
    assert_eq!(verdict(&report, "growing.*"), Verdict::NotApplicable, "{report}");
    assert!(objects.lock().unwrap().is_empty());
}
