//! GrowingObject (6) and GrowingObjectNotification (7) - each operation of
//! `retp_client::growing` against a store double that keeps parts in memory
//! and follows ETP v1.2 chapters 11 and 12.
//!
//! The double's index of a part is the pair of attributes `min` and `max`
//! of the bytes the test writes (`<p uid=".." min=".." max=".."/>`): what a
//! part *is* belongs to the data model, and the client under test never
//! reads it. Each test names, in a comment, the line of the client to break
//! to make it fail.
//!
//! Several sessions share one store ([`Hub`]): what one session writes, the
//! others' subscriptions hear of, pushed by the in-memory transport between
//! two requests of their client (`MemoryTransport::pushing`) - as a real
//! store pushes to another socket. A test can also push an event itself
//! ([`Hub::tell`]), and end the subscriptions to an object
//! ([`Hub::end_subscriptions`]).

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use retp_avro::Role;
use retp_client::growing::{
    delete_parts, get_growing_headers, get_parts, get_parts_by_range, md_interval, parts_metadata,
    put_growing_headers, put_parts, replace_parts_by_range, update_denied,
};
use retp_client::memory::{ManualClock, MemoryTransport};
use retp_client::{Client, ClientError, Settings, reading_client};
use retp_proto::capabilities::Value as CapabilityValue;
use retp_proto::capabilities::names;
use retp_proto::connection::{Connection, Declined, Handled, Handler, Responder};
use retp_proto::negotiate::{Offer, ProtocolOffer};
use retp_proto::wire::{Body, Delivery, EtpError, Options};
use retp_types::datatypes::channel_data::{ChannelIndexKind, IndexDirection, IndexMetadataRecord};
use retp_types::datatypes::object::{
    DataObject, IndexInterval, ObjectChangeKind, ObjectPart, PartsMetadataInfo, Resource,
};
use retp_types::datatypes::{IndexValueItem, SupportedDataObject, Uuid};
use retp_types::dispatch::Message;
use retp_types::protocol::growing_object::{
    DeletePartsResponse, GetGrowingDataObjectsHeaderResponse, GetPartsByRangeResponse,
    GetPartsMetadataResponse, GetPartsResponse, PutGrowingDataObjectsHeaderResponse, PutPartsResponse,
    ReplacePartsByRangeResponse,
};
use retp_types::protocol::growing_object_notification::{
    PartSubscriptionEnded, PartsChanged, PartsDeleted, PartsReplacedByRange,
    SubscribePartNotificationsResponse,
};

use super::T0;

mod notification;
mod scenario;
mod writing;

/// The growing data object every test writes.
const GROWN: &str = "eml:///witsml21.WellboreGeometry(6a000000-0000-4000-8000-000000000001)";
/// The store's `MaxPartSize` - the minimum §3.3.2.5 allows.
const PART_CAP: i64 = 10_000;

/// One part as the double reads it: its uid, its interval, its bytes.
#[derive(Clone)]
struct Held {
    min: f64,
    max: f64,
    data: Vec<u8>,
}

/// A growing data object: its header, its parts by uid.
#[derive(Default)]
struct Grown {
    header: Vec<u8>,
    parts: BTreeMap<String, Held>,
}

/// A subscription to the parts of one object (§12.2.1.1).
#[derive(Clone)]
struct Sub {
    session: usize,
    uuid: Uuid,
    uri: String,
    with_data: bool,
    format: String,
}

/// What a store sends on its own (§12.3), waiting for its session to listen.
#[derive(Clone)]
enum Pushed {
    Changed(PartsChanged),
    Deleted(PartsDeleted),
    Replaced(PartsReplacedByRange),
    /// One replacement sent as a multipart message (§12.3.6), one entry per
    /// message.
    ReplacedInParts(Vec<PartsReplacedByRange>),
    Ended(PartSubscriptionEnded),
}

/// The store's state, shared by its sessions.
#[derive(Default)]
struct Shared {
    objects: BTreeMap<String, Grown>,
    subscriptions: Vec<Sub>,
    outbox: BTreeMap<usize, VecDeque<Pushed>>,
    /// The store's clock of changes, one tick per operation.
    changes: i64,
}

impl Shared {
    /// The `changeTime` of the next operation.
    fn tick(&mut self) -> i64 {
        self.changes += 1;
        T0 + self.changes
    }

    /// One notification per subscription to `uri` (§12.2.2 row 9.1), made by
    /// `make`, to the subscription's session.
    fn notify(&mut self, uri: &str, make: impl Fn(&Sub) -> Option<Pushed>) {
        let subscribed: Vec<Sub> = self
            .subscriptions
            .iter()
            .filter(|s| s.uri == uri)
            .cloned()
            .collect();
        for sub in subscribed {
            if let Some(pushed) = make(&sub) {
                self.outbox.entry(sub.session).or_default().push_back(pushed);
            }
        }
    }
}

/// The parts as a notification carries them: with their data when the
/// subscription asked for it, their uids alone otherwise (§12.3.3, p. 280).
fn carried(parts: &[ObjectPart], sub: &Sub) -> Vec<ObjectPart> {
    parts
        .iter()
        .map(|p| ObjectPart {
            uid: p.uid.clone(),
            data: if sub.with_data { p.data.clone() } else { Vec::new() },
        })
        .collect()
}

/// The store every session of a test talks to.
#[derive(Clone, Default)]
struct Hub(Arc<Mutex<Shared>>);

impl Hub {
    fn lock(&self) -> MutexGuard<'_, Shared> {
        self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Push `pushed` to every subscription to `uri` - what a test makes the
    /// store say on its own. The subscription's uuid is set to each one's.
    fn tell(&self, uri: &str, pushed: Pushed) {
        self.lock().notify(uri, |sub| {
            let mut one = pushed.clone();
            match &mut one {
                Pushed::Changed(m) => m.request_uuid = sub.uuid,
                Pushed::Deleted(m) => m.request_uuid = sub.uuid,
                Pushed::Replaced(m) => m.request_uuid = sub.uuid,
                Pushed::ReplacedInParts(ms) => ms.iter_mut().for_each(|m| m.request_uuid = sub.uuid),
                Pushed::Ended(m) => m.request_uuid = sub.uuid,
            }
            Some(one)
        });
    }

    /// End every subscription to `uri`, as a store does when the object is
    /// deleted (§12.2.2 row 17.2.b): `PartSubscriptionEnded` with a reason,
    /// and nothing after it.
    fn end_subscriptions(&self, uri: &str, reason: &str) {
        let mut shared = self.lock();
        shared.notify(uri, |sub| {
            Some(Pushed::Ended(PartSubscriptionEnded {
                reason: reason.to_string(),
                request_uuid: sub.uuid,
            }))
        });
        shared.subscriptions.retain(|s| s.uri != uri);
    }

    /// How many subscriptions the store holds.
    fn subscriptions(&self) -> usize {
        self.lock().subscriptions.len()
    }

    /// The bytes of what session `session` is owed, written on its
    /// connection.
    fn drain(&self, session: usize, server: &mut Connection) -> Vec<Vec<u8>> {
        let pending: Vec<Pushed> = self
            .lock()
            .outbox
            .get_mut(&session)
            .map(|queue| queue.drain(..).collect())
            .unwrap_or_default();
        pending
            .into_iter()
            .flat_map(|pushed| -> Vec<Vec<u8>> {
                match pushed {
                    Pushed::Changed(m) => server.notify(&m).ok().map(|out| out.bytes).into_iter().collect(),
                    Pushed::Deleted(m) => server.notify(&m).ok().map(|out| out.bytes).into_iter().collect(),
                    Pushed::Replaced(m) => server.notify(&m).ok().map(|out| out.bytes).into_iter().collect(),
                    Pushed::Ended(m) => server.notify(&m).ok().map(|out| out.bytes).into_iter().collect(),
                    Pushed::ReplacedInParts(messages) => {
                        let mut multipart = server.wire().begin(7, false, Options::default());
                        let (last, rest) = messages.split_last().expect("a multipart has parts");
                        let mut bytes = Vec::new();
                        for message in rest {
                            bytes.push(server.wire().part(&mut multipart, message).unwrap().bytes);
                        }
                        let closing = server.wire().last(&mut multipart, last).unwrap();
                        bytes.extend(closing.into_iter().map(|out| out.bytes));
                        bytes
                    }
                }
            })
            .collect()
    }
}

/// The double of a store that speaks GrowingObject, one per session.
struct GrowingStore {
    hub: Hub,
    /// `MaxResponseCount` of a range read (§11.2.1.4 point 2.d).
    max_response: Option<usize>,
    /// How many `PutParts` arrived.
    puts: Arc<AtomicUsize>,
}

/// The double of a store that speaks GrowingObjectNotification, one per
/// session.
struct PartNotifier {
    hub: Hub,
    session: usize,
}

/// An attribute of a part's bytes: `name="value"`.
fn attribute(data: &[u8], name: &str) -> Option<String> {
    let text = String::from_utf8_lossy(data);
    let start = text.find(&format!("{name}=\""))? + name.len() + 2;
    let end = text[start..].find('"')? + start;
    Some(text[start..end].to_string())
}

fn bound(value: &IndexValueItem) -> f64 {
    match value {
        IndexValueItem::Double(v) => *v,
        IndexValueItem::Long(v) => *v as f64,
        _ => f64::NAN,
    }
}

/// §11.2.2.1.2: whether a part `[top, base]` is within `[start, end]`,
/// inclusive, with or without the parts that only overlap.
fn selected(top: f64, base: f64, start: f64, end: f64, overlapping: bool) -> bool {
    if overlapping {
        (top >= start && top <= end) || (base >= start && base <= end) || (top <= start && base >= end)
    } else {
        top >= start && top <= end && base >= start && base <= end
    }
}

impl GrowingStore {
    fn interval_of(interval: &IndexInterval) -> (f64, f64) {
        (bound(&interval.start_index.item), bound(&interval.end_index.item))
    }

    /// A part's index: the attributes `min` and `max` of the test's parts,
    /// or the measured depth of a WITSML `TrajectoryStation` as the
    /// writer's builder writes it (`<eml:MeasuredDepth uom="..">md<`).
    fn parse(part: &ObjectPart) -> Option<Held> {
        if let (Some(min), Some(max)) = (attribute(&part.data, "min"), attribute(&part.data, "max")) {
            return Some(Held {
                min: min.parse().ok()?,
                max: max.parse().ok()?,
                data: part.data.clone(),
            });
        }
        let text = String::from_utf8_lossy(&part.data);
        let start = text.find("<eml:MeasuredDepth")?;
        let value = &text[start..];
        let value = &value[value.find('>')? + 1..];
        let md: f64 = value[..value.find('<')?].trim().parse().ok()?;
        Some(Held {
            min: md,
            max: md,
            data: part.data.clone(),
        })
    }
}

impl Handler for GrowingStore {
    fn offer(&self) -> ProtocolOffer {
        ProtocolOffer::v12(6, Role::Store)
    }

    fn handle(&mut self, delivery: &Delivery, responder: &mut Responder<'_>) -> Result<Handled, Declined> {
        let Body::Message(message) = &delivery.body else {
            return Err(Declined("no private protocol".into()));
        };
        let mut shared = self.hub.lock();
        match message {
            Message::PutGrowingDataObjectsHeader(request) => {
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.data_objects.keys().cloned());
                let mut success = BTreeMap::new();
                for (key, object) in &request.data_objects {
                    let uri = object.resource.uri.clone();
                    let with_parts = String::from_utf8_lossy(&object.data).contains("<p ");
                    // §11.2.1.5 point 2.b.ii.
                    if shared.objects.contains_key(&uri) && with_parts {
                        reply
                            .failed(
                                key.clone(),
                                &EtpError::EUPDATEGROWINGOBJECT_DENIED.with_detail(uri.clone()),
                            )
                            .unwrap();
                        continue;
                    }
                    shared.objects.entry(uri).or_default().header = object.data.clone();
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
                    match shared.objects.get(uri) {
                        Some(grown) => {
                            reply.answered(key.clone()).unwrap();
                            data_objects.insert(
                                key.clone(),
                                DataObject {
                                    resource: Resource {
                                        uri: uri.clone(),
                                        ..Default::default()
                                    },
                                    format: "xml".into(),
                                    data: grown.header.clone(),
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
                self.puts.fetch_add(1, Ordering::SeqCst);
                let change_time = shared.tick();
                let Some(grown) = shared.objects.get_mut(&request.uri) else {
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
                let (mut inserted, mut updated) = (Vec::new(), Vec::new());
                for (key, part) in &request.parts {
                    match GrowingStore::parse(part) {
                        Some(held) => {
                            // Upsert (§11.2.1.6 point 1.b): the kind says which.
                            match grown.parts.insert(part.uid.clone(), held) {
                                None => inserted.push(part.clone()),
                                Some(_) => updated.push(part.clone()),
                            }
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
                // §12.2.2 row 12.2.b: inserted and updated parts, two
                // notifications.
                for (kind, parts) in [
                    (ObjectChangeKind::Insert, inserted),
                    (ObjectChangeKind::Update, updated),
                ] {
                    if parts.is_empty() {
                        continue;
                    }
                    shared.notify(&request.uri, |sub| {
                        Some(Pushed::Changed(PartsChanged {
                            uri: request.uri.clone(),
                            request_uuid: sub.uuid,
                            change_kind: kind,
                            change_time,
                            format: sub.format.clone(),
                            parts: carried(&parts, sub),
                        }))
                    });
                }
            }
            Message::GetParts(request) => {
                // One part per message: the client must gather them all.
                let grown = shared.objects.get(&request.uri);
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.uids.keys().cloned());
                for (key, uid) in &request.uids {
                    match grown.and_then(|g| g.parts.get(uid)) {
                        Some(held) => {
                            reply.answered(key.clone()).unwrap();
                            let one = GetPartsResponse {
                                uri: request.uri.clone(),
                                format: request.format.clone(),
                                parts: [(
                                    key.clone(),
                                    ObjectPart {
                                        uid: uid.clone(),
                                        data: held.data.clone(),
                                    },
                                )]
                                .into_iter()
                                .collect(),
                            };
                            let out = responder.wire().part(&mut reply, &one).unwrap();
                            responder.send(out);
                        }
                        None => reply
                            .failed(key.clone(), &EtpError::ENOT_FOUND.with_detail(uid.clone()))
                            .unwrap(),
                    }
                }
                let closing = GetPartsResponse {
                    uri: request.uri.clone(),
                    format: request.format.clone(),
                    parts: BTreeMap::new(),
                };
                let out = responder.wire().last(&mut reply, &closing).unwrap();
                responder.send_all(out);
            }
            Message::GetPartsByRange(request) => {
                let (start, end) = GrowingStore::interval_of(&request.index_interval);
                let mut parts: Vec<(f64, ObjectPart)> = shared
                    .objects
                    .get(&request.uri)
                    .map(|g| {
                        g.parts
                            .iter()
                            .filter(|(_, h)| {
                                selected(h.min, h.max, start, end, request.include_overlapping_intervals)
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
                parts.sort_by(|a, b| a.0.total_cmp(&b.0));
                let parts: Vec<ObjectPart> = parts.into_iter().map(|(_, p)| p).collect();
                let response = |parts: Vec<ObjectPart>| GetPartsByRangeResponse {
                    uri: request.uri.clone(),
                    format: request.format.clone(),
                    parts,
                };
                match self.max_response {
                    // §11.2.1.4 point 2.d: the parts up to the limit, then
                    // the error that ends the answer.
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
                let change_time = shared.tick();
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.uids.keys().cloned());
                let mut success = BTreeMap::new();
                let mut gone_uids = Vec::new();
                for (key, uid) in &request.uids {
                    let gone = shared
                        .objects
                        .get_mut(&request.uri)
                        .is_some_and(|g| g.parts.remove(uid).is_some());
                    if gone {
                        gone_uids.push(uid.clone());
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
                // §12.2.2 row 16.2.
                if !gone_uids.is_empty() {
                    shared.notify(&request.uri, |sub| {
                        Some(Pushed::Deleted(PartsDeleted {
                            uri: request.uri.clone(),
                            request_uuid: sub.uuid,
                            change_time,
                            uids: gone_uids.clone(),
                        }))
                    });
                }
            }
            Message::ReplacePartsByRange(request) => {
                let change_time = shared.tick();
                let (start, end) = GrowingStore::interval_of(&request.delete_interval);
                let Some(grown) = shared.objects.get_mut(&request.uri) else {
                    let out = responder
                        .wire()
                        .refuse(delivery, &EtpError::ENOT_FOUND.with_detail(request.uri.clone()));
                    responder.send(out);
                    return Ok(Handled::Answered);
                };
                let incoming: Vec<(String, Option<Held>)> = request
                    .parts
                    .iter()
                    .map(|p| (p.uid.clone(), GrowingStore::parse(p)))
                    .collect();
                // §11.2.1.8 point 2.b: every replacement covered by the interval.
                let uncovered = incoming.iter().any(|(_, held)| {
                    held.as_ref()
                        .is_none_or(|h| !selected(h.min, h.max, start, end, false))
                });
                let deleted: Vec<String> = grown
                    .parts
                    .iter()
                    .filter(|(_, h)| {
                        selected(h.min, h.max, start, end, request.include_overlapping_intervals)
                    })
                    .map(|(uid, _)| uid.clone())
                    .collect();
                // Point 2.d: a replacement replaces only what the message deletes.
                let collides = incoming
                    .iter()
                    .any(|(uid, _)| grown.parts.contains_key(uid) && !deleted.contains(uid));
                if uncovered || collides {
                    let out = responder.wire().refuse(
                        delivery,
                        &EtpError::EINVALID_OPERATION.with_detail(if uncovered {
                            "a replacement part is not covered by the delete interval"
                        } else {
                            "a replacement part has the uid of a part that stays"
                        }),
                    );
                    responder.send(out);
                    return Ok(Handled::Answered);
                }
                for uid in deleted {
                    grown.parts.remove(&uid);
                }
                for (uid, held) in incoming {
                    grown.parts.insert(uid, held.expect("checked above"));
                }
                let out = responder
                    .wire()
                    .respond(delivery, &ReplacePartsByRangeResponse {})
                    .unwrap();
                responder.send(out);
                // §12.2.2 row 13.2: one notification for the range.
                shared.notify(&request.uri, |sub| {
                    Some(Pushed::Replaced(PartsReplacedByRange {
                        uri: request.uri.clone(),
                        request_uuid: sub.uuid,
                        change_time,
                        deleted_interval: request.delete_interval.clone(),
                        include_overlapping_intervals: request.include_overlapping_intervals,
                        format: sub.format.clone(),
                        parts: carried(&request.parts, sub),
                    }))
                });
            }
            Message::GetPartsMetadata(request) => {
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.uris.keys().cloned());
                let mut metadata = BTreeMap::new();
                for (key, uri) in &request.uris {
                    match shared.objects.get(uri) {
                        Some(grown) => {
                            let low = grown.parts.values().map(|h| h.min).fold(f64::INFINITY, f64::min);
                            let high = grown
                                .parts
                                .values()
                                .map(|h| h.max)
                                .fold(f64::NEG_INFINITY, f64::max);
                            reply.answered(key.clone()).unwrap();
                            metadata.insert(
                                key.clone(),
                                PartsMetadataInfo {
                                    uri: uri.clone(),
                                    name: "sections".into(),
                                    index: IndexMetadataRecord {
                                        index_kind: ChannelIndexKind::MeasuredDepth,
                                        interval: md_interval(low, high, "ft", ""),
                                        direction: IndexDirection::Increasing,
                                        uom: "ft".into(),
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
            _ => return Err(Declined("not in this growing store".into())),
        }
        Ok(Handled::Answered)
    }
}

impl Handler for PartNotifier {
    fn offer(&self) -> ProtocolOffer {
        ProtocolOffer::v12(7, Role::Store)
    }

    fn handle(&mut self, delivery: &Delivery, responder: &mut Responder<'_>) -> Result<Handled, Declined> {
        let Body::Message(message) = &delivery.body else {
            return Err(Declined("no private protocol".into()));
        };
        let mut shared = self.hub.lock();
        match message {
            Message::SubscribePartNotifications(request) => {
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.request.keys().cloned());
                let mut success = BTreeMap::new();
                for (key, info) in &request.request {
                    let uri = &info.context.uri;
                    // §12.2.2 row 6.2: an object the store holds, no types,
                    // a uuid not in use.
                    let refusal = if !shared.objects.contains_key(uri) {
                        Some(EtpError::ENOT_FOUND.with_detail(uri.clone()))
                    } else if !info.context.data_object_types.is_empty() {
                        Some(EtpError::EINVALID_ARGUMENT.with_detail("dataObjectTypes must be empty"))
                    } else if shared.subscriptions.iter().any(|s| s.uuid == info.request_uuid) {
                        Some(EtpError::EINVALID_ARGUMENT.with_detail("requestUuid already in use"))
                    } else {
                        None
                    };
                    match refusal {
                        Some(incident) => reply.failed(key.clone(), &incident).unwrap(),
                        None => {
                            shared.subscriptions.push(Sub {
                                session: self.session,
                                uuid: info.request_uuid,
                                uri: uri.clone(),
                                with_data: info.include_object_data,
                                format: info.format.clone(),
                            });
                            reply.answered(key.clone()).unwrap();
                            success.insert(key.clone(), String::new());
                        }
                    }
                }
                let out = responder
                    .wire()
                    .last(&mut reply, &SubscribePartNotificationsResponse { success })
                    .unwrap();
                responder.send_all(out);
            }
            Message::UnsubscribePartNotification(request) => {
                let held = shared
                    .subscriptions
                    .iter()
                    .position(|s| s.uuid == request.request_uuid && s.session == self.session);
                match held {
                    Some(at) => {
                        shared.subscriptions.remove(at);
                        let ended = PartSubscriptionEnded {
                            reason: "unsubscribed by the customer".into(),
                            request_uuid: request.request_uuid,
                        };
                        let out = responder.wire().respond(delivery, &ended).unwrap();
                        responder.send(out);
                    }
                    // §12.2.1.2 point 3.
                    None => {
                        let out = responder.wire().refuse(
                            delivery,
                            &EtpError::ENOT_FOUND.with_detail("no such subscription"),
                        );
                        responder.send(out);
                    }
                }
            }
            _ => return Err(Declined("not in this notifier".into())),
        }
        Ok(Handled::Answered)
    }
}

/// A session with `hub`, as session number `session`, and the count of
/// `PutParts` it received.
fn open_on(
    hub: &Hub,
    session: usize,
    max_response: Option<usize>,
) -> (Client<MemoryTransport, ManualClock>, Arc<AtomicUsize>) {
    let puts = Arc::new(AtomicUsize::new(0));
    let mut offer = Offer::new("a growing store", "0.1", Uuid([2; 16]));
    offer.data_objects = vec![SupportedDataObject {
        qualified_type: "witsml21.*".into(),
        data_object_capabilities: BTreeMap::new(),
    }];
    offer.endpoint = offer
        .endpoint
        .set(names::MAX_PART_SIZE, CapabilityValue::Long(PART_CAP))
        .unwrap();
    let store = GrowingStore {
        hub: hub.clone(),
        max_response,
        puts: Arc::clone(&puts),
    };
    let notifier = PartNotifier {
        hub: hub.clone(),
        session,
    };
    let server = Connection::server(
        offer,
        vec![Box::new(store), Box::new(notifier)],
        None,
        Uuid([0xAB; 16]),
        T0,
    )
    .unwrap();
    let clock = ManualClock::new(T0);
    let pushes = hub.clone();
    let transport =
        MemoryTransport::new(server, clock.clone()).pushing(move |server| pushes.drain(session, server));
    let (offer, handlers) = reading_client("test client", "0.1", Uuid([1; 16]), &["witsml21.*".to_string()]);
    let client = Client::open(transport, clock, offer, handlers, None, Settings::default()).unwrap();
    (client, puts)
}

/// A session with a growing store that holds nothing yet, and the count of
/// `PutParts` it received.
fn open(max_response: Option<usize>) -> (Client<MemoryTransport, ManualClock>, Arc<AtomicUsize>) {
    open_on(&Hub::default(), 1, max_response)
}

fn header(with_parts: bool) -> DataObject {
    let parts = if with_parts {
        "<p uid=\"a\" min=\"1000\" max=\"2000\"/>"
    } else {
        ""
    };
    DataObject {
        resource: Resource {
            uri: GROWN.into(),
            ..Default::default()
        },
        format: "xml".into(),
        data: format!("<WellboreGeometry>{parts}</WellboreGeometry>").into_bytes(),
        ..Default::default()
    }
}

fn part(uid: &str, min: f64, max: f64) -> ObjectPart {
    ObjectPart {
        uid: uid.into(),
        data: format!("<p uid=\"{uid}\" min=\"{min}\" max=\"{max}\"/>").into_bytes(),
    }
}

/// The three range parts of ETP v1.2 §11.2.2.1.1: 1,000-2,000,
/// 2,000-3,000 and 3,000-4,000 ft.
fn three_sections(client: &mut Client<MemoryTransport, ManualClock>) {
    let put = put_growing_headers(client, &[header(false)]).unwrap();
    assert!(matches!(put.get(GROWN), Some(Ok(()))), "{put:?}");
    let parts = [
        part("a", 1000.0, 2000.0),
        part("b", 2000.0, 3000.0),
        part("c", 3000.0, 4000.0),
    ];
    let answers = put_parts(client, GROWN, &parts, "xml").unwrap();
    for uid in ["a", "b", "c"] {
        assert!(matches!(answers.get(uid), Some(Ok(()))), "{uid}: {answers:?}");
    }
}

fn uids(parts: &[ObjectPart]) -> Vec<String> {
    parts.iter().map(|p| p.uid.clone()).collect()
}

/// A header goes in and comes back by URI (§11.2.1.5, §11.2.1.2).
/// Break: in `put_growing_headers`, drop the `found.insert` of the
/// `PutGrowingDataObjectsHeaderResponse` arm - the key is then "answered
/// nothing" and the first assertion fails.
#[test]
fn a_growing_header_goes_in_and_comes_back() {
    let (mut client, _) = open(None);
    let put = put_growing_headers(&mut client, &[header(false)]).unwrap();
    assert!(matches!(put.get(GROWN), Some(Ok(()))), "{put:?}");
    let back = get_growing_headers(&mut client, &[GROWN.to_string()], "xml").unwrap();
    let object = back.get(GROWN).unwrap().as_ref().unwrap();
    assert_eq!(object.data, header(false).data);
}

/// §11.2.1.5 point 2.b.ii: parts in the header of an object the store holds
/// are refused `EUPDATEGROWINGOBJECT_DENIED` (23), and the client names it.
/// Break: make `update_denied` compare with `EREQUEST_DENIED`.
#[test]
fn a_header_with_parts_for_an_existing_object_is_denied_by_name() {
    let (mut client, _) = open(None);
    put_growing_headers(&mut client, &[header(false)]).unwrap();
    let again = put_growing_headers(&mut client, &[header(true)]).unwrap();
    let error = again.get(GROWN).unwrap().as_ref().unwrap_err();
    assert!(update_denied(error), "{error:?}");
}

/// Parts put come back, each by its uid, gathered from one message per
/// part; an unknown uid has its own `ENOT_FOUND` and takes nothing with it
/// (§11.2.1.6, §11.2.1.3).
/// Break: in `get_parts`, keep only the last `GetPartsResponse` (replace
/// the map instead of inserting into it) - "a" and "b" go missing.
#[test]
fn parts_come_back_by_uid_across_messages() {
    let (mut client, _) = open(None);
    three_sections(&mut client);
    let asked: Vec<String> = ["a", "b", "c", "zz"].iter().map(|s| s.to_string()).collect();
    let back = get_parts(&mut client, GROWN, &asked, "xml").unwrap();
    for (uid, min, max) in [
        ("a", 1000.0, 2000.0),
        ("b", 2000.0, 3000.0),
        ("c", 3000.0, 4000.0),
    ] {
        let got = back.get(uid).unwrap().as_ref().unwrap();
        assert_eq!(got.data, part(uid, min, max).data, "{uid}");
    }
    let missing = back.get("zz").unwrap().as_ref().unwrap_err();
    assert_eq!(missing.code, EtpError::ENOT_FOUND.code());
}

/// ETP v1.2 §11.2.2.1.1, the specification's own example: a request of
/// 1,500-3,500 ft takes the three range parts with
/// `includeOverlappingIntervals`, only the second without.
/// Break: in `get_parts_by_range`, send `include_overlapping_intervals:
/// true` whatever the caller asked - the second read gets three parts.
#[test]
fn a_range_read_follows_include_overlapping_intervals() {
    let (mut client, _) = open(None);
    three_sections(&mut client);
    let interval = md_interval(1500.0, 3500.0, "ft", "");
    let with = get_parts_by_range(&mut client, GROWN, &interval, true, "xml").unwrap();
    assert_eq!(with.ended_by, None);
    assert_eq!(uids(&with.items), ["a", "b", "c"]);
    let without = get_parts_by_range(&mut client, GROWN, &interval, false, "xml").unwrap();
    assert_eq!(without.ended_by, None);
    assert_eq!(uids(&without.items), ["b"]);
}

/// §11.2.1.4 point 2.d: a store over `MaxResponseCount` sends that many
/// parts, then `ERESPONSECOUNT_EXCEEDED` (30). The parts are kept and the
/// reason is said.
/// Break: in `get_parts_by_range`, `return` an empty list on the first
/// exception - the two parts are lost.
#[test]
fn a_range_cut_by_the_response_count_keeps_its_parts_and_says_why() {
    let (mut client, _) = open(Some(2));
    three_sections(&mut client);
    let interval = md_interval(0.0, 5000.0, "ft", "");
    let cut = get_parts_by_range(&mut client, GROWN, &interval, true, "xml").unwrap();
    assert_eq!(uids(&cut.items), ["a", "b"]);
    assert_eq!(
        cut.ended_by.map(|e| e.code),
        Some(EtpError::ERESPONSECOUNT_EXCEEDED.code())
    );
}

/// Deleting parts answers by uid (§11.2.1.7), and the metadata then gives
/// the index of what is left (§11.2.1.1).
/// Break: in `delete_parts`, read `PutPartsResponse` instead of
/// `DeletePartsResponse` - "b" is then "answered nothing".
#[test]
fn parts_are_deleted_by_uid_and_the_metadata_follows() {
    let (mut client, _) = open(None);
    three_sections(&mut client);
    let gone = delete_parts(&mut client, GROWN, &["c".to_string(), "zz".to_string()]).unwrap();
    assert!(matches!(gone.get("c"), Some(Ok(()))), "{gone:?}");
    assert_eq!(
        gone.get("zz").unwrap().as_ref().unwrap_err().code,
        EtpError::ENOT_FOUND.code()
    );
    let metadata = parts_metadata(&mut client, &[GROWN.to_string()]).unwrap();
    let index = &metadata.get(GROWN).unwrap().as_ref().unwrap().index;
    assert_eq!(index.index_kind, ChannelIndexKind::MeasuredDepth);
    assert_eq!(index.interval, md_interval(1000.0, 3000.0, "ft", ""));
}

/// §11.2.1.8: a replacement outside the delete interval is refused
/// `EINVALID_OPERATION` (32) and nothing changes; a covered one replaces
/// the range at once.
/// Break: in `replace_parts_by_range`, map `(Some(why), _)` to `Ok(())` -
/// the refusal is read as done and the first assertion fails.
#[test]
fn a_range_is_replaced_whole_or_not_at_all() {
    let (mut client, _) = open(None);
    three_sections(&mut client);
    let middle = md_interval(2000.0, 3000.0, "ft", "");
    let outside = replace_parts_by_range(
        &mut client,
        GROWN,
        &middle,
        false,
        &[part("b2", 2100.0, 3500.0)],
        "xml",
    )
    .unwrap();
    assert_eq!(outside.unwrap_err().code, EtpError::EINVALID_OPERATION.code());
    let all = md_interval(0.0, 5000.0, "ft", "");
    let unchanged = get_parts_by_range(&mut client, GROWN, &all, true, "xml").unwrap();
    assert_eq!(uids(&unchanged.items), ["a", "b", "c"]);
    let covered = replace_parts_by_range(
        &mut client,
        GROWN,
        &middle,
        false,
        &[part("b2", 2100.0, 2900.0)],
        "xml",
    )
    .unwrap();
    assert_eq!(covered, Ok(()));
    let after = get_parts_by_range(&mut client, GROWN, &all, true, "xml").unwrap();
    assert_eq!(uids(&after.items), ["a", "b2", "c"]);
}

/// §3.3.2.5 point 1: a part above the store's `MaxPartSize` is the
/// customer's to hold back - refused by name, and nothing leaves.
/// Break: remove the `MaxPartSize` test of `parts_fit` - the request goes,
/// and the count of `PutParts` is 1.
#[test]
fn a_part_above_max_part_size_is_refused_before_it_leaves() {
    let (mut client, puts) = open(None);
    put_growing_headers(&mut client, &[header(false)]).unwrap();
    let big = ObjectPart {
        uid: "big".into(),
        data: vec![b'x'; PART_CAP as usize + 1],
    };
    match put_parts(&mut client, GROWN, &[big], "xml") {
        Err(ClientError::Invalid(incident)) => {
            assert_eq!(incident.code(), EtpError::EMAXSIZE_EXCEEDED.code())
        }
        other => panic!("expected a refusal before sending, got {other:?}"),
    }
    assert_eq!(puts.load(Ordering::SeqCst), 0);
}

/// Ten parts and more keep their uids: the keys of a map request sort as
/// text (`"10"` before `"2"`), and a request built by zipping those sorted
/// keys with the parts would file each answer under another part's uid.
/// The second part has no index, so the store refuses that key alone; the
/// refusal must come back under `p01`.
/// Break: build `PutParts.parts` as `labels.keys().cloned().zip(parts...)`
/// in `put_parts` - the refusal then comes back under `p09`.
#[test]
fn ten_parts_and_more_keep_their_uids() {
    let (mut client, _) = open(None);
    put_growing_headers(&mut client, &[header(false)]).unwrap();
    let parts: Vec<ObjectPart> = (0..12)
        .map(|i| {
            if i == 1 {
                ObjectPart {
                    uid: "p01".into(),
                    data: b"<p uid=\"p01\"/>".to_vec(),
                }
            } else {
                part(&format!("p{i:02}"), 100.0 * i as f64, 100.0 * i as f64 + 50.0)
            }
        })
        .collect();
    let answers = put_parts(&mut client, GROWN, &parts, "xml").unwrap();
    assert_eq!(answers.len(), 12);
    for (uid, answer) in &answers {
        if uid == "p01" {
            assert_eq!(
                answer.as_ref().unwrap_err().code,
                EtpError::EINVALID_OBJECT.code()
            );
        } else {
            assert!(answer.is_ok(), "{uid}: {answer:?}");
        }
    }
}
