//! GrowingObject (6): the parts of a growing data object - a WITSML
//! trajectory's stations, the sections of a wellbore geometry - read and
//! written one object at a time (ETP v1.2, chapter 11).
//!
//! Each operation is one message of the protocol, written once over
//! [`Caller`](crate::Caller) and run on the blocking client by the function
//! of the same name beside it, as everywhere in this crate. Answers come
//! back **by key**: a part, a URI, each with its own outcome, a per-key
//! `ProtocolException` kept apart from one that ends the whole request
//! (§3.7.3), and a key the store said nothing about reported, never taken
//! for success.
//!
//! The parts are bytes in the session's format: what a part *is* (its type,
//! its index) is the data model's business, above this crate. What the
//! protocol itself says a customer must honour is checked here, before
//! anything leaves: a format the session did not agree, a part above the
//! store's `MaxPartSize` (§3.3.2.5 point 1), a header above
//! `MaxDataObjectSize` (§3.3.2.4), and one uid given twice in one request
//! (a part's uid is unique within its growing data object, §23.34.6).
//!
//! A writer that appends in batches calls [`put_parts`] in a loop: each call
//! is one `PutParts` message, answered part by part. [`writer`] does that
//! loop - sources, batches, pace, journal -; [`watch`] listens to the parts
//! as they change (GrowingObjectNotification, protocol 7, in
//! [`notification`]); [`check`] confronts what was sent, heard and held.

use std::collections::{BTreeMap, BTreeSet};

pub mod notification;
pub mod rows;

#[cfg(not(target_arch = "wasm32"))]
pub mod check;
#[cfg(not(target_arch = "wasm32"))]
pub mod journal;
#[cfg(not(target_arch = "wasm32"))]
pub mod watch;
#[cfg(not(target_arch = "wasm32"))]
pub mod writer;

use retp_proto::capabilities::names;
use retp_proto::negotiate::Negotiated;
use retp_proto::wire::{Body, EtpError, Exception};
use retp_types::datatypes::object::{
    ChangeResponseInfo, DataObject, IndexInterval, ObjectPart, PartsMetadataInfo,
};
use retp_types::datatypes::{ErrorInfo, IndexValue, IndexValueItem};
use retp_types::dispatch::Message;
use retp_types::protocol::growing_object::{
    DeleteParts, GetChangeAnnotations, GetGrowingDataObjectsHeader, GetParts, GetPartsByRange,
    GetPartsMetadata, PutGrowingDataObjectsHeader, PutParts, ReplacePartsByRange,
};

use crate::caller::{Blocking, run};
use crate::{ClientError, Listed};

/// GrowingObject, the parts of growing data objects.
pub const GROWING_OBJECT: i32 = 6;

/// The parts a range read returned, in the order they arrived, and the
/// error that ended the answer early, if one did - `ERESPONSECOUNT_EXCEEDED`
/// (30) after `MaxResponseCount` parts (§11.2.1.4 point 2.d), say.
pub type PartList = Listed<ObjectPart>;

/// Whether a refusal is `EUPDATEGROWINGOBJECT_DENIED` (23): the store would
/// not update an existing growing data object that way. ETP v1.2 §9.2.2
/// row 21 point 4.a (a `PutDataObjects` of a growing data object the store
/// already holds) and §11.2.1.5 point 2.b.ii (a `PutGrowingDataObjectsHeader`
/// that carries parts for an existing object). The way to update it is this
/// module: its header alone, then its parts.
pub fn update_denied(error: &ErrorInfo) -> bool {
    EtpError::from_code(error.code) == Some(EtpError::EUPDATEGROWINGOBJECT_DENIED)
}

/// An interval of measured depths, `min` to `max` in `uom` from
/// `depth_datum`, both ends included (§11.2.2.1.2): what
/// [`get_parts_by_range`] and [`replace_parts_by_range`] take.
pub fn md_interval(min: f64, max: f64, uom: &str, depth_datum: &str) -> IndexInterval {
    IndexInterval {
        start_index: IndexValue {
            item: IndexValueItem::Double(min),
        },
        end_index: IndexValue {
            item: IndexValueItem::Double(max),
        },
        uom: uom.to_string(),
        depth_datum: depth_datum.to_string(),
    }
}

/// The store's `MaxPartSize` (§3.3.2.5): the largest part, in bytes of its
/// uncompressed text, a request may carry. `None` when the store states
/// none - the capability has no default.
pub fn part_cap(negotiated: &Negotiated) -> Option<u64> {
    negotiated
        .theirs
        .long(names::MAX_PART_SIZE)
        .and_then(|size| u64::try_from(size).ok())
}

/// `format` must be one the session agreed (§5.3.2).
fn agreed(negotiated: &Negotiated, format: &str) -> Result<(), ClientError> {
    if negotiated.formats.iter().any(|f| f == format) {
        return Ok(());
    }
    Err(ClientError::Invalid(EtpError::EINVALID_ARGUMENT.with_detail(
        format!(
            "format `{format}` was not agreed for this session ({})",
            negotiated.formats.join(", ")
        ),
    )))
}

/// What a customer must honour before sending parts: one uid once
/// (§23.34.6), and no part above the store's `MaxPartSize` (§3.3.2.5
/// point 1, which the store answers with `EMAXSIZE_EXCEEDED` for the whole
/// request).
fn parts_fit(negotiated: &Negotiated, uri: &str, parts: &[ObjectPart]) -> Result<(), ClientError> {
    let cap = part_cap(negotiated);
    let mut uids = BTreeSet::new();
    for part in parts {
        if !uids.insert(part.uid.as_str()) {
            return Err(ClientError::Invalid(EtpError::EINVALID_ARGUMENT.with_detail(format!(
                "{uri}: part `{}` is given twice in one request; a part's uid is unique within its growing data object (§23.34.6)",
                part.uid
            ))));
        }
        if let Some(cap) = cap
            && part.data.len() as u64 > cap
        {
            return Err(ClientError::Invalid(EtpError::EMAXSIZE_EXCEEDED.with_detail(format!(
                "{uri}: part `{}` is {} bytes, more than the {cap} this store takes for one part (MaxPartSize, §3.3.2.5)",
                part.uid,
                part.data.len()
            ))));
        }
    }
    Ok(())
}

/// The refusal of a non-map request: the first error of a
/// `ProtocolException`, single or - against §3.7.3 - by key.
fn refusal_of(message: &Message) -> Option<ErrorInfo> {
    let Message::ProtocolException(exception) = message else {
        return None;
    };
    match Exception::from_message(exception).ok()? {
        Exception::Single(error) => Some(error),
        Exception::Map(errors) => errors.into_values().next(),
    }
}

pub mod asynchronous {
    use super::*;
    use crate::caller::Caller;
    use crate::operations::asynchronous::{keyed, keyed_answers, labelled, nothing_said, object_cap_in};

    /// `GetPartsMetadata` (§11.2.1.1): the index of the parts of each
    /// growing data object - its kind, unit, datum and interval -, by URI.
    pub async fn parts_metadata<K: Caller>(
        client: &mut K,
        uris: &[String],
    ) -> Result<BTreeMap<String, Result<PartsMetadataInfo, ErrorInfo>>, ClientError> {
        let labels = labelled(uris, Clone::clone);
        let request = GetPartsMetadata { uris: labels.clone() };
        keyed_answers(client, &request, labels, |message, found| {
            if let Message::GetPartsMetadataResponse(r) = message {
                for (key, info) in &r.metadata {
                    found.insert(key.clone(), info.clone());
                }
            }
        })
        .await
    }

    /// `GetGrowingDataObjectsHeader` (§11.2.1.2): each object without its
    /// parts (§11.1.2: « Get header messages do NOT return parts »), by URI,
    /// in an agreed `format`.
    pub async fn get_growing_headers<K: Caller>(
        client: &mut K,
        uris: &[String],
        format: &str,
    ) -> Result<BTreeMap<String, Result<DataObject, ErrorInfo>>, ClientError> {
        agreed(&client.negotiated(), format)?;
        let labels = labelled(uris, Clone::clone);
        let request = GetGrowingDataObjectsHeader {
            uris: labels.clone(),
            format: format.to_string(),
        };
        keyed_answers(client, &request, labels, |message, found| {
            if let Message::GetGrowingDataObjectsHeaderResponse(r) = message {
                for (key, object) in &r.data_objects {
                    found.insert(key.clone(), object.clone());
                }
            }
        })
        .await
    }

    /// `PutGrowingDataObjectsHeader` (§11.2.1.5): add each object, or replace
    /// its whole header, by URI. An object the store holds already must come
    /// **without** parts: with them the store answers
    /// `EUPDATEGROWINGOBJECT_DENIED` (23, [`update_denied`]) for its key.
    pub async fn put_growing_headers<K: Caller>(
        client: &mut K,
        objects: &[DataObject],
    ) -> Result<BTreeMap<String, Result<(), ErrorInfo>>, ClientError> {
        let negotiated = client.negotiated();
        for object in objects {
            agreed(&negotiated, &object.format)?;
            if let Some(cap) = object_cap_in(&negotiated, GROWING_OBJECT)
                && object.data.len() as u64 > cap
            {
                return Err(ClientError::Invalid(EtpError::EMAXSIZE_EXCEEDED.with_detail(format!(
                    "{} is {} bytes, more than the {cap} this store holds for one object (MaxDataObjectSize, §3.3.2.4)",
                    object.resource.uri,
                    object.data.len()
                ))));
            }
        }
        let labels = labelled(objects, |object| object.resource.uri.clone());
        let request = PutGrowingDataObjectsHeader {
            data_objects: keyed(objects),
        };
        keyed_answers(client, &request, labels, |message, found| {
            if let Message::PutGrowingDataObjectsHeaderResponse(r) = message {
                for key in r.success.keys() {
                    found.insert(key.clone(), ());
                }
            }
        })
        .await
    }

    /// `GetParts` (§11.2.1.3): parts of the growing data object at `uri`, by
    /// uid, in an agreed `format`. A uid the store does not hold comes back
    /// with its own error (`ENOT_FOUND`); the others are not lost with it.
    pub async fn get_parts<K: Caller>(
        client: &mut K,
        uri: &str,
        uids: &[String],
        format: &str,
    ) -> Result<BTreeMap<String, Result<ObjectPart, ErrorInfo>>, ClientError> {
        agreed(&client.negotiated(), format)?;
        let labels = labelled(uids, Clone::clone);
        let request = GetParts {
            uri: uri.to_string(),
            format: format.to_string(),
            uids: labels.clone(),
        };
        keyed_answers(client, &request, labels, |message, found| {
            if let Message::GetPartsResponse(r) = message {
                for (key, part) in &r.parts {
                    found.insert(key.clone(), part.clone());
                }
            }
        })
        .await
    }

    /// `GetPartsByRange` (§11.2.1.4): the parts of the growing data object at
    /// `uri` within `interval`, every message of the answer gathered.
    ///
    /// `include_overlapping_intervals` (§11.2.2.1) decides what a part that
    /// is itself an interval does: with it, any overlap brings the part;
    /// without, only a part wholly inside. A point part is in or out either
    /// way.
    ///
    /// An answer cut by the store - `ERESPONSECOUNT_EXCEEDED` after
    /// `MaxResponseCount` parts (§11.2.1.4 point 2.d) - keeps the parts that
    /// came and says why it stopped in `ended_by`. An answer that neither
    /// returned parts nor refused is said too: an empty range is a
    /// `GetPartsByRangeResponse` with no parts (point 3), not silence.
    pub async fn get_parts_by_range<K: Caller>(
        client: &mut K,
        uri: &str,
        interval: &IndexInterval,
        include_overlapping_intervals: bool,
        format: &str,
    ) -> Result<PartList, ClientError> {
        agreed(&client.negotiated(), format)?;
        let request = GetPartsByRange {
            uri: uri.to_string(),
            format: format.to_string(),
            index_interval: interval.clone(),
            include_overlapping_intervals,
        };
        let mut list = Listed {
            items: Vec::new(),
            ended_by: None,
        };
        let mut answered = false;
        for delivery in client.call(&request).await? {
            let Body::Message(message) = &delivery.body else {
                continue;
            };
            match message {
                Message::GetPartsByRangeResponse(r) => {
                    answered = true;
                    list.items.extend(r.parts.iter().cloned());
                }
                other => list.ended_by = list.ended_by.take().or_else(|| refusal_of(other)),
            }
        }
        if !answered && list.ended_by.is_none() {
            list.ended_by = Some(nothing_said());
        }
        Ok(list)
    }

    /// `PutParts` (§11.2.1.6): add or replace parts of the growing data object
    /// at `uri` - an upsert, part by part -, and say what became of each, by
    /// uid. One message per call: a writer that appends in batches calls this
    /// in a loop.
    pub async fn put_parts<K: Caller>(
        client: &mut K,
        uri: &str,
        parts: &[ObjectPart],
        format: &str,
    ) -> Result<BTreeMap<String, Result<(), ErrorInfo>>, ClientError> {
        let negotiated = client.negotiated();
        agreed(&negotiated, format)?;
        parts_fit(&negotiated, uri, parts)?;
        let labels = labelled(parts, |part| part.uid.clone());
        let request = PutParts {
            uri: uri.to_string(),
            format: format.to_string(),
            parts: keyed(parts),
        };
        keyed_answers(client, &request, labels, |message, found| {
            if let Message::PutPartsResponse(r) = message {
                for key in r.success.keys() {
                    found.insert(key.clone(), ());
                }
            }
        })
        .await
    }

    /// `DeleteParts` (§11.2.1.7): delete parts of the growing data object at
    /// `uri`, by uid. The object itself is deleted by Store (4) only
    /// (§11.2.2 row 6.c.i).
    pub async fn delete_parts<K: Caller>(
        client: &mut K,
        uri: &str,
        uids: &[String],
    ) -> Result<BTreeMap<String, Result<(), ErrorInfo>>, ClientError> {
        let labels = labelled(uids, Clone::clone);
        let request = DeleteParts {
            uri: uri.to_string(),
            uids: labels.clone(),
        };
        keyed_answers(client, &request, labels, |message, found| {
            if let Message::DeletePartsResponse(r) = message {
                for key in r.success.keys() {
                    found.insert(key.clone(), ());
                }
            }
        })
        .await
    }

    /// `ReplacePartsByRange` (§11.2.1.8): delete the parts within
    /// `delete_interval` and put `parts` in their place, **atomically** - all
    /// of it, or nothing and one error. `parts` empty deletes the range.
    ///
    /// The store refuses with `EINVALID_OPERATION` (32) a replacement part
    /// the interval does not cover, or one whose uid is still held after the
    /// deletion (points 2.b and 2.d); those are the store's to judge, on the
    /// indexes inside the parts, and come back as the inner `Err`.
    pub async fn replace_parts_by_range<K: Caller>(
        client: &mut K,
        uri: &str,
        delete_interval: &IndexInterval,
        include_overlapping_intervals: bool,
        parts: &[ObjectPart],
        format: &str,
    ) -> Result<Result<(), ErrorInfo>, ClientError> {
        let negotiated = client.negotiated();
        agreed(&negotiated, format)?;
        parts_fit(&negotiated, uri, parts)?;
        let request = ReplacePartsByRange {
            uri: uri.to_string(),
            delete_interval: delete_interval.clone(),
            include_overlapping_intervals,
            format: format.to_string(),
            parts: parts.to_vec(),
        };
        let mut done = false;
        let mut refused = None;
        for delivery in client.call(&request).await? {
            let Body::Message(message) = &delivery.body else {
                continue;
            };
            match message {
                Message::ReplacePartsByRangeResponse(_) => done = true,
                other => refused = refused.or_else(|| refusal_of(other)),
            }
        }
        // A refusal wins over a success in the same answer: the operation is
        // all or nothing, and a write whose outcome is in doubt is not done.
        Ok(match (refused, done) {
            (Some(why), _) => Err(why),
            (None, true) => Ok(()),
            (None, false) => Err(nothing_said()),
        })
    }

    /// `GetChangeAnnotations` of GrowingObject (§11.2.1.9): the intervals of
    /// each growing data object that changed since `since_change_time` (UTC
    /// microseconds; no earlier than the store's `ChangeRetentionPeriod`),
    /// all of them or the latest only, by URI.
    ///
    /// An append at the end makes no annotation (§11.1.4): a reader that
    /// comes back compares the end of the index ([`parts_metadata`]) as well.
    pub async fn change_annotations<K: Caller>(
        client: &mut K,
        uris: &[String],
        since_change_time: i64,
        latest_only: bool,
    ) -> Result<BTreeMap<String, Result<ChangeResponseInfo, ErrorInfo>>, ClientError> {
        let labels = labelled(uris, Clone::clone);
        let request = GetChangeAnnotations {
            since_change_time,
            uris: labels.clone(),
            latest_only,
        };
        keyed_answers(client, &request, labels, |message, found| {
            if let Message::GrowingObjectGetChangeAnnotationsResponse(r) = message {
                for (key, info) in &r.changes {
                    found.insert(key.clone(), info.clone());
                }
            }
        })
        .await
    }
}

/// [`asynchronous::parts_metadata`], on the blocking client.
pub fn parts_metadata<K: Blocking>(
    client: &mut K,
    uris: &[String],
) -> Result<BTreeMap<String, Result<PartsMetadataInfo, ErrorInfo>>, ClientError> {
    run(asynchronous::parts_metadata(client, uris))
}

/// [`asynchronous::get_growing_headers`], on the blocking client.
pub fn get_growing_headers<K: Blocking>(
    client: &mut K,
    uris: &[String],
    format: &str,
) -> Result<BTreeMap<String, Result<DataObject, ErrorInfo>>, ClientError> {
    run(asynchronous::get_growing_headers(client, uris, format))
}

/// [`asynchronous::put_growing_headers`], on the blocking client.
pub fn put_growing_headers<K: Blocking>(
    client: &mut K,
    objects: &[DataObject],
) -> Result<BTreeMap<String, Result<(), ErrorInfo>>, ClientError> {
    run(asynchronous::put_growing_headers(client, objects))
}

/// [`asynchronous::get_parts`], on the blocking client.
pub fn get_parts<K: Blocking>(
    client: &mut K,
    uri: &str,
    uids: &[String],
    format: &str,
) -> Result<BTreeMap<String, Result<ObjectPart, ErrorInfo>>, ClientError> {
    run(asynchronous::get_parts(client, uri, uids, format))
}

/// [`asynchronous::get_parts_by_range`], on the blocking client.
pub fn get_parts_by_range<K: Blocking>(
    client: &mut K,
    uri: &str,
    interval: &IndexInterval,
    include_overlapping_intervals: bool,
    format: &str,
) -> Result<PartList, ClientError> {
    run(asynchronous::get_parts_by_range(
        client,
        uri,
        interval,
        include_overlapping_intervals,
        format,
    ))
}

/// [`asynchronous::put_parts`], on the blocking client.
pub fn put_parts<K: Blocking>(
    client: &mut K,
    uri: &str,
    parts: &[ObjectPart],
    format: &str,
) -> Result<BTreeMap<String, Result<(), ErrorInfo>>, ClientError> {
    run(asynchronous::put_parts(client, uri, parts, format))
}

/// [`asynchronous::delete_parts`], on the blocking client.
pub fn delete_parts<K: Blocking>(
    client: &mut K,
    uri: &str,
    uids: &[String],
) -> Result<BTreeMap<String, Result<(), ErrorInfo>>, ClientError> {
    run(asynchronous::delete_parts(client, uri, uids))
}

/// [`asynchronous::replace_parts_by_range`], on the blocking client.
pub fn replace_parts_by_range<K: Blocking>(
    client: &mut K,
    uri: &str,
    delete_interval: &IndexInterval,
    include_overlapping_intervals: bool,
    parts: &[ObjectPart],
    format: &str,
) -> Result<Result<(), ErrorInfo>, ClientError> {
    run(asynchronous::replace_parts_by_range(
        client,
        uri,
        delete_interval,
        include_overlapping_intervals,
        parts,
        format,
    ))
}

/// [`asynchronous::change_annotations`], on the blocking client.
pub fn change_annotations<K: Blocking>(
    client: &mut K,
    uris: &[String],
    since_change_time: i64,
    latest_only: bool,
) -> Result<BTreeMap<String, Result<ChangeResponseInfo, ErrorInfo>>, ClientError> {
    run(asynchronous::change_annotations(
        client,
        uris,
        since_change_time,
        latest_only,
    ))
}
