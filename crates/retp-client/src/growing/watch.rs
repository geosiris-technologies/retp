//! Watching the parts of a growing data object as they change.
//!
//! The way is GrowingObjectNotification (7, [`super::notification`]): a
//! subscription to the object's parts, and typed events - `PartsChanged`,
//! `PartsDeleted`, `PartsReplacedByRange`, `PartSubscriptionEnded`.
//!
//! A store without protocol 7 may have StoreNotification (5). It does
//! **not** carry the parts: `ObjectChanged` comes of Store (4) operations
//! and of a header put (§10.2.2 row 9, p. 209-210), and the one event a
//! `PutParts` makes is `ObjectActiveStatusChanged`, at the first part of an
//! inactive object (§11.2.2 row 9, p. 240). So the fallback ([`Via::Store`])
//! says « the object is active » and « its header changed », and - when
//! GrowingObject (6) is agreed - reads what was added to the end of the
//! index on each of those events and on each call that asks for it
//! ([`PartWatcher::read_new`]): the parts are then read, not pushed.
//!
//! Neither way has a starting point - `SubscriptionInfo` has no field for
//! one (§23.34.16, p. 477-478) -: what was there before the subscription
//! is read with `GetPartsByRange`.

use std::time::Duration;

use retp_types::datatypes::object::{ActiveStatusKind, ContextScopeKind, ObjectChangeKind, ObjectPart};
use retp_types::datatypes::{ErrorInfo, IndexValueItem, Uuid};

use super::journal::{Journal, ReceivedRecord, monotonic_micros};
use super::notification::{
    GROWING_OBJECT_NOTIFICATION, PartNotification, PartSubscription, part_notifications, subscribe_parts,
    unsubscribe_parts,
};
use super::rows::fingerprint;
use super::writer::Listen;
use super::{GROWING_OBJECT, get_parts_by_range, md_interval, parts_metadata};
use crate::notifications::{
    Notification, STORE_NOTIFICATION, Watch, notifications, subscribe_notifications,
    unsubscribe_notifications, uuid_text,
};
use crate::operations::asynchronous::nothing_said;
use crate::{ClientError, Clock, SystemClock};

/// Which protocol a watch listens with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Via {
    /// GrowingObjectNotification (7): the parts, pushed.
    Parts,
    /// StoreNotification (5): the object's status and header, and the parts
    /// read on each event when GrowingObject (6) is agreed.
    Store,
}

/// How to watch.
#[derive(Debug, Clone, PartialEq)]
pub struct WatchOptions {
    /// With protocol 7: each notification carries the parts' data.
    pub include_object_data: bool,
    /// The format of the data.
    pub format: String,
    /// The protocol; `None` takes 7 when the session agreed it, else 5.
    pub via: Option<Via>,
    /// The subscription's uuid - the client's to choose, a new one each
    /// time (§12.2.1.2 point 5.a).
    pub request_uuid: Uuid,
}

impl WatchOptions {
    /// Without the parts' data, in XML, by whichever protocol the session
    /// has.
    pub fn new(request_uuid: Uuid) -> Self {
        WatchOptions {
            include_object_data: false,
            format: "xml".into(),
            via: None,
            request_uuid,
        }
    }
}

/// One thing a watch heard.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum WatchEvent {
    /// A notification of protocol 7.
    Parts(PartNotification),
    /// A notification of protocol 5, for the object.
    Store(Notification),
    /// Parts read at the end of the index, by the fallback: the ones whose
    /// index is past the last end seen.
    PartsRead {
        /// The parts read.
        parts: Vec<ObjectPart>,
        /// Why the read stopped early, if it did.
        ended_by: Option<ErrorInfo>,
    },
}

impl WatchEvent {
    /// Whether this ends the watch: the store ended the subscription.
    pub fn ends(&self, subscription: Uuid) -> bool {
        match self {
            WatchEvent::Parts(PartNotification::PartSubscriptionEnded { subscription: s, .. }) => {
                *s == subscription
            }
            WatchEvent::Store(Notification::Ended { subscription: s, .. }) => *s == subscription,
            _ => false,
        }
    }

    /// The line of a receive journal, heard at `received` (UTC
    /// microseconds) and `received_mono` ([`monotonic_micros`]).
    pub fn record(&self, received: i64, received_mono: i64) -> ReceivedRecord {
        let mut record = ReceivedRecord {
            event: String::new(),
            kind: None,
            subscription: None,
            uri: None,
            uids: Vec::new(),
            fingerprints: Vec::new(),
            change_time: None,
            reason: None,
            received,
            received_mono,
        };
        let parts_of = |record: &mut ReceivedRecord, parts: &[ObjectPart]| {
            record.uids = parts.iter().map(|p| p.uid.clone()).collect();
            record.fingerprints = parts
                .iter()
                .map(|p| (!p.data.is_empty()).then(|| fingerprint(&p.data)))
                .collect();
        };
        match self {
            WatchEvent::Parts(notification) => {
                record.event = notification.name().to_string();
                record.subscription = notification.subscription().map(|s| uuid_text(&s));
                match notification {
                    PartNotification::PartsChanged {
                        uri,
                        kind,
                        change_time,
                        parts,
                        ..
                    } => {
                        record.kind = Some(change_kind(*kind).to_string());
                        record.uri = Some(uri.clone());
                        record.change_time = Some(*change_time);
                        parts_of(&mut record, parts);
                    }
                    PartNotification::PartsDeleted {
                        uri,
                        change_time,
                        uids,
                        ..
                    } => {
                        record.uri = Some(uri.clone());
                        record.change_time = Some(*change_time);
                        record.uids = uids.clone();
                    }
                    PartNotification::PartsReplacedByRange {
                        uri,
                        change_time,
                        parts,
                        ..
                    } => {
                        record.uri = Some(uri.clone());
                        record.change_time = Some(*change_time);
                        parts_of(&mut record, parts);
                    }
                    PartNotification::PartSubscriptionEnded { reason, .. } => {
                        record.reason = Some(reason.clone());
                    }
                    PartNotification::Session(event) => record.reason = Some(format!("{event:?}")),
                    _ => {}
                }
            }
            WatchEvent::Store(notification) => {
                record.subscription = notification.subscription().map(|s| uuid_text(&s));
                match notification {
                    Notification::Changed { change, .. } => {
                        record.event = "ObjectChanged".into();
                        record.kind = Some(change_kind(change.change_kind).to_string());
                        record.uri = Some(change.data_object.resource.uri.clone());
                        record.change_time = Some(change.change_time);
                    }
                    Notification::ActiveStatusChanged {
                        resource,
                        status,
                        change_time,
                        ..
                    } => {
                        record.event = "ObjectActiveStatusChanged".into();
                        record.kind = Some(
                            match status {
                                ActiveStatusKind::Active => "active",
                                ActiveStatusKind::Inactive => "inactive",
                            }
                            .to_string(),
                        );
                        record.uri = Some(resource.uri.clone());
                        record.change_time = Some(*change_time);
                    }
                    Notification::Deleted { uri, change_time, .. } => {
                        record.event = "ObjectDeleted".into();
                        record.uri = Some(uri.clone());
                        record.change_time = Some(*change_time);
                    }
                    Notification::AccessRevoked { uri, change_time, .. } => {
                        record.event = "ObjectAccessRevoked".into();
                        record.uri = Some(uri.clone());
                        record.change_time = Some(*change_time);
                    }
                    Notification::Ended { reason, .. } => {
                        record.event = "SubscriptionEnded".into();
                        record.reason = Some(reason.clone());
                    }
                    Notification::Unsolicited(_) => record.event = "UnsolicitedStoreNotifications".into(),
                    Notification::Other(_) => record.event = "other".into(),
                    Notification::Session(event) => {
                        record.event = "session".into();
                        record.reason = Some(format!("{event:?}"));
                    }
                }
            }
            WatchEvent::PartsRead { parts, ended_by } => {
                record.event = "PartsRead".into();
                parts_of(&mut record, parts);
                record.reason = ended_by.as_ref().map(|e| format!("{} ({})", e.message, e.code));
            }
        }
        record
    }
}

/// `insert`, `update`... as the specification spells the kind.
pub fn change_kind(kind: ObjectChangeKind) -> &'static str {
    match kind {
        ObjectChangeKind::Insert => "insert",
        ObjectChangeKind::Update => "update",
        ObjectChangeKind::Authorized => "authorized",
        ObjectChangeKind::Joined => "joined",
        ObjectChangeKind::Unjoined => "unjoined",
        ObjectChangeKind::JoinedSubscription => "joinedSubscription",
        ObjectChangeKind::UnjoinedSubscription => "unjoinedSubscription",
    }
}

/// A watch of the parts of one growing data object.
pub struct PartWatcher {
    uri: String,
    via: Via,
    subscription: Uuid,
    format: String,
    journal: Option<Journal>,
    /// The fallback's last end of the index read.
    last_end: Option<f64>,
}

impl PartWatcher {
    /// Subscribe to the parts of the object at `uri` - or, by the fallback,
    /// to the object itself. The store's refusal of the subscription comes
    /// back as the inner `Err`; a session with neither protocol 7 nor 5 is
    /// refused by name.
    pub fn start<K: Listen>(
        client: &mut K,
        uri: &str,
        options: WatchOptions,
    ) -> Result<Result<PartWatcher, ErrorInfo>, ClientError> {
        let negotiated = client.negotiated();
        let via = match options.via {
            Some(via) => via,
            None if negotiated.protocols.contains_key(&GROWING_OBJECT_NOTIFICATION) => Via::Parts,
            None if negotiated.protocols.contains_key(&STORE_NOTIFICATION) => Via::Store,
            None => {
                return Err(ClientError::Invalid(
                    retp_proto::wire::EtpError::EUNSUPPORTED_PROTOCOL.with_detail(
                        "the session agreed neither GrowingObjectNotification (7) nor StoreNotification (5): nothing tells of a part",
                    ),
                ));
            }
        };
        let answer = match via {
            Via::Parts => {
                let mut subscription = PartSubscription::of(uri, options.request_uuid);
                subscription.include_object_data = options.include_object_data;
                subscription.format = options.format.clone();
                subscribe_parts(client, &[subscription])?
            }
            Via::Store => {
                let mut watch = Watch::of(uri, options.request_uuid);
                watch.scope = ContextScopeKind::Self_;
                watch.format = options.format.clone();
                subscribe_notifications(client, &[watch])?
            }
        };
        let answer = answer.into_iter().next().unwrap_or_else(|| Err(nothing_said()));
        Ok(answer.map(|()| PartWatcher {
            uri: uri.to_string(),
            via,
            subscription: options.request_uuid,
            format: options.format,
            journal: None,
            last_end: None,
        }))
    }

    /// Record each event in `journal`.
    pub fn journal(mut self, journal: Journal) -> Self {
        self.journal = Some(journal);
        self
    }

    /// The protocol it listens with.
    pub fn via(&self) -> Via {
        self.via
    }

    /// The subscription's uuid.
    pub fn subscription(&self) -> Uuid {
        self.subscription
    }

    /// What was heard since the last call, after giving the session a
    /// moment (its poll) - this watch's events, and the session's own.
    /// Empty is *nothing yet*.
    pub fn next<K: Listen>(&mut self, client: &mut K) -> Result<Vec<WatchEvent>, ClientError> {
        let mut events = Vec::new();
        match self.via {
            Via::Parts => {
                for notification in part_notifications(client)? {
                    if notification.subscription().is_none_or(|s| s == self.subscription) {
                        events.push(WatchEvent::Parts(notification));
                    }
                }
                self.write(&events);
            }
            Via::Store => {
                let mut read = false;
                for notification in notifications(client)? {
                    if notification
                        .subscription()
                        .is_some_and(|s| s != self.subscription)
                    {
                        continue;
                    }
                    read |= matches!(
                        notification,
                        Notification::ActiveStatusChanged { .. } | Notification::Changed { .. }
                    );
                    events.push(WatchEvent::Store(notification));
                }
                self.write(&events);
                // `read_new` journals what it read itself.
                if read && let Some(parts) = self.read_new(client)? {
                    events.push(parts);
                }
            }
        }
        Ok(events)
    }

    /// Wait up to `wait` for events, listening, and give them as they come;
    /// what the store ends stops the wait.
    pub fn wait<K: Listen>(
        &mut self,
        client: &mut K,
        wait: Duration,
    ) -> Result<Vec<WatchEvent>, ClientError> {
        let until = std::time::Instant::now() + wait;
        loop {
            let events = self.next(client)?;
            if !events.is_empty() || std::time::Instant::now() >= until {
                return Ok(events);
            }
        }
    }

    /// The fallback's read: the parts at the end of the index, past the
    /// last end it read (`GetPartsMetadata`, then `GetPartsByRange`) -
    /// `None` when the session has no GrowingObject (6) or the end did not
    /// move. A part updated in place is not seen this way: only protocol 7
    /// says it.
    pub fn read_new<K: Listen>(&mut self, client: &mut K) -> Result<Option<WatchEvent>, ClientError> {
        if !client.negotiated().protocols.contains_key(&GROWING_OBJECT) {
            return Ok(None);
        }
        let metadata = parts_metadata(client, std::slice::from_ref(&self.uri))?;
        let Some(Ok(info)) = metadata.get(&self.uri) else {
            return Ok(None);
        };
        let interval = &info.index.interval;
        let number = |item: &IndexValueItem| match item {
            IndexValueItem::Double(v) => Some(*v),
            IndexValueItem::Long(v) => Some(*v as f64),
            _ => None,
        };
        let (Some(start), Some(end)) = (
            number(&interval.start_index.item),
            number(&interval.end_index.item),
        ) else {
            return Ok(None);
        };
        if self.last_end.is_some_and(|last| last >= end) {
            return Ok(None);
        }
        let from = self.last_end.unwrap_or(start);
        let range = md_interval(from, end, &interval.uom, &interval.depth_datum);
        let read = get_parts_by_range(client, &self.uri, &range, true, &self.format)?;
        self.last_end = Some(end);
        let event = WatchEvent::PartsRead {
            parts: read.items,
            ended_by: read.ended_by,
        };
        self.write(std::slice::from_ref(&event));
        Ok(Some(event))
    }

    fn write(&mut self, events: &[WatchEvent]) {
        if let Some(journal) = self.journal.as_mut() {
            let (now, mono) = (SystemClock.now(), monotonic_micros());
            for event in events {
                // A journal that cannot be written is said once in the log; the
                // watch goes on.
                if let Err(why) = journal.write(&event.record(now, mono).to_json()) {
                    tracing::warn!("the receive journal cannot be written: {why}");
                }
            }
        }
    }

    /// End the subscription; the store's reason, or its refusal.
    pub fn stop<K: Listen>(self, client: &mut K) -> Result<Result<String, ErrorInfo>, ClientError> {
        match self.via {
            Via::Parts => unsubscribe_parts(client, self.subscription),
            Via::Store => unsubscribe_notifications(client, self.subscription),
        }
    }
}
