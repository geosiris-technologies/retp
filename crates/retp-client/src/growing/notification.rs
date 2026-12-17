//! GrowingObjectNotification (7): what a store says **on its own** about the
//! parts of a growing data object a client subscribed to (ETP v1.2,
//! chapter 12).
//!
//! The pattern is StoreNotification's ([`crate::notifications`]): a
//! subscription names its context and a uuid the store repeats in every
//! notification of it (§12.2.1.1 point 1.b.i); the protocol's stream is kept
//! apart from everything else that arrives unasked, and
//! [`part_notifications`] gives what came since the last call, typed.
//!
//! What a subscription is allowed to be is the store's to judge (§12.2.2
//! row 6.2): a URI of a growing data object it holds, no data object types,
//! a request uuid not in use, a format the session agreed. The last two are
//! the customer's own to keep, and are refused here before anything leaves.
//!
//! Two things a reader must know, both from the specification:
//! - no subscription has a starting point (`SubscriptionInfo` carries no
//!   time and no index, §23.34.16): what was written before the answer is
//!   read with GrowingObject ([`super::get_parts_by_range`]);
//! - a store **may** merge notifications (§11.2.1.6 point 4.c): the latest
//!   state of each part is what is owed, not one message per write.

use std::collections::BTreeSet;

use retp_proto::connection::Event;
use retp_proto::wire::{Body, Delivery, EtpError, Exception};
use retp_types::datatypes::object::{
    ContextInfo, ContextScopeKind, IndexInterval, ObjectChangeKind, ObjectPart, SubscriptionInfo,
};
use retp_types::datatypes::{ErrorInfo, Uuid};
use retp_types::dispatch::Message;
use retp_types::protocol::growing_object_notification::{
    SubscribePartNotifications, UnsubscribePartNotification,
};

use crate::ClientError;
use crate::caller::{Blocking, run};

/// GrowingObjectNotification, the notifications of the parts of growing
/// data objects.
pub const GROWING_OBJECT_NOTIFICATION: i32 = 7;

/// The protocol capability that caps the subscriptions of a session, each
/// protocol on its own (§12.2.3, p. 276; minimum 100).
pub const MAX_SUBSCRIPTION_SESSION_COUNT: &str = "MaxSubscriptionSessionCount";

/// One subscription to the parts of one growing data object.
#[derive(Debug, Clone, PartialEq)]
pub struct PartSubscription {
    /// The growing data object's URI (§12.2.2 row 6.2.a.i).
    pub uri: String,
    /// Whether each notification carries the parts' data, not only their
    /// uids (§12.2.1.1 point 1.b.ii; §12.3.3, p. 280).
    pub include_object_data: bool,
    /// The format the data comes in - one the session agreed (row 6.2.c).
    pub format: String,
    /// The uuid the store repeats in every notification of this
    /// subscription, and the one to end it by. The client's to choose
    /// (`native::random_uuid`), never one already in use (row 6.2.b).
    pub request_uuid: Uuid,
}

impl PartSubscription {
    /// The parts of the growing data object at `uri`, without their data,
    /// in XML.
    pub fn of(uri: impl Into<String>, request_uuid: Uuid) -> Self {
        PartSubscription {
            uri: uri.into(),
            include_object_data: false,
            format: "xml".into(),
            request_uuid,
        }
    }

    /// The same, each notification carrying the parts' data.
    pub fn with_data(mut self) -> Self {
        self.include_object_data = true;
        self
    }

    /// As the wire says it. The context is the object itself: §12.2.2 row
    /// 6.2.a asks for the URI of a growing data object and **no**
    /// `dataObjectTypes`, and says nothing more of the context.
    pub fn info(&self) -> SubscriptionInfo {
        SubscriptionInfo {
            context: ContextInfo {
                uri: self.uri.clone(),
                depth: 1,
                data_object_types: Vec::new(),
                ..Default::default()
            },
            scope: ContextScopeKind::Self_,
            request_uuid: self.request_uuid,
            include_object_data: self.include_object_data,
            format: self.format.clone(),
        }
    }
}

/// One thing the store said on its own about parts, typed (§12.3).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum PartNotification {
    /// Parts were added or updated (`PartsChanged`, §12.3.3): a store sends
    /// one for the parts a `PutParts` inserted and another for the ones it
    /// updated (§12.2.2 row 12.2.b).
    PartsChanged {
        /// The growing data object.
        uri: String,
        /// `insert` or `update` (row 12.2.a).
        kind: ObjectChangeKind,
        /// When, by the store's clock: the object's `storeLastWrite`.
        change_time: i64,
        /// The format of the parts' data.
        format: String,
        /// The parts: their uids, and their data when the subscription asked
        /// for it (§12.3.3, p. 280) - empty otherwise, or when a part is
        /// bigger than `MaxPartSize` (row 15.1.a.i).
        parts: Vec<ObjectPart>,
        /// The subscription it came for.
        subscription: Uuid,
    },
    /// Parts were deleted (`PartsDeleted`, §12.3.4).
    PartsDeleted {
        /// The growing data object.
        uri: String,
        /// When, by the store's clock.
        change_time: i64,
        /// The uids of the parts deleted.
        uids: Vec<String>,
        /// The subscription it came for.
        subscription: Uuid,
    },
    /// A range of parts was deleted and replaced (`PartsReplacedByRange`,
    /// §12.3.6): one message for the whole range, never one `PartsChanged`
    /// per part. The message is multipart: a replacement sent in several
    /// messages comes as **one** notification, its `parts` all the messages'
    /// in order, once the last is in (joined by the engine, `Engine::gather`).
    PartsReplacedByRange {
        /// The growing data object.
        uri: String,
        /// When, by the store's clock.
        change_time: i64,
        /// The interval deleted.
        deleted_interval: IndexInterval,
        /// How the interval took the parts that only overlap it.
        include_overlapping_intervals: bool,
        /// The format of the replacement parts' data.
        format: String,
        /// The replacement parts: uids, and data when asked for.
        parts: Vec<ObjectPart>,
        /// The subscription it came for.
        subscription: Uuid,
    },
    /// A subscription is over (`PartSubscriptionEnded`, §12.3.7): the store
    /// answered an unsubscribe, or ended it on its own - the object deleted,
    /// the access lost (row 17.2) - with a reason a person can read.
    PartSubscriptionEnded {
        /// The store's reason.
        reason: String,
        /// The subscription.
        subscription: Uuid,
    },
    /// The subscriptions the store made on the client's behalf
    /// (`UnsolicitedPartNotifications`, §12.3.8).
    Unsolicited(Vec<SubscriptionInfo>),
    /// Something else of the protocol, or an exception: as delivered.
    Other(Delivery),
    /// Not a message of the protocol: the session's own event on this
    /// stream - a fault, a timeout -, as it came.
    Session(Event),
}

impl PartNotification {
    /// The subscription it came for, when it names one.
    pub fn subscription(&self) -> Option<Uuid> {
        match self {
            PartNotification::PartsChanged { subscription, .. }
            | PartNotification::PartsDeleted { subscription, .. }
            | PartNotification::PartsReplacedByRange { subscription, .. }
            | PartNotification::PartSubscriptionEnded { subscription, .. } => Some(*subscription),
            _ => None,
        }
    }

    /// The name of the message, as the specification spells it.
    pub fn name(&self) -> &'static str {
        match self {
            PartNotification::PartsChanged { .. } => "PartsChanged",
            PartNotification::PartsDeleted { .. } => "PartsDeleted",
            PartNotification::PartsReplacedByRange { .. } => "PartsReplacedByRange",
            PartNotification::PartSubscriptionEnded { .. } => "PartSubscriptionEnded",
            PartNotification::Unsolicited(_) => "UnsolicitedPartNotifications",
            PartNotification::Other(_) => "other",
            PartNotification::Session(_) => "session",
        }
    }

    /// What one event of the stream is.
    pub fn of(event: Event) -> PartNotification {
        let Event::Delivered(delivery) = event else {
            return PartNotification::Session(event);
        };
        let Body::Message(message) = &delivery.body else {
            return PartNotification::Other(delivery);
        };
        match message {
            Message::PartsChanged(m) => PartNotification::PartsChanged {
                uri: m.uri.clone(),
                kind: m.change_kind,
                change_time: m.change_time,
                format: m.format.clone(),
                parts: m.parts.clone(),
                subscription: m.request_uuid,
            },
            Message::PartsDeleted(m) => PartNotification::PartsDeleted {
                uri: m.uri.clone(),
                change_time: m.change_time,
                uids: m.uids.clone(),
                subscription: m.request_uuid,
            },
            Message::PartsReplacedByRange(m) => PartNotification::PartsReplacedByRange {
                uri: m.uri.clone(),
                change_time: m.change_time,
                deleted_interval: m.deleted_interval.clone(),
                include_overlapping_intervals: m.include_overlapping_intervals,
                format: m.format.clone(),
                parts: m.parts.clone(),
                subscription: m.request_uuid,
            },
            Message::PartSubscriptionEnded(m) => PartNotification::PartSubscriptionEnded {
                reason: m.reason.clone(),
                subscription: m.request_uuid,
            },
            Message::UnsolicitedPartNotifications(m) => {
                PartNotification::Unsolicited(m.subscriptions.clone())
            }
            _ => PartNotification::Other(delivery),
        }
    }
}

/// What a customer must honour before asking: the protocol agreed, each
/// format agreed (§12.2.2 row 6.2.c), no request uuid twice in one request
/// (row 6.2.b), and no more subscriptions in one request than the store's
/// `MaxSubscriptionSessionCount` (§12.2.1.1 point 1.a: the customer MUST
/// keep to it).
fn subscriptions_fit(
    negotiated: &retp_proto::negotiate::Negotiated,
    subscriptions: &[PartSubscription],
) -> Result<(), ClientError> {
    let Some(protocol) = negotiated.protocols.get(&GROWING_OBJECT_NOTIFICATION) else {
        return Err(ClientError::Invalid(EtpError::EUNSUPPORTED_PROTOCOL.with_detail(
            "GrowingObjectNotification (protocol 7) was not agreed for this session: the store offers no part notifications",
        )));
    };
    let mut uuids = BTreeSet::new();
    for subscription in subscriptions {
        if !negotiated.formats.iter().any(|f| f == &subscription.format) {
            return Err(ClientError::Invalid(EtpError::EINVALID_ARGUMENT.with_detail(
                format!(
                    "format `{}` was not agreed for this session ({})",
                    subscription.format,
                    negotiated.formats.join(", ")
                ),
            )));
        }
        if !uuids.insert(subscription.request_uuid.0) {
            return Err(ClientError::Invalid(EtpError::EINVALID_ARGUMENT.with_detail(format!(
                "{}: request uuid {} is given twice in one request; each subscription has its own (§12.2.2 row 6.2.b)",
                subscription.uri,
                crate::notifications::uuid_text(&subscription.request_uuid)
            ))));
        }
    }
    if let Some(cap) = protocol.theirs.long(MAX_SUBSCRIPTION_SESSION_COUNT)
        && subscriptions.len() as i64 > cap
    {
        return Err(ClientError::Invalid(EtpError::ELIMIT_EXCEEDED.with_detail(format!(
            "{} subscriptions in one request, more than the {cap} this store takes in a session (MaxSubscriptionSessionCount, §12.2.3)",
            subscriptions.len()
        ))));
    }
    Ok(())
}

pub mod asynchronous {
    use super::*;
    use crate::caller::Caller;
    use crate::operations::asynchronous::{keyed_outcomes, nothing_said};

    /// Subscribe to the parts of growing data objects: one answer per
    /// subscription, in the order given (§12.2.1.1 points 2 and 3). From
    /// here on the protocol's stream is kept apart: read it with
    /// [`part_notifications`].
    pub async fn subscribe_parts<K: Caller>(
        client: &mut K,
        subscriptions: &[PartSubscription],
    ) -> Result<Vec<Result<(), ErrorInfo>>, ClientError> {
        subscriptions_fit(&client.negotiated(), subscriptions)?;
        client.subscribe(GROWING_OBJECT_NOTIFICATION);
        let request = SubscribePartNotifications {
            request: subscriptions
                .iter()
                .enumerate()
                .map(|(i, s)| ((i + 1).to_string(), s.info()))
                .collect(),
        };
        let deliveries = client.call(&request).await?;
        Ok(keyed_outcomes(deliveries, subscriptions.len(), |m| {
            matches!(m, Message::SubscribePartNotificationsResponse(_))
        }))
    }

    /// End a subscription. The store answers `PartSubscriptionEnded` with
    /// its reason (§12.2.1.2 point 2), or an exception - `ENOT_FOUND` for a
    /// uuid it does not know (point 3) -, given back as the store's. To
    /// subscribe again, a **new** request uuid (point 5.a).
    pub async fn unsubscribe_parts<K: Caller>(
        client: &mut K,
        subscription: Uuid,
    ) -> Result<Result<String, ErrorInfo>, ClientError> {
        let request = UnsubscribePartNotification {
            request_uuid: subscription,
        };
        for delivery in client.call(&request).await? {
            if let Body::Message(Message::PartSubscriptionEnded(ended)) = &delivery.body {
                return Ok(Ok(ended.reason.clone()));
            }
            if let Some(exception) = delivery.exception() {
                let info = match exception {
                    Exception::Single(info) => info,
                    Exception::Map(map) => match map.into_values().next() {
                        Some(info) => info,
                        None => continue,
                    },
                };
                return Ok(Err(info));
            }
        }
        Ok(Err(nothing_said()))
    }

    /// What the store said on its own about parts since the last call -
    /// after giving the transport a moment. Read again and again; empty is
    /// *nothing yet*.
    pub async fn part_notifications<K: Caller>(client: &mut K) -> Result<Vec<PartNotification>, ClientError> {
        Ok(client
            .events(GROWING_OBJECT_NOTIFICATION)
            .await?
            .into_iter()
            .map(PartNotification::of)
            .collect())
    }
}

/// [`asynchronous::subscribe_parts`], on the blocking client.
pub fn subscribe_parts<K: Blocking>(
    client: &mut K,
    subscriptions: &[PartSubscription],
) -> Result<Vec<Result<(), ErrorInfo>>, ClientError> {
    run(asynchronous::subscribe_parts(client, subscriptions))
}

/// [`asynchronous::unsubscribe_parts`], on the blocking client.
pub fn unsubscribe_parts<K: Blocking>(
    client: &mut K,
    subscription: Uuid,
) -> Result<Result<String, ErrorInfo>, ClientError> {
    run(asynchronous::unsubscribe_parts(client, subscription))
}

/// [`asynchronous::part_notifications`], on the blocking client.
pub fn part_notifications<K: Blocking>(client: &mut K) -> Result<Vec<PartNotification>, ClientError> {
    run(asynchronous::part_notifications(client))
}
