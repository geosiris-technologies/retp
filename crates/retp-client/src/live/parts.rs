//! Subscribing to the parts of a growing data object, live: GrowingObjectNotification (7).
//!
//! `PartWatcher` listens on the client it is given, so a session that waits with it can do
//! nothing else (`SessionBusy` for any other call, on the bridges). Here the subscription is
//! routed to a [`Destination`] on the live session's dispatcher thread: the session stays free,
//! and nothing polls. The route is by the subscription's request uuid
//! ([`Filter::PartSubscription`]), the uuid the store repeats in every notification of it (ETP
//! 1.2 section 12.2.1.1 point 1.b.i).
//!
//! The route is set **before** the request leaves, as for [`LiveSession::subscribe_to`]. A
//! subscription has no starting point (`SubscriptionInfo` carries no time and no index,
//! section 23.34.16): what was written before the answer is read with `get_parts_by_range`.
//!
//! Only protocol 7 is routed. `PartWatcher`'s fallback on StoreNotification (5) reads the new
//! parts by requests on each event, which a destination cannot do; a session without protocol 7
//! is refused by name (`EUNSUPPORTED_PROTOCOL`), and the fallback stays `PartWatcher`'s.
//! What reaches the destination is the raw [`Event`](retp_proto::connection::Event);
//! [`PartNotification::of`] types it, and a `PartsReplacedByRange` sent in several messages is
//! already one event.

use std::sync::Arc;

use retp_types::datatypes::{ErrorInfo, Uuid};

use super::{Destination, Filter, LiveSession, RouteId};
use crate::ClientError;
use crate::growing::notification::PartSubscription;
use crate::growing::notification::asynchronous::{subscribe_parts, unsubscribe_parts};
use crate::operations::asynchronous::nothing_said;

impl LiveSession {
    /// Subscribe to the parts of the growing data object of `subscription` (7,
    /// `SubscribePartNotifications`) and send what the store says of them to `to`: the route is
    /// set first; a refused subscription removes it. The outer error is the session's (a session
    /// without protocol 7, a format not agreed, ... are refused before anything leaves), the
    /// inner the store's refusal.
    pub fn subscribe_parts_to(
        &self,
        subscription: &PartSubscription,
        to: Arc<dyn Destination>,
    ) -> Result<Result<RouteId, ErrorInfo>, ClientError> {
        let route = self.route(Filter::PartSubscription(subscription.request_uuid), to);
        let mut client = self.client().clone();
        let outcome = self.block_on(subscribe_parts(&mut client, std::slice::from_ref(subscription)));
        match outcome {
            Ok(mut outcomes) => match outcomes.drain(..).next() {
                Some(Ok(())) => Ok(Ok(route)),
                refused => {
                    self.unroute(route);
                    Ok(Err(refused.and_then(Result::err).unwrap_or_else(nothing_said)))
                }
            },
            Err(why) => {
                self.unroute(route);
                Err(why)
            }
        }
    }

    /// End a subscription to parts (`UnsubscribePartNotification`, 7) and its route. The route is
    /// removed whatever the store answers. The `Ok` is the store's reason
    /// (`PartSubscriptionEnded`), the inner error its refusal (`ENOT_FOUND` for a uuid it does
    /// not know). To subscribe again, a **new** request uuid (section 12.2.1.2 point 5.a). A route
    /// another live session made is refused by name ([`ClientError::Invalid`]), nothing sent.
    pub fn unsubscribe_parts_from(
        &self,
        subscription: Uuid,
        route: RouteId,
    ) -> Result<Result<String, ErrorInfo>, ClientError> {
        self.refuse_foreign(route)?;
        let mut client = self.client().clone();
        let outcome = self.block_on(unsubscribe_parts(&mut client, subscription));
        self.unroute(route);
        outcome
    }
}
