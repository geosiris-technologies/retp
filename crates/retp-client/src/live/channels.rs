//! Subscribing to channels, live: ChannelSubscribe (21) and ChannelStreaming (1).
//!
//! The values a store sends after a subscription (ETP 1.2 section 19.3.5), the replacements
//! and truncations it announces (19.3.6, 19.3.7) and what a producer streams (section 6.3)
//! all arrive unasked. Read with `channel_events` they wait for the caller to ask, and the
//! caller's client is busy while it does. Here the protocol's stream is routed to a
//! [`Destination`] instead, on the live session's dispatcher thread: the session stays free for
//! other requests, and nothing polls.
//!
//! As for notifications ([`LiveSession::subscribe_to`]) the route is set **before** the
//! request leaves, so that nothing arriving between the answer and the route is lost; a request
//! the store refuses outright (every channel refused, or the session failing) removes it.
//!
//! A channel has no subscription uuid on the wire (the store names channels by id, 19.3.3), so
//! the route is the protocol's: a destination routed for 21 hears every channel event of the
//! session, whichever call subscribed it. What reaches the destination is the raw
//! [`Event`](retp_proto::connection::Event); [`ChannelEvent::of`] types it, and a replacement
//! sent in several messages is already one event (`Engine::gather`).
//!
//! [`ChannelEvent::of`]: crate::channels::ChannelEvent::of

use std::sync::Arc;

use retp_types::datatypes::ErrorInfo;
use retp_types::datatypes::channel_data::ChannelSubscribeInfo;

use super::{Destination, Filter, LiveSession, RouteId};
use crate::ClientError;
use crate::channels::asynchronous::{
    start_streaming, stop_streaming, subscribe_channels, unsubscribe_channels,
};
use crate::channels::{CHANNEL_STREAMING, CHANNEL_SUBSCRIBE};

/// What [`LiveSession::subscribe_channels_to`] came to.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ChannelsSubscribed {
    /// The route of the channel stream (21), kept while at least one channel was accepted;
    /// `None` when the store refused them all, and the route was removed.
    pub route: Option<RouteId>,
    /// One outcome per channel, in the order asked: `Ok` or the store's refusal.
    pub outcomes: Vec<Result<(), ErrorInfo>>,
}

impl LiveSession {
    /// Subscribe to channels (ChannelSubscribe, 21, `SubscribeChannels`) and send what the store
    /// says of them on its own to `to`: new values, replacements, truncations, the end of a
    /// subscription. The route is set first; it is removed if the store accepted no channel.
    /// The outer error is the session's, each inner one the store's refusal of a channel.
    pub fn subscribe_channels_to(
        &self,
        channels: &[ChannelSubscribeInfo],
        to: Arc<dyn Destination>,
    ) -> Result<ChannelsSubscribed, ClientError> {
        let route = self.route(Filter::Protocol(CHANNEL_SUBSCRIBE), to);
        let mut client = self.client().clone();
        match self.block_on(subscribe_channels(&mut client, channels)) {
            Ok(outcomes) => {
                if outcomes.iter().any(Result::is_ok) {
                    Ok(ChannelsSubscribed {
                        route: Some(route),
                        outcomes,
                    })
                } else {
                    self.unroute(route);
                    Ok(ChannelsSubscribed {
                        route: None,
                        outcomes,
                    })
                }
            }
            Err(why) => {
                self.unroute(route);
                Err(why)
            }
        }
    }

    /// End the subscription of `channel_ids` (`UnsubscribeChannels`, 21) and remove `route`. The
    /// route is removed whatever the store answers: after this call nothing more is sent to its
    /// destination. Give the ids of **all** the channels the route was made for; to end only some,
    /// use [`asynchronous::unsubscribe_channels`](crate::channels::asynchronous::unsubscribe_channels)
    /// on [`LiveSession::block_on`] and keep the route. One outcome per id, in the order asked. A route
    /// another live session made is refused by name ([`ClientError::Invalid`]), nothing sent.
    pub fn unsubscribe_channels_from(
        &self,
        channel_ids: &[i64],
        route: RouteId,
    ) -> Result<Vec<Result<(), ErrorInfo>>, ClientError> {
        self.refuse_foreign(route)?;
        let mut client = self.client().clone();
        let outcome = self.block_on(unsubscribe_channels(&mut client, channel_ids));
        self.unroute(route);
        outcome
    }

    /// Ask a producer to stream (ChannelStreaming, 1, `StartStreaming`: a message that expects no
    /// answer) and send what it streams to `to`: its channel metadata, its data, its truncations.
    /// The route is set first, so that the first data cannot beat it; a send that fails removes it.
    pub fn start_streaming_to(&self, to: Arc<dyn Destination>) -> Result<RouteId, ClientError> {
        let route = self.route(Filter::Protocol(CHANNEL_STREAMING), to);
        let mut client = self.client().clone();
        match self.block_on(start_streaming(&mut client)) {
            Ok(()) => Ok(route),
            Err(why) => {
                self.unroute(route);
                Err(why)
            }
        }
    }

    /// Ask the producer to stop (`StopStreaming`, 1) and remove `route`. The route is removed
    /// whatever the send came to; what the producer had already sent is delivered first.
    pub fn stop_streaming_from(&self, route: RouteId) -> Result<(), ClientError> {
        self.refuse_foreign(route)?;
        let mut client = self.client().clone();
        let outcome = self.block_on(stop_streaming(&mut client));
        self.unroute(route);
        outcome
    }
}
