//! What the live subscriptions beyond notifications decide, as plain Rust: channels (ChannelSubscribe,
//! 21), streaming (ChannelStreaming, 1) and the parts of a growing object (7).
//!
//! The subscriptions themselves are the live session's (`LiveSession::subscribe_channels_to`,
//! `start_streaming_to`, `subscribe_parts_to` and their endings: the route is set before the request
//! leaves, whatever the store answers removes it). `notifications.rs` only hands the events to a
//! queue, a file or a callable. What is here is what lies between: the channels a caller names read
//! as the library's `ChannelSubscribeInfo`, what the store's per-channel answer comes to, and how each
//! kind of subscription ends - so that `cargo test` runs it with no interpreter and no server.
//!
//! A route is generic here (`R`) only so that the tests can name one: `retp_client::live::RouteId`
//! cannot be built outside the library, and the bridge always uses that one.

use retp_avro::Avro;
use retp_client::live::{LiveSession, RouteId};
use retp_types::datatypes::channel_data::ChannelSubscribeInfo;
use retp_types::datatypes::{ErrorInfo, Uuid};

use crate::session::{Failure, Kind};

/// What ending a subscription takes: the identifiers the library ends it by, and its route.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ending<R = RouteId> {
    /// `UnsubscribeNotifications` (5), by the subscription's uuid.
    Notifications(Uuid, R),
    /// `UnsubscribeChannels` (21), by the ids of the channels the store accepted.
    Channels(Vec<i64>, R),
    /// `StopStreaming` (1).
    Streaming(R),
    /// `UnsubscribePartNotification` (7), by the subscription's uuid.
    Parts(Uuid, R),
    /// The session's own events (`Filter::Session`): ending it removes the route, no request is made.
    Session(R),
}

/// What kind of subscription it is, as Python names it (`Subscription.kind`).
impl<R> Ending<R> {
    /// The route the subscription was made on.
    pub fn route(&self) -> &R {
        match self {
            Ending::Notifications(_, route)
            | Ending::Channels(_, route)
            | Ending::Streaming(route)
            | Ending::Parts(_, route)
            | Ending::Session(route) => route,
        }
    }

    /// `notifications`, `channels`, `streaming`, `parts` or `session`.
    pub fn kind(&self) -> &'static str {
        match self {
            Ending::Notifications(..) => "notifications",
            Ending::Channels(..) => "channels",
            Ending::Streaming(..) => "streaming",
            Ending::Parts(..) => "parts",
            Ending::Session(..) => "session",
        }
    }
}

/// The channels a caller names, each read from its Avro JSON encoding
/// (`ChannelSubscribeInfo::from_json_str`: `channelId`, `startIndex`, `dataChanges`,
/// `requestLatestIndexCount`). Refused by name, before anything is sent: no channel, a channel
/// twice (the store answers by position, and one of the two would read as unanswered), a text that
/// is not a `ChannelSubscribeInfo`.
pub fn channels_from_json(texts: &[String]) -> Result<Vec<ChannelSubscribeInfo>, Failure> {
    if texts.is_empty() {
        return Err(Failure::bad_argument("no channel given"));
    }
    let mut infos = Vec::with_capacity(texts.len());
    for (rank, text) in texts.iter().enumerate() {
        let info = ChannelSubscribeInfo::from_json_str(text).map_err(|why| {
            Failure::bad_argument(format!("channel {rank} is not a ChannelSubscribeInfo: {why}"))
        })?;
        if infos
            .iter()
            .any(|seen: &ChannelSubscribeInfo| seen.channel_id == info.channel_id)
        {
            return Err(Failure::bad_argument(format!(
                "channel {} is given twice",
                info.channel_id
            )));
        }
        infos.push(info);
    }
    Ok(infos)
}

/// A subscription to channels, as the store accepted it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelsOpened<R = RouteId> {
    /// The route the events of the accepted channels arrive on.
    pub route: R,
    /// The channels the store accepted, in the order asked.
    pub accepted: Vec<i64>,
    /// The channels it refused, each with its own words: they are not subscribed.
    pub refused: Vec<(i64, Failure)>,
}

/// What the store's answer to `SubscribeChannels` comes to: one outcome per channel, in the order
/// asked (`LiveSession::subscribe_channels_to`). **A store that accepted none is a refusal, raised**
/// (a `ServerError` naming every channel and its reason, with the first code): nothing is subscribed,
/// and the library has removed the route. Otherwise the accepted and the refused are told apart, the
/// refused never dropped.
pub fn channels_opened<R>(
    asked: &[ChannelSubscribeInfo],
    route: Option<R>,
    outcomes: Vec<Result<(), ErrorInfo>>,
) -> Result<ChannelsOpened<R>, Failure> {
    if outcomes.len() != asked.len() {
        return Err(Failure::new(
            Kind::AnswerRefused,
            format!(
                "the store answered for {} channel(s) of the {} asked",
                outcomes.len(),
                asked.len()
            ),
        ));
    }
    let mut accepted = Vec::new();
    let mut refused: Vec<(i64, Failure)> = Vec::new();
    let mut first_code = None;
    for (info, outcome) in asked.iter().zip(outcomes) {
        match outcome {
            Ok(()) => accepted.push(info.channel_id),
            Err(error) => {
                first_code.get_or_insert(error.code);
                refused.push((info.channel_id, Failure::of_error(error)));
            }
        }
    }
    match route {
        Some(route) if !accepted.is_empty() => Ok(ChannelsOpened {
            route,
            accepted,
            refused,
        }),
        _ => {
            let said = refused
                .iter()
                .map(|(id, why)| format!("channel {id}: {}", why.message))
                .collect::<Vec<_>>()
                .join("; ");
            Err(Failure {
                kind: Kind::Server,
                message: format!("the store accepted no channel ({said})"),
                code: first_code,
            })
        }
    }
}

/// What the store's answer to `UnsubscribeChannels` comes to: one outcome per channel. A refusal of
/// any is raised, naming it (the route is removed whatever the store says, so the subscription
/// counts as ended).
pub fn unsubscribed_channels(outcomes: Vec<Result<(), ErrorInfo>>, ids: &[i64]) -> Result<(), Failure> {
    let mut refused = Vec::new();
    let mut first_code = None;
    for (position, outcome) in outcomes.into_iter().enumerate() {
        if let Err(error) = outcome {
            first_code.get_or_insert(error.code);
            let id = ids
                .get(position)
                .map_or_else(|| format!("#{position}"), |id| id.to_string());
            refused.push(format!("channel {id}: {}", error.message));
        }
    }
    if refused.is_empty() {
        Ok(())
    } else {
        Err(Failure {
            kind: Kind::Server,
            message: refused.join("; "),
            code: first_code,
        })
    }
}

/// End `ending` with `end` - unless its route is not one of the session's own (`owns` says), which
/// means the subscription was made on an **earlier connection** of the same `Session` (a push that
/// reconnects replaces the connection). The route numbers restart in each connection, so ending it
/// on the new one would remove the route of a *different* subscription; and the subscription died
/// with its connection, so there is nothing to tell the store. It counts as ended, and nothing is
/// sent.
pub fn end_unless_stale<R: Copy>(
    ending: &Ending<R>,
    owns: impl FnOnce(R) -> bool,
    end: impl FnOnce() -> Result<(), Failure>,
) -> Result<(), Failure> {
    if owns(*ending.route()) { end() } else { Ok(()) }
}

/// End a subscription on its live session: the library's ending of its kind. The route is removed
/// whatever the store answers; the store's refusal, or the session's failure, is returned. A
/// subscription of an earlier connection is ended without a request ([`end_unless_stale`]).
pub fn end(live: &LiveSession, ending: &Ending) -> Result<(), Failure> {
    end_unless_stale(ending, |route| live.owns(route), || end_on(live, ending))
}

fn end_on(live: &LiveSession, ending: &Ending) -> Result<(), Failure> {
    match ending {
        Ending::Notifications(uuid, route) => live
            .unsubscribe_from(*uuid, *route)?
            .map(|_reason| ())
            .map_err(Failure::of_error),
        Ending::Channels(ids, route) => {
            unsubscribed_channels(live.unsubscribe_channels_from(ids, *route)?, ids)
        }
        Ending::Streaming(route) => Ok(live.stop_streaming_from(*route)?),
        Ending::Parts(uuid, route) => live
            .unsubscribe_parts_from(*uuid, *route)?
            .map(|_reason| ())
            .map_err(Failure::of_error),
        // The session's own events are not a subscription of the store's: there is nothing to
        // tell it, the route is removed.
        Ending::Session(route) => {
            live.unroute(*route);
            Ok(())
        }
    }
}
