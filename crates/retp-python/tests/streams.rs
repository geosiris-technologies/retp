//! The live subscriptions beyond notifications (`retp_python::streams`): what the bridge makes of
//! the channels a caller names, of the store's per-channel answer, and of each kind's ending - the
//! decisions the pyo3 layer takes, tested here because that layer only runs under an interpreter.
//!
//! The subscriptions themselves (the route set before the request, removed on a refusal) are
//! `retp-client`'s, and tested there.

use std::sync::Mutex;

use retp_python::lifecycle::{Attempt, end_once};
use retp_python::session::Kind;
use retp_python::streams::{
    Ending, channels_from_json, channels_opened, end_unless_stale, unsubscribed_channels,
};
use retp_types::datatypes::{ErrorInfo, Uuid};

fn channel(id: i64) -> String {
    format!(
        r#"{{"channelId": {id}, "startIndex": {{"item": {{"long": 0}}}}, "dataChanges": true, "requestLatestIndexCount": null}}"#
    )
}

fn refusal(code: i32, message: &str) -> ErrorInfo {
    ErrorInfo {
        message: message.into(),
        code,
    }
}

#[test]
fn channels_are_read_from_their_avro_json_encoding() {
    let infos = channels_from_json(&[channel(7), channel(8)]).expect("read");
    assert_eq!(infos.iter().map(|i| i.channel_id).collect::<Vec<_>>(), [7, 8]);
    assert!(infos[0].data_changes);
}

#[test]
fn no_channel_a_channel_twice_and_a_text_that_is_not_a_channel_are_refused_by_name() {
    assert_eq!(channels_from_json(&[]).unwrap_err().kind, Kind::BadArgument);
    let twice = channels_from_json(&[channel(7), channel(7)]).unwrap_err();
    assert_eq!(twice.kind, Kind::BadArgument);
    assert!(
        twice.message.contains("channel 7 is given twice"),
        "{}",
        twice.message
    );
    let junk = channels_from_json(&[channel(7), "{\"nothing\": 1}".to_string()]).unwrap_err();
    assert_eq!(junk.kind, Kind::BadArgument);
    assert!(
        junk.message.contains("channel 1 is not a ChannelSubscribeInfo"),
        "{}",
        junk.message
    );
}

/// The accepted are told apart from the refused, each refused keeps its own words and its code, and
/// the order asked is kept.
#[test]
fn a_store_that_accepts_some_channels_leaves_the_others_named() {
    let asked = channels_from_json(&[channel(1), channel(2), channel(3)]).unwrap();
    let opened = channels_opened(
        &asked,
        Some(5u8),
        vec![Ok(()), Err(refusal(11, "no such channel")), Ok(())],
    )
    .unwrap();
    assert_eq!(opened.route, 5);
    assert_eq!(opened.accepted, [1, 3]);
    assert_eq!(opened.refused.len(), 1);
    assert_eq!(opened.refused[0].0, 2);
    assert_eq!(opened.refused[0].1.kind, Kind::Server);
    assert_eq!(opened.refused[0].1.code, Some(11));
    assert_eq!(opened.refused[0].1.message, "no such channel");
}

/// A store that accepts none is a refusal, **raised**: nothing is subscribed, so there is no
/// subscription to hand back with an empty list that would look like a quiet channel.
#[test]
fn a_store_that_accepts_no_channel_is_a_server_error_naming_each() {
    let asked = channels_from_json(&[channel(1), channel(2)]).unwrap();
    let refusal_of_all = channels_opened::<u8>(
        &asked,
        None,
        vec![Err(refusal(11, "unknown")), Err(refusal(6, "not yours"))],
    )
    .unwrap_err();
    assert_eq!(refusal_of_all.kind, Kind::Server);
    assert_eq!(refusal_of_all.code, Some(11), "the first code");
    assert!(
        refusal_of_all.message.contains("channel 1: unknown")
            && refusal_of_all.message.contains("channel 2: not yours"),
        "{}",
        refusal_of_all.message
    );
    // Even with a route in hand: no accepted channel, no subscription.
    let none = channels_opened(
        &asked,
        Some(1u8),
        vec![Err(refusal(11, "a")), Err(refusal(11, "b"))],
    );
    assert!(none.is_err());
}

/// An answer for another number of channels than asked is not taken.
#[test]
fn an_answer_for_other_channels_than_asked_is_refused() {
    let asked = channels_from_json(&[channel(1), channel(2)]).unwrap();
    let wrong = channels_opened(&asked, Some(1u8), vec![Ok(())]).unwrap_err();
    assert_eq!(wrong.kind, Kind::AnswerRefused);
}

#[test]
fn a_refusal_when_ending_the_channels_is_raised_and_names_the_channel() {
    assert!(unsubscribed_channels(vec![Ok(()), Ok(())], &[1, 2]).is_ok());
    let failure = unsubscribed_channels(vec![Ok(()), Err(refusal(11, "unknown"))], &[1, 2]).unwrap_err();
    assert_eq!(failure.kind, Kind::Server);
    assert_eq!(failure.code, Some(11));
    assert!(
        failure.message.contains("channel 2: unknown"),
        "{}",
        failure.message
    );
}

#[test]
fn each_kind_of_subscription_says_what_it_is() {
    let uuid = Uuid([1; 16]);
    assert_eq!(Ending::Notifications(uuid, 1u8).kind(), "notifications");
    assert_eq!(Ending::Channels(vec![1], 1u8).kind(), "channels");
    assert_eq!(Ending::<u8>::Streaming(1).kind(), "streaming");
    assert_eq!(Ending::Parts(uuid, 1u8).kind(), "parts");
    // Breaks if `Ending::Session` is not named `session` (the stubs and the docs say it is).
    assert_eq!(Ending::<u8>::Session(1).kind(), "session");
}

/// What ending takes is kept whole until the ending was attempted: a channels subscription carries
/// its ids, a busy session leaves them there, and the second try ends it with the same ids.
#[test]
fn a_channels_ending_keeps_its_ids_until_it_was_attempted() {
    let cell = Mutex::new(Some(Ending::Channels(vec![4, 5], 9u8)));
    let first: Result<(), &str> = end_once(&cell, |_| Attempt::NotMade("session busy"));
    assert_eq!(first, Err("session busy"));
    assert_eq!(*cell.lock().unwrap(), Some(Ending::Channels(vec![4, 5], 9u8)));
    let mut seen = None;
    let second: Result<(), &str> = end_once(&cell, |ending| {
        seen = Some(ending);
        Attempt::Made(Ok(()))
    });
    assert_eq!(second, Ok(()));
    assert_eq!(seen, Some(Ending::Channels(vec![4, 5], 9u8)));
    assert_eq!(*cell.lock().unwrap(), None);
}

/// A subscription made on an earlier connection is ended without a request: its route numbers a
/// route of another session, and ending it on the new connection would remove a different
/// subscription's route (the numbers restart in each connection).
/// Break: call `end` whatever `owns` says in `end_unless_stale` - the first assertion fails.
#[test]
fn a_subscription_of_an_earlier_connection_is_ended_without_a_request() {
    let mut asked = false;
    let stale = Ending::Streaming(1u32);
    end_unless_stale(
        &stale,
        |_| false,
        || {
            asked = true;
            Ok(())
        },
    )
    .expect("counts as ended");
    assert!(!asked, "nothing is sent for a route this connection did not make");

    let own = Ending::Notifications(Uuid([1; 16]), 2u32);
    end_unless_stale(
        &own,
        |route| route == 2,
        || {
            asked = true;
            Ok(())
        },
    )
    .unwrap();
    assert!(asked);
    assert_eq!(*own.route(), 2);
}
