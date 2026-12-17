//! GrowingObjectNotification (7): two sessions on one store double - one
//! writes with GrowingObject (6), the other subscribed to the parts hears
//! of it (ETP v1.2 chapter 12). Each test names the line of the client to
//! break to make it fail.

use retp_client::growing::notification::{
    PartNotification, PartSubscription, part_notifications, subscribe_parts, unsubscribe_parts,
};

use super::*;

/// The subscription every test makes.
const WATCH: Uuid = Uuid([0x70; 16]);

/// What `client` heard, until `count` notifications or a quiet spell.
/// The transport gives one message per listen: a reader listens again.
fn heard(client: &mut Client<MemoryTransport, ManualClock>, count: usize) -> Vec<PartNotification> {
    let mut all = Vec::new();
    let mut quiet = 0;
    while all.len() < count && quiet < 5 {
        let more = part_notifications(client).unwrap();
        quiet = if more.is_empty() { quiet + 1 } else { 0 };
        all.extend(more);
    }
    all
}

/// A writer and a watcher on one store; the object exists, and the watcher
/// is subscribed - with the parts' data when `with_data`.
fn writer_and_watcher(
    with_data: bool,
) -> (
    Hub,
    Client<MemoryTransport, ManualClock>,
    Client<MemoryTransport, ManualClock>,
) {
    let hub = Hub::default();
    let (mut writer, _) = open_on(&hub, 1, None);
    let (mut watcher, _) = open_on(&hub, 2, None);
    let put = put_growing_headers(&mut writer, &[header(false)]).unwrap();
    assert!(matches!(put.get(GROWN), Some(Ok(()))), "{put:?}");
    let mut subscription = PartSubscription::of(GROWN, WATCH);
    if with_data {
        subscription = subscription.with_data();
    }
    let answers = subscribe_parts(&mut watcher, &[subscription]).unwrap();
    assert_eq!(answers, vec![Ok(())]);
    (hub, writer, watcher)
}

fn changed(notification: &PartNotification) -> (ObjectChangeKind, Vec<String>, Vec<usize>) {
    match notification {
        PartNotification::PartsChanged {
            uri,
            kind,
            parts,
            subscription,
            ..
        } => {
            assert_eq!(uri, GROWN);
            assert_eq!(*subscription, WATCH);
            (*kind, uids(parts), parts.iter().map(|p| p.data.len()).collect())
        }
        other => panic!("expected PartsChanged, got {other:?}"),
    }
}

/// §12.2.2 row 12.2: a `PutParts` is heard as `PartsChanged`; one that
/// both inserts and updates is heard twice, `insert` then `update`
/// (row 12.2.b). Without `includeObjectData` the parts carry their uids
/// alone (§12.3.3, p. 280).
/// Break: in `PartNotification::of`, give `kind: ObjectChangeKind::Insert`
/// for every `PartsChanged` - the third notification is then an insert.
#[test]
fn a_put_is_heard_as_inserted_then_updated_parts() {
    let (_, mut writer, mut watcher) = writer_and_watcher(false);
    put_parts(
        &mut writer,
        GROWN,
        &[part("a", 0.0, 10.0), part("b", 10.0, 20.0)],
        "xml",
    )
    .unwrap();
    put_parts(
        &mut writer,
        GROWN,
        &[part("b", 10.0, 21.0), part("c", 20.0, 30.0)],
        "xml",
    )
    .unwrap();
    let events = heard(&mut watcher, 3);
    assert_eq!(events.len(), 3, "{events:?}");
    assert_eq!(
        changed(&events[0]),
        (ObjectChangeKind::Insert, vec!["a".into(), "b".into()], vec![0, 0])
    );
    assert_eq!(
        changed(&events[1]),
        (ObjectChangeKind::Insert, vec!["c".into()], vec![0])
    );
    assert_eq!(
        changed(&events[2]),
        (ObjectChangeKind::Update, vec!["b".into()], vec![0])
    );
}

/// §12.2.1.1 point 1.b.ii: with `includeObjectData`, each part comes with
/// its data, as it was written.
/// Break: in `PartSubscription::info`, send `include_object_data: false` -
/// the parts come without their bytes.
#[test]
fn a_subscription_with_data_hears_the_bytes_written() {
    let (_, mut writer, mut watcher) = writer_and_watcher(true);
    let written = part("a", 0.0, 10.0);
    put_parts(&mut writer, GROWN, std::slice::from_ref(&written), "xml").unwrap();
    let events = heard(&mut watcher, 1);
    match events.as_slice() {
        [PartNotification::PartsChanged { parts, .. }] => assert_eq!(parts, &vec![written]),
        other => panic!("expected one PartsChanged, got {other:?}"),
    }
}

/// §12.2.2 rows 16 and 13: deleted parts are heard by uid
/// (`PartsDeleted`), a range replaced is heard once, with its interval
/// (`PartsReplacedByRange`).
/// Break: in `PartNotification::of`, drop the `PartsDeleted` arm - the
/// first notification is then `Other`.
#[test]
fn deleted_and_replaced_parts_are_heard_by_name() {
    let (_, mut writer, mut watcher) = writer_and_watcher(false);
    three_sections(&mut writer);
    assert_eq!(heard(&mut watcher, 1).len(), 1);
    delete_parts(&mut writer, GROWN, &["a".to_string()]).unwrap();
    let range = md_interval(2000.0, 3000.0, "ft", "");
    let replaced = replace_parts_by_range(
        &mut writer,
        GROWN,
        &range,
        false,
        &[part("b2", 2100.0, 2900.0)],
        "xml",
    )
    .unwrap();
    assert_eq!(replaced, Ok(()));
    let events = heard(&mut watcher, 2);
    match events.as_slice() {
        [
            PartNotification::PartsDeleted {
                uids: gone,
                subscription,
                ..
            },
            PartNotification::PartsReplacedByRange {
                deleted_interval,
                parts,
                ..
            },
        ] => {
            assert_eq!(gone, &vec!["a".to_string()]);
            assert_eq!(*subscription, WATCH);
            assert_eq!(deleted_interval, &range);
            assert_eq!(uids(parts), ["b2"]);
        }
        other => panic!("expected PartsDeleted then PartsReplacedByRange, got {other:?}"),
    }
}

/// §12.3.6 (p. 282): `PartsReplacedByRange` is multipart, and with
/// `includeObjectData` each message carries replacement parts, so the
/// replacement is **all** the messages' parts. A replacement in three
/// messages is heard once, with the three parts in order; one in a single
/// message is heard unchanged.
/// Break: in `Engine::gather` (retp-client), let a `Continues` part pass
/// through instead of joining it - three notifications come, each with one
/// part, and the first assertion fails.
#[test]
fn a_range_replaced_in_several_messages_is_heard_once_with_all_its_parts() {
    let (hub, _writer, mut watcher) = writer_and_watcher(true);
    let range = md_interval(2000.0, 3000.0, "ft", "");
    let piece = |uid: &str, min: f64| PartsReplacedByRange {
        uri: GROWN.into(),
        request_uuid: WATCH,
        change_time: T0 + 9,
        deleted_interval: range.clone(),
        include_overlapping_intervals: false,
        format: "xml".into(),
        parts: vec![part(uid, min, min + 100.0)],
    };
    hub.tell(
        GROWN,
        Pushed::ReplacedInParts(vec![piece("x", 2000.0), piece("y", 2100.0), piece("z", 2200.0)]),
    );
    hub.tell(GROWN, Pushed::Replaced(piece("solo", 2500.0)));
    let events = heard(&mut watcher, 2);
    match events.as_slice() {
        [
            PartNotification::PartsReplacedByRange {
                parts: joined,
                deleted_interval,
                subscription,
                ..
            },
            PartNotification::PartsReplacedByRange { parts: alone, .. },
        ] => {
            assert_eq!(uids(joined), ["x", "y", "z"]);
            assert_eq!(deleted_interval, &range);
            assert_eq!(*subscription, WATCH);
            assert_eq!(uids(alone), ["solo"]);
        }
        other => panic!("expected two PartsReplacedByRange, got {other:?}"),
    }
}

/// §12.2.1.2 point 4 and §12.2.2 row 17: the store ends a subscription on
/// its own - the object deleted - with a reason; nothing comes after.
/// Break: in `PartNotification::of`, drop the `PartSubscriptionEnded` arm -
/// the end is then `Other`, and its reason is lost.
#[test]
fn the_store_ending_a_subscription_is_heard_with_its_reason() {
    let (hub, mut writer, mut watcher) = writer_and_watcher(false);
    hub.end_subscriptions(GROWN, "the growing data object was deleted");
    put_parts(&mut writer, GROWN, &[part("a", 0.0, 10.0)], "xml").unwrap();
    let events = heard(&mut watcher, 2);
    match events.as_slice() {
        [PartNotification::PartSubscriptionEnded { reason, subscription }] => {
            assert_eq!(reason, "the growing data object was deleted");
            assert_eq!(*subscription, WATCH);
        }
        other => panic!("expected one PartSubscriptionEnded, got {other:?}"),
    }
}

/// §12.2.1.2: an unsubscribe is answered `PartSubscriptionEnded` with the
/// store's reason; the same uuid again is `ENOT_FOUND` (point 3), the
/// store's answer given back.
/// Break: in `unsubscribe_parts`, drop the `PartSubscriptionEnded` arm -
/// the first answer is then "nothing said".
#[test]
fn an_unsubscribe_says_the_reason_and_an_unknown_one_is_not_found() {
    let (hub, _writer, mut watcher) = writer_and_watcher(false);
    assert_eq!(hub.subscriptions(), 1);
    let ended = unsubscribe_parts(&mut watcher, WATCH).unwrap();
    assert_eq!(ended, Ok("unsubscribed by the customer".to_string()));
    assert_eq!(hub.subscriptions(), 0);
    let again = unsubscribe_parts(&mut watcher, WATCH).unwrap();
    assert_eq!(again.unwrap_err().code, EtpError::ENOT_FOUND.code());
}

/// §12.2.1.1 points 2 and 3: one answer per subscription, in the order
/// given - an object the store does not hold is refused alone.
/// Break: in `subscribe_parts`, match `SubscribeNotificationsResponse` -
/// the first answer is then "nothing said".
#[test]
fn each_subscription_has_its_own_answer() {
    let hub = Hub::default();
    let (mut writer, _) = open_on(&hub, 1, None);
    let (mut watcher, _) = open_on(&hub, 2, None);
    put_growing_headers(&mut writer, &[header(false)]).unwrap();
    let unknown = "eml:///witsml21.WellboreGeometry(6a000000-0000-4000-8000-0000000000ff)";
    let answers = subscribe_parts(
        &mut watcher,
        &[
            PartSubscription::of(GROWN, WATCH),
            PartSubscription::of(unknown, Uuid([0x71; 16])),
        ],
    )
    .unwrap();
    assert_eq!(answers[0], Ok(()));
    assert_eq!(answers[1].as_ref().unwrap_err().code, EtpError::ENOT_FOUND.code());
}

/// §12.2.2 row 6.2.b: two subscriptions of one request with one uuid are
/// the customer's to hold back - refused by name, and nothing leaves.
/// Break: remove the uuid test of `subscriptions_fit` - the request goes,
/// and the store holds a subscription.
#[test]
fn one_uuid_twice_is_refused_before_it_leaves() {
    let hub = Hub::default();
    let (mut writer, _) = open_on(&hub, 1, None);
    put_growing_headers(&mut writer, &[header(false)]).unwrap();
    let twice = [
        PartSubscription::of(GROWN, WATCH),
        PartSubscription::of(GROWN, WATCH),
    ];
    match subscribe_parts(&mut writer, &twice) {
        Err(ClientError::Invalid(incident)) => {
            assert_eq!(incident.code(), EtpError::EINVALID_ARGUMENT.code())
        }
        other => panic!("expected a refusal before sending, got {other:?}"),
    }
    assert_eq!(hub.subscriptions(), 0);
}

/// A test can make the store say anything on its own: a `PartsChanged`
/// pushed by hand arrives typed, with the subscription it names.
/// Break: in `PartNotification::subscription`, give `None` for a
/// `PartsChanged` - the assertion on the uuid fails.
#[test]
fn a_notification_pushed_by_the_store_arrives_typed() {
    let (hub, _writer, mut watcher) = writer_and_watcher(false);
    hub.tell(
        GROWN,
        Pushed::Changed(PartsChanged {
            uri: GROWN.into(),
            request_uuid: Uuid([0; 16]),
            change_kind: ObjectChangeKind::Update,
            change_time: T0 + 7,
            format: "xml".into(),
            parts: vec![ObjectPart {
                uid: "z".into(),
                data: Vec::new(),
            }],
        }),
    );
    let events = heard(&mut watcher, 1);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].subscription(), Some(WATCH));
    assert_eq!(events[0].name(), "PartsChanged");
}
