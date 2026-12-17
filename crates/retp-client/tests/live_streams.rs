//! Channels (ChannelSubscribe 21, ChannelStreaming 1) and the parts of growing data objects
//! (GrowingObjectNotification 7) on a live session, against a local WebSocket server.
//!
//! The server is a real WebSocket on `127.0.0.1` with a server `Connection` behind it: a
//! Dataspace (24) store, a ChannelSubscribe (21) store that confirms the channels it is asked
//! (refusing the ids from [`REFUSED_FROM`] up) and then, **without being asked**, sends their
//! values; a ChannelStreaming (1) producer that streams one value when told to start and notes
//! that it was told to stop; a GrowingObjectNotification (7) store that confirms the
//! subscriptions to parts and then sends a `PartsChanged` for each. The point is that what arrives unasked reaches the destination of a
//! route with nothing calling the session, and that the route goes with the call that ends it.
//!
//! Every test runs under a deadline, so a hang fails instead of blocking CI.

#![cfg(all(feature = "live", not(target_arch = "wasm32")))]

mod live_server;

use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use live_server::{ARRIVAL, DATASPACE, within};
use retp_avro::Role;
use retp_client::channels::ChannelEvent;
use retp_client::growing::notification::{PartNotification, PartSubscription};
use retp_client::live::{LiveSession, LiveSettings, Queue, as_json};
use retp_client::native::{Connect, Endpoint};
use retp_client::notifications::uuid_text;
use retp_client::{Clock, SystemClock, asynchronous, reading_client};
use retp_proto::connection::{Connection, Declined, Event, Handled, Handler, Responder};
use retp_proto::negotiate::{Offer, ProtocolOffer};
use retp_proto::probe;
use retp_proto::wire::{Body, Delivery, EtpError, Outgoing};
use retp_types::datatypes::channel_data::{ChannelSubscribeInfo, DataItem};
use retp_types::datatypes::object::{ObjectChangeKind, ObjectPart};
use retp_types::datatypes::{
    DataValue, DataValueItem, IndexValue, IndexValueItem, SupportedDataObject, Uuid,
};
use retp_types::dispatch::Message;
use retp_types::protocol::channel_subscribe::SubscribeChannelsResponse;
use retp_types::protocol::channel_subscribe::SubscriptionsStopped;
use retp_types::protocol::dataspace::GetDataspacesResponse;
use retp_types::protocol::growing_object_notification::{
    PartSubscriptionEnded, PartsChanged, SubscribePartNotificationsResponse,
};
use tungstenite::Message as Frame;
use tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tungstenite::http::HeaderValue;

/// How long the server waits after a subscription before it sends values.
const SEND_AFTER: Duration = Duration::from_millis(200);
/// The channel ids from here up are refused by the store.
const REFUSED_FROM: i64 = 100;
/// The growing data object the tests watch, and the one the store refuses to be watched.
const GROWN: &str = "eml:///witsml21.Trajectory(6a000000-0000-4000-8000-000000000001)";
const REFUSED_OBJECT: &str = "eml:///witsml21.Trajectory(6a000000-0000-4000-8000-0000000000ff)";

// ---- the local server ----------------------------------------------------

/// What the server holds, shared between its handlers and its loop.
#[derive(Default)]
struct State {
    /// The channels the store accepted and still holds.
    channels: Vec<i64>,
    /// Whether the consumer said `StartStreaming` (and not `StopStreaming` since).
    streaming: bool,
    /// How many `StopStreaming` the producer received.
    stops: usize,
    /// The part subscriptions (request uuids) the store holds. A refused one is kept all the
    /// same: this store is faulty on purpose, so that a route left behind would show.
    parts: Vec<(Uuid, String)>,
}

type Shared = Arc<Mutex<State>>;

fn locked(shared: &Shared) -> MutexGuard<'_, State> {
    shared.lock().unwrap_or_else(|p| p.into_inner())
}

/// The Dataspace (24) store: one dataspace, whatever is asked.
struct Dataspaces;

impl Handler for Dataspaces {
    fn offer(&self) -> ProtocolOffer {
        ProtocolOffer::v12(24, Role::Store)
    }

    fn handle(&mut self, delivery: &Delivery, responder: &mut Responder<'_>) -> Result<Handled, Declined> {
        let Body::Message(Message::GetDataspaces(_)) = &delivery.body else {
            return Err(Declined("only GetDataspaces here".into()));
        };
        let mut reply = responder.wire().begin_response(delivery);
        let response = GetDataspacesResponse {
            dataspaces: vec![retp_types::datatypes::object::Dataspace {
                uri: DATASPACE.into(),
                path: "live".into(),
                store_last_write: 1,
                store_created: 1,
                custom_data: Default::default(),
            }],
        };
        match responder.wire().last(&mut reply, &response) {
            Ok(out) => {
                responder.send_all(out);
                Ok(Handled::Answered)
            }
            Err(why) => Err(Declined(format!("{why:?}"))),
        }
    }
}

/// The ChannelSubscribe (21) store: it confirms the channels below [`REFUSED_FROM`], refuses the
/// others by key, and ends subscriptions on request.
struct ChannelStore {
    state: Shared,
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
            Message::SubscribeChannels(request) => {
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.channels.keys().cloned());
                let mut success = std::collections::BTreeMap::new();
                for (key, info) in &request.channels {
                    if info.channel_id >= REFUSED_FROM {
                        let incident =
                            EtpError::ENOT_FOUND.with_detail(format!("no channel {}", info.channel_id));
                        reply
                            .failed(key.clone(), &incident)
                            .map_err(|e| Declined(format!("{e:?}")))?;
                    } else {
                        locked(&self.state).channels.push(info.channel_id);
                        reply
                            .answered(key.clone())
                            .map_err(|e| Declined(format!("{e:?}")))?;
                        success.insert(key.clone(), String::new());
                    }
                }
                let out = responder
                    .wire()
                    .last(&mut reply, &SubscribeChannelsResponse { success })
                    .map_err(|e| Declined(format!("{e:?}")))?;
                responder.send_all(out);
            }
            Message::UnsubscribeChannels(request) => {
                locked(&self.state)
                    .channels
                    .retain(|id| !request.channel_ids.values().any(|asked| asked == id));
                let stopped = SubscriptionsStopped {
                    reason: "unsubscribed".into(),
                    channel_ids: request.channel_ids.clone(),
                };
                let out = responder
                    .wire()
                    .respond(delivery, &stopped)
                    .map_err(|e| Declined(format!("{e:?}")))?;
                responder.send(out);
            }
            _ => return Err(Declined("only (Un)SubscribeChannels here".into())),
        }
        Ok(Handled::Answered)
    }
}

/// The ChannelStreaming (1) producer: `StartStreaming` and `StopStreaming` are messages with no
/// answer; the loop streams on its own after the first.
struct Producer {
    state: Shared,
}

impl Handler for Producer {
    fn offer(&self) -> ProtocolOffer {
        ProtocolOffer::v12(1, Role::Producer)
    }

    fn handle(&mut self, delivery: &Delivery, _: &mut Responder<'_>) -> Result<Handled, Declined> {
        let mut state = locked(&self.state);
        match &delivery.body {
            Body::Message(Message::StartStreaming(_)) => state.streaming = true,
            Body::Message(Message::StopStreaming(_)) => {
                state.streaming = false;
                state.stops += 1;
            }
            _ => return Err(Declined("only Start and StopStreaming here".into())),
        }
        Ok(Handled::Answered)
    }
}

/// The GrowingObjectNotification (7) store: it confirms a subscription to parts (refusing
/// [`REFUSED_OBJECT`] by key), keeps its uuid, ends one on request.
struct PartStore {
    state: Shared,
}

impl Handler for PartStore {
    fn offer(&self) -> ProtocolOffer {
        ProtocolOffer::v12(7, Role::Store)
    }

    fn handle(&mut self, delivery: &Delivery, responder: &mut Responder<'_>) -> Result<Handled, Declined> {
        let Body::Message(message) = &delivery.body else {
            return Err(Declined("no private protocol".into()));
        };
        match message {
            Message::SubscribePartNotifications(request) => {
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.request.keys().cloned());
                let mut success = std::collections::BTreeMap::new();
                for (key, info) in &request.request {
                    // Faulty on purpose: the uuid is kept (and notified for) even when refused.
                    locked(&self.state)
                        .parts
                        .push((info.request_uuid, info.context.uri.clone()));
                    if info.context.uri == REFUSED_OBJECT {
                        let incident = EtpError::ENOT_FOUND.with_detail(info.context.uri.clone());
                        reply
                            .failed(key.clone(), &incident)
                            .map_err(|e| Declined(format!("{e:?}")))?;
                    } else {
                        reply
                            .answered(key.clone())
                            .map_err(|e| Declined(format!("{e:?}")))?;
                        success.insert(key.clone(), String::new());
                    }
                }
                let out = responder
                    .wire()
                    .last(&mut reply, &SubscribePartNotificationsResponse { success })
                    .map_err(|e| Declined(format!("{e:?}")))?;
                responder.send_all(out);
            }
            Message::UnsubscribePartNotification(request) => {
                locked(&self.state)
                    .parts
                    .retain(|(uuid, _)| *uuid != request.request_uuid);
                let ended = PartSubscriptionEnded {
                    reason: "unsubscribed".into(),
                    request_uuid: request.request_uuid,
                };
                let out = responder
                    .wire()
                    .respond(delivery, &ended)
                    .map_err(|e| Declined(format!("{e:?}")))?;
                responder.send(out);
            }
            _ => return Err(Declined("only (Un)SubscribePartNotification(s) here".into())),
        }
        Ok(Handled::Answered)
    }
}

fn server_connection(state: Shared) -> Connection {
    let mut offer = Offer::new("a live test store", "0.1", Uuid([2; 16]));
    offer.data_objects = vec![SupportedDataObject {
        qualified_type: "resqml20.*".into(),
        data_object_capabilities: Default::default(),
    }];
    let handlers: Vec<Box<dyn Handler>> = vec![
        Box::new(Dataspaces),
        Box::new(ChannelStore { state: state.clone() }),
        Box::new(Producer { state: state.clone() }),
        Box::new(PartStore { state }),
    ];
    Connection::server(offer, handlers, None, Uuid([0xAB; 16]), SystemClock.now())
        .expect("the test server's offer is valid")
}

/// One value of a channel, at an index equal to the channel id.
fn item(channel: i64) -> DataItem {
    DataItem {
        channel_id: channel,
        indexes: vec![IndexValue {
            item: IndexValueItem::Long(channel),
        }],
        value: DataValue {
            item: DataValueItem::Double(channel as f64),
        },
        value_attributes: Vec::new(),
    }
}

fn send(socket: &mut tungstenite::WebSocket<TcpStream>, out: Vec<Outgoing>) -> bool {
    for message in out {
        if socket.send(Frame::Binary(message.bytes.into())).is_err() {
            return false;
        }
    }
    true
}

/// Serve one connection until it ends, acting on its own between reads: once channels are held,
/// `send_after` later, one `ChannelData` (21) with a value per channel; once streaming was asked,
/// `send_after` later, one `ChannelData` (1).
// The handshake callback's `Result` is tungstenite's signature, not ours.
#[allow(clippy::result_large_err)]
fn serve(stream: TcpStream, state: Shared, send_after: Duration) {
    let callback = |_: &Request, mut response: Response| -> Result<Response, ErrorResponse> {
        response.headers_mut().insert(
            "sec-websocket-protocol",
            HeaderValue::from_static(probe::SUBPROTOCOL),
        );
        Ok(response)
    };
    let Ok(mut socket) = tungstenite::accept_hdr(stream, callback) else {
        return;
    };
    if socket
        .get_ref()
        .set_read_timeout(Some(Duration::from_millis(10)))
        .is_err()
    {
        return;
    }
    let mut connection = server_connection(state.clone());
    let (mut values_due, mut values_sent): (Option<Instant>, bool) = (None, false);
    let (mut stream_due, mut stream_sent): (Option<Instant>, bool) = (None, false);
    let (mut parts_due, mut parts_sent): (Option<Instant>, bool) = (None, false);
    loop {
        match socket.read() {
            Ok(Frame::Binary(bytes)) => {
                let step = connection.receive(&bytes, SystemClock.now());
                if !send(&mut socket, step.send) || step.close {
                    break;
                }
            }
            Ok(Frame::Close(_)) => break,
            Ok(_) => {}
            Err(tungstenite::Error::Io(e))
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                let step = connection.tick(SystemClock.now());
                if !send(&mut socket, step.send) || step.close {
                    break;
                }
            }
            Err(_) => break,
        }
        let (held, streaming, watched) = {
            let state = locked(&state);
            (state.channels.clone(), state.streaming, state.parts.clone())
        };
        if !watched.is_empty() && parts_due.is_none() && !parts_sent {
            parts_due = Some(Instant::now() + send_after);
        }
        if parts_due.is_some_and(|at| Instant::now() >= at) {
            parts_due = None;
            parts_sent = true;
            for (uuid, uri) in watched {
                let changed = PartsChanged {
                    uri,
                    request_uuid: uuid,
                    change_kind: ObjectChangeKind::Insert,
                    change_time: 1,
                    format: "xml".into(),
                    parts: vec![ObjectPart {
                        uid: format!("part-of-{}", uuid_text(&uuid)),
                        data: Vec::new(),
                    }],
                };
                match connection.wire().notify(&changed) {
                    Ok(out) => {
                        if !send(&mut socket, vec![out]) {
                            return;
                        }
                    }
                    Err(_) => return,
                }
            }
        }
        if !held.is_empty() && values_due.is_none() && !values_sent {
            values_due = Some(Instant::now() + send_after);
        }
        if streaming && stream_due.is_none() && !stream_sent {
            stream_due = Some(Instant::now() + send_after);
        }
        if values_due.is_some_and(|at| Instant::now() >= at) {
            values_due = None;
            values_sent = true;
            let data = retp_types::protocol::channel_subscribe::ChannelData {
                data: held.iter().map(|id| item(*id)).collect(),
            };
            match connection.wire().notify(&data) {
                Ok(out) => {
                    if !send(&mut socket, vec![out]) {
                        return;
                    }
                }
                Err(_) => return,
            }
        }
        if stream_due.is_some_and(|at| Instant::now() >= at) {
            stream_due = None;
            stream_sent = true;
            let data = retp_types::protocol::channel_streaming::ChannelData { data: vec![item(55)] };
            match connection.wire().notify(&data) {
                Ok(out) => {
                    if !send(&mut socket, vec![out]) {
                        return;
                    }
                }
                Err(_) => return,
            }
        }
    }
    let _ = socket.close(None);
}

/// A running local server: where it listens, and what it holds.
struct Server {
    url: String,
    state: Shared,
}

/// Listen on a free port and serve the first connection.
fn start_server(send_after: Duration) -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a free local port");
    let port = listener.local_addr().expect("a bound address").port();
    let state = Shared::default();
    let served = state.clone();
    std::thread::spawn(move || {
        if let Ok((stream, _)) = listener.accept() {
            serve(stream, served, send_after);
        }
    });
    Server {
        url: format!("ws://127.0.0.1:{port}"),
        state,
    }
}

// ---- the client side -----------------------------------------------------

fn open(server: &Server) -> LiveSession {
    let (offer, handlers) = reading_client(
        "live test client",
        "0.1",
        Uuid([1; 16]),
        &["resqml20.*".to_string()],
    );
    let connect = Connect {
        endpoint: Endpoint::new(server.url.clone()),
        offer,
        handlers,
        max_message: None,
    };
    match LiveSession::connect(connect, LiveSettings::default()) {
        Ok(session) => session,
        Err(why) => panic!("the live session should open: {why:?}"),
    }
}

/// The dataspaces the server lists: a request that goes through the session.
fn dataspaces(session: &LiveSession) -> Vec<String> {
    let mut client = session.client().clone();
    let list = session
        .block_on(asynchronous::list_dataspaces(&mut client))
        .expect("GetDataspaces is answered");
    list.items.into_iter().map(|d| d.uri).collect()
}

fn subscribe_to(channel_id: i64) -> ChannelSubscribeInfo {
    ChannelSubscribeInfo {
        channel_id,
        data_changes: true,
        ..Default::default()
    }
}

/// The channel ids of the items of a data event, or a panic naming what came.
fn data_ids(event: Event) -> Vec<i64> {
    match ChannelEvent::of(event) {
        ChannelEvent::Data(items) => items.iter().map(|i| i.channel_id).collect(),
        other => panic!("a data event was expected: {other:?}"),
    }
}

/// The sub-protocol of a delivered event.
fn protocol_of(event: &Event) -> i32 {
    match event {
        Event::Delivered(delivery) => delivery.header.protocol,
        other => panic!("a delivery was expected: {other:?}"),
    }
}

// ---- channels: ChannelSubscribe (21) ------------------------------------------

/// The point of the feature for channels: the store sends values on its own, nothing is called
/// on the session, and they reach the queue, typed by `ChannelEvent::of`.
#[test]
fn channel_values_the_store_sends_unasked_reach_a_queue_with_nothing_polling() {
    within(|| {
        let server = start_server(SEND_AFTER);
        let session = open(&server);
        let (queue, arrivals) = Queue::bounded(16);
        let subscribed = session
            .subscribe_channels_to(&[subscribe_to(7), subscribe_to(8)], Arc::new(queue))
            .expect("the session answers");
        assert!(
            subscribed.route.is_some(),
            "channels were accepted: {subscribed:?}"
        );
        assert_eq!(subscribed.outcomes.len(), 2);
        assert!(subscribed.outcomes.iter().all(Result::is_ok), "{subscribed:?}");
        // From here the test calls nothing on the session.
        let event = arrivals
            .recv_timeout(ARRIVAL)
            .expect("the values arrive without anything polling");
        assert_eq!(protocol_of(&event), 21);
        assert_eq!(data_ids(event), vec![7, 8]);
        assert_eq!(session.dropped(), 0);
        session.close("done").expect("the session closes");
    });
}

/// A channel the store refuses is reported in its place and the others stay routed; when it
/// refuses every one, no route is left and the destination is released.
#[test]
fn a_refused_channel_is_reported_and_a_subscription_all_refused_leaves_no_route() {
    within(|| {
        let server = start_server(SEND_AFTER);
        let session = open(&server);

        let (queue, arrivals) = Queue::bounded(16);
        let mixed = session
            .subscribe_channels_to(&[subscribe_to(7), subscribe_to(REFUSED_FROM)], Arc::new(queue))
            .expect("the session answers");
        assert!(mixed.route.is_some(), "one channel was accepted");
        assert!(mixed.outcomes[0].is_ok(), "{mixed:?}");
        assert!(mixed.outcomes[1].is_err(), "{mixed:?}");
        let event = arrivals
            .recv_timeout(ARRIVAL)
            .expect("the accepted channel's value arrives");
        assert_eq!(data_ids(event), vec![7], "only the accepted channel is sent");
        session.unroute(mixed.route.expect("a route"));

        let (queue, arrivals) = Queue::bounded(16);
        let refused = session
            .subscribe_channels_to(&[subscribe_to(REFUSED_FROM + 1)], Arc::new(queue))
            .expect("the session answers");
        assert!(refused.route.is_none(), "every channel was refused: {refused:?}");
        assert!(refused.outcomes[0].is_err());
        // The route went with the refusal, and the queue it held.
        match arrivals.recv_timeout(ARRIVAL) {
            Err(RecvTimeoutError::Disconnected) => {}
            other => panic!("the queue should be disconnected and empty: {other:?}"),
        }
        assert_eq!(session.dropped(), 0);
        session.close("done").expect("the session closes");
    });
}

/// `unsubscribe_channels_from` ends the subscription at the store and removes the route: the
/// queue is disconnected (the session no longer holds it), nothing arrives, the session goes on.
#[test]
fn unsubscribe_channels_from_ends_the_subscription_and_its_route() {
    within(|| {
        // The values would come after a second: the subscription ends first.
        let server = start_server(Duration::from_millis(1000));
        let session = open(&server);
        let (queue, arrivals) = Queue::bounded(16);
        let subscribed = session
            .subscribe_channels_to(&[subscribe_to(7)], Arc::new(queue))
            .expect("the session answers");
        let route = subscribed.route.expect("the channel was accepted");
        let outcomes = session
            .unsubscribe_channels_from(&[7], route)
            .expect("the session answers");
        assert_eq!(outcomes.len(), 1);
        assert!(
            outcomes[0].is_ok(),
            "the store ends the subscription: {outcomes:?}"
        );
        assert!(
            locked(&server.state).channels.is_empty(),
            "the store let the channel go"
        );
        match arrivals.recv_timeout(ARRIVAL) {
            Err(RecvTimeoutError::Disconnected) => {}
            other => panic!("the queue should be disconnected and empty: {other:?}"),
        }
        assert_eq!(session.dropped(), 0);
        assert_eq!(
            dataspaces(&session),
            vec![DATASPACE.to_string()],
            "the session goes on"
        );
        session.close("done").expect("the session closes");
    });
}

// ---- streaming: ChannelStreaming (1) ----------------------------------------------

/// `start_streaming_to` tells the producer to start and routes protocol 1: what it streams on
/// its own reaches the queue, and `stop_streaming_from` tells it to stop and ends the route.
#[test]
fn what_a_producer_streams_reaches_a_queue_until_it_is_told_to_stop() {
    within(|| {
        let server = start_server(SEND_AFTER);
        let session = open(&server);
        let (queue, arrivals) = Queue::bounded(16);
        let route = session
            .start_streaming_to(Arc::new(queue))
            .expect("StartStreaming is sent");
        let event = arrivals
            .recv_timeout(ARRIVAL)
            .expect("the streamed value arrives without anything polling");
        assert_eq!(protocol_of(&event), 1);
        assert_eq!(data_ids(event), vec![55]);

        session.stop_streaming_from(route).expect("StopStreaming is sent");
        // Messages of one session are handled in order: once this is answered, so was the stop.
        assert_eq!(dataspaces(&session), vec![DATASPACE.to_string()]);
        {
            let state = locked(&server.state);
            assert_eq!(state.stops, 1, "the producer was told to stop");
            assert!(!state.streaming);
        }
        match arrivals.recv_timeout(ARRIVAL) {
            Err(RecvTimeoutError::Disconnected) => {}
            other => panic!("the queue should be disconnected: {other:?}"),
        }
        session.close("done").expect("the session closes");
    });
}

/// A request is answered while a stream is routed, whether the values came or not.
#[test]
fn a_request_still_gets_its_answer_while_a_stream_is_routed() {
    within(|| {
        let server = start_server(SEND_AFTER);
        let session = open(&server);
        let (queue, arrivals) = Queue::bounded(16);
        let route = session
            .start_streaming_to(Arc::new(queue))
            .expect("StartStreaming is sent");
        assert_eq!(dataspaces(&session).len(), 1, "answered before the value");
        arrivals
            .recv_timeout(ARRIVAL)
            .expect("the streamed value arrives");
        assert_eq!(dataspaces(&session).len(), 1, "answered after the value");
        session.stop_streaming_from(route).expect("StopStreaming is sent");
        session.close("done").expect("the session closes");
    });
}

// ---- parts: GrowingObjectNotification (7) ---------------------------------------

/// What `PartsChanged` of `event` says: its subscription and uri, or a panic naming what came.
fn parts_changed(event: Event) -> (Uuid, String) {
    match PartNotification::of(event) {
        PartNotification::PartsChanged {
            subscription, uri, ..
        } => (subscription, uri),
        other => panic!("a PartsChanged was expected: {other:?}"),
    }
}

/// The point of the feature for parts: the store notifies on its own, nothing is called on the
/// session, and each notification reaches **the destination of its own subscription**, by the
/// request uuid, and no other.
#[test]
fn part_notifications_the_store_sends_unasked_reach_the_destination_of_their_subscription() {
    within(|| {
        // Both subscriptions are made well before the store sends.
        let server = start_server(Duration::from_millis(600));
        let session = open(&server);
        let (first, first_arrivals) = Queue::bounded(16);
        let (second, second_arrivals) = Queue::bounded(16);
        let (uuid_a, uuid_b) = (Uuid([0xA1; 16]), Uuid([0xB2; 16]));
        session
            .subscribe_parts_to(&PartSubscription::of(GROWN, uuid_a), Arc::new(first))
            .expect("the session answers")
            .expect("the store accepts the first subscription");
        session
            .subscribe_parts_to(&PartSubscription::of(GROWN, uuid_b), Arc::new(second))
            .expect("the session answers")
            .expect("the store accepts the second subscription");
        // From here the test calls nothing on the session.
        let a = first_arrivals
            .recv_timeout(ARRIVAL)
            .expect("the first notification arrives without anything polling");
        let b = second_arrivals
            .recv_timeout(ARRIVAL)
            .expect("the second notification arrives");
        assert_eq!(protocol_of(&a), 7);
        // The JSON line says which subscription it was for, as for protocol 5.
        assert_eq!(as_json(&a)["subscription"], uuid_text(&uuid_a));
        assert_eq!(parts_changed(a), (uuid_a, GROWN.to_string()));
        assert_eq!(parts_changed(b), (uuid_b, GROWN.to_string()));
        // Each queue heard its own subscription only: nothing else is waiting in either.
        assert!(
            matches!(first_arrivals.try_recv(), Err(mpsc::TryRecvError::Empty)),
            "the first destination heard another subscription's notification"
        );
        assert!(
            matches!(second_arrivals.try_recv(), Err(mpsc::TryRecvError::Empty)),
            "the second destination heard another subscription's notification"
        );
        assert_eq!(session.dropped(), 0);
        session.close("done").expect("the session closes");
    });
}

/// A refusal leaves no route: the store notifies for the refused uuid all the same (this store
/// is faulty on purpose), and nothing reaches the destination, nothing is counted dropped.
#[test]
fn a_refused_part_subscription_leaves_no_route() {
    within(|| {
        let server = start_server(SEND_AFTER);
        let session = open(&server);
        let (queue, arrivals) = Queue::bounded(16);
        let refused = session
            .subscribe_parts_to(
                &PartSubscription::of(REFUSED_OBJECT, Uuid([0xC3; 16])),
                Arc::new(queue),
            )
            .expect("the session answers");
        let _refusal = refused.expect_err("the store refuses this object");
        // The queue was dropped with the route.
        match arrivals.recv_timeout(ARRIVAL) {
            Err(RecvTimeoutError::Disconnected) => {}
            other => panic!("the queue should be disconnected and empty: {other:?}"),
        }
        // Let the faulty notification come (200 ms) and be seen by nobody.
        std::thread::sleep(Duration::from_millis(600));
        assert_eq!(session.dropped(), 0, "an unrouted arrival is not a dropped one");
        // A good subscription is still accepted afterwards.
        let (queue, _arrivals) = Queue::bounded(16);
        session
            .subscribe_parts_to(&PartSubscription::of(GROWN, Uuid([0xC4; 16])), Arc::new(queue))
            .expect("the session answers")
            .expect("the store accepts this one");
        session.close("done").expect("the session closes");
    });
}

/// `unsubscribe_parts_from` ends the subscription at the store and removes the route: the queue
/// is disconnected, nothing arrives, and the session goes on.
#[test]
fn unsubscribe_parts_from_ends_the_subscription_and_its_route() {
    within(|| {
        // The notification would come after a second: the subscription ends first.
        let server = start_server(Duration::from_millis(1000));
        let session = open(&server);
        let (queue, arrivals) = Queue::bounded(16);
        let uuid = Uuid([0xD5; 16]);
        let route = session
            .subscribe_parts_to(&PartSubscription::of(GROWN, uuid), Arc::new(queue))
            .expect("the session answers")
            .expect("the store accepts the subscription");
        let reason = session
            .unsubscribe_parts_from(uuid, route)
            .expect("the session answers")
            .expect("the store ends the subscription");
        assert_eq!(reason, "unsubscribed");
        match arrivals.recv_timeout(ARRIVAL) {
            Err(RecvTimeoutError::Disconnected) => {}
            other => panic!("the queue should be disconnected and empty: {other:?}"),
        }
        assert_eq!(session.dropped(), 0);
        assert_eq!(
            dataspaces(&session),
            vec![DATASPACE.to_string()],
            "the session goes on"
        );
        session.close("done").expect("the session closes");
    });
}

/// A request is answered while a subscription to parts is routed, before and after the
/// notification: the session is not held by what waits for it.
#[test]
fn a_request_still_gets_its_answer_while_parts_are_routed() {
    within(|| {
        let server = start_server(SEND_AFTER);
        let session = open(&server);
        let (queue, arrivals) = Queue::bounded(16);
        session
            .subscribe_parts_to(&PartSubscription::of(GROWN, Uuid([0xE6; 16])), Arc::new(queue))
            .expect("the session answers")
            .expect("the store accepts the subscription");
        assert_eq!(dataspaces(&session).len(), 1, "answered before the notification");
        arrivals.recv_timeout(ARRIVAL).expect("the notification arrives");
        assert_eq!(dataspaces(&session).len(), 1, "answered after the notification");
        session.close("done").expect("the session closes");
    });
}
