//! Writing arrays (DataArray, protocol 9) on a client whose other end is a server connection in the
//! same process (`retp_client::memory`): what leaves, and what the bridge makes of each answer.
//!
//! The values are made up. What is checked is what the store is sent (the transport each element
//! type travels as is `energyml_etp_store::convert::arrays::array_to_wire`'s, not ours), and where
//! each answer lands.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use energyml_storage::array::ArrayValues as StoredValues;
use retp_avro::Role;
use retp_client::memory::{ManualClock, MemoryTransport};
use retp_client::{Client, Settings, writing_client};
use retp_proto::connection::{Connection, Declined, Handled, Handler, Responder};
use retp_proto::negotiate::{Offer, ProtocolOffer};
use retp_proto::wire::{Body, Delivery, EtpError};
use retp_python::session::{
    ArrayToPut, Kind, PutValues, declare_array, empty_values, put_arrays, put_subarray, wire_array,
};
use retp_types::datatypes::{AnyArrayType, AnyLogicalArrayType, SupportedDataObject, Uuid};
use retp_types::dispatch::Message;
use retp_types::protocol::data_array::{
    PutDataArraysResponse, PutDataSubarraysResponse, PutUninitializedDataArraysResponse,
};

const T0: i64 = 1_760_000_000_000_000;
const URI: &str =
    "eml:///dataspace('demo')/resqml20.obj_PointSetRepresentation(aa000000-0000-4000-8000-000000000001)";
/// A path containing this word is refused by the store.
const REFUSED: &str = "refused";

/// What the store was sent, one line per array or block: `message path dimensions detail`.
#[derive(Default)]
struct Seen {
    sent: Vec<String>,
}

type Shared = Arc<Mutex<Seen>>;

fn sent(shared: &Shared) -> Vec<String> {
    shared.lock().unwrap_or_else(|p| p.into_inner()).sent.clone()
}

fn note(shared: &Shared, line: String) {
    shared.lock().unwrap_or_else(|p| p.into_inner()).sent.push(line);
}

struct Store {
    seen: Shared,
}

impl Handler for Store {
    fn offer(&self) -> ProtocolOffer {
        ProtocolOffer::v12(9, Role::Store)
    }

    fn handle(&mut self, delivery: &Delivery, responder: &mut Responder<'_>) -> Result<Handled, Declined> {
        let Body::Message(message) = &delivery.body else {
            return Err(Declined("no private protocol".into()));
        };
        match message {
            Message::PutDataArrays(request) => {
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.data_arrays.keys().cloned());
                let mut success = BTreeMap::new();
                for (key, item) in &request.data_arrays {
                    note(
                        &self.seen,
                        format!(
                            "array {} {:?} {:?}",
                            item.uid.path_in_resource, item.array.dimensions, item.array.data.item
                        ),
                    );
                    if item.uid.path_in_resource.contains(REFUSED) {
                        reply
                            .failed(key.clone(), &EtpError::EREQUEST_DENIED.with_detail("not yours"))
                            .unwrap();
                    } else {
                        reply.answered(key.clone()).unwrap();
                        success.insert(key.clone(), String::new());
                    }
                }
                let out = responder
                    .wire()
                    .last(&mut reply, &PutDataArraysResponse { success })
                    .unwrap();
                responder.send_all(out);
            }
            Message::PutUninitializedDataArrays(request) => {
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.data_arrays.keys().cloned());
                let mut success = BTreeMap::new();
                for (key, item) in &request.data_arrays {
                    note(
                        &self.seen,
                        format!(
                            "declared {} {:?} {:?} {:?}",
                            item.uid.path_in_resource,
                            item.metadata.dimensions,
                            item.metadata.logical_array_type,
                            item.metadata.transport_array_type
                        ),
                    );
                    if item.uid.path_in_resource.contains(REFUSED) {
                        reply
                            .failed(key.clone(), &EtpError::EREQUEST_DENIED.with_detail("not yours"))
                            .unwrap();
                    } else {
                        reply.answered(key.clone()).unwrap();
                        success.insert(key.clone(), String::new());
                    }
                }
                let out = responder
                    .wire()
                    .last(&mut reply, &PutUninitializedDataArraysResponse { success })
                    .unwrap();
                responder.send_all(out);
            }
            Message::PutDataSubarrays(request) => {
                let mut reply = responder
                    .wire()
                    .begin_response(delivery)
                    .for_keys(request.data_subarrays.keys().cloned());
                let mut success = BTreeMap::new();
                for (key, item) in &request.data_subarrays {
                    note(
                        &self.seen,
                        format!(
                            "block {} starts {:?} counts {:?} {:?}",
                            item.uid.path_in_resource, item.starts, item.counts, item.data.item
                        ),
                    );
                    if item.uid.path_in_resource.contains(REFUSED) {
                        reply
                            .failed(key.clone(), &EtpError::EREQUEST_DENIED.with_detail("not yours"))
                            .unwrap();
                    } else {
                        reply.answered(key.clone()).unwrap();
                        success.insert(key.clone(), String::new());
                    }
                }
                let out = responder
                    .wire()
                    .last(&mut reply, &PutDataSubarraysResponse { success })
                    .unwrap();
                responder.send_all(out);
            }
            _ => return Err(Declined("not in this test server".into())),
        }
        Ok(Handled::Answered)
    }
}

/// A writing client open on a store that speaks DataArray (9).
fn session() -> (Client<MemoryTransport, ManualClock>, Shared) {
    let shared = Shared::default();
    let mut offer = Offer::new("the bridge's test store", "0.1", Uuid([2; 16]));
    offer.data_objects = ["resqml20.*"]
        .iter()
        .map(|t| SupportedDataObject {
            qualified_type: t.to_string(),
            data_object_capabilities: BTreeMap::new(),
        })
        .collect();
    let handlers: Vec<Box<dyn Handler>> = vec![Box::new(Store { seen: shared.clone() })];
    let server = Connection::server(offer, handlers, None, Uuid([0xAB; 16]), T0).unwrap();
    let clock = ManualClock::new(T0);
    let (offer, handlers) = writing_client(
        "the bridge's tests",
        "0.1",
        Uuid([1; 16]),
        &["resqml20.*".to_string()],
    );
    let client = Client::open(
        MemoryTransport::new(server, clock.clone()),
        clock,
        offer,
        handlers,
        None,
        Settings::default(),
    )
    .unwrap();
    (client, shared)
}

fn doubles(path: &str, dimensions: &[i64], values: Vec<f64>) -> ArrayToPut {
    ArrayToPut {
        path: path.into(),
        dimensions: dimensions.to_vec(),
        values: PutValues::Numbers(StoredValues::F64(values)),
    }
}

// ---- the one door ------------------------------------------------------------

/// Each element type travels as ETP 1.2 section 13.2.2.1 allows for it, and that is the library's
/// table: an `int16` as `arrayOfInt`, a `uint32` as `arrayOfLong`. The bridge only asks.
#[test]
fn an_element_type_travels_as_the_one_door_says() {
    let short = wire_array(&[2], PutValues::Numbers(StoredValues::I16(vec![-1, 7]))).unwrap();
    assert_eq!(short.logical, AnyLogicalArrayType::ArrayOfInt16Le);
    assert_eq!(short.transport, AnyArrayType::ArrayOfInt);
    let wide = wire_array(&[2], PutValues::Numbers(StoredValues::U32(vec![0, u32::MAX]))).unwrap();
    assert_eq!(wide.logical, AnyLogicalArrayType::ArrayOfUInt32Le);
    assert_eq!(wide.transport, AnyArrayType::ArrayOfLong);
    let flags = wire_array(&[2, 2], PutValues::Booleans(vec![true, false, false, true])).unwrap();
    assert_eq!(flags.logical, AnyLogicalArrayType::ArrayOfBoolean);
    assert_eq!(flags.transport, AnyArrayType::ArrayOfBoolean);
}

/// Values that do not fill the dimensions, and a negative dimension, are refused by the door's own
/// shape check, as a wrong argument: nothing leaves.
#[test]
fn values_that_do_not_fill_the_dimensions_are_a_wrong_argument() {
    let short = wire_array(&[2, 3], PutValues::Numbers(StoredValues::F64(vec![1.0; 5]))).unwrap_err();
    assert_eq!(short.kind, Kind::BadArgument);
    assert!(short.message.contains("promise 6 values"), "{}", short.message);
    let negative = wire_array(&[-1], PutValues::Numbers(StoredValues::I32(vec![]))).unwrap_err();
    assert_eq!(negative.kind, Kind::BadArgument);
    let flags = wire_array(&[3], PutValues::Booleans(vec![true])).unwrap_err();
    assert_eq!(flags.kind, Kind::BadArgument);
}

// ---- PutDataArrays -----------------------------------------------------------

#[test]
fn arrays_are_sent_with_their_shape_and_the_transport_of_their_type() {
    let (mut client, seen) = session();
    let items = vec![
        doubles("/points", &[2, 3], vec![0.0, 1.0, 2.0, 3.0, 4.0, 5.0]),
        ArrayToPut {
            path: "/index".into(),
            dimensions: vec![2],
            values: PutValues::Numbers(StoredValues::U32(vec![0, u32::MAX])),
        },
    ];
    let outcomes = put_arrays(&mut client, URI, items, false).unwrap();
    assert_eq!(
        outcomes.done.iter().map(|(p, _)| p.as_str()).collect::<Vec<_>>(),
        ["/points", "/index"]
    );
    assert!(outcomes.failed.is_empty(), "{:?}", outcomes.failed);
    let sent = sent(&seen).join("\n");
    assert!(
        sent.contains("array /points [2, 3] ArrayOfDouble") && sent.contains("0.0, 1.0, 2.0, 3.0, 4.0, 5.0"),
        "{sent}"
    );
    // `uint32` goes as `arrayOfLong`, the value kept.
    assert!(
        sent.contains("array /index [2] ArrayOfLong") && sent.contains("4294967295"),
        "{sent}"
    );
}

#[test]
fn flags_are_sent_as_an_array_of_booleans() {
    let (mut client, seen) = session();
    let items = vec![ArrayToPut {
        path: "/flags".into(),
        dimensions: vec![3],
        values: PutValues::Booleans(vec![true, false, true]),
    }];
    put_arrays(&mut client, URI, items, true).unwrap();
    let sent = sent(&seen).join("\n");
    assert!(sent.contains("array /flags [3] ArrayOfBoolean"), "{sent}");
}

/// Each array answers for itself: one whose values do not fill its dimensions never leaves, one
/// the store refuses carries its code, and the others are done. Nothing asked is missing.
#[test]
fn each_array_answers_for_itself() {
    let (mut client, seen) = session();
    let items = vec![
        doubles("/good", &[2], vec![1.0, 2.0]),
        doubles("/short", &[2, 3], vec![1.0; 5]),
        doubles("/refused", &[1], vec![9.0]),
    ];
    let outcomes = put_arrays(&mut client, URI, items, false).unwrap();
    assert_eq!(
        outcomes.done.iter().map(|(p, _)| p.as_str()).collect::<Vec<_>>(),
        ["/good"]
    );
    assert_eq!(outcomes.failed.len(), 2);
    let short = outcomes.failed.iter().find(|(p, _)| p == "/short").unwrap();
    assert_eq!(short.1.kind, Kind::BadArgument);
    let refused = outcomes.failed.iter().find(|(p, _)| p == "/refused").unwrap();
    assert_eq!(refused.1.kind, Kind::Server);
    assert_eq!(refused.1.code, Some(EtpError::EREQUEST_DENIED.code()));
    assert!(refused.1.message.contains("not yours"), "{}", refused.1.message);
    let sent = sent(&seen).join("\n");
    assert!(
        !sent.contains("/short"),
        "an array that does not fill its dimensions was sent: {sent}"
    );
}

#[test]
fn no_array_and_the_same_path_twice_are_refused_before_anything_leaves() {
    let (mut client, seen) = session();
    assert_eq!(
        put_arrays(&mut client, URI, vec![], false).unwrap_err().kind,
        Kind::BadArgument
    );
    let twice = vec![doubles("/a", &[1], vec![1.0]), doubles("/a", &[1], vec![2.0])];
    let refusal = put_arrays(&mut client, URI, twice, false).unwrap_err();
    assert_eq!(refusal.kind, Kind::BadArgument);
    assert!(
        refusal.message.contains("/a is given twice"),
        "{}",
        refusal.message
    );
    assert!(sent(&seen).is_empty());
}

// ---- PutUninitializedDataArrays and PutDataSubarrays -------------------------

#[test]
fn a_declaration_names_the_types_the_one_door_gives_the_element_type() {
    let (mut client, seen) = session();
    declare_array(&mut client, URI, "/big", vec![4, 3], "float32", vec![2, 3]).unwrap();
    let sent = sent(&seen).join("\n");
    assert!(
        sent.contains("declared /big [4, 3] ArrayOfFloat32Le ArrayOfFloat"),
        "{sent}"
    );
}

#[test]
fn an_element_type_no_array_is_written_in_is_refused_by_name() {
    let (mut client, seen) = session();
    let refusal = declare_array(&mut client, URI, "/big", vec![4], "complex128", vec![]).unwrap_err();
    assert_eq!(refusal.kind, Kind::BadArgument);
    assert!(refusal.message.contains("complex128"), "{}", refusal.message);
    assert_eq!(empty_values("bool").unwrap(), PutValues::Booleans(Vec::new()));
    assert!(sent(&seen).is_empty());
}

/// What the library refuses before sending (an array with no dimension) is the request's fault.
#[test]
fn a_declaration_the_library_refuses_is_a_wrong_argument() {
    let (mut client, seen) = session();
    let refusal = declare_array(&mut client, URI, "/big", vec![], "float64", vec![]).unwrap_err();
    assert_eq!(refusal.kind, Kind::BadArgument);
    assert!(sent(&seen).is_empty());
}

#[test]
fn a_block_goes_with_its_start_and_its_own_shape() {
    let (mut client, seen) = session();
    put_subarray(
        &mut client,
        URI,
        "/points",
        vec![2, 0],
        &[2, 3],
        PutValues::Numbers(StoredValues::F64(vec![0.0, 1.0, 2.0, 3.0, 4.0, 5.0])),
        Some(vec![4, 3]),
    )
    .unwrap();
    let sent = sent(&seen).join("\n");
    assert!(
        sent.contains("block /points starts [2, 0] counts [2, 3] ArrayOfDouble"),
        "{sent}"
    );
}

/// A block that goes outside the array the caller declared is refused before it leaves.
#[test]
fn a_block_outside_the_declared_array_never_leaves() {
    let (mut client, seen) = session();
    let refusal = put_subarray(
        &mut client,
        URI,
        "/points",
        vec![3, 0],
        &[2, 3],
        PutValues::Numbers(StoredValues::F64(vec![0.0; 6])),
        Some(vec![4, 3]),
    )
    .unwrap_err();
    assert_eq!(refusal.kind, Kind::BadArgument);
    assert!(refusal.message.contains("not inside"), "{}", refusal.message);
    assert!(sent(&seen).is_empty());
}

#[test]
fn a_block_the_store_refuses_carries_its_code() {
    let (mut client, _seen) = session();
    let refusal = put_subarray(
        &mut client,
        URI,
        "/refused",
        vec![0],
        &[1],
        PutValues::Numbers(StoredValues::F64(vec![1.0])),
        None,
    )
    .unwrap_err();
    assert_eq!(refusal.kind, Kind::Server);
    assert_eq!(refusal.code, Some(EtpError::EREQUEST_DENIED.code()));
}
