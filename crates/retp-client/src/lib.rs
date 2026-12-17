//! An ETP v1.2 client.
//!
//! `retp-proto` knows what ETP **is** and reads no clock and opens no
//! socket; this crate is what a client **does** with it: a [`Transport`]
//! under the connection, a [`Clock`] beside it, and a [`Client`] that drives
//! the two - open a session, send a request and gather its answer, ping,
//! close (ADR-0001).
//!
//! Two clients over one [`engine::Engine`] - the client without a transport or
//! a clock: bytes in, bytes out, answers gathered. The [`Client`] **blocks**
//! on a [`Transport`], which is all the command line needs; the
//! [`AsyncClient`] is **fed** by whoever holds the socket and answers with
//! futures, which is what a browser's worker needs.
//! Every operation is written once, as
//! an `async fn` over [`Caller`] ([`asynchronous`]), and the functions at the
//! root run it on the blocking client. The tests bring a transport that talks
//! to a server connection in memory - every rule of tiers 1 and 2 is
//! exercised without a socket.
//!
//! # One dependency is enough
//!
//! The signatures here take and return types of the crates underneath
//! (`ErrorInfo`, `Resource`, `DataArrayIdentifier`, `DataValue`, `Negotiated`,
//! `Delivery`...). Rather than ask a downstream application to depend on them
//! and keep their versions aligned with this one, the crate re-exports each
//! of them whole, at one path each: [`types`] (`retp-types`, every message and
//! data type), [`proto`] (`retp-proto`, the connection and the wire) and
//! [`avro`] (`retp-avro`, the codec). They are the very crates this one is
//! built on, so a type named through them is the type in its signatures.

#![forbid(unsafe_code)]

pub mod arrays;
mod async_client;
mod caller;
pub mod channels;
mod client;
mod clock;
pub mod engine;
pub mod growing;
mod headers;
pub mod notifications;
mod offer;
mod operations;
mod profile;
pub mod rest;
pub mod resume;
mod source;
mod transport;

#[cfg(not(target_arch = "wasm32"))]
pub mod download;
#[cfg(all(feature = "live", not(target_arch = "wasm32")))]
pub mod live;
#[cfg(not(target_arch = "wasm32"))]
pub mod login;
pub mod memory;
#[cfg(not(target_arch = "wasm32"))]
pub mod native;
#[cfg(target_arch = "wasm32")]
pub mod web;

pub use retp_avro as avro;
pub use retp_proto as proto;
pub use retp_types as types;

pub use async_client::{AsyncClient, Sink};
pub use caller::{Blocking, Caller, run as blocking};
pub use client::{Acknowledged, Client, ClientError, Settings};
pub use clock::{Clock, SystemClock};
pub use headers::{ExtraHeaders, HeaderRefusal, sensitive_header};
pub use offer::{
    EVERY_RELEASE, FORMATS, READING, WRITING, customer_of, described_client, reading_client, writing_client,
};
pub use operations::{
    DataspaceList, Ended, Listed, Opened, ResourceList, ResourceQuery, SupportedTypeList, Transaction,
    commit_transaction, custom_data_json, custom_data_strings, custom_data_value, dataspace_uri,
    delete_data_objects, delete_dataspaces, get_data_objects, list_dataspaces, list_resources,
    list_supported_types, object_file_name, put_data_objects, put_dataspaces, rollback_transaction,
    start_transaction,
};
pub use profile::plain_text_warning;
pub use source::{CredentialSource, Fresh, GaveUp, Refused, SourceError, Witness};
pub use transport::{HandshakeRefusal, Transport, TransportError, browser_fetch_hint};

/// Every operation, for any [`Caller`] - the [`AsyncClient`] of a front end among
/// them. Each is written once, here; the functions of the same name at the
/// root of the crate run it on the blocking [`Client`].
pub mod asynchronous {
    pub use crate::arrays::asynchronous::*;
    pub use crate::channels::asynchronous::*;
    pub use crate::growing::asynchronous::*;
    pub use crate::growing::notification::asynchronous::*;
    pub use crate::notifications::asynchronous::*;
    pub use crate::operations::asynchronous::*;
}
