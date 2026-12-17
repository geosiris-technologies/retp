//! What a session agreed, what a server announces, and what an ETP error code is called: the
//! plain-Rust side of `Session.negotiated`, `retp.probe` and the `name` / `description` of a
//! server error - **conversion, and nothing else**.
//!
//! Every fact here is the library's: `Remote::negotiated()` (`retp_proto::negotiate::Negotiated`),
//! `native::fetch_server_capabilities` (`ServerCapabilities`), `EtpError::from_code`. This file
//! turns them into rows that `bindings.rs` makes dictionaries of, so that `cargo test` runs the
//! conversion with no interpreter and no server.
//!
//! A capability value is carried as JSON text (`retp_client::custom_data_json`, the conversion
//! the REST client and the dataspace listing use too); a value of a kind plain JSON does not
//! carry is **named in `notes`**, never dropped quietly.

use std::collections::BTreeMap;

use retp_client::custom_data_json;
use retp_client::native::{self, ProbeError};
use retp_client::notifications::uuid_text;
use retp_proto::negotiate::{Negotiated, protocol_name};
use retp_proto::wire::EtpError;
use retp_types::datatypes::{DataValue, ServerCapabilities, Version};

use crate::session::{ConnectOptions, Failure, Kind};

/// The name and the one-line meaning of an ETP error code (ETP v1.2 section 24.3), when the
/// specification defines it: `EtpError::from_code`. A code of a vendor, or one a later release
/// adds, has none - and says so with `None`, it is not given a made-up name.
pub fn code_name(code: i32) -> Option<(&'static str, &'static str)> {
    EtpError::from_code(code).map(|error| (error.name(), error.description()))
}

/// A map of ETP `DataValue`s as `(key, JSON text)` rows, and the keys it could not carry.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Values {
    /// Each value as JSON text (`custom_data_json`), in the map's order.
    pub rows: Vec<(String, String)>,
    /// The keys whose value is of a kind plain JSON does not carry, named: left out.
    pub notes: Vec<String>,
}

/// [`Values`] of a map. `what` names the map in a note (`customData`, `capability`).
pub fn data_values(map: &BTreeMap<String, DataValue>, what: &str) -> Values {
    let mut out = Values::default();
    for (key, value) in map {
        match custom_data_json(value) {
            Some(json) => out.rows.push((key.clone(), json.to_string())),
            None => out.notes.push(format!(
                "{what} `{key}` is of a kind plain JSON does not carry: left out"
            )),
        }
    }
    out
}

fn version_of(version: &Version) -> (i32, i32, i32, i32) {
    (version.major, version.minor, version.revision, version.patch)
}

/// One protocol of a session or of a server's announcement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtocolRow {
    /// Its number (`4`: Store, `3`: Discovery...).
    pub protocol: i32,
    /// Its name as the schemas' namespace spells it, when this build knows it.
    pub name: Option<String>,
    /// The role: for a session, the one **this client** plays; for a probe, the server's.
    pub role: String,
    /// `(major, minor, revision, patch)`.
    pub version: (i32, i32, i32, i32),
    /// The protocol's own capabilities, as the peer sent them.
    pub capabilities: Values,
}

/// What a session agreed (`retp_proto::negotiate::Negotiated`), flattened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NegotiatedInfo {
    /// The session's id, as text; `None` over REST, which has no session.
    pub session_id: Option<String>,
    /// The server's `applicationName`.
    pub server_application: String,
    /// The server's `applicationVersion`.
    pub server_version: String,
    /// The protocols agreed, by number.
    pub protocols: Vec<ProtocolRow>,
    /// The data object types agreed (`qualifiedType`).
    pub data_objects: Vec<String>,
    /// The formats agreed.
    pub formats: Vec<String>,
    /// The compression agreed, if any.
    pub compression: Option<String>,
    /// `MaxWebSocketMessagePayloadSize` for the session, the smaller of the two ends'
    /// (`Negotiated::max_payload`); `None` when neither said.
    pub max_message: Option<i64>,
    /// Whether both ends use message header extensions.
    pub header_extensions: bool,
    /// The server's endpoint capabilities, as it sent them.
    pub capabilities: Values,
    /// The capability names the server sent that this build does not know, ignored.
    pub ignored: Vec<String>,
    /// What the server said that the specification forbids, taken as meant, in words.
    pub deviations: Vec<String>,
    /// The server's `currentDateTime` at the opening, microseconds since the epoch.
    pub server_time: i64,
    /// The server's `earliestRetainedChangeTime`, microseconds since the epoch.
    pub earliest_retained_change: i64,
}

impl NegotiatedInfo {
    /// The library's `Negotiated`, flattened. `rest`: it is what a REST client serves, with no
    /// session behind it, so no session id is given.
    pub fn of(negotiated: &Negotiated, rest: bool) -> Self {
        NegotiatedInfo {
            session_id: (!rest).then(|| uuid_text(&negotiated.session_id)),
            server_application: negotiated.peer_application.0.clone(),
            server_version: negotiated.peer_application.1.clone(),
            protocols: negotiated
                .protocols
                .iter()
                .map(|(protocol, agreed)| ProtocolRow {
                    protocol: *protocol,
                    name: protocol_name(*protocol).map(str::to_string),
                    role: agreed.role.as_str().to_string(),
                    version: version_of(&agreed.version),
                    capabilities: data_values(&agreed.theirs.to_map(), "capability"),
                })
                .collect(),
            data_objects: negotiated
                .data_objects
                .iter()
                .map(|one| one.qualified_type.clone())
                .collect(),
            formats: negotiated.formats.clone(),
            compression: negotiated.compression.clone(),
            max_message: negotiated.max_payload(),
            header_extensions: negotiated.header_extensions(),
            capabilities: data_values(&negotiated.theirs.to_map(), "capability"),
            ignored: negotiated.theirs.unknown().to_vec(),
            deviations: negotiated.deviations.iter().map(ToString::to_string).collect(),
            server_time: negotiated.peer_time,
            earliest_retained_change: negotiated.peer_earliest_retained,
        }
    }
}

/// What a server announces before any session
/// (`GET .../.well-known/etp-server-capabilities`, ETP v1.2 section 4.3.1), flattened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerInfo {
    /// The URL the document was fetched from.
    pub url: String,
    /// `applicationName`.
    pub application_name: String,
    /// `applicationVersion`.
    pub application_version: String,
    /// `contactInformation`: `(organizationName, contactName, contactPhone, contactEmail)`.
    pub contact: [String; 4],
    /// `supportedEncodings`.
    pub encodings: Vec<String>,
    /// `supportedFormats`.
    pub formats: Vec<String>,
    /// `supportedCompression`.
    pub compression: Vec<String>,
    /// `supportedProtocols`.
    pub protocols: Vec<ProtocolRow>,
    /// `supportedDataObjects`, by `qualifiedType`.
    pub data_objects: Vec<String>,
    /// `endpointCapabilities`.
    pub capabilities: Values,
}

impl ServerInfo {
    /// The library's `ServerCapabilities`, flattened, with the URL it came from.
    pub fn of(url: String, announced: ServerCapabilities) -> Self {
        ServerInfo {
            url,
            application_name: announced.application_name,
            application_version: announced.application_version,
            contact: [
                announced.contact_information.organization_name,
                announced.contact_information.contact_name,
                announced.contact_information.contact_phone,
                announced.contact_information.contact_email,
            ],
            encodings: announced.supported_encodings,
            formats: announced.supported_formats,
            compression: announced.supported_compression,
            protocols: announced
                .supported_protocols
                .iter()
                .map(|one| ProtocolRow {
                    protocol: one.protocol,
                    name: protocol_name(one.protocol).map(str::to_string),
                    role: one.role.clone(),
                    version: version_of(&one.protocol_version),
                    capabilities: data_values(&one.protocol_capabilities, "capability"),
                })
                .collect(),
            data_objects: announced
                .supported_data_objects
                .into_iter()
                .map(|one| one.qualified_type)
                .collect(),
            capabilities: data_values(&announced.endpoint_capabilities, "capability"),
        }
    }
}

/// Why the probe failed, as the failure a caller acts on. The URL given is not an ETP
/// endpoint's (fix the call), the HTTP request failed (no session could follow), or the body is
/// not a `ServerCapabilities` (the answer arrived and cannot be taken).
pub fn probe_failure(error: ProbeError) -> Failure {
    match error {
        ProbeError::Url(why) => Failure::bad_argument(why.to_string()),
        ProbeError::Http(why) => Failure {
            kind: Kind::SessionRefused,
            message: why,
            code: None,
        },
        ProbeError::Body(why) => Failure {
            kind: Kind::AnswerRefused,
            message: why.to_string(),
            code: None,
        },
    }
}

/// What a server announces before any session, read with the same words as `connect`
/// (`ConnectOptions`: the headers, the partition, the credentials, the certificate check): the
/// library's `native::fetch_server_capabilities`, with the warnings `connect` would give about the
/// connection. The URL is the ETP WebSocket's; REST has no such document.
pub fn probe(options: ConnectOptions) -> Result<(ServerInfo, Vec<String>), Failure> {
    // Before the URL is named in any message.
    crate::session::refuse_url_credentials(&options.url)?;
    let url = &options.url;
    if options.rest || !(url.starts_with("ws://") || url.starts_with("wss://")) {
        return Err(Failure::bad_argument(format!(
            "{url}: a probe reads the capabilities document of an ETP server, from its WebSocket URL (ws:// or wss://); a REST API has none"
        )));
    }
    let (endpoint, warnings) = options.endpoint()?;
    let (url, announced) = native::fetch_server_capabilities(&endpoint).map_err(probe_failure)?;
    Ok((ServerInfo::of(url, announced), warnings))
}
