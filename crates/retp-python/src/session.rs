//! The plain-Rust layer of the bridge: **conversion, and nothing else**.
//!
//! Everything that can be wrong at the boundary lives here, in code
//! `cargo test` runs without an interpreter: the shape of an argument, the name
//! a failure is given, the form a result takes. `bindings.rs` only turns these
//! types into Python objects.
//!
//! # Nothing here decides anything about ETP
//!
//! Every operation is one call into `retp-client` (or `energyml-etp-store`, for
//! what crosses between an EnergyML object and a data object). Where this file
//! would need to *decide* something that the Rust API does not already
//! decide, it refuses by name and the gap is listed in `DESIGN.md` section 9
//! instead. Two places come close to the line and say so where they are:
//! [`Session::put_objects`] (staging objects in an in-memory package so that
//! `push` can plan them) and [`Session::open`] (the offer is the CLI's).
//!
//! # The blocking API, on purpose
//!
//! `retp_client` writes each operation once as an `async fn` over `Caller` and
//! runs it on the blocking `Client` through `retp_client::blocking`. Python
//! calls are synchronous, so the bridge uses exactly that: no runtime, no
//! thread of its own, and the GIL is released around each call by the binding.
//!
//! # Operations on any blocking client
//!
//! The operations added after the first scope (deleting, dataspaces,
//! transactions, supported types, channels, packing a dataspace) are free
//! functions over any [`Blocking`] client, and the [`Session`] method of the
//! same name calls them on its remote. The suite runs the same functions on a
//! client whose other end is a server connection in memory
//! (`retp_client::memory`), so what the bridge makes of an answer is tested
//! without a socket.

use std::collections::BTreeMap;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use energyml_core::identifiers::{EtpUri, QualifiedType, normalize_uuid};
use energyml_core::registry::{ReadMode, Registry};
use energyml_etp_store::convert::arrays::{array_to_wire, booleans_to_wire};
use energyml_etp_store::pack::{Packed, Saved, Wanted, pack, save_with};
use energyml_etp_store::push::{
    Budget, Diagnosis, Island, NoPlan, Options, Plan, Progress, Refusal, SkipReason, Skipped, Split,
    SplitIsland, Stop, WellKnown, WriteFormat, chosen, dry_run, push, push_resumable, reconnecting,
};
use energyml_etp_store::{DEFAULT_MESSAGE, read_object};
use energyml_storage::EpcStore;
use energyml_storage::array::{ArrayData, ArrayMetadata, ArrayValues as StoredValues};
use energyml_storage::backend::ArrayBackend;
use energyml_storage::storage::EnergymlStorage;
use retp_avro::Avro;
use retp_client::arrays::{
    Array, ArrayFailure, ArrayProgress, Block, Declaration, Decoded, Grouping, SubarrayWrite, array_metadata,
    declare_arrays, read_arrays, read_regions, write_arrays_with, write_subarrays,
};
use retp_client::channels::{channel_metadata, get_ranges};
use retp_client::download::{Download, DownloadError, DownloadReport, Stopped, download_resumable};
use retp_client::login::{Choice, LoginError};
use retp_client::native::{self, CertificateCheck, Connect, Endpoint, Remote, Reopen, Resuming};
use retp_client::notifications::{Changes, changes_since};
use retp_client::rest::Prefetch;
use retp_client::resume::{Came, Retry, RunError, RunEvent, Setback};
use retp_client::{
    Blocking, ClientError, CredentialSource, Ended, Opened, ResourceQuery, SourceError, Transaction,
    blocking, commit_transaction, custom_data_json, custom_data_strings, custom_data_value, dataspace_uri,
    delete_data_objects, delete_dataspaces, get_data_objects, list_dataspaces, list_resources,
    list_supported_types, plain_text_warning, put_dataspaces, reading_client, rollback_transaction,
    start_transaction, writing_client,
};
use retp_proto::connection::Resumable;
use retp_proto::credentials::Credentials;
use retp_proto::probe::Profile;
use retp_types::datatypes::ErrorInfo;
use retp_types::datatypes::channel_data::ChannelRangeInfo;
use retp_types::datatypes::data_array_types::DataArrayIdentifier;
use retp_types::datatypes::object::{ActiveStatusKind, ContextScopeKind, Dataspace, Resource};

use crate::describe::{NegotiatedInfo, data_values};

/// The name this client announces in `RequestSession`.
pub const APPLICATION_NAME: &str = "retp-python";

// ---------------------------------------------------------------------------
// Failures
// ---------------------------------------------------------------------------

/// What kind of failure it was - the Python exception it becomes.
///
/// One variant per thing a caller can *do* differently: reconnect
/// ([`Kind::ConnectionLost`]), log in again ([`Kind::AuthorizationNeeded`]),
/// check what happened before retrying ([`Kind::OutcomeUnknown`]), fix the
/// request ([`Kind::NotSent`], [`Kind::BadArgument`]), or give up on a feature
/// ([`Kind::Unsupported`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// The argument is wrong; nothing was sent. A Python `ValueError`.
    BadArgument,
    /// The bridge, or the Rust library behind it, does not support the case.
    /// Named, never an empty result.
    Unsupported,
    /// The session could not be opened: the offer, or the server's refusal.
    SessionRefused,
    /// The server wants credentials, and said which.
    AuthorizationNeeded,
    /// The connection is gone: a new session has to be opened.
    ConnectionLost,
    /// The connection fell while a request was out: its outcome is **unknown**
    /// (neither a success nor a failure - a retry of a write may write twice).
    OutcomeUnknown,
    /// The request was not sent: the library would see the server refuse it.
    /// The session is untouched.
    NotSent,
    /// The session is serving another request, from another thread: a session
    /// takes one request at a time. Nothing was sent; the session is
    /// untouched. Open one session per thread, or wait.
    Busy,
    /// The server answered with an error (its code in [`Failure::code`]).
    Server,
    /// No answer in time.
    TimedOut,
    /// The answer arrived and could not be taken.
    AnswerRefused,
    /// Something went wrong locally: an object that does not read or write, a
    /// package that does not open.
    Local,
    /// A failure this version of the bridge has no name for (a case a later
    /// version of the library added). The base `RetpError`, never a success.
    Other,
}

impl Kind {
    /// The name of the Python exception this kind becomes: the one written in an `errors`
    /// dictionary (`errors[uri]["kind"]`), so that it reads as the exception the same failure
    /// raises from a singular call. A table, never `{:?}`: renaming a variant must not rename
    /// what Python sees. `BadArgument` is Python's own `ValueError`.
    pub fn exception_name(self) -> &'static str {
        match self {
            Kind::BadArgument => "ValueError",
            Kind::Unsupported => "Unsupported",
            Kind::SessionRefused => "SessionRefused",
            Kind::AuthorizationNeeded => "AuthorizationNeeded",
            Kind::ConnectionLost => "ConnectionLost",
            Kind::OutcomeUnknown => "OutcomeUnknown",
            Kind::NotSent => "NotSent",
            Kind::Busy => "SessionBusy",
            Kind::Server => "ServerError",
            Kind::TimedOut => "TimedOut",
            Kind::AnswerRefused => "AnswerRefused",
            Kind::Local => "LocalError",
            Kind::Other => "RetpError",
        }
    }

    /// Every kind, for the tests that check a table against it.
    pub const ALL: [Kind; 13] = [
        Kind::BadArgument,
        Kind::Unsupported,
        Kind::SessionRefused,
        Kind::AuthorizationNeeded,
        Kind::ConnectionLost,
        Kind::OutcomeUnknown,
        Kind::NotSent,
        Kind::Busy,
        Kind::Server,
        Kind::TimedOut,
        Kind::AnswerRefused,
        Kind::Local,
        Kind::Other,
    ];
}

/// A failure, as the bridge reports it: a kind, the library's own words, and
/// the server's error code when the server gave one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    /// What kind.
    pub kind: Kind,
    /// The text, which names what failed. Never contains a credential.
    pub message: String,
    /// The ETP error code, when the server sent one.
    pub code: Option<i32>,
}

impl Failure {
    pub(crate) fn new(kind: Kind, message: impl Into<String>) -> Self {
        Failure {
            kind,
            message: message.into(),
            code: None,
        }
    }

    /// An argument the caller got wrong.
    pub fn bad_argument(message: impl Into<String>) -> Self {
        Failure::new(Kind::BadArgument, message)
    }

    /// A case that is not supported, and says so.
    pub fn unsupported(message: impl Into<String>) -> Self {
        Failure::new(Kind::Unsupported, message)
    }

    pub(crate) fn local(message: impl std::fmt::Display) -> Self {
        Failure::new(Kind::Local, message.to_string())
    }

    pub(crate) fn server(code: i32, message: impl Into<String>) -> Self {
        Failure {
            kind: Kind::Server,
            message: message.into(),
            code: Some(code),
        }
    }

    /// The error a server sent for one item of a plural request.
    pub(crate) fn of_error(error: ErrorInfo) -> Self {
        Failure::server(error.code, error.message)
    }

    /// A store's "no" that carries a reason and no error code (a refused
    /// transaction, a refused commit): a server answer, so `Kind::Server`,
    /// without a code.
    fn said_no(message: impl Into<String>) -> Self {
        Failure::new(Kind::Server, message)
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for Failure {}

/// The library's own text is kept as it is: it is written to be read, and a
/// second wording here would be a second thing to keep in step.
impl From<ClientError> for Failure {
    fn from(error: ClientError) -> Self {
        let message = error.to_string();
        let kind = match &error {
            // No session opened: the server refused the upgrade (the status is in the message).
            ClientError::Offer(_) | ClientError::Refused(_) | ClientError::HandshakeRefused { .. } => {
                Kind::SessionRefused
            }
            ClientError::AuthorizationNeeded { .. } => Kind::AuthorizationNeeded,
            ClientError::Transport(_) | ClientError::Closed { .. } => Kind::ConnectionLost,
            ClientError::Interrupted { .. } => Kind::OutcomeUnknown,
            ClientError::Send(_) | ClientError::Invalid(_) => Kind::NotSent,
            ClientError::TimedOut { .. } => Kind::TimedOut,
            ClientError::AnswerRefused { .. } => Kind::AnswerRefused,
            // `ClientError` is non-exhaustive: a case added by a later version of the
            // library. It is a failure of no named kind, and it keeps the library's text.
            _ => Kind::Other,
        };
        Failure::new(kind, message)
    }
}

impl From<ArrayFailure> for Failure {
    fn from(failure: ArrayFailure) -> Self {
        match failure {
            ArrayFailure::Store(error) => Failure::server(error.code, error.message),
            other => Failure::new(Kind::AnswerRefused, other.to_string()),
        }
    }
}

// ---------------------------------------------------------------------------
// Connecting
// ---------------------------------------------------------------------------

/// How to connect - the arguments of `retp.connect`.
///
/// **The token is consumed by [`ConnectOptions::endpoint`]**, which turns it
/// into `retp_proto::credentials::Credentials` (whose `Debug` hides the
/// secret) and keeps nothing else. There is deliberately no `Debug` here.
/// [`Session`] keeps those credentials, and only those, to open the session
/// again for a push that reconnects; it keeps no password nor client secret
/// of [`ConnectOptions::login`], and nothing of it crosses to Python.
#[derive(Default)]
pub struct ConnectOptions {
    /// `ws://` or `wss://` URL of the ETP endpoint; with [`ConnectOptions::rest`],
    /// the `http(s)://` URL of the Reservoir DDMS REST API.
    pub url: String,
    /// An OAuth 2.0 bearer token, without its scheme.
    pub token: Option<String>,
    /// Another way in than a token in hand - HTTP Basic, an OAuth 2.0 token
    /// endpoint (password or client credentials, Azure AD's included), AWS
    /// Cognito: `retp_client::login::Choice`, the command line's own, which
    /// decides which login the fields given ask for. Its `token` is replaced by
    /// [`ConnectOptions::token`].
    pub login: Choice,
    /// Talk to the Reservoir DDMS REST API instead of an ETP WebSocket: the
    /// command line's `--rest`, and `native::rest_client`.
    pub rest: bool,
    /// An OSDU data partition: talks to the server as OSDU's Reservoir DDMS.
    pub partition: Option<String>,
    /// Do not check the server's certificate. Said in [`Session::warnings`].
    pub insecure: bool,
    /// Announce that this session will write (adds the Transaction protocol).
    pub writing: bool,
    /// Qualified types to ask for (`resqml22.*`); every release when empty.
    pub types: Vec<String>,
    /// Ping when the session has been quiet this many seconds; 0 never.
    pub keepalive_seconds: Option<u64>,
    /// How many requests of one operation are in flight at once.
    pub at_once: Option<usize>,
    /// Headers the server wants in addition, sent with every request (the handshake, the
    /// probe, each REST call): `retp_client::ExtraHeaders::with`, which holds the value of a
    /// header whose name says it carries a secret (`x-api-key`) as a secret. The command line's
    /// `--header NAME=VALUE`. [`ConnectOptions::partition`] is the shortcut for
    /// `data-partition-id`; giving both for that name is refused (`Twice`).
    pub headers: Vec<(String, String)>,
    /// Where the credentials come from when one token is not enough
    /// (`retp_client::CredentialSource`): asked when the session opens, when it is renewed
    /// ([`Session::renew`]), and for each REST request. It replaces `token` and the other
    /// logins: giving both is refused by name.
    pub token_source: Option<Arc<dyn retp_client::CredentialSource>>,
}

impl ConnectOptions {
    /// Whether a way in other than a token source was given (a token, or a field of a login).
    fn login_given(&self) -> bool {
        let login = &self.login;
        self.token.is_some()
            || login.user.is_some()
            || login.password.is_some()
            || login.token_url.is_some()
            || login.azure_tenant.is_some()
            || login.cognito_region.is_some()
            || login.client_id.is_some()
            || login.client_secret.is_some()
            || login.oauth_scope.is_some()
    }

    /// The URL, validated, the login turned into credentials, and the
    /// warnings the library has about the connection.
    ///
    /// Opens no session, so every refusal here is tested without a server. A
    /// token in hand or HTTP Basic needs no network either; a login at a token
    /// endpoint or at Cognito makes its one request here
    /// (`retp_client::login::Login::obtain`), after every check that needs
    /// none.
    pub fn endpoint(self) -> Result<(Endpoint, Vec<String>), Failure> {
        self.check_transport()?;
        check_at_once(self.at_once)?;
        let credentials = if self.token_source.is_some() {
            if self.login_given() {
                return Err(Failure::bad_argument(
                    "a token source replaces the token and the other logins: give one way in, not both",
                ));
            }
            // The source gives the credentials, each time they are needed.
            None
        } else {
            self.credentials()?
        };
        let certificates = if self.insecure {
            CertificateCheck::Skip
        } else {
            CertificateCheck::Verify
        };
        let warnings = [plain_text_warning(&self.url), certificates.warning(&self.url)]
            .into_iter()
            .flatten()
            .collect();
        // The data partition of OSDU's Reservoir DDMS is a header of the server, like any other.
        let mut headers = match self.partition {
            Some(partition) => retp_client::ExtraHeaders::new()
                .with("data-partition-id", partition)
                .map_err(|why| Failure::bad_argument(format!("the partition is refused: {why}")))?,
            None => retp_client::ExtraHeaders::new(),
        };
        // The refusal names the header, never its value (`HeaderRefusal`).
        for (name, value) in self.headers {
            headers = headers
                .with(name, value)
                .map_err(|why| Failure::bad_argument(format!("a header is refused: {why}")))?;
        }
        Ok((
            Endpoint {
                url: self.url,
                headers,
                credentials,
                certificates,
                handshake: Profile::Native,
            },
            warnings,
        ))
    }

    /// The URL matches the transport asked for, and nothing is given that the
    /// transport has no use for - the command line's checks (`retp-cli`'s
    /// `Server::open_rest`), refused by name rather than ignored.
    fn check_transport(&self) -> Result<(), Failure> {
        let url = &self.url;
        refuse_url_credentials(url)?;
        let websocket = url.starts_with("ws://") || url.starts_with("wss://");
        let http = url.starts_with("http://") || url.starts_with("https://");
        match (self.rest, websocket, http) {
            (false, true, _) => Ok(()),
            (false, _, true) => Err(Failure::bad_argument(format!(
                "{url} is an HTTP URL: pass rest=True to talk to the Reservoir DDMS REST API, \
                 or give the ETP WebSocket's ws:// or wss:// URL"
            ))),
            (false, _, _) => Err(Failure::bad_argument(format!(
                "{url}: an ETP WebSocket URL is ws:// or wss:// (with rest=True, the REST API's http:// or https://)"
            ))),
            (true, _, true) => refuse_for_rest(self.keepalive_seconds, &self.types),
            (true, _, _) => Err(Failure::bad_argument(format!(
                "{url}: rest=True takes the REST API's URL (https://.../api/reservoir-ddms/v2), not a WebSocket's"
            ))),
        }
    }

    /// The credentials the login gives: `Choice::login` decides which login
    /// the fields ask for, in the command line's order (a token first), and
    /// `Login::obtain` makes them.
    ///
    /// **No environment variable is read**: `Choice::login` takes a lookup,
    /// and the bridge gives it none, so that what a session logs in with is
    /// what the Python call says (a caller passes what `os.environ` holds).
    fn credentials(&self) -> Result<Option<Credentials>, Failure> {
        let mut choice = self.login.clone();
        choice.token = self.token.clone();
        let Some(login) = choice.login(|_| None).map_err(login_failure)? else {
            return Ok(None);
        };
        Ok(Some(login.obtain().map_err(login_failure)?.credentials))
    }
}

/// A URL that carries credentials (`wss://user:pass@host`) is refused by name, before it is used
/// or shown. The URL appears in `repr`, in `Session.url` and in error messages: a secret never
/// goes in it. The rule is the catalogue's (`retp_catalog::has_credentials`), and the message
/// does not repeat the URL, which is what holds the credentials.
pub(crate) fn refuse_url_credentials(url: &str) -> Result<(), Failure> {
    if retp_catalog::has_credentials(url) {
        return Err(Failure::bad_argument(
            "the URL carries credentials (user:password@host): a URL is shown in messages, so a secret never goes in it; \
             give the token, or user and password, as arguments of connect",
        ));
    }
    Ok(())
}

/// `at_once` is at least 1 (1 sends the requests one after the other): the one check, for
/// `connect` and for a server of the catalogue (`crate::named`).
pub(crate) fn check_at_once(at_once: Option<usize>) -> Result<(), Failure> {
    if at_once == Some(0) {
        return Err(Failure::bad_argument(
            "at_once must be at least 1 (1 sends the requests one after the other)",
        ));
    }
    Ok(())
}

/// What only an ETP session has - a keepalive, a list of types to negotiate - is refused by name
/// over REST, where there is no session: the one check, for `connect` and for a server of the
/// catalogue (`crate::named`).
pub(crate) fn refuse_for_rest(keepalive: Option<u64>, types: &[String]) -> Result<(), Failure> {
    for (name, given) in [("keepalive", keepalive.is_some()), ("types", !types.is_empty())] {
        if given {
            return Err(Failure::bad_argument(format!(
                "{name} means nothing over REST: there is no session to negotiate or keep alive"
            )));
        }
    }
    Ok(())
}

/// Why no credentials came out, as the failure a caller acts on. The
/// library's words are kept; none of them carries a secret.
fn login_failure(error: LoginError) -> Failure {
    let kind = match &error {
        // What was given cannot make credentials: fix the call.
        LoginError::Invalid(_) => Kind::BadArgument,
        // The authorization server could not be reached: no session.
        LoginError::Http(_) => Kind::SessionRefused,
        // It answered no: log in again, with other credentials.
        LoginError::Refused { .. } => Kind::AuthorizationNeeded,
        // A step this client does not take (a new password, a second factor).
        LoginError::Challenge { .. } => Kind::Unsupported,
    };
    Failure::new(kind, format!("the login failed: {error}"))
}

/// Which way from a URI in Discovery's graph: the five names of the ETP
/// `ContextScopeKind`, as the specification spells them.
pub fn parse_scope(name: &str) -> Result<ContextScopeKind, Failure> {
    Ok(match name {
        "self" => ContextScopeKind::Self_,
        "sources" => ContextScopeKind::Sources,
        "targets" => ContextScopeKind::Targets,
        "sourcesOrSelf" => ContextScopeKind::SourcesOrSelf,
        "targetsOrSelf" => ContextScopeKind::TargetsOrSelf,
        other => {
            return Err(Failure::bad_argument(format!(
                "scope `{other}` is not one of self, sources, targets, sourcesOrSelf, targetsOrSelf"
            )));
        }
    })
}

// ---------------------------------------------------------------------------
// What crosses
// ---------------------------------------------------------------------------

/// A dataspace, as listed (`Dataspace` protocol, `GetDataspaces`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataspaceRow {
    /// The canonical URI.
    pub uri: String,
    /// The path (`demo`, `carl/teapot`).
    pub path: String,
    /// `storeLastWrite`, microseconds since the epoch as the server sent it.
    pub store_last_write: i64,
    /// `storeCreated`.
    pub store_created: i64,
    /// Its `customData`, each value as JSON text - a flag, a number, a
    /// string, a list of strings, `null` (`retp_client::custom_data_json`):
    /// what an OSDU store keeps there, `owners`, `viewers`, `legaltags`, and on some
    /// deployments `otherRelevantDataCountries`.
    pub custom_data: Vec<(String, String)>,
    /// The keys of `customData` whose value is of a kind plain JSON does not
    /// carry, named rather than dropped.
    pub notes: Vec<String>,
}

/// A listing, and how it ended: what arrived (`items`), and the error that cut the answer short
/// (`ended_by`), `None` when the server ended it normally. A listing with an `ended_by` is **not
/// the whole list**: the bridge raises `Incomplete`, with `items` in its report, and never
/// returns it as if it were complete.
#[derive(Debug, Clone, PartialEq)]
pub struct Listing<T> {
    /// What arrived before the answer ended.
    pub items: T,
    /// The server's error that ended the answer early, in words naming the list.
    pub ended_by: Option<Failure>,
}

/// The failure that says a list (`what`) was cut short by a server's error.
fn cut_short(what: &str, ended_by: Option<ErrorInfo>) -> Option<Failure> {
    ended_by.map(|error| {
        Failure::server(
            error.code,
            format!("the {what} list was cut short: {}", error.message),
        )
    })
}

/// A resource, as listed (`Discovery` protocol, `GetResources`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceRow {
    /// The canonical URI.
    pub uri: String,
    /// The name the store gives it.
    pub name: String,
    /// `sourceCount`, when the store counted.
    pub source_count: Option<i32>,
    /// `targetCount`, when the store counted.
    pub target_count: Option<i32>,
    /// `lastChanged`.
    pub last_changed: i64,
    /// `storeLastWrite`.
    pub store_last_write: i64,
    /// `storeCreated`.
    pub store_created: i64,
    /// `alternateUris`: the other URIs the store knows it by.
    pub alternate_uris: Vec<String>,
    /// `activeStatus`: `active` or `inactive` ([`active_status_name`]).
    pub active_status: &'static str,
    /// Its `customData`, each value as JSON text, as for a dataspace.
    pub custom_data: Vec<(String, String)>,
    /// The keys of `customData` whose value plain JSON does not carry, named rather than dropped.
    pub notes: Vec<String>,
}

/// `active` or `inactive`: the two `ActiveStatusKind`s, as a Python caller says them.
pub fn active_status_name(kind: ActiveStatusKind) -> &'static str {
    match kind {
        ActiveStatusKind::Active => "active",
        ActiveStatusKind::Inactive => "inactive",
    }
}

/// `active_status=` as a caller gives it: `None` (every status, the library's default), `active` or
/// `inactive`, in any case. Another word is refused by name.
pub fn parse_active_status(name: Option<&str>) -> Result<Option<ActiveStatusKind>, Failure> {
    match name.map(str::to_ascii_lowercase).as_deref() {
        None => Ok(None),
        Some("active") => Ok(Some(ActiveStatusKind::Active)),
        Some("inactive") => Ok(Some(ActiveStatusKind::Inactive)),
        Some(_) => Err(Failure::bad_argument(format!(
            "active_status `{}` is not one of active, inactive (or None, for every status)",
            name.unwrap_or_default()
        ))),
    }
}

/// A listed resource as it crosses: the library's `Resource`, flattened, with the fields a store
/// may fill in beyond its name (`alternateUris`, `activeStatus`, `customData`).
pub fn resource_row(one: Resource) -> ResourceRow {
    let values = data_values(&one.custom_data, "customData");
    ResourceRow {
        uri: one.uri,
        name: one.name,
        source_count: one.source_count,
        target_count: one.target_count,
        last_changed: one.last_changed,
        store_last_write: one.store_last_write,
        store_created: one.store_created,
        alternate_uris: one.alternate_uris,
        active_status: active_status_name(one.active_status),
        custom_data: values.rows,
        notes: values.notes,
    }
}

/// An edge between two resources.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeRow {
    /// The source.
    pub source_uri: String,
    /// The target.
    pub target_uri: String,
    /// The relationship kind, by its ETP name.
    pub relationship_kind: String,
}

/// What `GetResources` answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resources {
    /// The resources.
    pub resources: Vec<ResourceRow>,
    /// The edges, when they were asked for.
    pub edges: Vec<EdgeRow>,
}

/// One object read: the JSON text of the object (the EnergyML JSON encoding,
/// every non-primitive node carrying `$type`), and what the reader said of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fetched {
    /// The JSON text.
    pub json: String,
    /// What the reading had to assume (a type read under another name, a field
    /// defaulted or repaired). A reader that keeps quiet about it cannot be
    /// checked.
    pub notes: Vec<String>,
}

/// An object or a failure, per URI, in the order asked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Objects {
    /// The objects that came.
    pub found: Vec<(String, Fetched)>,
    /// The ones that did not, with why.
    pub failed: Vec<(String, Failure)>,
}

impl Objects {
    /// What the reading had to assume, per URI, for the objects that came with something to say
    /// (an object read without assumption has no entry): what `get_objects` hands back as its
    /// third element, so that a tolerant reading is never taken for a clean one.
    pub fn notes(&self) -> Vec<(&str, &[String])> {
        self.found
            .iter()
            .filter(|(_, fetched)| !fetched.notes.is_empty())
            .map(|(uri, fetched)| (uri.as_str(), fetched.notes.as_slice()))
            .collect()
    }
}

/// An array's metadata (`GetDataArrayMetadata`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArrayInfo {
    /// The array's path in its resource.
    pub path: String,
    /// Its dimensions, outermost first.
    pub dimensions: Vec<i64>,
    /// The logical type, by its ETP schema name (`arrayOfDouble64LE`), as the
    /// store stated it.
    pub logical: String,
    /// How it travels, by its ETP schema name (`arrayOfDouble`).
    pub transport: String,
    /// The block shape the store prefers to be read in, when it says.
    pub preferred_subarray_dimensions: Vec<i64>,
}

/// Metadata or failure per path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArrayInfos {
    /// The arrays whose metadata came.
    pub found: Vec<ArrayInfo>,
    /// The ones that did not, with why.
    pub failed: Vec<(String, Failure)>,
}

/// An array read: its dimensions, and its values **flat**, in row-major order,
/// in the type the logical type says (not the one it travelled in).
///
/// Flat with the shape beside it, as `energyml-rust`'s bridge does: reshaping
/// is one line in numpy, and the dimensions are the server's statement, not
/// ours.
#[derive(Debug, Clone, PartialEq)]
pub struct ArrayRead {
    /// Dimensions, outermost first.
    pub dimensions: Vec<u64>,
    /// The values.
    pub values: Decoded,
}

/// One island of a push, as planned and as it went.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IslandRow {
    /// `committed`, `refused` or `not sent` in a report; `planned` in a
    /// plan.
    pub state: &'static str,
    /// The objects in it, by their URI in the source.
    pub uris: Vec<String>,
    /// How many objects (`uris.len()`).
    pub objects: usize,
    /// How many arrays go with them.
    pub arrays: usize,
    /// What they weigh.
    pub bytes: u64,
    /// The sizes of its units, in order: one object, or one cycle
    /// (`energyml_etp_store::push::Island::units`).
    pub units: Vec<usize>,
    /// Its cycles, each by its URIs in the source
    /// (`energyml_etp_store::push::Island::cycles`).
    pub cycles: Vec<Vec<String>>,
    /// The objects by their URI in the destination, in the order of
    /// `uris` - in a plan only.
    pub destinations: Option<Vec<String>>,
}

impl IslandRow {
    /// The library's island, with its state.
    fn of(island: &Island, state: &'static str) -> Self {
        IslandRow {
            state,
            uris: island.uris.clone(),
            objects: island.uris.len(),
            arrays: island.arrays,
            bytes: island.bytes,
            units: island.units.clone(),
            cycles: island.cycles().into_iter().map(<[String]>::to_vec).collect(),
            destinations: None,
        }
    }
}

/// The reasons of the skipped objects as words: `present`, `journal`.
fn skipped_rows(skipped: Vec<Skipped>) -> Vec<(String, &'static str)> {
    skipped
        .into_iter()
        .map(|one| {
            let why = match one.why {
                SkipReason::Present => "present",
                SkipReason::Journal => "journal",
            };
            (one.uri, why)
        })
        .collect()
}

/// What a push would send - `energyml_etp_store::push::Plan`, flattened, its
/// islands in the rows of a report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushPlan {
    /// The destination, as a dataspace URI.
    pub dataspace: String,
    /// The islands in the order a push sends them, each `planned`, with
    /// its destination URIs.
    pub islands: Vec<IslandRow>,
    /// Objects that could not be sent at all, with why.
    pub left_out: Vec<String>,
    /// References that leave the source, `(from, to)`.
    pub dangling: Vec<(String, String)>,
    /// What the journal records, left out: `(uri, "journal")`.
    pub skipped: Vec<(String, &'static str)>,
}

impl PushPlan {
    /// The library's plan, flattened.
    pub fn of(plan: Plan) -> Self {
        let islands = plan
            .islands
            .iter()
            .map(|island| IslandRow {
                destinations: Some(
                    plan.destinations_of(island)
                        .into_iter()
                        .map(str::to_string)
                        .collect(),
                ),
                ..IslandRow::of(island, "planned")
            })
            .collect();
        PushPlan {
            dataspace: plan.dataspace,
            islands,
            left_out: plan.left_out,
            dangling: plan.dangling,
            skipped: skipped_rows(plan.skipped),
        }
    }
}

impl From<NoPlan> for Failure {
    fn from(refused: NoPlan) -> Self {
        let message = refused.to_string();
        match refused {
            // What the caller asked for, or the journal it named.
            NoPlan::NeedsDestination(_) | NoPlan::Journal(_) => Failure::bad_argument(message),
            NoPlan::Source(_) => Failure::local(message),
        }
    }
}

/// What a push of the EPC at `path` into `dataspace` would send, with no
/// session: `energyml_etp_store::push::dry_run`, with the options `push_epc`
/// builds from the same words (`PushChoices::options`). The words that act
/// on the session alone (`one_by_one`, `split`, `reconnect`) change nothing
/// in it; `skip_present` is refused by the library, by name.
pub fn plan_epc(path: &str, dataspace: &str, choices: &PushChoices) -> Result<PushPlan, Failure> {
    choices.check()?;
    let registry = Arc::new(energyml_schemas::all());
    let store = EpcStore::open(path, registry.clone())
        .map_err(|why| Failure::local(format!("cannot open {path}: {why}")))?;
    plan_store(&store, &registry, dataspace, choices)
}

/// [`plan_epc`] of a package already open - and what tests call with a
/// package staged in memory.
pub fn plan_store(
    store: &EpcStore,
    registry: &Registry,
    dataspace: &str,
    choices: &PushChoices,
) -> Result<PushPlan, Failure> {
    choices.check()?;
    let source: &(dyn EnergymlStorage + Sync) = store;
    let only = only_of(source, choices)?;
    let options = choices.options(registry, only.as_deref());
    let plan = blocking(dry_run(source, dataspace, &options))?;
    Ok(PushPlan::of(plan))
}

/// `only=`, matched against the source's own URIs (`push::chosen`).
fn only_of(
    source: &(dyn EnergymlStorage + Sync),
    choices: &PushChoices,
) -> Result<Option<Vec<String>>, Failure> {
    match &choices.only {
        Some(names) => Ok(Some(
            blocking(chosen(source, names)).map_err(Failure::bad_argument)?,
        )),
        None => Ok(None),
    }
}

/// What a push came to - `energyml_etp_store::push::Report`, flattened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushReport {
    /// The plan, in the order it was followed, with the state of each island.
    pub islands: Vec<IslandRow>,
    /// How many islands were committed.
    pub sent: usize,
    /// Objects that could not be sent at all, with why.
    pub left_out: Vec<String>,
    /// References that leave the source, `(from, to)`.
    pub dangling: Vec<(String, String)>,
    /// The session agreed no Transaction: a refused island may be partly there.
    pub without_transactions: bool,
    /// Why the push stopped, `None` when every island went through.
    pub stopped: Option<String>,
    /// The same stop, sorted (`energyml_etp_store::push::Report::diagnosis`).
    pub stop: Option<Diagnosis>,
    /// Every object or array of the island that stopped that the store
    /// refused, with its code (`energyml_etp_store::push::Report::refusals`).
    pub refusals: Vec<Refusal>,
    /// The objects not sent because they are there already, by their URI in
    /// the destination, with how that is known: `present` (the dataspace
    /// holds them) or `journal` (the journal records them).
    pub skipped: Vec<(String, &'static str)>,
    /// Each island split and sent as pieces in its place
    /// (`energyml_etp_store::push::Report::splits`).
    pub splits: Vec<SplitIsland>,
    /// How many new sessions were opened after the connection fell.
    pub reconnections: usize,
    /// How each of them came back, in order
    /// (`energyml_etp_store::push::Report::reopened`): resumed, or a new
    /// session with why the resume did not serve, when one was asked.
    pub reopened: Vec<Came>,
    /// What the push did on its own, `(name, message)`: the `obj_` fallback
    /// is `obj_prefix_fallback` (`energyml_etp_store::push::Report::warnings`).
    pub warnings: Vec<(String, String)>,
    /// Every island committed and nothing left out: the library's own
    /// answer (`energyml_etp_store::push::Report::is_complete`), the one the
    /// command line's exit code uses too. Read once, when the report is
    /// flattened, not decided here.
    pub complete: bool,
    /// The objects the store changed since the caller took them (`expected`), or deleted: with
    /// `overwrite` they were written over, without it the push stopped before writing
    /// anything (`energyml_etp_store::push::Report::conflicts`).
    pub conflicts: Vec<ConflictRow>,
}

/// An object the store changed since the caller took it
/// (`energyml_etp_store::push::Conflict`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConflictRow {
    /// The object, in the destination dataspace.
    pub uri: String,
    /// Its `storeLastWrite` as the caller knew it.
    pub taken: i64,
    /// Its `storeLastWrite` on the store now; `None` when the store deleted it since.
    pub store: Option<i64>,
}

/// What a push says as it goes: `energyml_etp_store::push::Progress`, and the setbacks of a push
/// that reconnects (`retp_client::resume::RunEvent::Setback`), as rows a Python callable is
/// called with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PushEvent {
    /// The plan is made: `islands` to send, `objects` in them.
    Planned {
        /// Islands to send.
        islands: usize,
        /// Objects in them.
        objects: usize,
    },
    /// One island committed: its `island` rank (0-based) of `of`.
    Sent {
        /// Its rank.
        island: usize,
        /// Of how many.
        of: usize,
    },
    /// An island was split, and its `into` pieces take its place.
    Split {
        /// Its rank: the first piece's.
        island: usize,
        /// Into how many pieces.
        into: usize,
    },
    /// The connection fell, or the store was asked for less at a time: what the run did to go
    /// on, in words ([`setback_note`]).
    Setback(String),
}

impl PushEvent {
    /// The library's progress.
    pub fn of(progress: Progress) -> Self {
        match progress {
            Progress::Planned { islands, objects } => PushEvent::Planned { islands, objects },
            Progress::Sent { island, of } => PushEvent::Sent { island, of },
            Progress::Split { island, into } => PushEvent::Split { island, into },
        }
    }

    /// `planned`, `sent`, `split` or `setback`: the `event` key of what Python receives.
    pub fn name(&self) -> &'static str {
        match self {
            PushEvent::Planned { .. } => "planned",
            PushEvent::Sent { .. } => "sent",
            PushEvent::Split { .. } => "split",
            PushEvent::Setback(_) => "setback",
        }
    }
}

impl PushReport {
    /// The library's report, flattened: each island with its state, the
    /// stop in a sentence, the reasons of the skipped objects as words.
    pub fn of(report: energyml_etp_store::push::Report) -> Self {
        let islands = report
            .islands
            .iter()
            .enumerate()
            .map(|(rank, island)| {
                let state = if rank < report.sent {
                    "committed"
                } else if report
                    .stopped
                    .as_ref()
                    .is_some_and(|stopped| stopped.island == rank)
                {
                    "refused"
                } else {
                    "not sent"
                };
                IslandRow::of(island, state)
            })
            .collect();
        let stop = report.diagnosis();
        let complete = report.is_complete();
        let stopped = report.stopped.as_ref().map(|stopped| match &stopped.why {
            Stop::Refused(why) => format!("island {} was refused: {why}", stopped.island + 1),
            Stop::Failed(why) => format!(
                "island {} stopped: {why} (the island's outcome is unknown)",
                stopped.island + 1
            ),
            Stop::GaveUp { attempts, last } => format!(
                "island {} stopped: the connection fell {attempts} time(s) in a row, and the push gave up: {last} (the island's outcome is unknown)",
                stopped.island + 1
            ),
            Stop::Journal(why) => format!("stopped before island {}: the journal: {why}", stopped.island + 1),
        });
        PushReport {
            islands,
            sent: report.sent,
            left_out: report.left_out,
            dangling: report.dangling,
            without_transactions: report.without_transactions,
            stopped,
            stop,
            refusals: report.refusals,
            skipped: skipped_rows(report.skipped),
            splits: report.splits,
            reconnections: report.reconnections,
            reopened: report.reopened,
            warnings: report
                .warnings
                .into_iter()
                .map(|warning| (warning.name.to_string(), warning.message))
                .collect(),
            conflicts: report
                .conflicts
                .into_iter()
                .map(|one| ConflictRow {
                    uri: one.uri,
                    taken: one.taken,
                    store: one.store,
                })
                .collect(),
            complete,
        }
    }
}

// ---------------------------------------------------------------------------
// The session
// ---------------------------------------------------------------------------

/// An open session with an ETP server.
pub struct Session {
    remote: Option<Remote>,
    registry: Arc<Registry>,
    url: String,
    writing: bool,
    warnings: Vec<String>,
    /// What it was opened from, for a push that opens it again
    /// (`PushChoices::reconnect`).
    recipe: Recipe,
}

/// What a session is opened from: the endpoint - with the credentials it
/// was opened with, or the last ones [`Session::reauthorize`] had accepted -
/// and the choices of `connect`. Kept so that a push that reconnects opens
/// the same session again, the whole way; nothing of it crosses to Python.
struct Recipe {
    endpoint: Endpoint,
    types: Vec<String>,
    writing: bool,
    keepalive: Option<u64>,
    at_once: Option<usize>,
    rest: bool,
    /// Where the credentials come from, when they are not fixed ([`ConnectOptions::token_source`]):
    /// a session that opens again asks it again, it does not reuse the last token.
    source: Option<Arc<dyn CredentialSource>>,
}

/// What a session is opened with, beyond its endpoint: the choices of `connect`, as the plain-Rust
/// layer holds them. `Session::open` builds it from [`ConnectOptions`]; a server named in the
/// catalogue builds it from its entry (`crate::named`).
#[derive(Clone, Default)]
pub struct Shape {
    /// Qualified types to ask for; every release when empty.
    pub types: Vec<String>,
    /// Announce that the session will write.
    pub writing: bool,
    /// Ping when the session has been quiet this many seconds; 0 never.
    pub keepalive: Option<u64>,
    /// How many requests of one operation are in flight at once.
    pub at_once: Option<usize>,
    /// The Reservoir DDMS REST API instead of an ETP WebSocket.
    pub rest: bool,
    /// Where the credentials come from, when they are not fixed.
    pub source: Option<Arc<dyn CredentialSource>>,
}

/// A source that gave no credentials: the refusal of a session that has none to open with.
fn source_unavailable(why: SourceError) -> Failure {
    Failure::new(
        Kind::AuthorizationNeeded,
        format!("the token source gave no credentials: {why}"),
    )
}

/// Open a session from its recipe: the CLI's own steps (`retp-cli`'s
/// `Server::open_for`) - an offer (`reading_client` / `writing_client`),
/// fitted to what the server announces when no type was named, then a live
/// session. With `rest`, the REST client instead (`native::rest_client`, as
/// the command line's `open_rest`): nothing is opened, each request goes on
/// its own.
///
/// With `lost`, the live session asks the server for that session first -
/// OSDU's `ResumeSession`, `LiveSession::connect_resuming` - over a
/// connection opened the same way, with the recipe's own credentials.
fn open_remote(recipe: &Recipe, lost: Option<Resumable>) -> Result<Remote, Failure> {
    let endpoint = recipe.endpoint.clone();
    if recipe.rest {
        if lost.is_some() {
            return Err(Failure::bad_argument(
                "resume_session means nothing over REST: there is no session to ask back",
            ));
        }
        let mut client = native::rest_client(&endpoint);
        if let Some(source) = &recipe.source {
            // Asked at each request, on the thread that drives it.
            client = client.with_source(source.clone());
        }
        if let Some(at_once) = recipe.at_once {
            client = client.with_at_once(at_once);
        }
        return Ok(Remote::Rest(Box::new(client)));
    }
    let types = &recipe.types;
    let (name, version, id) = (APPLICATION_NAME, env!("CARGO_PKG_VERSION"), native::random_uuid());
    // What the session asks for, and the handlers of one attempt (they are consumed by it: a
    // second attempt, after a refusal of the token, builds them again).
    let build = || {
        if recipe.writing {
            writing_client(name, version, id, types)
        } else {
            reading_client(name, version, id, types)
        }
    };
    let (offer, _) = build();
    // No type named: whatever the server announces is asked for too. The probe goes with the
    // credentials a source gives (some servers want a token even for the probe); one that fails
    // leaves the offer as it was.
    let offer = if types.is_empty() {
        let probing = match &recipe.source {
            Some(source) => Endpoint {
                credentials: Some(source.credentials().map_err(source_unavailable)?.credentials),
                ..endpoint.clone()
            },
            None => endpoint.clone(),
        };
        native::fit_to_server(&probing, offer).0
    } else {
        offer
    };
    // A live session: driven by a task of its own, so that what the server
    // sends unasked (`Session.subscribe`) arrives while Python does
    // something else, and nothing has to poll.
    let mut settings = retp_client::live::LiveSettings::default();
    if let Some(at_once) = recipe.at_once {
        settings.at_once = at_once;
    }
    let connect = || {
        let (_, handlers) = build();
        Connect {
            endpoint: endpoint.clone(),
            offer: offer.clone(),
            handlers,
            max_message: None,
        }
    };
    let live = match (lost, &recipe.source) {
        (None, None) => retp_client::live::LiveSession::connect(connect(), settings)?,
        (Some(lost), None) => retp_client::live::LiveSession::connect_resuming(connect(), lost, settings)?,
        // The library calls the source on this thread, and once more after a 401 on the upgrade.
        (None, Some(source)) => {
            retp_client::live::LiveSession::connect_with_source(source.clone(), connect, settings)?
        }
        // A resumed session is opened over a connection of its own, authorized for itself:
        // the source's credentials of now. (The library has no resuming opening from a source,
        // so a session opened this way answers `renew` by naming it, and `reauthorize` serves.)
        (Some(lost), Some(source)) => {
            let mut attempt = connect();
            attempt.endpoint.credentials =
                Some(source.credentials().map_err(source_unavailable)?.credentials);
            retp_client::live::LiveSession::connect_resuming(attempt, lost, settings)?
        }
    };
    if let Some(seconds) = recipe.keepalive {
        live.client()
            .set_keepalive((seconds > 0).then(|| Duration::from_secs(seconds)));
    }
    Ok(Remote::Live(Box::new(live)))
}

impl Session {
    /// Open a session ([`open_remote`]), and keep what it was opened from.
    pub fn open(options: ConnectOptions) -> Result<Self, Failure> {
        let shape = Shape {
            types: options.types.clone(),
            writing: options.writing,
            keepalive: options.keepalive_seconds,
            at_once: options.at_once,
            rest: options.rest,
            source: options.token_source.clone(),
        };
        let url = options.url.clone();
        let (endpoint, warnings) = options.endpoint()?;
        Session::open_endpoint(url, endpoint, warnings, shape)
    }

    /// Open a session on an endpoint already built - what [`Session::open`] does after
    /// [`ConnectOptions::endpoint`], and what a server named in the catalogue does after its
    /// entry is resolved (`crate::named`).
    pub fn open_endpoint(
        url: String,
        endpoint: Endpoint,
        warnings: Vec<String>,
        shape: Shape,
    ) -> Result<Self, Failure> {
        let writing = shape.writing;
        let recipe = Recipe {
            endpoint,
            types: shape.types,
            writing,
            keepalive: shape.keepalive,
            at_once: shape.at_once,
            rest: shape.rest,
            source: shape.source,
        };
        let remote = open_remote(&recipe, None)?;
        Ok(Session {
            remote: Some(remote),
            registry: Arc::new(energyml_schemas::all()),
            url,
            writing,
            warnings,
            recipe,
        })
    }

    /// The URL this session was opened on (never carries the token: it is not
    /// part of the URL).
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Whether the session announced that it writes.
    pub fn writing(&self) -> bool {
        self.writing
    }

    /// What the library had to say about the connection (plain text, an
    /// unchecked certificate).
    pub fn warnings(&self) -> &[String] {
        &self.warnings
    }

    /// Whether `close` was called: the session has no connection any more.
    pub fn is_closed(&self) -> bool {
        self.remote.is_none()
    }

    /// The live session, when this is one (an ETP WebSocket); `None` over REST.
    pub fn live(&self) -> Option<&retp_client::live::LiveSession> {
        match &self.remote {
            Some(Remote::Live(live)) => Some(live),
            _ => None,
        }
    }

    pub(crate) fn remote(&mut self) -> Result<&mut Remote, Failure> {
        self.remote
            .as_mut()
            .ok_or_else(|| Failure::new(Kind::ConnectionLost, "the session is closed"))
    }

    /// A `Ping` and its `Pong`, in seconds. `Remote::ping`.
    pub fn ping(&mut self) -> Result<f64, Failure> {
        Ok(self.remote()?.ping()?.as_secs_f64())
    }

    /// End the session. `Remote::close`. Closing twice is a no-op.
    pub fn close(&mut self) -> Result<(), Failure> {
        match self.remote.take() {
            Some(remote) => Ok(remote.close("closed by the Python bridge")?),
            None => Ok(()),
        }
    }

    /// The dataspaces of the store. `retp_client::list_dataspaces`.
    ///
    /// An answer a server cut short with an error says so in [`Listing::ended_by`]: what
    /// arrived is kept, and the caller does not take it for the whole list (the Python bridge
    /// raises `Incomplete`).
    pub fn dataspaces(&mut self) -> Result<Listing<Vec<DataspaceRow>>, Failure> {
        let list = list_dataspaces(self.remote()?)?;
        Ok(Listing {
            ended_by: cut_short("dataspace", list.ended_by),
            items: list.items.into_iter().map(dataspace_row).collect(),
        })
    }

    /// The resources under a dataspace (a path or a URI) or an object.
    /// `retp_client::list_resources` with a `ResourceQuery`; the path is made
    /// a URI by `retp_client::dataspace_uri`.
    #[allow(
        clippy::too_many_arguments,
        reason = "one argument per keyword of the Python call"
    )]
    pub fn resources(
        &mut self,
        uri_or_path: &str,
        depth: i32,
        scope: &str,
        types: Vec<String>,
        edges: bool,
        count: bool,
        active_status: Option<ActiveStatusKind>,
    ) -> Result<Listing<Resources>, Failure> {
        if depth < 1 {
            return Err(Failure::bad_argument("depth must be at least 1"));
        }
        let query = ResourceQuery {
            uri: dataspace_uri(uri_or_path),
            depth,
            scope: parse_scope(scope)?,
            data_object_types: types,
            include_edges: edges,
            count_objects: count,
            // `None` sends `null`: every status.
            active_status,
        };
        let list = list_resources(self.remote()?, &query)?;
        Ok(Listing {
            ended_by: cut_short("resource", list.ended_by),
            items: Resources {
                resources: list.resources.into_iter().map(resource_row).collect(),
                edges: list
                    .edges
                    .into_iter()
                    .map(|edge| EdgeRow {
                        source_uri: edge.source_uri,
                        target_uri: edge.target_uri,
                        relationship_kind: format!("{:?}", edge.relationship_kind),
                    })
                    .collect(),
            },
        })
    }

    /// Objects by canonical URI: [`read_objects`] on this session's connection.
    pub fn get_objects(&mut self, uris: &[String]) -> Result<Objects, Failure> {
        let registry = self.registry.clone();
        read_objects(self.remote()?, &registry, uris)
    }

    fn require_writing(&self, what: &str) -> Result<(), Failure> {
        refuse_unless_writing(self.writing, what)
    }

    /// Put objects, given as EnergyML JSON texts (each with its `$type`), into
    /// a dataspace.
    ///
    /// **This is the nearest the bridge comes to composing**: there is no
    /// `put these objects` function in the Rust API, only `push`, which plans
    /// and sends *a source that is an `EnergymlStorage`*. The objects are
    /// therefore read with the registry (`energyml_core::json::read_string`),
    /// put in an in-memory `EpcStore`, and that store is pushed - so the
    /// ordering (targets before sources), the islands and the transactions are
    /// the library's, not ours. `DESIGN.md` section 9 lists the direct function
    /// as a gap to add in `energyml-etp-store`.
    ///
    /// Objects carrying `_data` (referenced objects expanded in place) are
    /// refused: which of the two a caller means is not ours to guess.
    pub fn put_objects(
        &mut self,
        dataspace: &str,
        jsons: &[String],
        choices: &PushChoices,
    ) -> Result<PushReport, Failure> {
        self.put_objects_with(dataspace, jsons, choices, &mut |_| {})
    }

    /// [`Session::put_objects`], telling `on_progress` what the push does as it goes.
    pub fn put_objects_with(
        &mut self,
        dataspace: &str,
        jsons: &[String],
        choices: &PushChoices,
        on_progress: &mut dyn FnMut(PushEvent),
    ) -> Result<PushReport, Failure> {
        self.require_writing("put objects")?;
        choices.check()?;
        let store = stage(&self.registry, jsons)?;
        self.push_store(&store, dataspace, choices, on_progress)
    }

    /// Send the EPC at `path` into a dataspace: `energyml_storage::EpcStore::open`
    /// then `energyml_etp_store::push::push`, as `retp etp push-epc` does.
    ///
    /// The arrays travel too, and reading them needs the `hdf5` feature of this
    /// build: without it the storage layer refuses an array by name.
    pub fn push_epc(
        &mut self,
        path: &str,
        dataspace: &str,
        choices: &PushChoices,
    ) -> Result<PushReport, Failure> {
        self.push_epc_with(path, dataspace, choices, &mut |_| {})
    }

    /// [`Session::push_epc`], telling `on_progress` what the push does as it goes: the plan, each
    /// island committed or split, and (with `reconnect`) each setback.
    pub fn push_epc_with(
        &mut self,
        path: &str,
        dataspace: &str,
        choices: &PushChoices,
        on_progress: &mut dyn FnMut(PushEvent),
    ) -> Result<PushReport, Failure> {
        self.require_writing("push a package")?;
        choices.check()?;
        let store = EpcStore::open(path, self.registry.clone())
            .map_err(|why| Failure::local(format!("cannot open {path}: {why}")))?;
        self.push_store(&store, dataspace, choices, on_progress)
    }

    /// `energyml_etp_store::push::push` with the options the command line's
    /// `push` builds from the same words (`retp-cli`'s `push_options`) - or,
    /// with `reconnect`, `push::push_resumable`, which opens this session
    /// again from what it was opened with when the connection falls, and
    /// leaves the last one here; with `resume_session` too, over
    /// `native::Resuming`, which first asks the server for the lost session.
    fn push_store(
        &mut self,
        store: &EpcStore,
        dataspace: &str,
        choices: &PushChoices,
        on_progress: &mut dyn FnMut(PushEvent),
    ) -> Result<PushReport, Failure> {
        let source: &(dyn EnergymlStorage + Sync) = store;
        let only = only_of(source, choices)?;
        // Its own handle: the options borrow it while the session is borrowed to send.
        let registry = self.registry.clone();
        let options = choices.options(&registry, only.as_deref());
        // A closed session is not opened again, reconnecting or not.
        self.remote()?;
        if choices.resume_session && self.recipe.rest {
            return Err(Failure::bad_argument(
                "resume_session means nothing over REST: there is no session to ask back",
            ));
        }
        let report = if choices.reconnect == 0 {
            blocking(push(self.remote()?, source, dataspace, &options, |progress| {
                on_progress(PushEvent::of(progress));
            }))?
        } else {
            let retry = reconnecting(
                choices.reconnect,
                choices.reconnect_pause.unwrap_or(Retry::default().first_pause),
            );
            let recipe = &self.recipe;
            let mut connector = choices.resuming(
                || open_remote(recipe, None),
                |lost| open_remote(recipe, Some(lost)),
            );
            push_resumable(
                &mut connector,
                &mut self.remote,
                source,
                dataspace,
                &options,
                &retry,
                |event| match event {
                    RunEvent::Progress(progress) => on_progress(PushEvent::of(progress)),
                    RunEvent::Setback(setback) => on_progress(PushEvent::Setback(setback_note(&setback))),
                },
            )?
        };
        Ok(PushReport::of(report))
    }

    /// Renew the authorization of this session with a new bearer token:
    /// `retp_client::native::Remote::reauthorize`. Over ETP, an `Authorize`
    /// on the open session (ETP v1.2 section 3.13.5) - a refusal raises
    /// `AuthorizationNeeded` and the session stays open; over REST, the token
    /// of every request from now on.
    ///
    /// Accepted, the token is also what a push that reconnects opens its new
    /// sessions with.
    pub fn reauthorize(&mut self, token: &str) -> Result<(), Failure> {
        let credentials = Credentials::bearer(token)
            .map_err(|why| Failure::bad_argument(format!("the token is refused: {why}")))?;
        self.remote()?.reauthorize(&credentials)?;
        self.recipe.endpoint.credentials = Some(credentials);
        Ok(())
    }

    /// The metadata of arrays of one resource: [`array_infos`].
    pub fn array_metadata(&mut self, uri: &str, paths: &[String]) -> Result<ArrayInfos, Failure> {
        array_infos(self.remote()?, uri, paths)
    }

    /// One array, whole - `retp_client::arrays::read_arrays` - or the block
    /// `start`/`count` of it - `read_regions`. Both or neither of `start` and
    /// `count`.
    ///
    /// Values come in their **logical** type (`ArrayValues::decode`). A string
    /// array, or bytes of a type without a fixed size, is refused by name:
    /// this bridge hands numpy arrays of numbers.
    pub fn read_array(
        &mut self,
        uri: &str,
        path: &str,
        region: Option<(Vec<u64>, Vec<u64>)>,
    ) -> Result<ArrayRead, Failure> {
        self.read_array_with(uri, path, region, &mut |_| {})
    }

    /// [`Session::read_array`], telling `on_progress` where the reading is: the plan (how many
    /// blocks), then each request answered.
    pub fn read_array_with(
        &mut self,
        uri: &str,
        path: &str,
        region: Option<(Vec<u64>, Vec<u64>)>,
        on_progress: &mut dyn FnMut(ArrayEvent),
    ) -> Result<ArrayRead, Failure> {
        let id = identifiers(uri, &[path.to_string()]).remove(0);
        let mut answers = match region {
            None => read_arrays(self.remote()?, &[id], DEFAULT_MESSAGE, |progress| {
                on_progress(ArrayEvent::of(progress));
            })?,
            Some((starts, counts)) => {
                if starts.len() != counts.len() {
                    return Err(Failure::bad_argument(
                        "start and count must have the same length (one entry per dimension)",
                    ));
                }
                read_regions(
                    self.remote()?,
                    &[(id, Some(Block { starts, counts }))],
                    DEFAULT_MESSAGE,
                    |progress| on_progress(ArrayEvent::of(progress)),
                )?
            }
        };
        let array: Array = answers
            .pop()
            .ok_or_else(|| Failure::new(Kind::AnswerRefused, "no answer for the array"))?
            .map_err(Failure::from)?;
        let values = array.values.decode(array.logical).ok_or_else(|| {
            Failure::unsupported(format!(
                "the array is {:?} bytes of a type without a fixed element size: it cannot be decoded into numbers",
                array.logical
            ))
        })?;
        if let Decoded::Strings(_) = values {
            return Err(Failure::unsupported(
                "string arrays do not cross as numpy arrays in this bridge yet",
            ));
        }
        Ok(ArrayRead {
            dimensions: array.dimensions,
            values,
        })
    }

    /// [`put_arrays`] on this session; it writes, so needs `writing`.
    pub fn put_arrays(
        &mut self,
        uri: &str,
        items: Vec<ArrayToPut>,
        one_by_one: bool,
    ) -> Result<Outcomes<()>, Failure> {
        self.require_writing("put arrays")?;
        put_arrays(self.remote()?, uri, items, one_by_one)
    }

    /// [`declare_array`] on this session; it writes, so needs `writing`.
    pub fn declare_array(
        &mut self,
        uri: &str,
        path: &str,
        dimensions: Vec<u64>,
        dtype: &str,
        preferred: Vec<u64>,
    ) -> Result<(), Failure> {
        self.require_writing("declare an array")?;
        declare_array(self.remote()?, uri, path, dimensions, dtype, preferred)
    }

    /// [`put_subarray`] on this session; it writes, so needs `writing`.
    pub fn put_subarray(
        &mut self,
        uri: &str,
        path: &str,
        starts: Vec<u64>,
        dimensions: &[i64],
        values: PutValues,
        declared: Option<Vec<u64>>,
    ) -> Result<(), Failure> {
        self.require_writing("put a block of an array")?;
        put_subarray(self.remote()?, uri, path, starts, dimensions, values, declared)
    }

    /// [`delete_objects`] on this session; it writes, so needs `writing`.
    pub fn delete_objects(
        &mut self,
        uris: &[String],
        prune_contained: bool,
    ) -> Result<Outcomes<Vec<String>>, Failure> {
        self.require_writing("delete objects")?;
        delete_objects(self.remote()?, uris, prune_contained)
    }

    /// [`create_dataspaces`] on this session; it writes, so needs `writing`.
    pub fn put_dataspaces(
        &mut self,
        dataspaces: &[String],
        custom_data: &[(String, CustomValue)],
    ) -> Result<Outcomes<String>, Failure> {
        self.require_writing("create dataspaces")?;
        create_dataspaces(self.remote()?, dataspaces, custom_data)
    }

    /// [`remove_dataspaces`] on this session; it writes, so needs `writing`.
    pub fn delete_dataspaces(&mut self, dataspaces: &[String]) -> Result<Outcomes<String>, Failure> {
        self.require_writing("delete dataspaces")?;
        remove_dataspaces(self.remote()?, dataspaces)
    }

    /// [`open_transaction`] on this session. The Transaction protocol is only
    /// announced by a session that writes (`writing_client`), so a read-only
    /// session refuses by name, even for a read-only transaction.
    pub fn start_transaction(
        &mut self,
        dataspaces: &[String],
        read_only: bool,
        message: &str,
    ) -> Result<Transaction, Failure> {
        self.require_writing("open a transaction")?;
        open_transaction(self.remote()?, dataspaces, read_only, message)
    }

    /// [`commit`] on this session.
    pub fn commit_transaction(&mut self, transaction: &Transaction) -> Result<(), Failure> {
        self.require_writing("commit a transaction")?;
        commit(self.remote()?, transaction)
    }

    /// [`rollback`] on this session.
    pub fn rollback_transaction(&mut self, transaction: &Transaction) -> Result<(), Failure> {
        self.require_writing("roll a transaction back")?;
        rollback(self.remote()?, transaction)
    }

    /// [`supported_types`] on this session.
    pub fn supported_types(
        &mut self,
        uri_or_path: &str,
        scope: &str,
        count: bool,
        empty: bool,
    ) -> Result<Listing<Vec<SupportedTypeRow>>, Failure> {
        supported_types(self.remote()?, uri_or_path, scope, count, empty)
    }

    /// [`channels`] on this session.
    pub fn channel_metadata(&mut self, uris: &[String]) -> Result<ChannelRecords, Failure> {
        channels(self.remote()?, uris)
    }

    /// [`ranges`] on this session.
    pub fn get_ranges(&mut self, ranges_json: &[String]) -> Result<Vec<String>, Failure> {
        ranges(self.remote()?, ranges_json)
    }

    /// [`pack_dataspace`] on this session, read with the schemas the bridge
    /// carries.
    pub fn download_epc(&mut self, dataspace: &str, wanted: &Wanted) -> Result<Packed, Failure> {
        let registry = self.registry.clone();
        pack_dataspace(self.remote()?, &registry, dataspace, wanted)
    }

    /// [`pack_dataspace`], then [`save_to_disk`]: the package at `path`, its arrays beside it.
    /// What the package lacks (`Packed::left_out`) comes back with what was written.
    pub fn download_epc_to(
        &mut self,
        dataspace: &str,
        wanted: &Wanted,
        path: &str,
    ) -> Result<(Packed, Saved), Failure> {
        if path.is_empty() {
            return Err(Failure::bad_argument("path names no file"));
        }
        let packed = self.download_epc(dataspace, wanted)?;
        let saved = save_to_disk(&packed, path)?;
        Ok((packed, saved))
    }

    /// A dataspace into a directory, one file per object, reconnecting when the connection
    /// falls: `retp_client::download::download_resumable`, as `retp etp download` does. The
    /// files already there are the journal (`overwrite` writes them again), so the same call
    /// goes on where a stopped one stopped. A run that stops raises, naming how many files
    /// were written before.
    #[allow(clippy::too_many_arguments)]
    pub fn download(
        &mut self,
        dataspace: &str,
        directory: &str,
        types: Vec<String>,
        format: &str,
        batch_size: usize,
        overwrite: bool,
        reconnect: u32,
    ) -> Result<DownloadSummary, Failure> {
        if directory.is_empty() {
            return Err(Failure::bad_argument("directory names no folder"));
        }
        if batch_size == 0 {
            return Err(Failure::bad_argument("batch_size must be at least 1"));
        }
        // A closed session is not opened again.
        self.remote()?;
        let job = Download {
            dataspace: dataspace_uri(dataspace),
            directory: PathBuf::from(directory),
            data_object_types: types,
            format: format.to_string(),
            batch: batch_size,
            overwrite,
        };
        // `reconnect` is a push's: a new session at most that many times in a row, 0 never.
        let retry = reconnecting(reconnect, Retry::default().first_pause);
        let recipe = &self.recipe;
        let mut connector = Reopen(|| open_remote(recipe, None));
        let mut setbacks = Vec::new();
        let outcome = download_resumable(&mut connector, &mut self.remote, &job, &retry, |event| {
            if let RunEvent::Setback(setback) = &event {
                setbacks.push(setback_note(setback));
            }
        });
        match outcome {
            Ok(report) => Ok(DownloadSummary::of(report, setbacks)),
            Err(stopped) => Err(download_stopped(&stopped)),
        }
    }
}

fn identifiers(uri: &str, paths: &[String]) -> Vec<DataArrayIdentifier> {
    paths
        .iter()
        .map(|path| DataArrayIdentifier {
            uri: uri.to_string(),
            path_in_resource: path.clone(),
        })
        .collect()
}

/// Objects by canonical URI on any blocking client: `retp_client::get_data_objects` in `xml`,
/// then `energyml_etp_store::read_object` (the registry), then `energyml_core::json::write_string`.
/// [`Session::get_objects`] calls it, and `tests/operations.rs` runs it on a client whose other
/// end is a server in memory.
///
/// A URI given twice, or none, is refused by name before anything is sent ([`refuse_repeated`]):
/// the answer is keyed by URI, and the object would otherwise be both in the objects and in the
/// errors. A server that answers in another format is **refused by name** for that object, not
/// guessed at.
pub fn read_objects<K: Blocking>(
    client: &mut K,
    registry: &Registry,
    uris: &[String],
) -> Result<Objects, Failure> {
    refuse_repeated("URI", uris)?;
    let mut answers = get_data_objects(client, uris, "xml")?;
    let mut out = Objects {
        found: Vec::new(),
        failed: Vec::new(),
    };
    // In the order asked.
    for uri in uris {
        match answers.remove(uri) {
            None => out.failed.push((
                uri.clone(),
                Failure::new(
                    Kind::AnswerRefused,
                    "the server's answer does not mention this URI",
                ),
            )),
            Some(Err(error)) => out
                .failed
                .push((uri.clone(), Failure::server(error.code, error.message))),
            Some(Ok(object)) if object.format != "xml" => out.failed.push((
                uri.clone(),
                Failure::unsupported(format!(
                    "the server sent this object as `{}`; only `xml` is read by this bridge for now",
                    object.format
                )),
            )),
            Some(Ok(object)) => match read_object(registry, ReadMode::Tolerant, uri, &object.data) {
                Ok((read, notes)) => match energyml_core::json::write_string(read.as_reflect(), false) {
                    Ok(json) => out.found.push((uri.clone(), Fetched { json, notes })),
                    Err(why) => out.failed.push((uri.clone(), Failure::local(why))),
                },
                Err(why) => out.failed.push((uri.clone(), Failure::local(why))),
            },
        }
    }
    Ok(out)
}

/// A read-only session cannot write: a named refusal rather than the server's
/// later one (the Transaction protocol was never announced). `what` is what
/// the caller tried, for the message.
pub fn refuse_unless_writing(writing: bool, what: &str) -> Result<(), Failure> {
    if writing {
        Ok(())
    } else {
        Err(Failure::unsupported(format!(
            "this session was opened read-only; open it with writing=True to {what}"
        )))
    }
}

// ---------------------------------------------------------------------------
// The operations beyond the first scope, on any blocking client
// ---------------------------------------------------------------------------

/// What a plural write said of each item, **in the order asked**: what the
/// store did, or why it did not. Nothing asked is missing from both.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outcomes<T> {
    /// The items the store took, each with what it said of it.
    pub done: Vec<(String, T)>,
    /// The ones it did not, with why.
    pub failed: Vec<(String, Failure)>,
}

/// One supported type (SupportedTypes, `GetSupportedTypes`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupportedTypeRow {
    /// The qualified type (`resqml20.obj_TriangulatedSetRepresentation`).
    pub data_object_type: String,
    /// How many objects of it, when they were counted.
    pub object_count: Option<i32>,
    /// The relationship kind, by its ETP name.
    pub relationship_kind: String,
}

/// The channels at some URIs (`GetChannelMetadata`), each record as the ETP
/// Avro JSON encoding the Rust library writes (ETP v1.2 section 3.8.1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelRecords {
    /// URI and the JSON text of its `ChannelMetadataRecord`.
    pub found: Vec<(String, String)>,
    /// The URIs the store did not answer with a record, with why.
    pub failed: Vec<(String, Failure)>,
}

/// The same item twice in one keyed request would be one key in the answer: refused by name,
/// rather than one of the two reported as unanswered; so is a request for nothing. `what` names
/// the item (`URI`, `uid`, `part`). **The one rule** for every plural call, the GrowingObject ones
/// included (`crate::growing` calls this).
pub(crate) fn refuse_repeated(what: &str, items: &[String]) -> Result<(), Failure> {
    if items.is_empty() {
        return Err(Failure::bad_argument(format!("no {what} given")));
    }
    let mut seen = std::collections::BTreeSet::new();
    for item in items {
        if !seen.insert(item.as_str()) {
            return Err(Failure::bad_argument(format!("{what} `{item}` is given twice")));
        }
    }
    Ok(())
}

/// A keyed answer, back in the order asked. A label the answer does not
/// carry is said, not skipped.
pub(crate) fn in_order<T>(
    asked: &[String],
    mut answers: BTreeMap<String, Result<T, ErrorInfo>>,
) -> Outcomes<T> {
    let mut out = Outcomes {
        done: Vec::new(),
        failed: Vec::new(),
    };
    for uri in asked {
        match answers.remove(uri) {
            Some(Ok(value)) => out.done.push((uri.clone(), value)),
            Some(Err(error)) => out.failed.push((uri.clone(), Failure::of_error(error))),
            None => out.failed.push((
                uri.clone(),
                Failure::new(
                    Kind::AnswerRefused,
                    "the server's answer does not mention this URI",
                ),
            )),
        }
    }
    out
}

/// Delete objects by URI: `retp_client::delete_data_objects`. What each one
/// took with it is the store's statement (the URIs it deleted, contained
/// objects included); `prune_contained` asks it to drop the contained objects
/// the deletion would orphan.
pub fn delete_objects<K: Blocking>(
    client: &mut K,
    uris: &[String],
    prune_contained: bool,
) -> Result<Outcomes<Vec<String>>, Failure> {
    refuse_repeated("URI", uris)?;
    let answers = delete_data_objects(client, uris, prune_contained)?;
    Ok(in_order(uris, answers))
}

/// A listed dataspace as it crosses: its `customData` each value as JSON
/// text through `retp_client::custom_data_json`, the keys it cannot carry
/// named in `notes`.
pub fn dataspace_row(one: Dataspace) -> DataspaceRow {
    let mut custom_data = Vec::new();
    let mut notes = Vec::new();
    for (key, value) in &one.custom_data {
        match custom_data_json(value) {
            Some(json) => custom_data.push((key.clone(), json.to_string())),
            None => notes.push(format!(
                "customData `{key}` is of a kind plain JSON does not carry: left out"
            )),
        }
    }
    DataspaceRow {
        uri: one.uri,
        path: one.path,
        store_last_write: one.store_last_write,
        store_created: one.store_created,
        custom_data,
        notes,
    }
}

/// The canonical URI of a data object (ETP v1.2 section 25.3.7, p.489):
/// `energyml_core::identifiers::EtpUri::object_versioned`, which doubles a
/// quote inside the dataspace or the version (section 25.3.10).
///
/// `dataspace` is a path (`demo`, `osdu/project`), a dataspace URI, or empty
/// for the default dataspace. The uuid is checked and lowercased
/// (`normalize_uuid`), the qualified type read (`QualifiedType::parse`), and
/// the URI built is read back by `EtpUri::parse`: what does not come back as
/// the same object is refused, not returned.
pub fn object_uri(
    dataspace: &str,
    qualified_type: &str,
    uuid: &str,
    version: Option<&str>,
) -> Result<String, Failure> {
    let space = if dataspace.is_empty() {
        None
    } else {
        let parsed = EtpUri::parse(&dataspace_uri(dataspace))
            .map_err(|why| Failure::bad_argument(format!("{dataspace} is not a dataspace: {why}")))?;
        if parsed.uuid.is_some() {
            return Err(Failure::bad_argument(format!(
                "{dataspace} names an object, not a dataspace"
            )));
        }
        parsed.dataspace
    };
    let kind = QualifiedType::parse(qualified_type)
        .map_err(|why| Failure::bad_argument(format!("{qualified_type} is not a qualified type: {why}")))?;
    let uuid =
        normalize_uuid(uuid).map_err(|why| Failure::bad_argument(format!("{uuid} is not a uuid: {why}")))?;
    let uri = EtpUri::object_versioned(space.as_deref(), &kind.to_string(), &uuid, version);
    let back = EtpUri::parse(&uri)
        .map_err(|why| Failure::bad_argument(format!("{uri} does not read back: {why}")))?;
    let same = back.dataspace == space
        && back.uuid.as_deref() == Some(uuid.as_str())
        && back.qualified_type().map(|q| q.to_string()) == Some(kind.to_string())
        && back.object_version.as_deref() == version;
    if !same {
        return Err(Failure::bad_argument(format!(
            "{uri} does not read back as the object asked for"
        )));
    }
    Ok(uri)
}

/// What a push is told, as a caller gives it: the words of the command
/// line's `push-epc`, which builds the same `energyml_etp_store::push::Options`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PushChoices {
    /// At most this many objects in one island (`--objects`).
    pub objects: Option<usize>,
    /// At most this many bytes in one island (`--bytes`).
    pub bytes: Option<u64>,
    /// Only these objects, by URI or uuid (`--only`, `push::chosen`); `None`
    /// is everything.
    pub only: Option<Vec<String>>,
    /// Push the official dictionary's `PropertyKind`s the source references
    /// without holding them (`--well-known`).
    pub well_known: bool,
    /// One array per message, one after the other (`--one-by-one`).
    pub one_by_one: bool,
    /// Send the objects as JSON Energistics, what the Reservoir DDMS REST API
    /// takes (`--json`); XML otherwise.
    pub json: bool,
    /// Leave out what the dataspace holds already (`--skip-present`).
    pub skip_present: bool,
    /// Record each committed island in this file, and leave out what it
    /// records (`--journal`).
    pub journal: Option<PathBuf>,
    /// Send an island the store refuses as a whole again in pieces
    /// (`--split`, [`parse_split`]).
    pub split: Split,
    /// How many times the pieces of one island may be split again
    /// (`--split-limit`); the library's default when `None`.
    pub split_limit: Option<u32>,
    /// For a Reservoir DDMS that stores RESQML 2.0.1 without the `obj_`
    /// prefix (open-etp-server at M26): send an island again, once, with the
    /// prefix removed from the references that keep it, after a commit
    /// refused for missing references that the references leaving the package
    /// do not explain (`--strip-obj-prefix-fallback`). Off by default.
    pub strip_obj_prefix_fallback: bool,
    /// Open a new session at most this many times in a row when the
    /// connection falls (`--reconnect`); 0 stops at the fall.
    pub reconnect: u32,
    /// The pause before the first new session (`--reconnect-pause`,
    /// [`pause_of`]); the runner's default when `None`.
    pub reconnect_pause: Option<Duration>,
    /// On each new session, first ask the server to give the lost one back
    /// (OSDU's `ResumeSession`, an extension a server may not support;
    /// `--resume-session`). Off by default; needs `reconnect`.
    pub resume_session: bool,
    /// What the caller knew of each object's `storeLastWrite` when it took it, by its URI **in the
    /// destination dataspace** (`download_epc`'s `taken`): before anything is written the store is
    /// asked what it wrote since, and an object it wrote after (or deleted) stops the push with
    /// nothing written, unless [`PushChoices::overwrite`]. `None` checks nothing.
    pub expected: Option<BTreeMap<String, i64>>,
    /// Write over what changed on the store anyway; the conflicts are still named in the report.
    /// Needs [`PushChoices::expected`], which is what says what changed.
    pub overwrite: bool,
}

/// `split=` as a caller gives it: `None`, `"halve"` or `"single"`, the
/// command line's `--split` values. Another word is refused by name.
pub fn parse_split(name: Option<&str>) -> Result<Split, Failure> {
    match name {
        None => Ok(Split::Off),
        Some("halve") => Ok(Split::Halve),
        Some("single") => Ok(Split::Single),
        Some(other) => Err(Failure::bad_argument(format!(
            "split `{other}` is not one of halve, single (or None, to stop at a refused island)"
        ))),
    }
}

/// What `format=` and the older `json=` of `push`, `push_epc` and `plan_push` come to: the same
/// word as everywhere else in the bridge (`xml` or `json`), the published `json=True` kept as an
/// alias that is said to be deprecated. Giving both is refused by name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PushFormat {
    /// Send JSON Energistics (what the Reservoir DDMS REST API takes) instead of XML.
    pub json: bool,
    /// The caller used the deprecated `json=`: the bridge raises a `DeprecationWarning`.
    pub deprecated_json: bool,
}

/// Read `format=` (`xml`, `json`, or `None` for the default, `xml`) and the deprecated `json=`.
pub fn push_format(format: Option<&str>, json: Option<bool>) -> Result<PushFormat, Failure> {
    match (format, json) {
        (Some(_), Some(_)) => Err(Failure::bad_argument(
            "give `format` (\"xml\" or \"json\"), or the deprecated `json`, not both",
        )),
        (Some("xml"), None) | (None, None) => Ok(PushFormat {
            json: false,
            deprecated_json: false,
        }),
        (Some("json"), None) => Ok(PushFormat {
            json: true,
            deprecated_json: false,
        }),
        (Some(other), None) => Err(Failure::bad_argument(format!(
            "format `{other}` is not \"xml\" or \"json\""
        ))),
        (None, Some(json)) => Ok(PushFormat {
            json,
            deprecated_json: true,
        }),
    }
}

/// `reconnect_pause=` in seconds, as a caller gives it: a negative, infinite
/// or not-a-number pause is refused by name.
pub fn pause_of(seconds: Option<f64>) -> Result<Option<Duration>, Failure> {
    seconds
        .map(|seconds| {
            Duration::try_from_secs_f64(seconds).map_err(|why| {
                Failure::bad_argument(format!("reconnect_pause {seconds} is not a pause: {why}"))
            })
        })
        .transpose()
}

impl PushChoices {
    /// What opens the sessions of a push that reconnects: the library's
    /// `native::Resuming` over `open` and `resume`, which asks the server for
    /// the lost session first when `resume_session` says so - the conversion
    /// `retp-cli`'s `push_connector` makes of `--resume-session`.
    pub fn resuming<F, G>(&self, open: F, resume: G) -> Resuming<F, G> {
        Resuming {
            open,
            resume,
            ask: self.resume_session,
        }
    }

    /// The library's options, from the words of the same names - the
    /// conversion `retp-cli`'s `push_options` makes of its flags.
    pub fn options<'a>(&'a self, registry: &'a Registry, only: Option<&'a [String]>) -> Options<'a> {
        let mut budget = Budget::default();
        if let Some(objects) = self.objects {
            budget.objects = objects;
        }
        if let Some(bytes) = self.bytes {
            budget.bytes = bytes;
        }
        let default = Options::default();
        Options {
            budget,
            format: if self.json {
                WriteFormat::Json
            } else {
                WriteFormat::Xml
            },
            well_known: if self.well_known {
                WellKnown::Push(registry)
            } else {
                WellKnown::Leave
            },
            only,
            grouping: if self.one_by_one {
                Grouping::OneByOne
            } else {
                Grouping::Together
            },
            // A file knows no `storeLastWrite`: nothing to compare against, unless the caller
            // took the objects from a store and says when (`download_epc`'s `taken`).
            expected: self.expected.as_ref(),
            overwrite: self.overwrite,
            skip_present: self.skip_present,
            journal: self.journal.as_deref(),
            split: self.split,
            split_limit: self.split_limit.unwrap_or(default.split_limit),
            strip_obj_prefix_fallback: self.strip_obj_prefix_fallback,
        }
    }

    /// A budget of nothing, or an `only` that names nothing, is refused by
    /// name: neither is "everything", and neither can send anything.
    pub fn check(&self) -> Result<(), Failure> {
        if self.objects == Some(0) {
            return Err(Failure::bad_argument("objects must be at least 1"));
        }
        if self.bytes == Some(0) {
            return Err(Failure::bad_argument("bytes must be at least 1"));
        }
        if self.only.as_ref().is_some_and(Vec::is_empty) {
            return Err(Failure::bad_argument(
                "only names no object: leave it out to push everything",
            ));
        }
        if self
            .journal
            .as_deref()
            .is_some_and(|path| path.as_os_str().is_empty())
        {
            return Err(Failure::bad_argument(
                "journal names no file: leave it out to keep no journal",
            ));
        }
        if self.resume_session && self.reconnect == 0 {
            return Err(Failure::bad_argument(
                "resume_session asks the server for the lost session when the push reconnects: give reconnect too",
            ));
        }
        if self.expected.as_ref().is_some_and(BTreeMap::is_empty) {
            return Err(Failure::bad_argument(
                "expected names no object: leave it out to check nothing",
            ));
        }
        if self.overwrite && self.expected.is_none() {
            return Err(Failure::bad_argument(
                "overwrite replaces what changed on the store since the objects were taken: give expected (download_epc's `taken`) to say what was taken",
            ));
        }
        Ok(())
    }
}

/// One `customData` value as a caller gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CustomValue {
    /// Text, read as the command line's `--custom KEY=VALUE` reads it
    /// (`retp_client::custom_data_value`): `a,b` is a list of strings, any
    /// other text one string.
    Text(String),
    /// A list of strings, as given (`retp_client::custom_data_strings`): a
    /// value that holds a comma stays one value.
    List(Vec<String>),
}

/// The dataspaces as `retp_client::put_dataspaces` sends them: each path or
/// URI made a URI by `dataspace_uri`, its path read back from that URI by
/// `EtpUri::parse`, and the same `custom_data` on each ([`CustomValue`]).
pub fn dataspaces_to_put(
    dataspaces: &[String],
    custom_data: &[(String, CustomValue)],
) -> Result<Vec<Dataspace>, Failure> {
    if dataspaces.is_empty() {
        return Err(Failure::bad_argument("no dataspace given"));
    }
    dataspaces
        .iter()
        .map(|given| {
            let uri = dataspace_uri(given);
            let parsed = EtpUri::parse(&uri)
                .map_err(|why| Failure::bad_argument(format!("{given} is not a dataspace: {why}")))?;
            if parsed.object_type.is_some() || parsed.uuid.is_some() {
                return Err(Failure::bad_argument(format!(
                    "{given} names an object, not a dataspace"
                )));
            }
            Ok(Dataspace {
                uri,
                path: parsed.dataspace.unwrap_or_default(),
                custom_data: custom_data
                    .iter()
                    .map(|(key, value)| {
                        let value = match value {
                            CustomValue::Text(text) => custom_data_value(text),
                            CustomValue::List(values) => custom_data_strings(values),
                        };
                        (key.clone(), value)
                    })
                    .collect(),
                ..Default::default()
            })
        })
        .collect()
}

/// Create or replace dataspaces: `retp_client::put_dataspaces` with
/// [`dataspaces_to_put`]. Each dataspace answers for itself, by its URI.
pub fn create_dataspaces<K: Blocking>(
    client: &mut K,
    dataspaces: &[String],
    custom_data: &[(String, CustomValue)],
) -> Result<Outcomes<String>, Failure> {
    let spaces = dataspaces_to_put(dataspaces, custom_data)?;
    let uris: Vec<String> = spaces.iter().map(|space| space.uri.clone()).collect();
    refuse_repeated("URI", &uris)?;
    let answers = put_dataspaces(client, &spaces)?;
    Ok(in_order(&uris, answers))
}

/// Delete dataspaces, each given by its path or URI (`dataspace_uri`):
/// `retp_client::delete_dataspaces`.
pub fn remove_dataspaces<K: Blocking>(
    client: &mut K,
    dataspaces: &[String],
) -> Result<Outcomes<String>, Failure> {
    let uris: Vec<String> = dataspaces.iter().map(|given| dataspace_uri(given)).collect();
    refuse_repeated("URI", &uris)?;
    let answers = delete_dataspaces(client, &uris)?;
    Ok(in_order(&uris, answers))
}

/// Open a transaction over dataspaces (paths or URIs, `dataspace_uri`):
/// `retp_client::start_transaction`.
///
/// The store's two kinds of no stay apart, as the library keeps them: a
/// refusal (*not now*) is a server answer, an absent Transaction protocol
/// (*never here*) is [`Kind::Unsupported`].
pub fn open_transaction<K: Blocking>(
    client: &mut K,
    dataspaces: &[String],
    read_only: bool,
    message: &str,
) -> Result<Transaction, Failure> {
    let uris: Vec<String> = dataspaces.iter().map(|given| dataspace_uri(given)).collect();
    match start_transaction(client, &uris, read_only, message)? {
        Opened::Open(transaction) => Ok(transaction),
        Opened::Refused(why) => Err(Failure::said_no(format!(
            "the store did not open the transaction: {why}"
        ))),
        // An exception keeps the store's code, as any other server error does.
        Opened::Failed { code, message } => Err(Failure::server(
            code,
            format!("the store did not open the transaction: {message}"),
        )),
        Opened::Unsupported(why) => Err(Failure::unsupported(format!(
            "the store has no transactions: {why}"
        ))),
    }
}

/// Commit a transaction: `retp_client::commit_transaction`. A refused commit
/// means the writes of the transaction are **not** in the store, and says so.
pub fn commit<K: Blocking>(client: &mut K, transaction: &Transaction) -> Result<(), Failure> {
    match commit_transaction(client, transaction)? {
        Ended::Done => Ok(()),
        Ended::Refused(why) => Err(Failure::said_no(format!(
            "the store refused the commit: {why} (the writes of the transaction are not in the store)"
        ))),
    }
}

/// Roll a transaction back: `retp_client::rollback_transaction`. A refused
/// rollback means its writes may still be there, and says so.
pub fn rollback<K: Blocking>(client: &mut K, transaction: &Transaction) -> Result<(), Failure> {
    match rollback_transaction(client, transaction)? {
        Ended::Done => Ok(()),
        Ended::Refused(why) => Err(Failure::said_no(format!(
            "the store refused the rollback: {why} (the writes of the transaction may still be there)"
        ))),
    }
}

/// The metadata of arrays of one resource (`retp_client::arrays::array_metadata`),
/// each array type by the name the ETP schema gives it (`arrayOfFloat32LE`,
/// `arrayOfFloat`), as the store stated it: a store may name a logical type its
/// transport cannot carry, and what a read then does is `read_array`'s to say.
pub fn array_infos<K: Blocking>(client: &mut K, uri: &str, paths: &[String]) -> Result<ArrayInfos, Failure> {
    if paths.is_empty() {
        return Err(Failure::bad_argument("no array path given"));
    }
    let ids = identifiers(uri, paths);
    let answers = array_metadata(client, &ids)?;
    let mut out = ArrayInfos {
        found: Vec::new(),
        failed: Vec::new(),
    };
    for (path, answer) in paths.iter().zip(answers) {
        match answer {
            Ok(meta) => out.found.push(ArrayInfo {
                path: path.clone(),
                dimensions: meta.dimensions,
                logical: meta.logical_array_type.as_str().to_string(),
                transport: meta.transport_array_type.as_str().to_string(),
                preferred_subarray_dimensions: meta.preferred_subarray_dimensions,
            }),
            Err(error) => out
                .failed
                .push((path.clone(), Failure::server(error.code, error.message))),
        }
    }
    Ok(out)
}

/// The data object types under a dataspace (a path or a URI) or an object:
/// `retp_client::list_supported_types`. The library refuses, before sending,
/// any scope but `sources` and `targets`.
///
/// An answer a server cut short with an error says so in [`Listing::ended_by`], with what
/// arrived: it is not returned as if it were the whole list.
pub fn supported_types<K: Blocking>(
    client: &mut K,
    uri_or_path: &str,
    scope: &str,
    count: bool,
    empty: bool,
) -> Result<Listing<Vec<SupportedTypeRow>>, Failure> {
    let list = list_supported_types(
        client,
        &dataspace_uri(uri_or_path),
        parse_scope(scope)?,
        count,
        empty,
    )?;
    Ok(Listing {
        ended_by: cut_short("supported-type", list.ended_by),
        items: list
            .items
            .into_iter()
            .map(|one| SupportedTypeRow {
                data_object_type: one.data_object_type,
                object_count: one.object_count,
                relationship_kind: format!("{:?}", one.relationship_kind),
            })
            .collect(),
    })
}

/// The channels at these URIs (a log, a channel set, a channel):
/// `retp_client::channels::channel_metadata`, each record in its Avro JSON
/// encoding (`retp_avro::Avro::to_json`).
pub fn channels<K: Blocking>(client: &mut K, uris: &[String]) -> Result<ChannelRecords, Failure> {
    refuse_repeated("URI", uris)?;
    let answers = channel_metadata(client, uris)?;
    let mut out = ChannelRecords {
        found: Vec::new(),
        failed: Vec::new(),
    };
    for (uri, answer) in uris.iter().zip(answers) {
        match answer {
            Ok(record) => out.found.push((uri.clone(), record.to_json().to_string())),
            Err(error) => out.failed.push((uri.clone(), Failure::of_error(error))),
        }
    }
    Ok(out)
}

/// Channel values over index intervals: `retp_client::channels::get_ranges`,
/// each range read from its Avro JSON encoding
/// (`ChannelRangeInfo::from_json_str`), each data item written back in it.
/// The request's uuid is a fresh one (`native::random_uuid`).
pub fn ranges<K: Blocking>(client: &mut K, ranges: &[String]) -> Result<Vec<String>, Failure> {
    let asked = ranges_from_json(ranges)?;
    match get_ranges(client, native::random_uuid(), &asked)? {
        Ok(items) => Ok(items.iter().map(|item| item.to_json().to_string()).collect()),
        Err(error) => Err(Failure::of_error(error)),
    }
}

/// The ranges of [`ranges`], read; each refusal names the range.
pub fn ranges_from_json(ranges: &[String]) -> Result<Vec<ChannelRangeInfo>, Failure> {
    if ranges.is_empty() {
        return Err(Failure::bad_argument("no range given"));
    }
    ranges
        .iter()
        .enumerate()
        .map(|(rank, text)| {
            ChannelRangeInfo::from_json_str(text).map_err(|why| {
                Failure::bad_argument(format!("range {rank} is not a ChannelRangeInfo: {why}"))
            })
        })
        .collect()
}

/// A dataspace (a path or a URI) as an EPC, in memory:
/// `energyml_etp_store::pack::pack`. The package's bytes, the arrays its
/// objects name (for the caller to write into the files the package names),
/// and what could not be taken, said rather than left out quietly.
pub fn pack_dataspace<K: Blocking>(
    client: &mut K,
    registry: &Registry,
    dataspace: &str,
    wanted: &Wanted,
) -> Result<Packed, Failure> {
    Ok(blocking(pack(client, dataspace, registry, wanted))?)
}

// ---------------------------------------------------------------------------
// Writing arrays (DataArray, protocol 9)
// ---------------------------------------------------------------------------

/// The values of an array a caller gives, as the bridge reads them out of numpy: the numbers
/// storage holds (`f64` ... `u8`), or flags.
///
/// Neither is turned into the wire's `Array` here: both go through `energyml_etp_store`'s one
/// public door ([`array_to_wire`], [`booleans_to_wire`]), which checks the shape and says how
/// each element type travels.
#[derive(Debug, Clone, PartialEq)]
pub enum PutValues {
    /// Numbers, flat, row-major.
    Numbers(StoredValues),
    /// Flags, flat, row-major: `arrayOfBoolean`.
    Booleans(Vec<bool>),
}

/// One array to put: its path in the resource, its shape and its values.
#[derive(Debug, Clone, PartialEq)]
pub struct ArrayToPut {
    /// The array's path in the resource (`/RESQML/<uuid>/points`).
    pub path: String,
    /// Its dimensions, outermost first: the numpy shape.
    pub dimensions: Vec<i64>,
    /// Its values, flat.
    pub values: PutValues,
}

/// The wire array of values with their shape: `energyml_etp_store::convert::arrays::array_to_wire`
/// (or `booleans_to_wire`). Its refusal (a negative dimension, values that do not fill the
/// dimensions) is a [`Kind::BadArgument`]: nothing was sent.
pub fn wire_array(dimensions: &[i64], values: PutValues) -> Result<Array, Failure> {
    match values {
        PutValues::Booleans(flags) => booleans_to_wire(dimensions, flags),
        PutValues::Numbers(numbers) => array_to_wire(&ArrayData {
            metadata: ArrayMetadata::new(dimensions.to_vec(), numbers.element_type().to_string()),
            values: numbers,
        }),
    }
    .map_err(Failure::bad_argument)
}

/// No values, of the element type numpy names `dtype` (`float64`, `int16`, `bool` ...): what
/// a declaration is made from, so that the one door says how that type travels.
pub fn empty_values(dtype: &str) -> Result<PutValues, Failure> {
    Ok(match dtype {
        "float64" => PutValues::Numbers(StoredValues::F64(Vec::new())),
        "float32" => PutValues::Numbers(StoredValues::F32(Vec::new())),
        "int64" => PutValues::Numbers(StoredValues::I64(Vec::new())),
        "int32" => PutValues::Numbers(StoredValues::I32(Vec::new())),
        "int16" => PutValues::Numbers(StoredValues::I16(Vec::new())),
        "int8" => PutValues::Numbers(StoredValues::I8(Vec::new())),
        "uint64" => PutValues::Numbers(StoredValues::U64(Vec::new())),
        "uint32" => PutValues::Numbers(StoredValues::U32(Vec::new())),
        "uint16" => PutValues::Numbers(StoredValues::U16(Vec::new())),
        "uint8" => PutValues::Numbers(StoredValues::U8(Vec::new())),
        "bool" => PutValues::Booleans(Vec::new()),
        other => {
            return Err(Failure::bad_argument(format!(
                "`{other}` is not an element type an array is written in: float64, float32, int64, int32, \
                 int16, int8, uint64, uint32, uint16, uint8 or bool"
            )));
        }
    })
}

/// Put arrays of one resource: `retp_client::arrays::write_arrays_with` (`PutDataArrays`; an
/// array too big for a message is declared and sent block by block, as the library does it).
///
/// Each array answers for itself, by its path: `done` or `failed`, nothing missing from both.
/// An array whose values do not fill its dimensions never leaves (`failed`, a `ValueError`'s
/// kind), and the others go on. `one_by_one` is the library's `Grouping::OneByOne`.
pub fn put_arrays<K: Blocking>(
    client: &mut K,
    uri: &str,
    items: Vec<ArrayToPut>,
    one_by_one: bool,
) -> Result<Outcomes<()>, Failure> {
    put_arrays_with(client, uri, items, one_by_one, &mut |_| {})
}

/// [`put_arrays`], telling `on_progress` where the writing is (`ArrayProgress::Written`, one per block).
pub fn put_arrays_with<K: Blocking>(
    client: &mut K,
    uri: &str,
    items: Vec<ArrayToPut>,
    one_by_one: bool,
    on_progress: &mut dyn FnMut(ArrayEvent),
) -> Result<Outcomes<()>, Failure> {
    if items.is_empty() {
        return Err(Failure::bad_argument("no array given"));
    }
    let mut seen = std::collections::BTreeSet::new();
    for item in &items {
        if !seen.insert(item.path.as_str()) {
            return Err(Failure::bad_argument(format!("{} is given twice", item.path)));
        }
    }
    let mut out = Outcomes {
        done: Vec::new(),
        failed: Vec::new(),
    };
    let mut writes = Vec::new();
    let mut paths = Vec::new();
    for item in items {
        match wire_array(&item.dimensions, item.values) {
            Ok(array) => {
                writes.push((
                    DataArrayIdentifier {
                        uri: uri.to_string(),
                        path_in_resource: item.path.clone(),
                    },
                    array,
                ));
                paths.push(item.path);
            }
            Err(why) => out.failed.push((item.path, why)),
        }
    }
    if writes.is_empty() {
        return Ok(out);
    }
    let grouping = if one_by_one {
        Grouping::OneByOne
    } else {
        Grouping::Together
    };
    let answers = write_arrays_with(client, &writes, DEFAULT_MESSAGE, grouping, |progress| {
        on_progress(ArrayEvent::of(progress));
    })?;
    for (path, answer) in paths.into_iter().zip(answers) {
        match answer {
            Ok(()) => out.done.push((path, ())),
            Err(why) => out.failed.push((path, write_failure(why))),
        }
    }
    Ok(out)
}

/// Why an array was not written. The store's refusal is the store's (`Kind::Server`, with its
/// code). What the library refuses before it sends (an array with no dimension, a block outside
/// the declared array, an element bigger than a message) is the caller's request: a
/// [`Kind::BadArgument`], in the library's words, not the "answer refused" a read's mismatch is.
fn write_failure(failure: ArrayFailure) -> Failure {
    match failure {
        ArrayFailure::Store(error) => Failure::of_error(error),
        ArrayFailure::Plan(why) | ArrayFailure::Inconsistent(why) => Failure::bad_argument(why),
    }
}

/// Declare an array before its blocks are written: `retp_client::arrays::declare_arrays`
/// (`PutUninitializedDataArrays`). How the element type `dtype` travels is the one door's
/// ([`wire_array`] of no value), not a table of ours. The array's own refusal (no dimension,
/// an empty one) is the library's.
pub fn declare_array<K: Blocking>(
    client: &mut K,
    uri: &str,
    path: &str,
    dimensions: Vec<u64>,
    dtype: &str,
    preferred: Vec<u64>,
) -> Result<(), Failure> {
    let typed = wire_array(&[0], empty_values(dtype)?)?;
    let item = Declaration {
        id: DataArrayIdentifier {
            uri: uri.to_string(),
            path_in_resource: path.to_string(),
        },
        dimensions,
        logical: typed.logical,
        transport: typed.transport,
        preferred,
    };
    one_answer(declare_arrays(client, &[item], DEFAULT_MESSAGE)?)
}

/// Put one block of an array: `retp_client::arrays::write_subarrays` (`PutDataSubarrays`).
/// The block's shape is `dimensions` (the `counts` of the message), it starts at `starts` in
/// the array; `declared` is the array's dimensions when the caller knows them, so that a
/// block that goes outside is refused before it leaves.
pub fn put_subarray<K: Blocking>(
    client: &mut K,
    uri: &str,
    path: &str,
    starts: Vec<u64>,
    dimensions: &[i64],
    values: PutValues,
    declared: Option<Vec<u64>>,
) -> Result<(), Failure> {
    let item = SubarrayWrite {
        id: DataArrayIdentifier {
            uri: uri.to_string(),
            path_in_resource: path.to_string(),
        },
        starts,
        block: wire_array(dimensions, values)?,
        declared,
    };
    one_answer(write_subarrays(client, &[item], DEFAULT_MESSAGE, |_| {})?)
}

/// The one answer of a request about one array.
fn one_answer(answers: Vec<Result<(), ArrayFailure>>) -> Result<(), Failure> {
    match answers.into_iter().next() {
        Some(answer) => answer.map_err(write_failure),
        None => Err(Failure::new(Kind::AnswerRefused, "no answer for the array")),
    }
}

// ---------------------------------------------------------------------------
// Packages on disk
// ---------------------------------------------------------------------------

/// A packed dataspace to disk: `energyml_etp_store::pack::save_with`. The archive at `path`,
/// each array into the file the package names for it, beside the archive. A file name that is
/// absolute or climbs out of the archive's folder is the library's refusal (a server does not
/// choose where on disk a download writes); it, and any write that fails, is a
/// [`Kind::Local`], and the library's words are kept.
pub fn save_packed<B: ArrayBackend>(packed: &Packed, path: &str, backend: &B) -> Result<Saved, Failure> {
    if path.is_empty() {
        return Err(Failure::bad_argument("path names no file"));
    }
    save_with(packed, Path::new(path), backend).map_err(Failure::local)
}

/// [`save_packed`] with what this build writes arrays with: HDF5 with the `hdf5` feature. Without
/// it, a package that has arrays is refused by name (the archive is written first, so that it
/// says what is missing), as the command line does.
#[cfg(feature = "hdf5")]
pub fn save_to_disk(packed: &Packed, path: &str) -> Result<Saved, Failure> {
    save_packed(packed, path, &energyml_storage::hdf5::Hdf5Backend)
}

/// See the `hdf5` form.
#[cfg(not(feature = "hdf5"))]
pub fn save_to_disk(packed: &Packed, path: &str) -> Result<Saved, Failure> {
    if path.is_empty() {
        return Err(Failure::bad_argument("path names no file"));
    }
    energyml_etp_store::pack::save(packed, Path::new(path), |file, array| {
        Err(format!(
            "this build cannot write HDF5, so {} of {} stays unwritten: build with the `hdf5` feature, or ask for arrays=False",
            array.path,
            file.display()
        ))
    })
    .map_err(Failure::local)
}

/// What a directory download did, flattened: `retp_client::download::DownloadReport`.
#[derive(Debug, Clone, PartialEq)]
pub struct DownloadSummary {
    /// Objects the dataspace listed, of the types asked for.
    pub listed: usize,
    /// Files written in this run.
    pub written: usize,
    /// Files already there, taken as done.
    pub already_there: usize,
    /// Objects the store answered with an error, each with its own.
    pub failed: Vec<(String, Failure)>,
    /// URIs listed that name no object, and so no file.
    pub unnamed: Vec<String>,
    /// The error that cut the listing short, if one did.
    pub listing_cut_short: Option<Failure>,
    /// What the run did to go on after a setback, in words, in order.
    pub setbacks: Vec<String>,
    /// The library's `DownloadReport::complete`.
    pub complete: bool,
}

impl DownloadSummary {
    /// The library's report, flattened, with the setbacks the run told.
    pub fn of(report: DownloadReport, setbacks: Vec<String>) -> Self {
        let complete = report.complete();
        DownloadSummary {
            listed: report.listed,
            written: report.written,
            already_there: report.already_there,
            failed: report
                .failed
                .into_iter()
                .map(|(uri, error)| (uri, Failure::of_error(error)))
                .collect(),
            unnamed: report.unnamed,
            listing_cut_short: report.listing_cut_short.map(Failure::of_error),
            setbacks,
            complete,
        }
    }
}

impl DownloadSummary {
    /// Why this download is not complete, in words (the message of `Incomplete`): the files it
    /// did write stay, and the same call goes on from them.
    pub fn incomplete_words(&self) -> String {
        let mut said = vec![format!(
            "{} of {} listed object(s) written, {} already there",
            self.written, self.listed, self.already_there
        )];
        if !self.failed.is_empty() {
            said.push(format!(
                "{} object(s) the store answered with an error",
                self.failed.len()
            ));
        }
        if !self.unnamed.is_empty() {
            said.push(format!("{} listed URI(s) name no object", self.unnamed.len()));
        }
        if let Some(why) = &self.listing_cut_short {
            said.push(format!("the listing was cut short: {}", why.message));
        }
        format!("the download is not complete: {}", said.join("; "))
    }
}

/// A setback of a resumable run, in words.
pub fn setback_note(setback: &Setback) -> String {
    match setback {
        Setback::Reconnecting {
            step,
            attempt,
            max,
            pause,
            why,
        } => format!(
            "{step}: {why} - a new session in {} s (failure {attempt} of {max})",
            pause.as_secs()
        ),
        Setback::Halved { step } => format!("asking for fewer objects at a time: {step}"),
        Setback::Reopened { resumed, refused, .. } => {
            let how = if *resumed {
                "the server took the lost session back"
            } else {
                "a new session, from the probe"
            };
            match refused {
                Some(why) => format!("{how} (the server would not take the session back: {why})"),
                None => how.to_string(),
            }
        }
    }
}

/// Why a resumable download stopped, as the failure it raises: what the library says, with how
/// many files were written before (they stay, and the same call goes on from them).
pub fn download_stopped(stopped: &Stopped) -> Failure {
    let message = stopped.to_string();
    match &stopped.why {
        RunError::GaveUp { .. } => Failure::new(Kind::ConnectionLost, message),
        RunError::Refused { why, .. } => {
            let mut failure = Failure::from(why.clone());
            failure.message = message;
            failure
        }
        RunError::Final(DownloadError::Client(why)) => {
            let mut failure = Failure::from(why.clone());
            failure.message = message;
            failure
        }
        RunError::Final(DownloadError::Io { .. }) => Failure::local(message),
    }
}

/// Objects, as EnergyML JSON texts, in an in-memory package. Pure Rust, no
/// server: every refusal here is tested natively.
pub fn stage(registry: &Arc<Registry>, jsons: &[String]) -> Result<EpcStore, Failure> {
    if jsons.is_empty() {
        return Err(Failure::bad_argument("no object given"));
    }
    let bytes = energyml_storage::extract::empty_package(None).map_err(Failure::local)?;
    let mut store = EpcStore::from_reader(Box::new(Cursor::new(bytes)), APPLICATION_NAME, registry.clone())
        .map_err(Failure::local)?;
    for (rank, text) in jsons.iter().enumerate() {
        let document = energyml_core::json::read_string(text, registry).map_err(|why| {
            Failure::bad_argument(format!("object {rank} does not read as EnergyML JSON: {why}"))
        })?;
        if !document.referenced.is_empty() {
            return Err(Failure::unsupported(format!(
                "object {rank} carries `_data` (referenced objects expanded in place): put each object on its own"
            )));
        }
        store
            .put(document.root)
            .map_err(|why| Failure::bad_argument(format!("object {rank} cannot be put: {why}")))?;
    }
    Ok(store)
}

// ===========================================================================
// Wave 3, session: what was agreed, tokens, changes since, prefetch, progress
// ===========================================================================

/// Where a read or a write of arrays is: `retp_client::arrays::ArrayProgress`, as rows a Python
/// callable is called with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArrayEvent {
    /// The metadata came: this array will be read whole, or in `blocks`; `bytes` its size in the
    /// store's accounting, when it has one.
    Planned {
        /// The array.
        path: String,
        /// Its blocks, 1 when whole.
        blocks: usize,
        /// Its size, when the store gives one.
        bytes: Option<u64>,
    },
    /// One more request answered, of `total`.
    Read {
        /// Requests answered.
        done: usize,
        /// Requests to make.
        total: usize,
    },
    /// One more block of this array written, `done` of `of`.
    Written {
        /// The array.
        path: String,
        /// Blocks written.
        done: usize,
        /// Blocks to write.
        of: usize,
    },
}

impl ArrayEvent {
    /// The library's progress.
    pub fn of(progress: ArrayProgress) -> Self {
        match progress {
            ArrayProgress::Planned { path, blocks, bytes } => ArrayEvent::Planned { path, blocks, bytes },
            ArrayProgress::Read { done, total } => ArrayEvent::Read { done, total },
            ArrayProgress::Written { path, done, of } => ArrayEvent::Written { path, done, of },
        }
    }

    /// `planned`, `read` or `written`: the `event` key of what Python receives.
    pub fn name(&self) -> &'static str {
        match self {
            ArrayEvent::Planned { .. } => "planned",
            ArrayEvent::Read { .. } => "read",
            ArrayEvent::Written { .. } => "written",
        }
    }
}

/// A resource deleted since a time, as listed (`GetDeletedResources`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletedRow {
    /// The URI it had.
    pub uri: String,
    /// `deletedTime`, microseconds since the epoch as the store sent it.
    pub deleted_time: i64,
    /// Its `customData`, each value as JSON text, as for a dataspace.
    pub custom_data: Vec<(String, String)>,
    /// The keys of `customData` whose value plain JSON does not carry, named rather than dropped.
    pub notes: Vec<String>,
}

/// What changed in a dataspace since a time: `retp_client::notifications::Changes`, flattened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangesRow {
    /// Written (inserted or updated) since then, by the store's clock.
    pub written: Vec<ResourceRow>,
    /// Deleted since then.
    pub deleted: Vec<DeletedRow>,
}

/// The library's [`Changes`], flattened.
pub fn changes_row(changes: Changes) -> ChangesRow {
    ChangesRow {
        written: changes.written.into_iter().map(resource_row).collect(),
        deleted: changes
            .deleted
            .into_iter()
            .map(|one| {
                let values = data_values(&one.custom_data, "customData");
                DeletedRow {
                    uri: one.uri,
                    deleted_time: one.deleted_time,
                    custom_data: values.rows,
                    notes: values.notes,
                }
            })
            .collect(),
    }
}

/// What changed in a dataspace (a path or a URI) since `since` (microseconds, the store's clock:
/// the `store_last_write` of the last thing seen, or a subscription's watermark):
/// `retp_client::notifications::changes_since`. The filter is strict: what was written **at**
/// `since` is not returned. A negative time is refused by name.
pub fn changes<K: Blocking>(
    client: &mut K,
    dataspace: &str,
    since: i64,
    types: &[String],
) -> Result<ChangesRow, Failure> {
    if since < 0 {
        return Err(Failure::bad_argument(
            "since is a time in microseconds since the epoch (a store_last_write): it cannot be negative",
        ));
    }
    Ok(changes_row(changes_since(
        client,
        &dataspace_uri(dataspace),
        since,
        types,
    )?))
}

/// What a prefetch brought (`Remote::prefetch`, the REST API's own request), flattened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrefetchRow {
    /// Each object, asked or referenced by one that was, by URI, as Energistics JSON text.
    pub objects: Vec<(String, String)>,
    /// The metadata of every array those objects hold, by the URI of the object that holds it.
    pub arrays: Vec<(String, ArrayInfo)>,
    /// Each object asked that the server holds and gives no JSON for, by URI, as its XML text:
    /// neither what it references nor its arrays came for it.
    pub without_json: Vec<(String, String)>,
    /// What was asked and is not held.
    pub missing: Vec<String>,
}

/// The library's [`Prefetch`], flattened. A body that is not UTF-8 text is refused by name: it is
/// not JSON, nor XML.
pub fn prefetch_row(found: Prefetch) -> Result<PrefetchRow, Failure> {
    let text = |uri: &str, bytes: Vec<u8>| {
        String::from_utf8(bytes).map_err(|_| {
            Failure::new(
                Kind::AnswerRefused,
                format!("the server's answer for {uri} is not UTF-8 text"),
            )
        })
    };
    let mut objects = Vec::new();
    for (uri, bytes) in found.objects {
        let body = text(&uri, bytes)?;
        objects.push((uri, body));
    }
    let mut without_json = Vec::new();
    for (uri, bytes) in found.without_json {
        let body = text(&uri, bytes)?;
        without_json.push((uri, body));
    }
    Ok(PrefetchRow {
        objects,
        arrays: found
            .arrays
            .into_iter()
            .map(|(id, meta)| {
                (
                    id.uri,
                    ArrayInfo {
                        path: id.path_in_resource,
                        dimensions: meta.dimensions,
                        logical: meta.logical_array_type.as_str().to_string(),
                        transport: meta.transport_array_type.as_str().to_string(),
                        preferred_subarray_dimensions: meta.preferred_subarray_dimensions,
                    },
                )
            })
            .collect(),
        without_json,
        missing: found.missing,
    })
}

/// How long the credentials a renewal was accepted with last, in seconds from `now`: `None` when
/// the source did not say; 0 when they ended already.
pub fn lasts_from(until: Option<SystemTime>, now: SystemTime) -> Option<f64> {
    until.map(|end| end.duration_since(now).map_or(0.0, |left| left.as_secs_f64()))
}

impl Session {
    /// [`put_arrays`] on this session, telling `on_progress` where the writing is.
    pub fn put_arrays_with(
        &mut self,
        uri: &str,
        items: Vec<ArrayToPut>,
        one_by_one: bool,
        on_progress: &mut dyn FnMut(ArrayEvent),
    ) -> Result<Outcomes<()>, Failure> {
        self.require_writing("put arrays")?;
        put_arrays_with(self.remote()?, uri, items, one_by_one, on_progress)
    }

    /// What the session agreed (`Remote::negotiated`): the protocols and the role this client plays
    /// in each, the data object types and formats, the largest message, the server's capabilities.
    /// Over REST, what the client serves, with no session id.
    pub fn negotiated(&mut self) -> Result<NegotiatedInfo, Failure> {
        let rest = self.recipe.rest;
        Ok(NegotiatedInfo::of(&self.remote()?.negotiated(), rest))
    }

    /// Renew the authorization from the token source this session was opened with
    /// (`LiveSession::renew`): the source is asked for credentials, on this thread, and an
    /// `Authorize` is sent; a refusal goes back to the source once. Gives, in seconds from now,
    /// how long the accepted credentials last when the source said.
    ///
    /// **When** is the caller's: the library does not decide it. A session opened without a
    /// source, or a REST one (the source is asked at every request), refuses by name.
    pub fn renew(&mut self) -> Result<Option<f64>, Failure> {
        if self.recipe.source.is_none() {
            return Err(Failure::bad_argument(
                "this session was opened without a token source: give a new token to reauthorize(token), or open the session with token_source=",
            ));
        }
        if self.recipe.rest {
            return Err(Failure::unsupported(
                "over REST the token source is asked at every request: there is nothing to renew",
            ));
        }
        match self.remote()? {
            Remote::Live(live) => Ok(lasts_from(live.renew()?, SystemTime::now())),
            _ => Err(Failure::unsupported("renewing needs an ETP WebSocket session")),
        }
    }

    /// What changed in a dataspace since a time: [`changes`] on this session.
    pub fn changes_since(
        &mut self,
        dataspace: &str,
        since: i64,
        types: &[String],
    ) -> Result<ChangesRow, Failure> {
        changes(self.remote()?, dataspace, since, types)
    }

    /// Objects, what they reference and their arrays' metadata, in one request: `Remote::prefetch`,
    /// which the Reservoir DDMS REST API alone has. Any other session refuses by name.
    pub fn prefetch(&mut self, uris: &[String], arrays: bool) -> Result<PrefetchRow, Failure> {
        if uris.is_empty() {
            return Err(Failure::bad_argument("no URI given"));
        }
        if !self.recipe.rest {
            return Err(Failure::unsupported(
                "a prefetch is the Reservoir DDMS REST API's own request: open the session with rest=True, or ask for the objects and their arrays one request at a time",
            ));
        }
        prefetch_row(self.remote()?.prefetch(uris, arrays)?)
    }
}
