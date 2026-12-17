//! A server by name: the plain-Rust half of `retp.connect(server="name")`.
//!
//! The catalogue (`retp-catalog`) is the command line's: one entry per server, a URL, headers,
//! how to log in, **secrets by reference only** (an environment variable or a file, never a
//! value in the entry). `retp NAME` and `retp.connect(server="NAME")` go through the same door:
//! `Entry::resolve` reads the secrets and lets `Choice::login` decide the method, then
//! `Resolved::obtain_endpoint` gets the credentials. This file converts what a Python call says
//! into that door's arguments and what comes out into a session; it decides nothing about a
//! login.
//!
//! What it adds is the **confirmation of a write**: a server marked `protected` takes a session
//! that writes (`writing=True`) only when the caller names the server in `confirm=` (the command
//! line asks at a terminal, which a Python call has not got): `retp_catalog::confirm_write`, the
//! same rule. A secret never reaches a Python string here: the library hands credentials to the
//! client, and what Python receives is the session.
//!
//! What it refuses by name, since it cannot do it the way the command line does: an entry that
//! names an offer file (`offer`).

use retp_catalog::{
    CatalogError, Confirmation, Entry, OsSecrets, Overrides, SecretSource, confirm_write, open_default,
};
use retp_client::ExtraHeaders;
use retp_client::native::Endpoint;

use crate::session::{Failure, Kind, Session, Shape};

/// What a Python call says when it names a server: the keywords of `connect` that still mean
/// something, since the entry holds the URL and the login.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NamedCall {
    /// The server's name or one of its aliases.
    pub name: String,
    /// The server's own name, typed: the confirmation a protected server asks before a session
    /// that writes.
    pub confirm: Option<String>,
    /// Announce that this session will write.
    pub writing: bool,
    /// REST rather than ETP; `None` is the entry's transport.
    pub rest: Option<bool>,
    /// Do not check the certificate, whatever the entry says.
    pub insecure: bool,
    /// Headers to send in addition to the entry's; one the entry already has is refused.
    pub headers: Vec<(String, String)>,
    /// An OSDU data partition (the header `data-partition-id`).
    pub partition: Option<String>,
    /// Qualified types to ask for; the entry's when empty.
    pub types: Vec<String>,
    /// Keepalive in seconds; the entry's when `None`.
    pub keepalive: Option<u64>,
    /// Requests in flight at once; the entry's when `None`.
    pub at_once: Option<usize>,
}

/// An entry resolved: what a session is opened with.
pub struct Prepared {
    /// The server's name (never the alias that found it).
    pub name: String,
    /// The URL connected to.
    pub url: String,
    /// The endpoint, with the credentials obtained.
    pub endpoint: Endpoint,
    /// What the library had to say about the connection (plain text, an unchecked certificate).
    pub warnings: Vec<String>,
    /// The choices of the session.
    pub shape: Shape,
}

/// Why the catalogue refused, as the failure a caller acts on: what the call said (a name nothing
/// knows, a protected server not confirmed) is the caller's to fix; a catalogue, an entry or a
/// secret that cannot be read is local; a login the authorization server refused is
/// `AuthorizationNeeded`. The library's words are kept: they name the key and the reference,
/// never a value.
pub fn catalog_failure(error: CatalogError) -> Failure {
    let message = error.to_string();
    let kind = match &error {
        CatalogError::Unknown { .. }
        | CatalogError::UnknownWord { .. }
        | CatalogError::Name { .. }
        | CatalogError::Reserved { .. }
        | CatalogError::Taken { .. }
        | CatalogError::Exists { .. }
        | CatalogError::Refused { .. }
        | CatalogError::Protected { .. }
        | CatalogError::ForeignUrl { .. }
        | CatalogError::NoUrl { .. } => Kind::BadArgument,
        CatalogError::Login { .. } => Kind::AuthorizationNeeded,
        CatalogError::NotInitialised { .. }
        | CatalogError::Config { .. }
        | CatalogError::Io { .. }
        | CatalogError::Broken { .. }
        | CatalogError::Entry { .. }
        | CatalogError::Reference { .. }
        | CatalogError::Secret { .. }
        | CatalogError::Inconsistent { .. } => Kind::Local,
        // `CatalogError` is non-exhaustive: a case a later version adds is a failure of no named
        // kind, in the library's words.
        _ => Kind::Other,
    };
    Failure {
        kind,
        message,
        code: None,
    }
}

/// An entry, resolved with `secrets`, and the choices of the call put over it: the catalogue's
/// own steps, with nothing read from the process environment but what `secrets` says.
///
/// A login at a token endpoint makes its one request here (`Resolved::obtain_endpoint`).
pub fn prepare(
    name: &str,
    entry: &Entry,
    secrets: &dyn SecretSource,
    call: &NamedCall,
) -> Result<Prepared, Failure> {
    if entry.server.offer.is_some() {
        return Err(Failure::unsupported(format!(
            "server `{name}` names an offer file, which the Python bridge does not read: connect with its URL and the keywords of connect, or use the command line"
        )));
    }
    // The write is refused before the login, which costs a request.
    if call.writing {
        let confirmation = match &call.confirm {
            Some(typed) => Confirmation::Typed(typed.clone()),
            None => Confirmation::Unavailable,
        };
        confirm_write(
            name,
            entry.server.protected,
            "a session that writes (writing=True): pass confirm=\"<the server's name>\"",
            &confirmation,
        )
        .map_err(catalog_failure)?;
    }
    let mut headers = ExtraHeaders::new();
    if let Some(partition) = &call.partition {
        headers = headers
            .with("data-partition-id", partition.clone())
            .map_err(|why| Failure::bad_argument(format!("the partition is refused: {why}")))?;
    }
    for (header, value) in &call.headers {
        headers = headers
            .with(header.clone(), value.clone())
            .map_err(|why| Failure::bad_argument(format!("a header is refused: {why}")))?;
    }
    let overrides = Overrides {
        url: None,
        rest: call.rest,
        headers,
        insecure: call.insecure,
        as_browser: false,
    };
    let resolved = entry
        .resolve(name, secrets, &overrides)
        .map_err(catalog_failure)?;
    let rest = resolved.rest();
    // What only an ETP session has is refused by name when the caller asks for it over REST, and
    // left out when it is the entry's own (the entry describes its ETP side).
    if rest {
        for (word, given) in [
            ("keepalive", call.keepalive.is_some()),
            ("types", !call.types.is_empty()),
        ] {
            if given {
                return Err(Failure::bad_argument(format!(
                    "{word} means nothing over REST: there is no session to negotiate or keep alive"
                )));
            }
        }
    }
    if call.at_once == Some(0) {
        return Err(Failure::bad_argument(
            "at_once must be at least 1 (1 sends the requests one after the other)",
        ));
    }
    let opened = resolved.obtain_endpoint().map_err(catalog_failure)?;
    let warnings = opened
        .notes
        .iter()
        .filter_map(|note| note.strip_prefix("warning: "))
        .map(str::to_string)
        .collect();
    let shape = Shape {
        types: if rest || !call.types.is_empty() {
            call.types.clone()
        } else {
            entry.server.types.clone()
        },
        writing: call.writing,
        keepalive: if rest {
            None
        } else {
            call.keepalive.or(entry.server.keepalive)
        },
        at_once: call.at_once.or(entry.server.at_once),
        rest,
        source: None,
    };
    Ok(Prepared {
        name: name.to_string(),
        url: resolved.url().to_string(),
        endpoint: opened.endpoint,
        warnings,
        shape,
    })
}

/// Open a session on a server of the catalogue, where the environment and the operating system put
/// it (`retp_catalog::open_default`), with the secrets the operating system's sources give
/// (`OsSecrets`: environment variables and files).
pub fn open_named(call: NamedCall) -> Result<Session, Failure> {
    let catalog = open_default().map_err(catalog_failure)?;
    let found = catalog.find(&call.name).map_err(catalog_failure)?;
    let prepared = prepare(found.name, found.entry, &OsSecrets::new(), &call)?;
    Session::open_endpoint(prepared.url, prepared.endpoint, prepared.warnings, prepared.shape)
}
