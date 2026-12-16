//! `retp` - try an ETP v1.2 server from the command line (also run as
//! `energyml etp …`).
//!
//! Argument parsing and printing only: the probe, the session and the
//! requests are `retp-client`'s.

use std::ffi::OsString;
use std::io::IsTerminal;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Context, Result};
use clap::{Args, Parser, Subcommand, ValueEnum};
use tracing::field::{Field, Visit};
use tracing::subscriber::Interest;
use tracing::{Event, Level, Metadata, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::prelude::*;

use retp_client::arrays::{ArrayProgress, ArrayValues, array_metadata, budget as array_budget, read_arrays};
use retp_client::download::{Download, Progress, download_resumable};
use retp_client::login::{Choice, Login};
use retp_client::native::{self, CertificateCheck, Connect, Endpoint, Reopen, Resuming};
use retp_client::resume::{Came, Retry, RunEvent, Setback};
use retp_client::{
    ClientError, ExtraHeaders, ResourceQuery, dataspace_uri, delete_dataspaces, described_client,
    get_data_objects, list_dataspaces, list_resources, list_supported_types, object_file_name,
    plain_text_warning, put_dataspaces, reading_client, writing_client,
};
use retp_proto::connection::Resumable;
use retp_proto::describe::OfferDescription;
use retp_proto::negotiate::protocol_name;
use retp_proto::probe::Profile;
use retp_proto::uris::{UriUse, check_uri};
use retp_types::datatypes::data_array_types::DataArrayIdentifier;
use retp_types::datatypes::object::ContextScopeKind;
use retp_types::datatypes::object::Dataspace;

// `retp mcp`, a child of this module: it reuses `Server` and `LoginArgs`,
// which are private here.
#[path = "editor.rs"]
mod editor;
// `retp server`, `retp catalog` and the catalogue's side of `Server`: a child, since it
// reads `Server` and `LoginArgs`, which are private here.
#[path = "catalog_cli.rs"]
mod catalog_cli;
#[cfg(feature = "mcp")]
#[path = "mcp.rs"]
mod mcp;
#[path = "notify.rs"]
mod notify;
#[path = "parts.rs"]
mod parts;

type Session = native::Remote;

#[derive(Parser)]
#[command(
    name = "retp",
    about = "Try an ETP v1.2 server: probe it, open a session, list, read",
    version
)]
pub struct EtpArgs {
    /// Say more: what the ETP crates log below a warning.
    #[arg(long, short, global = true)]
    verbose: bool,
    /// Confirm, without asking, a write to a protected catalogue server (for a script).
    #[arg(long, global = true)]
    yes: bool,
    #[command(subcommand)]
    command: EtpCommand,
}

/// Whether the ETP crates' lines below a warning are shown - `--verbose`, or
/// `verbose on` in a shell.
static VERBOSE: AtomicBool = AtomicBool::new(false);

/// The ETP crates' events, on stderr: a warning always - what a server got
/// wrong and the client tolerated -, the rest when verbose. Other crates'
/// (rustls') only when they warn.
///
/// Only the event's text is printed, not the structured fields the crates
/// add. Everything is decided in `on_event`: `VERBOSE` changes while the
/// program runs, so no callsite may cache a verdict on it.
struct Stderr;

/// The text of an event, and - for a `log` record carried over the bridge,
/// whose own target is `log` - the target it was written with.
#[derive(Default)]
struct Text {
    message: String,
    log_target: Option<String>,
}

impl Visit for Text {
    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "message" => self.message = value.to_owned(),
            "log.target" => self.log_target = Some(value.to_owned()),
            _ => {}
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        }
    }
}

impl<S: Subscriber> Layer<S> for Stderr {
    fn register_callsite(&self, _: &'static Metadata<'static>) -> Interest {
        // Never `never`: it would be cached, and `verbose on` could not undo it.
        Interest::sometimes()
    }

    fn on_event(&self, event: &Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let level = *event.metadata().level();
        let verbose = VERBOSE.load(Ordering::Relaxed);
        if level > Level::WARN && !verbose {
            return;
        }
        let mut text = Text::default();
        event.record(&mut text);
        if level > Level::WARN {
            let target = text
                .log_target
                .as_deref()
                .unwrap_or_else(|| event.metadata().target());
            if !(target.starts_with("retp") || target.starts_with("energyml")) {
                return;
            }
        }
        let level = match level {
            Level::ERROR => "error",
            Level::WARN => "warning",
            Level::INFO => "info",
            _ => "debug",
        };
        eprintln!("{level}: {}", text.message);
    }
}

/// Where the server is, and how to be let in.
#[derive(Args)]
struct Server {
    /// The server's WebSocket URL: `wss://host[:port]/path` - or, with
    /// `--rest`, its REST API's: `https://host/api/reservoir-ddms/v2`.
    url: String,
    /// Talk to OSDU's Reservoir DDMS through its REST API instead of the ETP
    /// WebSocket: the same commands, the same shell. What REST has no
    /// counterpart for - acknowledgements, keepalive, notifications - is
    /// refused by name (see the REST client notes of `retp-client`).
    #[arg(long)]
    rest: bool,
    #[command(flatten)]
    login: LoginArgs,
    /// Gone: the data partition is a header (`--header data-partition-id=VALUE`).
    /// Kept to say so.
    #[arg(long, hide = true)]
    partition: Option<String>,
    /// A header the server wants in addition, as `NAME=VALUE`; repeat the
    /// option for several. It goes with every request to the server: the
    /// WebSocket handshake, the probe of `/.well-known`, each REST call. With
    /// a catalogue server it is added to the entry's own headers. A header
    /// that carries a secret is better kept in a catalogue entry, by
    /// reference (`retp server add --header-from`), than on a command line,
    /// which lands in the shell's history.
    #[arg(long = "header", short = 'H', value_name = "NAME=VALUE")]
    headers: Vec<String>,
    /// Do not check the server's certificate - for a server whose certificate
    /// is known to be expired, self-signed or misnamed. The session stays
    /// encrypted, to a server nobody vouched for.
    #[arg(long, alias = "unsecure")]
    insecure: bool,
    /// Ask the server to acknowledge every request (flag 0x10, §3.5.4.2), and
    /// print each acknowledgement as it comes.
    #[arg(long)]
    ack: bool,
    /// Connect as a front end can: no header at all - ETP's attributes, the
    /// headers of `--header` in the query string, the
    /// credentials in an `Authorize` once connected (§4.1.4.1, §4.3.2). A
    /// header that carries a secret is refused: it would be written in the
    /// URL. Says whether a server will take the front end.
    #[arg(long)]
    as_browser: bool,
    /// Send a Ping when the session has been quiet this many seconds, so that
    /// no server or proxy closes it for being idle; 0 never pings. 30 by
    /// default.
    #[arg(long, value_name = "SECONDS")]
    keepalive: Option<u64>,
    /// The data object types to ask for (`resqml20.*`, `eml23.*`…). None
    /// given: every release this build knows, and every type the server
    /// announces before the session.
    #[arg(long = "type", value_name = "QUALIFIED_TYPE")]
    types: Vec<String>,
    /// What this client announces, from a JSON file: types, formats,
    /// protocols, endpoint capabilities, tolerance (`docs/client.md`).
    #[arg(long, value_name = "FILE", conflicts_with = "types")]
    offer: Option<PathBuf>,
    /// How many requests of one operation - the handfuls of a dataspace,
    /// the blocks of an array - are in flight at once, on either transport.
    /// 4 by default; `1` sends them one after the other.
    #[arg(long, alias = "parallel", value_name = "N")]
    at_once: Option<usize>,
    /// A server of the catalogue (`retp server list`) instead of a URL: its URL, headers,
    /// login and options come from its entry. `retp NAME COMMAND` and `retp @NAME COMMAND`
    /// mean the same. Read before the arguments are parsed, so this field is never set.
    #[arg(long, short = 's', alias = "serveur", value_name = "NAME")]
    #[allow(dead_code)]
    server: Option<String>,
    /// Set by the catalogue's rewrite of the command line; not for hand use. The credentials
    /// of an entry go to its own URLs only, whatever is given here.
    #[arg(long = "catalog-entry", hide = true, value_name = "NAME")]
    catalog_entry: Option<String>,
    /// After the command has succeeded, save this connection in the catalogue as NAME: its URL
    /// and options, and a **reference** for each secret, never a value.
    #[arg(long, value_name = "NAME")]
    save_as: Option<String>,
    /// With `--save-as`: replace a server of that name.
    #[arg(long)]
    force: bool,
}

/// How to log in - one way at a time. Secrets are better given through the
/// environment (`ETP_TOKEN`, `ETP_PASSWORD`, `ETP_CLIENT_SECRET`) than on a
/// command line, which lands in the shell's history.
#[derive(Args)]
struct LoginArgs {
    /// A bearer token. Read from `ETP_TOKEN` when no other login is given.
    #[arg(long, conflicts_with_all = ["user", "token_url", "azure_tenant", "cognito_region"])]
    token: Option<String>,
    /// HTTP Basic's user - or, with `--token-url`, the password grant's, or
    /// with `--cognito-region`, the Cognito user. Read from `ETP_USER` when
    /// not given.
    #[arg(long)]
    user: Option<String>,
    /// The password of `--user`. Read from `ETP_PASSWORD` when not given.
    #[arg(long)]
    password: Option<String>,
    /// An OAuth 2.0 token endpoint: a token for `--user` and its password
    /// (the password grant), or by client credentials (`--client-id`,
    /// `--client-secret`) when no user is given; `--oauth-scope` for either.
    #[arg(long, conflicts_with_all = ["azure_tenant", "cognito_region"])]
    token_url: Option<String>,
    /// An Azure AD tenant: a token from its endpoint, by client credentials.
    #[arg(long, conflicts_with = "cognito_region")]
    azure_tenant: Option<String>,
    /// The AWS region of a Cognito user pool: a token for `--user` and
    /// `--password`, through the app client `--client-id`.
    #[arg(long)]
    cognito_region: Option<String>,
    /// The OAuth or Cognito app client's id.
    #[arg(long)]
    client_id: Option<String>,
    /// Its secret. Read from `ETP_CLIENT_SECRET` when not given.
    #[arg(long)]
    client_secret: Option<String>,
    /// The scope to ask the token for. Not `--scope`, which is ETP's
    /// (`resources`, `supported-types`).
    #[arg(long)]
    oauth_scope: Option<String>,
}

fn from_env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

impl LoginArgs {
    /// The options as the library's `Choice`.
    fn choice(&self) -> Choice {
        Choice {
            token: self.token.clone(),
            user: self.user.clone(),
            password: self.password.clone(),
            token_url: self.token_url.clone(),
            azure_tenant: self.azure_tenant.clone(),
            cognito_region: self.cognito_region.clone(),
            client_id: self.client_id.clone(),
            client_secret: self.client_secret.clone(),
            oauth_scope: self.oauth_scope.clone(),
        }
    }

    /// Which login the options ask for - the choice only; getting the
    /// credentials is the library's.
    fn login(&self) -> Result<Option<Login>> {
        Ok(self.choice().login(from_env)?)
    }
}

impl Server {
    /// The `--header` options as the library's list, which checks each one.
    fn headers(&self) -> Result<ExtraHeaders> {
        if self.partition.is_some() {
            anyhow::bail!(catalog_cli::PARTITION_IS_A_HEADER);
        }
        Ok(ExtraHeaders::from_pairs(catalog_cli::pairs(
            &self.headers,
            "--header",
        )?)?)
    }

    /// The server, with the credentials obtained and the warnings said.
    fn endpoint(&self) -> Result<Endpoint> {
        // A catalogue server: its secrets read, its login done, its warnings said, and the
        // ambient `ETP_*` variables ignored (retp-catalog).
        if let Some(endpoint) = catalog_cli::endpoint(self)? {
            return Ok(endpoint);
        }
        let certificates = if self.insecure {
            CertificateCheck::Skip
        } else {
            CertificateCheck::Verify
        };
        let mut endpoint = Endpoint {
            url: self.url.clone(),
            headers: self.headers()?,
            credentials: None,
            certificates,
            handshake: if self.as_browser {
                Profile::Browser
            } else {
                Profile::Native
            },
        };
        // What the headers refuse is said before anything is asked of the
        // network: the login costs a request. REST always sends headers.
        if !self.rest {
            endpoint.sendable()?;
        }
        for warning in [plain_text_warning(&self.url), certificates.warning(&self.url)]
            .into_iter()
            .flatten()
        {
            eprintln!("warning: {warning}");
        }
        let credentials = match self.login.login()? {
            Some(login) => {
                let obtained = login.obtain().context("logging in")?;
                match obtained.expires_in {
                    Some(lasts) => eprintln!(
                        "credentials: {}, for {} s",
                        obtained.credentials.scheme(),
                        lasts.as_secs()
                    ),
                    None => eprintln!("credentials: {}", obtained.credentials.scheme()),
                }
                Some(obtained.credentials)
            }
            None => None,
        };
        endpoint.credentials = credentials;
        Ok(endpoint)
    }

    fn open(&self) -> Result<Session> {
        self.open_for(false)
    }

    /// A session whose offer says it will write: Store, DataArray,
    /// Transaction with their writing messages (`writing_client`). Asked for
    /// by the commands that write, so that a read-only errand announces
    /// nothing it will not do.
    fn open_for(&self, writing: bool) -> Result<Session> {
        self.open_with(writing, false, None)
    }

    /// [`Server::open_for`], asking back over the new connection the session
    /// `lost` - OSDU's `ResumeSession` (`native::connect_resuming`): the same
    /// offer, the login done again, this line's credentials sent.
    fn open_resuming(&self, writing: bool, lost: Resumable) -> Result<Session> {
        self.open_with(writing, false, Some(lost))
    }

    /// A session driven by a task of its own ([`retp_client::live`]): what
    /// arrives unasked is pushed as it arrives, and nothing has to be read
    /// between two commands - the shell's. Over REST, the REST client.
    fn open_live(&self, writing: bool) -> Result<Session> {
        self.open_with(writing, true, None)
    }

    fn open_with(&self, writing: bool, live: bool, lost: Option<Resumable>) -> Result<Session> {
        if self.rest {
            if lost.is_some() {
                anyhow::bail!("--resume-session means nothing over REST: there is no session to ask back");
            }
            return self.open_rest();
        }
        // The offer first: a file that is wrong costs no login.
        let (name, version, id) = (
            "retp command line",
            env!("CARGO_PKG_VERSION"),
            native::random_uuid(),
        );
        let (offer, handlers) = match &self.offer {
            Some(file) => {
                let text =
                    std::fs::read_to_string(file).with_context(|| format!("reading {}", file.display()))?;
                let description =
                    OfferDescription::parse(&text).with_context(|| file.display().to_string())?;
                described_client(name, version, id, &description)
                    .map_err(|why| anyhow::anyhow!("{}: {why}", file.display()))?
            }
            None if writing => writing_client(name, version, id, &self.types),
            None => reading_client(name, version, id, &self.types),
        };
        let endpoint = self.endpoint()?;
        // No type named: whatever the server announces is asked for too.
        let offer = match (&self.offer, self.types.is_empty()) {
            (None, true) => native::fit_to_server(&endpoint, offer).0,
            _ => offer,
        };
        let connect = Connect {
            endpoint,
            offer,
            handlers,
            max_message: None,
        };
        if live {
            let mut settings = retp_client::live::LiveSettings::default();
            if let Some(at_once) = self.at_once {
                settings.at_once = at_once;
            }
            let session = match lost {
                None => retp_client::live::LiveSession::connect(connect, settings),
                Some(lost) => retp_client::live::LiveSession::connect_resuming(connect, lost, settings),
            }
            .with_context(|| format!("opening a session with {}", self.url))?;
            session.client().ask_acknowledge(self.ack);
            if let Some(seconds) = self.keepalive {
                session
                    .client()
                    .set_keepalive((seconds > 0).then(|| std::time::Duration::from_secs(seconds)));
            }
            return Ok(native::Remote::Live(Box::new(session)));
        }
        let mut client = match lost {
            None => native::connect(connect),
            Some(lost) => native::connect_resuming(connect, lost),
        }
        .with_context(|| format!("opening a session with {}", self.url))?;
        client.ask_acknowledge(self.ack);
        if let Some(seconds) = self.keepalive {
            client.set_keepalive((seconds > 0).then(|| std::time::Duration::from_secs(seconds)));
        }
        if let Some(at_once) = self.at_once {
            client.set_at_once(at_once);
        }
        Ok(native::Remote::Etp(Box::new(client)))
    }

    /// The REST client: nothing to open, but what only a session has means
    /// nothing here - said, not ignored.
    fn open_rest(&self) -> Result<Session> {
        if !(self.url.starts_with("https://") || self.url.starts_with("http://")) {
            let hint = if self.url.contains("reservoir-ddms-etp") {
                " - OSDU usually serves it at the same path without `-etp`, but that is a habit, not a rule"
            } else {
                ""
            };
            anyhow::bail!(
                "--rest takes the REST API's URL (https://…/api/reservoir-ddms/v2), not a WebSocket's{hint}"
            );
        }
        for (flag, given) in [
            ("--ack", self.ack),
            ("--as-browser", self.as_browser),
            ("--keepalive", self.keepalive.is_some()),
            ("--type", !self.types.is_empty()),
            ("--offer", self.offer.is_some()),
        ] {
            if given {
                anyhow::bail!(
                    "{flag} means nothing over REST: there is no session to negotiate, acknowledge or keep alive"
                );
            }
        }
        let mut client = native::rest_client(&self.endpoint()?);
        if let Some(at_once) = self.at_once {
            client = client.with_at_once(at_once);
        }
        Ok(native::Remote::Rest(Box::new(client)))
    }
}

/// Which way from a URI, in Discovery's graph (§8.1.1).
#[derive(Clone, Copy, ValueEnum)]
enum Scope {
    /// The URI itself.
    #[value(name = "self")]
    Itself,
    /// What it refers to - for a dataspace, the objects in it.
    Targets,
    /// What refers to it.
    Sources,
    /// Its targets, and itself.
    TargetsOrSelf,
    /// Its sources, and itself.
    SourcesOrSelf,
}

impl Scope {
    fn kind(self) -> ContextScopeKind {
        match self {
            Scope::Itself => ContextScopeKind::Self_,
            Scope::Targets => ContextScopeKind::Targets,
            Scope::Sources => ContextScopeKind::Sources,
            Scope::TargetsOrSelf => ContextScopeKind::TargetsOrSelf,
            Scope::SourcesOrSelf => ContextScopeKind::SourcesOrSelf,
        }
    }
}

/// A data object format.
#[derive(Clone, Copy, ValueEnum)]
enum Format {
    Xml,
    Json,
}

impl Format {
    fn name(self) -> &'static str {
        match self {
            Format::Xml => "xml",
            Format::Json => "json",
        }
    }
}

/// What `resources` takes, in one command or in a shell.
#[derive(Args)]
struct ResourcesArgs {
    /// The canonical URI to start from - or a dataspace's path.
    #[arg(long, default_value = "eml:///")]
    uri: String,
    /// How many levels down.
    #[arg(long, default_value_t = 1)]
    depth: i32,
    /// Which way from the URI.
    #[arg(long, value_enum, default_value = "targets")]
    scope: Scope,
    /// Only this type, repeatable (`resqml20.obj_TriangulatedSetRepresentation`,
    /// `resqml20.*`); the session's types when none is given.
    #[arg(long, value_name = "QUALIFIED_TYPE")]
    only: Vec<String>,
    /// Also the edges between the resources.
    #[arg(long)]
    edges: bool,
    /// Ask the store to count each resource's sources and targets.
    #[arg(long)]
    count: bool,
    /// Only the resources of this activity status (`activeStatusFilter`);
    /// every status otherwise.
    #[arg(long, value_enum)]
    active_status: Option<ActiveStatus>,
}

/// What `get` takes, in one command or in a shell.
#[derive(Args)]
struct GetArgs {
    /// The objects' URIs.
    #[arg(required = true)]
    uris: Vec<String>,
    /// Write each object to a file here instead of printing it.
    #[arg(long)]
    out: Option<PathBuf>,
    /// The format to ask the objects in - one the session agreed.
    #[arg(long, value_enum, default_value = "xml")]
    format: Format,
}

/// What `supported-types` takes, in one command or in a shell.
#[derive(Args)]
struct SupportedTypesArgs {
    /// The canonical URI to look from - or a dataspace's path.
    #[arg(long, default_value = "eml:///")]
    uri: String,
    /// `targets` or `sources`: the only two §22.3.1 allows.
    #[arg(long, value_enum, default_value = "targets")]
    scope: Scope,
    /// Count the objects of each type.
    #[arg(long)]
    count: bool,
    /// Also the types the store supports and holds none of.
    #[arg(long)]
    empty: bool,
}

/// What `download-epc` takes, in one command or in a shell.
#[derive(Args)]
struct PackArgs {
    /// The dataspace: its path (`demo`, `carl/teapot`) or its URI; the
    /// default dataspace when empty.
    dataspace: String,
    /// The EPC to write. Its arrays go into HDF5 files beside it, named as
    /// the package names them.
    #[arg(long, short)]
    out: PathBuf,
    /// Only these types, repeatable (`resqml20.*`).
    #[arg(long = "only", value_name = "QUALIFIED_TYPE")]
    only: Vec<String>,
    /// The objects alone: no array is read, and the package names files that
    /// are not there.
    #[arg(long)]
    no_arrays: bool,
    /// Also what the kept objects reference, and what those reference - with
    /// `--only`, the difference between a package and a package that dangles.
    #[arg(long)]
    with_references: bool,
}

/// What `prefetch` takes, in one command or in a shell.
#[derive(Args)]
struct PrefetchArgs {
    /// The objects' URIs.
    #[arg(required = true)]
    uris: Vec<String>,
    /// Without their arrays' metadata.
    #[arg(long)]
    no_arrays: bool,
}

/// What `array` takes, in one command or in a shell.
#[derive(Args)]
struct ArrayArgs {
    /// The URI of what holds the arrays - the `EpcExternalPartReference` in
    /// RESQML 2.0.1, the data object itself from 2.2 on.
    uri: String,
    /// Paths of arrays in it, as the object's `PathInHdfFile` /
    /// `PathInExternalFile` spells them.
    #[arg(required = true)]
    paths: Vec<String>,
    /// Only what each array is - dimensions, types -, nothing read.
    #[arg(long)]
    metadata: bool,
    /// How many values of each array to print.
    #[arg(long, default_value_t = 10)]
    show: usize,
}

/// What `download` takes, in one command or in a shell.
#[derive(Args)]
struct DownloadArgs {
    /// The dataspace: its path (`demo`, `carl/teapot`) or its URI; the default
    /// dataspace when empty.
    dataspace: String,
    /// Where the files go, one per object; created if missing.
    #[arg(long)]
    out: PathBuf,
    /// Only this type, repeatable.
    #[arg(long, value_name = "QUALIFIED_TYPE")]
    only: Vec<String>,
    /// The format to ask the objects in.
    #[arg(long, value_enum, default_value = "xml")]
    format: Format,
    /// How many objects one request asks for.
    #[arg(long, default_value_t = 50)]
    batch: usize,
    /// Write again the files already there - by default they are taken as
    /// done, so that the same download run again goes on where it stopped.
    #[arg(long)]
    overwrite: bool,
    /// How many times in a row one step may fail - a lost connection, a
    /// timeout - before the download stops; each failure opens a new session.
    #[arg(long, default_value_t = 3)]
    retries: u32,
}

#[derive(Subcommand)]
enum EtpCommand {
    /// What the server says of itself before any connection
    /// (`/.well-known/etp-server-capabilities`).
    Probe(Server),
    /// Serve the generic read-only MCP tools of energyml-mcp over stdio, on
    /// one dataspace (builds with the `mcp` feature).
    #[cfg(feature = "mcp")]
    Mcp(mcp::McpArgs),
    /// Open a session, say what was agreed, ping, close.
    Connect(Server),
    /// The store's dataspaces (Dataspace, protocol 24).
    Dataspaces(Server),
    /// What a dataspace or an object holds (Discovery, protocol 3).
    Resources {
        #[command(flatten)]
        server: Server,
        #[command(flatten)]
        args: ResourcesArgs,
    },
    /// Objects by canonical URI (Store, protocol 4): printed, or written to a
    /// directory.
    Get {
        #[command(flatten)]
        server: Server,
        #[command(flatten)]
        args: GetArgs,
    },
    /// The data object types found from a URI (SupportedTypes, protocol 25).
    SupportedTypes {
        #[command(flatten)]
        server: Server,
        #[command(flatten)]
        args: SupportedTypesArgs,
    },
    /// Data arrays (DataArray, protocol 9): their metadata first, then each
    /// read whole or by sub-arrays, as it fits.
    Array {
        #[command(flatten)]
        server: Server,
        #[command(flatten)]
        args: ArrayArgs,
    },
    /// Objects, what they reference and their arrays' metadata, in one
    /// request - REST only (`--rest`).
    Prefetch {
        #[command(flatten)]
        server: Server,
        #[command(flatten)]
        args: PrefetchArgs,
    },
    /// A dataspace as an EPC, its arrays in HDF5 files beside it.
    DownloadEpc {
        #[command(flatten)]
        server: Server,
        #[command(flatten)]
        args: PackArgs,
    },
    /// A dataspace into a directory, one file per object; run again, it goes
    /// on where it stopped.
    Download {
        #[command(flatten)]
        server: Server,
        #[command(flatten)]
        args: DownloadArgs,
    },
    /// Create a dataspace (Dataspace, protocol 24) - `PutDataspaces`, or
    /// `POST /dataspaces` over REST.
    CreateDataspace {
        #[command(flatten)]
        server: Server,
        #[command(flatten)]
        args: DataspaceArgs,
    },
    /// Delete a dataspace and everything in it (`DeleteDataspaces`, or
    /// `DELETE /dataspaces/{id}` over REST).
    DeleteDataspace {
        #[command(flatten)]
        server: Server,
        /// The dataspace: its path or its URI.
        dataspace: String,
    },
    /// Send an EPC - its objects and their arrays - into a dataspace, in
    /// islands of short transactions (Store, DataArray, Transaction).
    Push {
        #[command(flatten)]
        server: Server,
        #[command(flatten)]
        args: PushArgs,
    },
    /// Append parts to a growing data object (GrowingObject, protocol 6):
    /// rows of a file, of standard input, or of a file followed as it grows,
    /// sent in batches, each part journaled.
    PutParts {
        #[command(flatten)]
        server: Server,
        #[command(flatten)]
        args: parts::PutPartsArgs,
    },
    /// The parts of a growing data object: by uid, by index interval, or all;
    /// or its index (`--metadata`).
    GetParts {
        #[command(flatten)]
        server: Server,
        #[command(flatten)]
        args: parts::GetPartsArgs,
    },
    /// Delete parts of a growing data object, by uid.
    DeleteParts {
        #[command(flatten)]
        server: Server,
        #[command(flatten)]
        args: parts::DeletePartsArgs,
    },
    /// Replace an index interval of a growing data object by the parts of a
    /// file, in one operation (`ReplacePartsByRange`).
    ReplaceParts {
        #[command(flatten)]
        server: Server,
        #[command(flatten)]
        args: parts::ReplacePartsArgs,
    },
    /// Watch the parts of a growing data object as they change
    /// (GrowingObjectNotification, protocol 7; StoreNotification, 5, when 7
    /// is not there).
    WatchParts {
        #[command(flatten)]
        server: Server,
        #[command(flatten)]
        args: parts::WatchPartsArgs,
    },
    /// The intervals of growing data objects that changed since a time
    /// (`GetChangeAnnotations`).
    PartsChanges {
        #[command(flatten)]
        server: Server,
        #[command(flatten)]
        args: parts::PartsChangesArgs,
    },
    /// Open one session, then read commands one per line - `dataspaces`,
    /// `resources`, `get`, `supported-types`, `download`, `info`, `ping`,
    /// `verbose`, `reconnect`, `connect`, `exit`. From a terminal, or from a file piped in.
    Shell(Server),
    /// The catalogue of servers: choose its folder (`retp catalog init`).
    Catalog {
        #[command(subcommand)]
        command: catalog_cli::CatalogCommand,
    },
    /// The servers of the catalogue: add, list, show, remove, test, default.
    #[command(name = "server")]
    Servers {
        #[command(subcommand)]
        command: catalog_cli::ServerCommand,
    },
    /// `retp NAME [COMMAND]`: a server of the catalogue. The command line is rewritten before
    /// it is parsed; this is what is left when no such server exists.
    #[command(external_subcommand)]
    Named(Vec<OsString>),
}

/// What `create-dataspace` takes.
#[derive(Args)]
struct DataspaceArgs {
    /// The dataspace: its path (`demo`, `carl/teapot`) or its URI.
    dataspace: String,
    /// A `customData` entry, `key=value`, repeatable - an OSDU store wants
    /// `owners`, `viewers` and `legaltags` (some deployments also
    /// `otherRelevantDataCountries`); a value with commas is a list.
    #[arg(long = "custom", value_name = "KEY=VALUE")]
    custom: Vec<String>,
}

/// What `push` takes.
#[derive(Args)]
struct PushArgs {
    /// The EPC to send; its arrays are read from the files it names, beside
    /// it (`--features hdf5`).
    epc: PathBuf,
    /// The dataspace to send into: its path or its URI.
    dataspace: String,
    /// Send the objects as JSON Energistics rather than XML - what the
    /// Reservoir DDMS REST API takes; implied by `--rest`.
    #[arg(long)]
    json: bool,
    /// Only these objects, by URI or by uuid, repeatable. Everything
    /// otherwise.
    #[arg(long = "only", value_name = "URI_OR_UUID")]
    only: Vec<String>,
    /// Also the official dictionary's PropertyKinds the package references
    /// without holding - for a store that refuses a commit for them.
    #[arg(long)]
    well_known: bool,
    /// At most this many objects per island (transaction).
    #[arg(long, value_name = "N")]
    objects: Option<usize>,
    /// At most this many bytes of XML per island.
    #[arg(long, value_name = "BYTES")]
    bytes: Option<u64>,
    /// Send each array in its own message, one after the other, instead of
    /// several per message and in flight - for a store that mishandles a
    /// PutDataArrays of several arrays, or to see what one alone provokes.
    #[arg(long)]
    one_by_one: bool,
    /// Leave out the objects the dataspace holds already: listed there under
    /// the same URI, each of their arrays there with the same dimensions.
    /// Their content is not compared. A listing the store cuts short stops
    /// the push before anything is written.
    #[arg(long)]
    skip_present: bool,
    /// Record each island in this file (JSON Lines) as it commits; run again
    /// with the same file, the push leaves out what it records. A journal
    /// written for another package, another selection of it or another
    /// dataspace is refused.
    #[arg(long, value_name = "FILE")]
    journal: Option<PathBuf>,
    /// When the store refuses an island as a whole, send it again split: in
    /// two halves, again and again down to one object (`halve`), or one
    /// object per transaction (`single`). A cycle of objects is never split.
    /// Without it, the push stops at the refused island.
    #[arg(long, value_enum, value_name = "HOW")]
    split: Option<SplitArg>,
    /// How many times the pieces of one island may be split again.
    #[arg(long, value_name = "N", default_value_t = 8)]
    split_limit: u32,
    /// For a Reservoir DDMS that stores RESQML 2.0.1 without the `obj_` prefix
    /// (open-etp-server at milestone M26) and refuses a reference that keeps
    /// it as missing: after a commit refused for missing references that the
    /// references leaving the package do not explain, send again, once, with
    /// the prefix removed from an EML 2.0 ContentType (`type=obj_X`) and from a
    /// `resqml20.obj_X` / `eml20.obj_X` QualifiedType - nothing else. If the
    /// count of missing references does not go down, the original references
    /// are put back. Said as a warning. Off by default; not needed from M28.
    #[arg(long)]
    strip_obj_prefix_fallback: bool,
    /// When the connection falls, open a new session (the whole way, login
    /// included) and go on from the first island not committed, sent again
    /// whole - at most N times in a row; an island the connection falls on
    /// twice in a row is halved. 0 stops at the fall. Not in the shell.
    #[arg(long, value_name = "N", default_value_t = 0)]
    reconnect: u32,
    /// Seconds before the first new session; the pause doubles after each
    /// fall in a row, up to 30 seconds.
    #[arg(long, value_name = "SECONDS", default_value_t = 1.0)]
    reconnect_pause: f64,
    /// With --reconnect: first ask the server to give the lost session back
    /// (OSDU's ResumeSession, protocol 2400 - an OSDU extension, not ETP
    /// v1.2), then open a new session if it will not. Off by default. A
    /// server may not support it: a new session is then opened at once, and
    /// the report says why. Either way the island cut goes again whole. The
    /// new connection always sends this line's credentials; nothing on the
    /// client side tells which rights the server applies to a resumed
    /// session (OSDU issue #232).
    #[arg(long)]
    resume_session: bool,
    /// Print the plan - the islands in order, their cycles, each object's
    /// URI in the dataspace, what is left out, what leaves the package -
    /// and send nothing: no session is opened, the server is not reached,
    /// a journal is read and not written. The flags that decide the plan
    /// (--objects, --bytes, --only, --well-known, --json, --journal) count;
    /// --skip-present needs the server and is refused.
    #[arg(long)]
    plan: bool,
}

/// How `push --split` cuts a refused island.
#[derive(Clone, Copy, ValueEnum)]
enum SplitArg {
    /// In two halves, each halved again if refused.
    Halve,
    /// One object (or one cycle) per transaction.
    Single,
}

/// What `watch` takes.
#[derive(Args)]
struct WatchArgs {
    /// The context: a dataspace, or an object, by URI.
    uri: String,
    /// How far from it in the graph.
    #[arg(long, default_value_t = 1)]
    depth: i32,
    /// Which side of the graph.
    #[arg(long, value_enum, default_value = "targets-or-self")]
    scope: Scope,
    /// Only these types (`resqml20.*`); every type otherwise.
    #[arg(long, value_name = "QUALIFIED_TYPE")]
    types: Vec<String>,
    /// Have each change carry the object's data, not only its resource.
    #[arg(long)]
    with_data: bool,
}

/// What `changes-since` takes.
#[derive(Args)]
struct ChangesArgs {
    /// The dataspace: its path or its URI.
    dataspace: String,
    /// Since when: an ISO 8601 UTC time (`2026-09-17T10:00:00Z`), or
    /// `watermark` for the last time heard from this server in this session.
    since: String,
    /// Only these types; every type otherwise.
    #[arg(long, value_name = "QUALIFIED_TYPE")]
    types: Vec<String>,
}

/// A command inside an open session: the same arguments as the one-shot
/// commands, without the server's - it is already there.
#[derive(Subcommand)]
enum InSession {
    /// What the session agreed.
    Info,
    /// A `Ping`, and the time its `Pong` took.
    Ping,
    /// The store's dataspaces (Dataspace, protocol 24).
    Dataspaces,
    /// What a dataspace or an object holds (Discovery, protocol 3).
    Resources(ResourcesArgs),
    /// Objects by canonical URI (Store, protocol 4).
    Get(GetArgs),
    /// The data object types found from a URI (SupportedTypes, protocol 25).
    SupportedTypes(SupportedTypesArgs),
    /// Data arrays (DataArray, protocol 9).
    Array(ArrayArgs),
    /// Objects, what they reference and their arrays' metadata - REST only.
    Prefetch(PrefetchArgs),
    /// A dataspace as an EPC, its arrays in HDF5 files beside it.
    DownloadEpc(PackArgs),
    /// A dataspace into a directory, one file per object.
    Download(DownloadArgs),
    /// Create a dataspace (Dataspace, protocol 24).
    CreateDataspace(DataspaceArgs),
    /// Delete a dataspace and everything in it.
    DeleteDataspace {
        /// The dataspace: its path or its URI.
        dataspace: String,
    },
    /// Send an EPC into a dataspace, in islands of short transactions.
    Push(PushArgs),
    /// Watch a context for changes (StoreNotification, protocol 5): prints
    /// the uuid the watch goes by. Read what comes with `notifications`.
    Watch(WatchArgs),
    /// End a watch by its uuid.
    Unwatch {
        /// The uuid `watch` printed.
        uuid: String,
    },
    /// What the store said on its own about the watches, typed - after
    /// waiting this many seconds for more (0: only what is already here).
    Notifications {
        #[arg(long, default_value_t = 0)]
        wait: u64,
    },
    /// What changed in a dataspace since a time: written and deleted
    /// resources (Discovery, protocol 3) - the catch-up after a cut.
    ChangesSince(ChangesArgs),
    /// The channels at these URIs (ChannelSubscribe, protocol 21): ids,
    /// names, units - the ids are what data items name.
    Channels {
        /// Logs, channel sets or channels, by URI.
        uris: Vec<String>,
    },
    /// Subscribe to channels by id (protocol 21). Read what comes with
    /// `channel-data`.
    SubscribeChannels {
        /// Channel ids, as `channels` printed them.
        ids: Vec<i64>,
        /// Also the changes to values already sent.
        #[arg(long)]
        changes: bool,
    },
    /// Unsubscribe channels by id.
    UnsubscribeChannels { ids: Vec<i64> },
    /// What came on the channel streams - subscribed (21) and streamed
    /// (1) -, after waiting this many seconds for more.
    ChannelData {
        #[arg(long, default_value_t = 0)]
        wait: u64,
    },
    /// Ask a producer to stream its channels (ChannelStreaming, protocol
    /// 1), or to stop: `streaming on`, `streaming off`.
    Streaming {
        #[arg(value_parser = ["on", "off"])]
        state: String,
    },
    /// Subscribe to the changes of a context and send them, as they arrive, to a
    /// file (one JSON line each) or the console: `subscribe <uri> --to changes.jsonl`.
    /// The session keeps listening between commands; nothing has to be asked.
    Subscribe(notify::SubscribeArgs),
    /// The subscriptions of this shell: where each goes, and how many arrived.
    Subscriptions,
    /// End a subscription, by the id `subscribe` printed.
    Unsubscribe(notify::UnsubscribeArgs),
    /// Ask the server to acknowledge each request, or not: `ack on`, `ack off`;
    /// alone, it toggles. Each acknowledgement is printed after the command.
    Ack {
        #[arg(value_parser = ["on", "off"])]
        state: Option<String>,
    },
    /// Every message sent and received, or not: `verbose on`, `verbose off`.
    Verbose {
        #[arg(value_parser = ["on", "off"])]
        state: Option<String>,
    },
    /// Close this session and open a new one on the same server - login included (a
    /// catalogue server's references are read again).
    Reconnect,
    /// Change server without leaving: close this session and open one on a server of the
    /// catalogue. The new session is opened first, so a refusal leaves this one open.
    Connect {
        /// The name or an alias.
        name: String,
    },
    /// Close the session and leave.
    #[command(alias = "quit")]
    Exit,
}

/// One line of a shell.
#[derive(Parser)]
#[command(name = "etp>", no_binary_name = true, disable_version_flag = true)]
struct Line {
    #[command(subcommand)]
    command: InSession,
}

pub fn run(args: EtpArgs) -> Result<ExitCode> {
    VERBOSE.store(args.verbose, Ordering::Relaxed);
    // Once: the subscriber, and the `log` bridge with it (`try_init` installs
    // both). Already installed (a second run in one process) is not an error.
    let _ = tracing_subscriber::registry().with(Stderr).try_init();
    let yes = args.yes;
    // Before anything runs: a write to a protected server asks first, and what `--save-as`
    // would refuse is refused now, not after a long command.
    if let EtpCommand::Push { server, args } = &args.command
        && args.plan
        && server.save_as.is_some()
    {
        anyhow::bail!("--save-as saves a server a command reached, and `push --plan` reaches none");
    }
    let plan = match server_of(&args.command) {
        Some(server) => {
            if let Some(command) = writing_name(&args.command) {
                catalog_cli::guard_write(server, command, yes, true)?;
            }
            catalog_cli::plan_save(server)?
        }
        None => None,
    };
    let outcome = match args.command {
        EtpCommand::Probe(server) => probe(&server),
        #[cfg(feature = "mcp")]
        EtpCommand::Mcp(args) => mcp::run(args),
        EtpCommand::Connect(server) => one_shot(&server, |session| {
            info(session);
            ping(session)?;
            Ok(true)
        }),
        EtpCommand::Dataspaces(server) => one_shot(&server, dataspaces),
        EtpCommand::Resources { server, args } => {
            // Before connecting: a URI Discovery would refuse costs no session.
            check_uri(&dataspace_uri(&args.uri), UriUse::CanonicalOnly, false)
                .map_err(|incident| anyhow::anyhow!("{incident}"))?;
            one_shot(&server, |session| resources(session, &args, &server.types))
        }
        EtpCommand::Get { server, args } => one_shot(&server, |session| get(session, &args)),
        EtpCommand::SupportedTypes { server, args } => {
            one_shot(&server, |session| supported_types(session, &args))
        }
        EtpCommand::Array { server, args } => one_shot(&server, |session| arrays(session, &args)),
        EtpCommand::Prefetch { server, args } => one_shot(&server, |session| prefetch(session, &args)),
        EtpCommand::DownloadEpc { server, args } => one_shot(&server, |session| download_epc(session, &args)),
        EtpCommand::Download { server, args } => {
            let mut session = None;
            let complete = download_to(&server, &mut session, &args);
            if let Some(open) = session {
                let _ = open.close("done");
            }
            Ok(if complete? {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            })
        }
        EtpCommand::CreateDataspace { server, args } => {
            one_shot_writing(&server, |session| create_dataspace(session, &args))
        }
        EtpCommand::DeleteDataspace { server, dataspace } => {
            one_shot_writing(&server, |session| delete_dataspace(session, &dataspace))
        }
        EtpCommand::Push { server, args } => {
            let args = PushArgs {
                json: args.json || server.rest,
                ..args
            };
            check_resume_session(&args, server.rest)?;
            if args.plan {
                Ok(if plan_push(&args)? {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::FAILURE
                })
            } else if args.reconnect > 0 {
                push_epc_reconnecting(&server, &args)
            } else {
                one_shot_writing(&server, |session| push_epc(session, &args))
            }
        }
        EtpCommand::PutParts { server, args } => {
            parts::refuse_rest(server.rest)?;
            one_shot_writing(&server, |session| parts::put(session, &args))
        }
        EtpCommand::GetParts { server, args } => {
            parts::refuse_rest(server.rest)?;
            one_shot(&server, |session| parts::get(session, &args))
        }
        EtpCommand::DeleteParts { server, args } => {
            parts::refuse_rest(server.rest)?;
            one_shot_writing(&server, |session| parts::delete(session, &args))
        }
        EtpCommand::ReplaceParts { server, args } => {
            parts::refuse_rest(server.rest)?;
            one_shot_writing(&server, |session| parts::replace(session, &args))
        }
        EtpCommand::WatchParts { server, args } => {
            parts::refuse_rest(server.rest)?;
            one_shot(&server, |session| parts::watch(session, &args))
        }
        EtpCommand::PartsChanges { server, args } => {
            parts::refuse_rest(server.rest)?;
            one_shot(&server, |session| parts::changes(session, &args))
        }
        EtpCommand::Shell(server) => shell(server, yes),
        EtpCommand::Catalog { command } => catalog_cli::run_catalog(command),
        EtpCommand::Servers { command } => catalog_cli::run_servers(command),
        EtpCommand::Named(words) => Err(catalog_cli::unknown(&words)),
    };
    catalog_cli::finish_save(plan, &outcome)?;
    outcome
}

/// The server a command talks to, if it talks to one.
fn server_of(command: &EtpCommand) -> Option<&Server> {
    match command {
        EtpCommand::Probe(server)
        | EtpCommand::Connect(server)
        | EtpCommand::Dataspaces(server)
        | EtpCommand::Shell(server) => Some(server),
        EtpCommand::Resources { server, .. }
        | EtpCommand::Get { server, .. }
        | EtpCommand::SupportedTypes { server, .. }
        | EtpCommand::Array { server, .. }
        | EtpCommand::Prefetch { server, .. }
        | EtpCommand::DownloadEpc { server, .. }
        | EtpCommand::Download { server, .. }
        | EtpCommand::CreateDataspace { server, .. }
        | EtpCommand::DeleteDataspace { server, .. }
        | EtpCommand::Push { server, .. }
        | EtpCommand::PutParts { server, .. }
        | EtpCommand::GetParts { server, .. }
        | EtpCommand::DeleteParts { server, .. }
        | EtpCommand::ReplaceParts { server, .. }
        | EtpCommand::WatchParts { server, .. }
        | EtpCommand::PartsChanges { server, .. } => Some(server),
        #[cfg(feature = "mcp")]
        EtpCommand::Mcp(args) => Some(&args.server),
        EtpCommand::Catalog { .. } | EtpCommand::Servers { .. } | EtpCommand::Named(_) => None,
    }
}

/// The name of a command that writes to the server.
fn writing_name(command: &EtpCommand) -> Option<&'static str> {
    match command {
        EtpCommand::CreateDataspace { .. } => Some("create-dataspace"),
        EtpCommand::DeleteDataspace { .. } => Some("delete-dataspace"),
        // `--plan` sends nothing: no confirmation to ask.
        EtpCommand::Push { args, .. } if args.plan => None,
        EtpCommand::Push { .. } => Some("push"),
        EtpCommand::PutParts { .. } => Some("put-parts"),
        EtpCommand::DeleteParts { .. } => Some("delete-parts"),
        EtpCommand::ReplaceParts { .. } => Some("replace-parts"),
        _ => None,
    }
}

/// The command line, with a catalogue server (`retp azure`, `--server azure`, `@azure`)
/// turned into the URL and options clap parses.
pub fn expanded_args() -> Result<Vec<OsString>> {
    catalog_cli::expand_args()
}

/// [`one_shot`], on a session whose offer says it writes.
fn one_shot_writing(server: &Server, work: impl FnOnce(&mut Session) -> Result<bool>) -> Result<ExitCode> {
    let mut session = server.open_for(true)?;
    let complete = work(&mut session);
    said_acknowledgements(&mut session);
    let complete = complete?;
    session.close("done")?;
    Ok(if complete {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

/// One `customData` value from the command line: `a,b` is a list of strings,
/// anything else one string. An OSDU store reads its owners as a list.
fn create_dataspace(session: &mut Session, args: &DataspaceArgs) -> Result<bool> {
    let uri = dataspace_uri(&args.dataspace);
    let path = uri
        .strip_prefix("eml:///dataspace('")
        .and_then(|rest| rest.strip_suffix("')"))
        .unwrap_or(&args.dataspace)
        .to_string();
    let mut custom_data = std::collections::BTreeMap::new();
    for entry in &args.custom {
        let (key, value) = entry
            .split_once('=')
            .ok_or_else(|| anyhow::anyhow!("--custom takes KEY=VALUE, not `{entry}`"))?;
        custom_data.insert(key.to_string(), retp_client::custom_data_value(value));
    }
    let space = Dataspace {
        uri: uri.clone(),
        path,
        custom_data,
        ..Default::default()
    };
    let answers = put_dataspaces(session, std::slice::from_ref(&space))?;
    let mut complete = true;
    for (uri, answer) in &answers {
        match answer {
            Ok(said) => println!("created	{said}"),
            Err(why) => {
                eprintln!("refused	{uri}	{} ({})", why.message, why.code);
                complete = false;
            }
        }
    }
    Ok(complete)
}

fn delete_dataspace(session: &mut Session, dataspace: &str) -> Result<bool> {
    let uri = dataspace_uri(dataspace);
    let answers = delete_dataspaces(session, std::slice::from_ref(&uri))?;
    let mut complete = true;
    for (uri, answer) in &answers {
        match answer {
            Ok(said) => println!("deleted	{said}"),
            Err(why) => {
                eprintln!("refused	{uri}	{} ({})", why.message, why.code);
                complete = false;
            }
        }
    }
    Ok(complete)
}

/// What `push` reads before any session: the package, and the URIs `--only`
/// names in it.
struct PushSource {
    registry: std::sync::Arc<energyml_core::registry::Registry>,
    store: energyml_storage::EpcStore,
    only: Option<Vec<String>>,
}

impl PushSource {
    fn open(args: &PushArgs) -> Result<Self> {
        let registry = std::sync::Arc::new(energyml_schemas::all());
        let store = energyml_storage::EpcStore::open(&args.epc, registry.clone())
            .with_context(|| format!("opening {}", args.epc.display()))?;
        // `--only`: URIs or uuids, matched against the package's own URIs by the
        // library (`push::chosen`).
        let only: Option<Vec<String>> = if args.only.is_empty() {
            None
        } else {
            Some(
                retp_client::blocking(energyml_etp_store::push::chosen(&store, &args.only))
                    .map_err(|why| anyhow::anyhow!("{why} ({})", args.epc.display()))?,
            )
        };
        Ok(PushSource {
            registry,
            store,
            only,
        })
    }

    /// The library's options, from the flags of the same names.
    fn options<'a>(&'a self, args: &'a PushArgs) -> energyml_etp_store::push::Options<'a> {
        push_options(args, &self.registry, self.only.as_deref())
    }
}

/// The library's options, from the flags of the same names - a conversion,
/// no decision.
fn push_options<'a>(
    args: &'a PushArgs,
    registry: &'a energyml_core::registry::Registry,
    only: Option<&'a [String]>,
) -> energyml_etp_store::push::Options<'a> {
    use energyml_etp_store::push::{Budget, Options, Split, WellKnown, WriteFormat};
    use retp_client::arrays::Grouping;
    let mut budget = Budget::default();
    if let Some(objects) = args.objects {
        budget.objects = objects;
    }
    if let Some(bytes) = args.bytes {
        budget.bytes = bytes;
    }
    Options {
        budget,
        format: if args.json {
            WriteFormat::Json
        } else {
            WriteFormat::Xml
        },
        well_known: if args.well_known {
            WellKnown::Push(registry)
        } else {
            WellKnown::Leave
        },
        only,
        grouping: if args.one_by_one {
            Grouping::OneByOne
        } else {
            Grouping::Together
        },
        // An EPC knows no `storeLastWrite`: nothing to compare the store
        // against, so nothing is checked - the front end, which took its objects
        // from the server, is the one that checks.
        expected: None,
        overwrite: false,
        skip_present: args.skip_present,
        journal: args.journal.as_deref(),
        split: match args.split {
            None => Split::Off,
            Some(SplitArg::Halve) => Split::Halve,
            Some(SplitArg::Single) => Split::Single,
        },
        split_limit: args.split_limit,
        strip_obj_prefix_fallback: args.strip_obj_prefix_fallback,
    }
}

/// An EPC into a dataspace over one session: `energyml_etp_store::push`,
/// with the package as the source. The exit code says whether everything
/// went. `--reconnect` opens sessions of its own, which a shell keeps for
/// itself: refused here, by name.
fn push_epc(session: &mut Session, args: &PushArgs) -> Result<bool> {
    check_resume_session(args, session.is_rest())?;
    if args.plan {
        return plan_push(args);
    }
    if args.reconnect > 0 {
        anyhow::bail!(
            "--reconnect opens new sessions, and the shell keeps its own: run `retp push` on its own line, or push again with --journal"
        );
    }
    let source = PushSource::open(args)?;
    let options = source.options(args);
    let report = retp_client::blocking(energyml_etp_store::push::push(
        session,
        &source.store,
        &args.dataspace,
        &options,
        said_push_progress,
    ))?;
    Ok(said_push_report(&report))
}

/// `push --plan`: what the push would send, without a session -
/// `energyml_etp_store::push::dry_run`, printed. Whether nothing is left out,
/// as a push says it.
fn plan_push(args: &PushArgs) -> Result<bool> {
    let source = PushSource::open(args)?;
    let options = source.options(args);
    let plan = retp_client::blocking(energyml_etp_store::push::dry_run(
        &source.store,
        &args.dataspace,
        &options,
    ))
    .map_err(|why| anyhow::anyhow!("{why} ({})", args.epc.display()))?;
    Ok(said_plan(&plan))
}

/// The plan, printed as a push's report prints its islands; whether nothing
/// is left out.
fn said_plan(plan: &energyml_etp_store::push::Plan) -> bool {
    for (rank, island) in plan.islands.iter().enumerate() {
        let cycles = island.cycles();
        println!(
            "island {}	planned	{} object(s), {} array(s), {} bytes, {} cycle(s)",
            rank + 1,
            island.uris.len(),
            island.arrays,
            island.bytes,
            cycles.len()
        );
        for (uri, there) in island.uris.iter().zip(plan.destinations_of(island)) {
            println!("\t{uri}\t{there}");
        }
        for cycle in cycles {
            println!("\tcycle\t{}", cycle.join(" "));
        }
    }
    for skipped in &plan.skipped {
        eprintln!("skipped: {}: the journal says it committed", skipped.uri);
    }
    for said in &plan.left_out {
        eprintln!("left out: {said}");
    }
    for (from, to) in &plan.dangling {
        eprintln!("leaves the package: {from} -> {to}");
    }
    let objects: usize = plan.islands.iter().map(|island| island.uris.len()).sum();
    println!(
        "plan: {} island(s), {objects} object(s) into {}; nothing was sent",
        plan.islands.len(),
        plan.dataspace
    );
    plan.left_out.is_empty()
}

/// `--resume-session` qualifies `--reconnect`: alone, or over REST, it would
/// mean nothing, and is refused by name.
fn check_resume_session(args: &PushArgs, rest: bool) -> Result<()> {
    if !args.resume_session {
        return Ok(());
    }
    if args.reconnect == 0 {
        anyhow::bail!(
            "--resume-session asks the server for the lost session when the push reconnects: give --reconnect N too"
        );
    }
    if rest {
        anyhow::bail!("--resume-session means nothing over REST: there is no session to ask back");
    }
    Ok(())
}

/// What opens the sessions of a push that reconnects: the library's
/// `native::Resuming`, which asks the server for the lost session first when
/// `--resume-session` says so - a conversion, no decision.
fn push_connector<'a>(
    server: &'a Server,
    args: &PushArgs,
) -> Resuming<impl FnMut() -> Result<Session> + 'a, impl FnMut(Resumable) -> Result<Session> + 'a> {
    Resuming {
        open: || server.open_for(true),
        resume: |lost| server.open_resuming(true, lost),
        ask: args.resume_session,
    }
}

/// `push` on its own line with `--reconnect`: `push_resumable` opens a new
/// session when the connection falls, the whole way, with the login of the
/// command line - a token obtained again when the line names how - or, with
/// `--resume-session`, first asks the server for the lost session.
fn push_epc_reconnecting(server: &Server, args: &PushArgs) -> Result<ExitCode> {
    use energyml_etp_store::push::{push_resumable, reconnecting};
    let pause = std::time::Duration::try_from_secs_f64(args.reconnect_pause)
        .map_err(|why| anyhow::anyhow!("--reconnect-pause {} is not a pause: {why}", args.reconnect_pause))?;
    let source = PushSource::open(args)?;
    let options = source.options(args);
    let mut connector = push_connector(server, args);
    let mut session = None;
    let report = push_resumable(
        &mut connector,
        &mut session,
        &source.store,
        &args.dataspace,
        &options,
        &reconnecting(args.reconnect, pause),
        |event| match event {
            RunEvent::Progress(progress) => said_push_progress(progress),
            RunEvent::Setback(Setback::Reconnecting {
                step,
                attempt,
                max,
                pause,
                why,
            }) => eprintln!(
                "{step}: {why} - a new session in {} s (failure {attempt} of {max})",
                pause.as_secs_f64()
            ),
            RunEvent::Setback(Setback::Halved { step }) => {
                eprintln!("the connection keeps falling on one island: halved, now {step}")
            }
            RunEvent::Setback(Setback::Reopened { resumed, refused, .. }) => {
                if let Some(why) = refused {
                    eprintln!("the server would not take the session back ({why})");
                }
                if resumed {
                    eprintln!("the server took the lost session back; the island goes again, whole")
                } else {
                    eprintln!("a new session, from the probe; the island goes again, whole")
                }
            }
        },
    );
    if let Some(mut open) = session {
        said_acknowledgements(&mut open);
        let _ = open.close("done");
    }
    Ok(if said_push_report(&report?) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

fn said_push_progress(event: energyml_etp_store::push::Progress) {
    use energyml_etp_store::push::Progress as PushProgress;
    match event {
        PushProgress::Planned { islands, objects } => {
            eprintln!("plan	{islands} island(s), {objects} object(s)")
        }
        PushProgress::Sent { island, of } => eprintln!("sent	island {}/{of}", island + 1),
        PushProgress::Split { island, into } => eprintln!("split	island {} into {into}", island + 1),
    }
}

/// The report of a push, printed; whether everything went.
fn said_push_report(report: &energyml_etp_store::push::Report) -> bool {
    use energyml_etp_store::push::{SkipReason, Stop};
    for (rank, island) in report.islands.iter().enumerate() {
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
        println!(
            "island {}	{}	{} object(s), {} array(s), {} bytes",
            rank + 1,
            state,
            island.uris.len(),
            island.arrays,
            island.bytes
        );
        for uri in &island.uris {
            println!("	{uri}");
        }
    }
    for skipped in &report.skipped {
        let why = match skipped.why {
            SkipReason::Present => "the dataspace holds it already",
            SkipReason::Journal => "the journal says it committed",
        };
        eprintln!("skipped: {}: {why}", skipped.uri);
    }
    for split in &report.splits {
        eprintln!(
            "split: island {} ({} object(s)) into {}: {}",
            split.island + 1,
            split.uris.len(),
            split.into,
            split.why
        );
    }
    if report.reconnections > 0 {
        eprintln!(
            "{} new session(s) after the connection fell",
            report.reconnections
        );
    }
    for (rank, came) in report.reopened.iter().enumerate() {
        match came {
            Came::Resumed => eprintln!(
                "reconnection {}: resumed, the server gave the lost session back",
                rank + 1
            ),
            Came::Fresh { refused: Some(why) } => eprintln!(
                "reconnection {}: a new session, the lost one was not given back: {why}",
                rank + 1
            ),
            Came::Fresh { refused: None } => eprintln!("reconnection {}: a new session", rank + 1),
        }
    }
    if report.without_transactions {
        eprintln!(
            "warning: the session agreed no Transaction (18): each island went as plain puts, and a refused island may be partly there"
        );
    }
    for warning in &report.warnings {
        eprintln!("warning: {}: {}", warning.name, warning.message);
    }
    for said in &report.left_out {
        eprintln!("left out: {said}");
    }
    for (from, to) in &report.dangling {
        eprintln!("leaves the package: {from} -> {to}");
    }
    if let Some(stopped) = &report.stopped {
        match &stopped.why {
            Stop::Refused(why) => match stopped.said.as_ref().and_then(|said| said.code) {
                Some(code) => eprintln!(
                    "stopped at island {}: refused (ETP error {code}): {why}",
                    stopped.island + 1
                ),
                None => eprintln!("stopped at island {}: refused: {why}", stopped.island + 1),
            },
            Stop::Failed(why) => eprintln!(
                "stopped at island {}: {why} (the island's outcome is unknown)",
                stopped.island + 1
            ),
            Stop::GaveUp { attempts, last } => eprintln!(
                "stopped at island {}: the connection fell {attempts} time(s) in a row, and the push gave up: {last} (the island's outcome is unknown)",
                stopped.island + 1
            ),
            Stop::Journal(why) => eprintln!("stopped at island {}: the journal: {why}", stopped.island + 1),
        }
    }
    // What the store's words name, when a known server is documented to use
    // them (`push::Cause`), and the references that may be missing.
    if let Some(diagnosis) = report.diagnosis()
        && let Some(cause) = &diagnosis.cause
        && *cause != energyml_etp_store::push::Cause::Unknown
    {
        eprintln!("cause: {}", said_cause(cause));
        if let energyml_etp_store::push::Cause::MissingReference { named, more, .. } = cause {
            for one in named {
                eprintln!(
                    "missing (named by the server): {}({}) -> {}({}) using {}",
                    one.from_type, one.from_uuid, one.to_type, one.to_uuid, one.xpath
                );
            }
            if *more > 0 {
                eprintln!("missing (named by the server): ... and {more} more it did not name");
            }
        }
        for (from, to) in &diagnosis.candidates {
            eprintln!("may be missing (deduced here, the server names none): {from} -> {to}");
        }
    }
    for refused in &report.refusals {
        let what = match &refused.array {
            Some(path) => format!("{} {path}", refused.uri),
            None => refused.uri.clone(),
        };
        match refused.code {
            Some(code) => eprintln!("refused: {what}: {} ({code})", refused.message),
            None => eprintln!("refused: {what}: {}", refused.message),
        }
    }
    if report.skipped.is_empty() {
        println!("{} of {} island(s) committed", report.sent, report.islands.len());
    } else {
        println!(
            "{} of {} island(s) committed, {} object(s) there already",
            report.sent,
            report.islands.len(),
            report.skipped.len()
        );
    }
    report.stopped.is_none() && report.left_out.is_empty()
}

/// A cause in words, its name first.
fn said_cause(cause: &energyml_etp_store::push::Cause) -> String {
    use energyml_etp_store::push::Cause;
    match cause {
        Cause::MissingReference {
            count, space: None, ..
        } => format!("{} ({count})", cause.name()),
        Cause::MissingReference {
            count,
            space: Some(space),
            ..
        } => format!("{} ({count}, in space {space})", cause.name()),
        Cause::OrphanReference { count } | Cause::MissingArray { count } | Cause::OrphanArray { count } => {
            format!("{} ({count})", cause.name())
        }
        Cause::MissingArrayContainer { containers } => format!("{} ({containers})", cause.name()),
        Cause::Unknown => cause.name().to_string(),
    }
}

/// Open a session, do one thing, close it: the exit code says whether the
/// thing was done in full.
fn one_shot(server: &Server, work: impl FnOnce(&mut Session) -> Result<bool>) -> Result<ExitCode> {
    let mut session = server.open()?;
    let complete = work(&mut session);
    said_acknowledgements(&mut session);
    let complete = complete?;
    session.close("done")?;
    Ok(if complete {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

/// Run one command of a shell in `session`. Reads only, so far: running one
/// again after a lost connection is harmless.
/// What a shell keeps for its subscriptions between commands.
struct Notifying {
    subscriptions: notify::Subscriptions,
    /// Where what arrives for the console goes: above the prompt with the
    /// line editor, on stdout without it.
    console: std::sync::Arc<dyn retp_client::live::Destination>,
}

fn perform(
    session: &mut Session,
    command: &InSession,
    types: &[String],
    notifying: &mut Notifying,
) -> Result<()> {
    match command {
        InSession::Info => info(session),
        InSession::Ping => ping(session)?,
        InSession::Dataspaces => {
            dataspaces(session)?;
        }
        InSession::Resources(args) => {
            resources(session, args, types)?;
        }
        InSession::Get(args) => {
            get(session, args)?;
        }
        InSession::SupportedTypes(args) => {
            supported_types(session, args)?;
        }
        InSession::Array(args) => {
            arrays(session, args)?;
        }
        InSession::Prefetch(args) => {
            prefetch(session, args)?;
        }
        InSession::DownloadEpc(args) => {
            download_epc(session, args)?;
        }
        InSession::CreateDataspace(args) => {
            create_dataspace(session, args)?;
        }
        InSession::DeleteDataspace { dataspace } => {
            delete_dataspace(session, dataspace)?;
        }
        InSession::Push(args) => {
            push_epc(session, args)?;
        }
        InSession::Watch(args) => watch(session, args)?,
        InSession::Unwatch { uuid } => unwatch(session, uuid)?,
        InSession::Notifications { wait } => said_notifications(session, *wait)?,
        InSession::ChangesSince(args) => changes_since_cmd(session, args)?,
        InSession::Channels { uris } => channels(session, uris)?,
        InSession::SubscribeChannels { ids, changes } => subscribe_channels_cmd(session, ids, *changes)?,
        InSession::UnsubscribeChannels { ids } => unsubscribe_channels_cmd(session, ids)?,
        InSession::ChannelData { wait } => said_channel_data(session, *wait)?,
        InSession::Streaming { state } => streaming(session, state == "on")?,
        InSession::Subscribe(args) => notify::subscribe(
            session,
            args,
            &mut notifying.subscriptions,
            notifying.console.clone(),
        )?,
        InSession::Subscriptions => notify::subscriptions(session, &notifying.subscriptions),
        InSession::Unsubscribe(args) => notify::unsubscribe(session, args, &mut notifying.subscriptions)?,
        InSession::Download(_) => unreachable!("handled by the shell: it may open new sessions"),
        InSession::Verbose { .. }
        | InSession::Ack { .. }
        | InSession::Reconnect
        | InSession::Connect { .. }
        | InSession::Exit => {
            unreachable!("handled by the shell")
        }
    }
    Ok(())
}

/// Whether a command may be run again on a new session after the connection
/// fell.
///
/// **Only what is idempotent**: a read asked twice costs a round
/// trip, and a write replayed writes twice. An interrupted write is of
/// *unknown* outcome - the store may have committed it and lost the answer -
/// so the shell reports it and the person decides, which is the one thing a
/// shell must not do on its own.
fn replays(command: &InSession) -> bool {
    !matches!(
        command,
        InSession::Push(_) | InSession::CreateDataspace(_) | InSession::DeleteDataspace { .. }
    )
}

/// Say what a session opened after a cut can still catch up on.
///
/// The watermark of the old session against what the new one says the server
/// keeps: either the time to ask changes from - printed as the argument
/// `changes-since` takes - or the news that it is too late and the dataspace
/// must be read again (§26.6.3).
fn said_catch_up(fresh: &Session, kept: Option<&retp_proto::continuity::Continuity>) {
    use retp_client::Caller;
    use retp_client::rest::iso;
    let Some(kept) = kept else {
        eprintln!("a new session is open");
        return;
    };
    match kept.window(Caller::watermark(fresh).unwrap_or(kept.watermark)) {
        Ok(since) => eprintln!(
            "a new session is open; what changed since {} can still be asked for - `changes-since <dataspace> {}`",
            iso(since),
            iso(since)
        ),
        Err(gone) => eprintln!(
            "a new session is open, and the catch-up window is gone: the server was last heard at {}, and it keeps changes from {} on - read the dataspace again rather than ask what changed",
            iso(gone.watermark),
            iso(gone.oldest_kept)
        ),
    }
}

/// Split a shell line into words: whitespace separates, a double-quoted run
/// is one word. **Single quotes are kept as they are**, because ETP's URIs
/// carry them - `eml:///dataspace('demo')` is one word, unquoted.
fn split_line(line: &str) -> Result<Vec<String>, String> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut started = false;
    let mut quoted = false;
    for c in line.chars() {
        match c {
            '"' => {
                quoted = !quoted;
                started = true;
            }
            c if c.is_whitespace() && !quoted => {
                if started {
                    words.push(std::mem::take(&mut word));
                    started = false;
                }
            }
            c => {
                word.push(c);
                started = true;
            }
        }
    }
    if quoted {
        return Err("a double quote is not closed".into());
    }
    if started {
        words.push(word);
    }
    Ok(words)
}

/// Print the acknowledgements the session heard.
fn said_acknowledgements(session: &mut Session) {
    for ack in session.acknowledgements() {
        eprintln!(
            "acknowledged: {} #{} after {} ms",
            ack.name,
            ack.message_id,
            ack.after.as_millis()
        );
    }
}

/// One session, many commands. A lost connection is said, a new session is
/// opened - login included - and the command runs again, once: every command
/// here is a read.
fn shell(mut server: Server, yes: bool) -> Result<ExitCode> {
    // A shell may write: its offer says so from the start, so that a `push`
    // typed later does not find a session that announced reads only.
    let interactive = std::io::stdin().is_terminal();
    // The keyboard is read by the line editor (feature `editor`) or on a
    // thread of its own; the session needs nobody meanwhile: a live session
    // listens, keeps itself alive and pushes what arrives on its own task.
    let mut input = editor::Input::new(interactive, history_file(&server));
    let mut notifying = Notifying {
        subscriptions: notify::Subscriptions::new(),
        console: input.console(),
    };
    let mut session = Some(server.open_live(true)?);
    if let Some(open) = session.as_ref() {
        heard_by_the_console(open, &notifying);
    }
    // Survives a reconnection: the new session asks as the old one did.
    let acknowledging = AtomicBool::new(server.ack);
    if interactive {
        info(session.as_mut().expect("just opened"));
        eprintln!(
            "commands: dataspaces, resources, get, supported-types, array, download, subscribe, subscriptions, \
             unsubscribe, info, ping, ack, verbose, reconnect, connect, exit - `help <command>` for its options"
        );
    }
    while let Some(line) = input.read_line(&if interactive {
        catalog_cli::prompt(&server)
    } else {
        String::new()
    }) {
        let line = line?;
        if line.trim_start().starts_with('#') {
            continue;
        }
        let words = match split_line(&line) {
            Ok(words) if words.is_empty() => continue,
            Ok(words) => words,
            Err(why) => {
                eprintln!("error: {why}");
                continue;
            }
        };
        let command = match Line::try_parse_from(&words) {
            Ok(line) => line.command,
            Err(error) => {
                // `help` lands here too, as clap's way of saying it.
                let _ = error.print();
                continue;
            }
        };
        match &command {
            InSession::Exit => break,
            InSession::Verbose { state } => {
                let on = state
                    .as_deref()
                    .map_or(!VERBOSE.load(Ordering::Relaxed), |s| s == "on");
                VERBOSE.store(on, Ordering::Relaxed);
                eprintln!("verbose {}", if on { "on" } else { "off" });
                continue;
            }
            InSession::Ack { state } => {
                let open = session.as_mut();
                let now = open.as_ref().is_some_and(|s| s.asks_acknowledge());
                let on = state.as_deref().map_or(!now, |s| s == "on");
                acknowledging.store(on, Ordering::Relaxed);
                if let Some(open) = open
                    && let Err(error) = open.ask_acknowledge(on)
                {
                    acknowledging.store(false, Ordering::Relaxed);
                    eprintln!("error: {error}");
                    continue;
                }
                eprintln!("acknowledgements {}", if on { "asked" } else { "not asked" });
                continue;
            }
            InSession::Reconnect => {
                if let Some(old) = session.take() {
                    let _ = old.close("retp shell: reconnecting");
                }
            }
            InSession::Connect { name } => {
                // The new session is opened before the old one is closed: a refusal leaves the
                // shell where it was.
                let opened = catalog_cli::server_named(name)
                    .and_then(|next| next.open_live(true).map(|fresh| (next, fresh)));
                match opened {
                    Ok((next, mut fresh)) => {
                        if let Some(old) = session.take() {
                            let _ = old.close("retp shell: changing server");
                        }
                        if !notifying.subscriptions.is_empty() {
                            eprintln!(
                                "the {} subscription(s) of the old session ended with it: subscribe again",
                                notifying.subscriptions.len()
                            );
                            notifying.subscriptions.clear();
                        }
                        heard_by_the_console(&fresh, &notifying);
                        let _ = fresh.ask_acknowledge(acknowledging.load(Ordering::Relaxed));
                        server = next;
                        session = Some(fresh);
                        if interactive && let Some(open) = session.as_mut() {
                            info(open);
                        }
                    }
                    Err(error) => eprintln!("error: {error:#}"),
                }
                continue;
            }
            InSession::Download(args) => {
                // The download reconnects by itself, and leaves its last
                // session to the shell.
                if let Err(error) = download_to(&server, &mut session, args) {
                    eprintln!("error: {error:#}");
                }
                if let Some(open) = session.as_mut() {
                    said_acknowledgements(open);
                }
                continue;
            }
            _ => {}
        }
        // A write to a protected catalogue server: only `--yes` confirms in a shell, whose
        // input is the command stream.
        if !replays(&command) {
            let what = match &command {
                InSession::Push(_) => "push",
                InSession::CreateDataspace(_) => "create-dataspace",
                _ => "delete-dataspace",
            };
            if let Err(error) = catalog_cli::guard_write(&server, what, yes, false) {
                eprintln!("error: {error:#}");
                continue;
            }
        }
        // What this session knows, kept **before** the command that may cost
        // it: once the socket is gone its watermark cannot be read any more.
        let kept = session.as_ref().and_then(retp_client::resume::kept_of);
        for attempt in 0..2 {
            if session.is_none() {
                match server.open_live(true) {
                    Ok(mut fresh) => {
                        said_catch_up(&fresh, kept.as_ref());
                        if !notifying.subscriptions.is_empty() {
                            eprintln!(
                                "the {} subscription(s) of the old session ended with it: subscribe again",
                                notifying.subscriptions.len()
                            );
                            notifying.subscriptions.clear();
                        }
                        heard_by_the_console(&fresh, &notifying);
                        let _ = fresh.ask_acknowledge(acknowledging.load(Ordering::Relaxed));
                        session = Some(fresh);
                    }
                    Err(error) => {
                        eprintln!("error: {error:#}");
                        break;
                    }
                }
            }
            if matches!(command, InSession::Reconnect) {
                break;
            }
            let open = session.as_mut().expect("opened above");
            let done = perform(open, &command, &server.types, &mut notifying);
            said_acknowledgements(open);
            match done {
                Ok(()) => break,
                Err(error) => {
                    eprintln!("error: {error:#}");
                    let lost = error
                        .downcast_ref::<ClientError>()
                        .is_some_and(ClientError::is_connection_lost);
                    if !lost {
                        break;
                    }
                    session = None;
                    if attempt == 0 {
                        if !replays(&command) {
                            eprintln!(
                                "the connection is lost during a write: its outcome is unknown, and it is not run again - read the dataspace and decide what to send"
                            );
                            break;
                        }
                        eprintln!("the connection is lost: opening a new session to run the command again");
                    }
                }
            }
        }
    }
    if let Some(open) = session {
        open.close("retp shell: done")?;
    }
    Ok(ExitCode::SUCCESS)
}

/// Where the shell keeps the history of its line editor: the server's own `state/history` for a
/// catalogue server (the one it was started on), `~/.retp_history` otherwise.
fn history_file(server: &Server) -> Option<PathBuf> {
    catalog_cli::history_path(server).or_else(|| {
        std::env::var_os("HOME")
            .or_else(|| std::env::var_os("USERPROFILE"))
            .map(|home| PathBuf::from(home).join(".retp_history"))
    })
}

/// What the session itself says - a fault, the authorization running out, the
/// session closed - goes to the console as it happens, on a live session.
fn heard_by_the_console(session: &Session, notifying: &Notifying) {
    if let native::Remote::Live(live) = session {
        live.route(retp_client::live::Filter::Session, notifying.console.clone());
    }
}

fn dataspaces(session: &mut Session) -> Result<bool> {
    let list = list_dataspaces(session)?;
    for dataspace in &list.items {
        println!("{}\t{}", dataspace.uri, dataspace.path);
    }
    Ok(counted(list.items.len(), list.ended_by))
}

/// `--active-status`.
#[derive(Clone, Copy, Debug, clap::ValueEnum)]
enum ActiveStatus {
    Active,
    Inactive,
}

impl ActiveStatus {
    fn kind(self) -> retp_types::datatypes::object::ActiveStatusKind {
        match self {
            ActiveStatus::Active => retp_types::datatypes::object::ActiveStatusKind::Active,
            ActiveStatus::Inactive => retp_types::datatypes::object::ActiveStatusKind::Inactive,
        }
    }
}

fn resources(session: &mut Session, args: &ResourcesArgs, types: &[String]) -> Result<bool> {
    let query = ResourceQuery {
        uri: dataspace_uri(&args.uri),
        depth: args.depth,
        scope: args.scope.kind(),
        data_object_types: if args.only.is_empty() {
            types.to_vec()
        } else {
            args.only.clone()
        },
        include_edges: args.edges,
        count_objects: args.count,
        active_status: args.active_status.map(ActiveStatus::kind),
    };
    let list = list_resources(session, &query)?;
    for resource in &list.resources {
        let count = |n: Option<i32>| n.map_or_else(|| "-".to_string(), |n| n.to_string());
        if args.count {
            println!(
                "{}\t{}\tsources {}\ttargets {}",
                resource.uri,
                resource.name,
                count(resource.source_count),
                count(resource.target_count)
            );
        } else {
            println!("{}\t{}", resource.uri, resource.name);
        }
    }
    for edge in &list.edges {
        println!(
            "edge\t{}\t→ {}\t{:?}",
            edge.source_uri, edge.target_uri, edge.relationship_kind
        );
    }
    if args.edges {
        eprintln!("{} edge(s)", list.edges.len());
    }
    Ok(counted(list.resources.len(), list.ended_by))
}

fn supported_types(session: &mut Session, args: &SupportedTypesArgs) -> Result<bool> {
    let list = list_supported_types(
        session,
        &dataspace_uri(&args.uri),
        args.scope.kind(),
        args.count,
        args.empty,
    )?;
    for supported in &list.items {
        match supported.object_count {
            Some(count) => println!("{}\t{count}", supported.data_object_type),
            None => println!("{}", supported.data_object_type),
        }
    }
    Ok(counted(list.items.len(), list.ended_by))
}

/// A dataspace into a directory, reconnecting when the connection is lost:
/// `session` is used if open, and the last one is left there.
fn download_to(server: &Server, session: &mut Option<Session>, args: &DownloadArgs) -> Result<bool> {
    let job = Download {
        dataspace: dataspace_uri(&args.dataspace),
        directory: args.out.clone(),
        data_object_types: args.only.clone(),
        format: args.format.name().to_string(),
        batch: args.batch,
        overwrite: args.overwrite,
    };
    let retry = Retry {
        max_retries: args.retries.max(1),
        ..Retry::default()
    };
    let terminal = std::io::stderr().is_terminal();
    let mut connector = Reopen(|| server.open());
    let outcome = download_resumable(&mut connector, session, &job, &retry, |event| match event {
        RunEvent::Progress(Progress::Listed {
            objects,
            already_there,
        }) => {
            eprintln!("{objects} object(s) listed, {already_there} already there");
        }
        RunEvent::Progress(Progress::Batch { done, total }) if terminal => {
            eprint!("\rdownloaded {done}/{total}");
            if done == total {
                eprintln!();
            }
        }
        RunEvent::Progress(Progress::Batch { done, total }) => eprintln!("downloaded {done}/{total}"),
        RunEvent::Setback(Setback::Reconnecting {
            step,
            attempt,
            max,
            pause,
            why,
        }) => eprintln!(
            "\n{step}: {why} - a new session in {} s (failure {attempt} of {max})",
            pause.as_secs()
        ),
        RunEvent::Setback(Setback::Halved { step }) => {
            eprintln!("asking for fewer objects at a time: {step}")
        }
        RunEvent::Setback(Setback::Reopened {
            resumed,
            refused,
            since,
            too_late,
        }) => {
            let how = if resumed {
                "the server took the lost session back"
            } else {
                "a new session, from the probe"
            };
            if let Some(why) = refused {
                eprintln!("the server would not take the session back ({why})");
            }
            match (since, too_late) {
                (_, true) => eprintln!(
                    "{how}; the catch-up window is gone - what was downloaded is still there, and what changed since cannot be listed"
                ),
                (Some(since), _) => eprintln!(
                    "{how}; changes since {} can still be asked for",
                    retp_client::rest::iso(since)
                ),
                (None, _) => eprintln!("{how}"),
            }
        }
    });
    let (report, stopped) = match outcome {
        Ok(report) => (report, None),
        Err(stopped) => (stopped.report.clone(), Some(stopped)),
    };
    for (uri, error) in &report.failed {
        eprintln!("{uri}\terror {}: {}", error.code, error.message);
    }
    for uri in &report.unnamed {
        eprintln!("{uri}\tnames no object: no file");
    }
    if let Some(error) = &report.listing_cut_short {
        eprintln!(
            "the listing was cut short: error {}: {}",
            error.code, error.message
        );
    }
    eprintln!(
        "{} written, {} already there, {} failed, into {}",
        report.written,
        report.already_there,
        report.failed.len(),
        args.out.display()
    );
    match stopped {
        Some(stopped) => Err(anyhow::anyhow!(
            "{} - run the same command again to go on from the files written",
            stopped.why
        )),
        None => Ok(report.complete()),
    }
}

/// A message size for a session where no end said one: DataArray's budget
/// falls back on it.
const DEFAULT_MESSAGE: u64 = 16 * 1024 * 1024;

fn arrays(session: &mut Session, args: &ArrayArgs) -> Result<bool> {
    let ids: Vec<DataArrayIdentifier> = args
        .paths
        .iter()
        .map(|path| DataArrayIdentifier {
            uri: args.uri.clone(),
            path_in_resource: path.clone(),
        })
        .collect();
    if args.metadata {
        let mut complete = true;
        for (path, answer) in args.paths.iter().zip(array_metadata(session, &ids)?) {
            match answer {
                Ok(meta) => println!(
                    "{path}\t{:?}\t{:?} as {:?}{}",
                    meta.dimensions,
                    meta.logical_array_type,
                    meta.transport_array_type,
                    if meta.preferred_subarray_dimensions.is_empty() {
                        String::new()
                    } else {
                        format!("\tpreferred blocks {:?}", meta.preferred_subarray_dimensions)
                    }
                ),
                Err(error) => {
                    complete = false;
                    eprintln!("{path}\terror {}: {}", error.code, error.message);
                }
            }
        }
        return Ok(complete);
    }
    eprintln!(
        "at most {} bytes of array a message",
        array_budget(&session.negotiated(), DEFAULT_MESSAGE)
    );
    let answers = read_arrays(session, &ids, DEFAULT_MESSAGE, |event| {
        if let ArrayProgress::Planned { path, blocks, bytes } = event {
            let size = bytes.map(|b| format!("{b} bytes, ")).unwrap_or_default();
            eprintln!(
                "{path}: {size}{}",
                if blocks == 1 {
                    "read whole".to_string()
                } else {
                    format!("{blocks} blocks")
                }
            );
        }
    })?;
    let mut complete = true;
    for (path, answer) in args.paths.iter().zip(answers) {
        match answer {
            Ok(array) => {
                println!(
                    "{path}\t{:?}\t{:?} as {:?}",
                    array.dimensions, array.logical, array.transport
                );
                match array.values.to_f64s(array.logical) {
                    Some(numbers) => {
                        let finite = numbers.iter().copied().filter(|v| v.is_finite());
                        let (min, max) = finite.fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), v| {
                            (lo.min(v), hi.max(v))
                        });
                        let first: Vec<String> =
                            numbers.iter().take(args.show).map(|v| v.to_string()).collect();
                        println!(
                            "  {} values, from {min} to {max}: {}{}",
                            numbers.len(),
                            first.join(" "),
                            if numbers.len() > args.show { " …" } else { "" }
                        );
                    }
                    None => {
                        if let ArrayValues::Strings(strings) = &array.values {
                            let first: Vec<&str> =
                                strings.iter().take(args.show).map(String::as_str).collect();
                            println!("  {} strings: {}", strings.len(), first.join(" | "));
                        }
                    }
                }
            }
            Err(failure) => {
                complete = false;
                eprintln!("{path}\t{failure}");
            }
        }
    }
    Ok(complete)
}

fn get(session: &mut Session, args: &GetArgs) -> Result<bool> {
    let answers = get_data_objects(session, &args.uris, args.format.name())?;
    let mut failed = 0;
    for (uri, answer) in &answers {
        match answer {
            Ok(object) => match &args.out {
                Some(dir) => {
                    std::fs::create_dir_all(dir)?;
                    let name = object_file_name(uri, &object.format)
                        .unwrap_or_else(|| format!("object.{}", object_extension(&object.format)));
                    let path = dir.join(name);
                    std::fs::write(&path, &object.data)?;
                    println!("{uri}\t{}", path.display());
                }
                None => println!("--- {uri}\n{}", String::from_utf8_lossy(&object.data)),
            },
            Err(error) => {
                failed += 1;
                eprintln!("{uri}\terror {}: {}", error.code, error.message);
            }
        }
    }
    Ok(failed == 0)
}

fn object_extension(format: &str) -> &str {
    match format {
        "json" => "json",
        _ => "xml",
    }
}

/// Say how many came, and whether the answer was cut short.
fn counted(count: usize, ended_by: Option<retp_types::datatypes::ErrorInfo>) -> bool {
    eprintln!("{count} item(s)");
    match ended_by {
        Some(error) => {
            eprintln!(
                "the answer was cut short: error {}: {}",
                error.code, error.message
            );
            false
        }
        None => true,
    }
}

fn probe(server: &Server) -> Result<ExitCode> {
    if server.rest {
        // No capabilities document over REST: what the server says of its
        // build, and that it answers.
        let mut session = server.open()?;
        let health = session.health().expect("a REST session")?;
        println!("{}", server.url);
        println!("server       {health}");
        println!("transport    REST - no session: each request is authorized on its own");
        return Ok(ExitCode::SUCCESS);
    }
    let (url, capabilities) = native::fetch_server_capabilities(&server.endpoint()?)?;
    println!("{url}");
    println!(
        "application  {} {}",
        capabilities.application_name, capabilities.application_version
    );
    let contact = &capabilities.contact_information;
    if !contact.organization_name.is_empty() || !contact.contact_email.is_empty() {
        println!(
            "contact      {} {}",
            contact.organization_name, contact.contact_email
        );
    }
    println!("encodings    {}", capabilities.supported_encodings.join(", "));
    println!("formats      {}", capabilities.supported_formats.join(", "));
    println!("compression  {}", capabilities.supported_compression.join(", "));
    println!("protocols");
    for p in &capabilities.supported_protocols {
        let v = &p.protocol_version;
        println!(
            "  {:>4}  {:<28} {}.{}.{}.{}  as {}",
            p.protocol,
            protocol_name(p.protocol).unwrap_or("(unknown to this build)"),
            v.major,
            v.minor,
            v.revision,
            v.patch,
            p.role
        );
    }
    println!("data objects {}", capabilities.supported_data_objects.len());
    for d in &capabilities.supported_data_objects {
        println!("  {}", d.qualified_type);
    }
    println!("endpoint capabilities");
    for (name, value) in &capabilities.endpoint_capabilities {
        println!("  {name} = {:?}", value.item);
    }
    Ok(ExitCode::SUCCESS)
}

/// What the session agreed.
fn info(session: &mut Session) {
    let negotiated = session.negotiated();
    if session.is_rest() {
        println!("session      none - REST: each request is authorized on its own");
    } else {
        println!("session      {}", uuid(&negotiated.session_id.0));
    }
    println!(
        "server       {} {}",
        negotiated.peer_application.0, negotiated.peer_application.1
    );
    println!("protocols");
    for (protocol, agreed) in &negotiated.protocols {
        println!(
            "  {:>4}  {:<28} this client is the {}",
            protocol,
            protocol_name(*protocol).unwrap_or("?"),
            agreed.role.as_str()
        );
    }
    if session.is_rest() {
        println!("data objects none agreed - REST negotiates nothing; objects of any type are read");
        println!("formats      {}", negotiated.formats.join(", "));
        return;
    }
    // What the server agreed to - not a filter: whatever type it sends is read.
    println!(
        "data objects {} agreed; objects of any type the server sends are read",
        negotiated.data_objects.len()
    );
    for d in &negotiated.data_objects {
        println!("  {}", d.qualified_type);
    }
    println!("formats      {}", negotiated.formats.join(", "));
    match negotiated.max_payload() {
        Some(bytes) => println!("max message  {bytes} bytes"),
        None => println!("max message  (none said)"),
    }
    if !negotiated.theirs.unknown().is_empty() {
        println!("ignored      {}", negotiated.theirs.unknown().join(", "));
    }
}

fn watch(session: &mut Session, args: &WatchArgs) -> Result<()> {
    use retp_client::notifications::{Watch, subscribe_notifications, uuid_text};
    let mut watch = Watch::of(args.uri.clone(), native::random_uuid());
    watch.depth = args.depth;
    watch.scope = args.scope.kind();
    watch.data_object_types = args.types.clone();
    watch.include_object_data = args.with_data;
    match subscribe_notifications(session, std::slice::from_ref(&watch))?.remove(0) {
        Ok(()) => println!("watch\t{}\t{}", uuid_text(&watch.request_uuid), args.uri),
        Err(error) => eprintln!("refused: {} ({})", error.message, error.code),
    }
    Ok(())
}

fn unwatch(session: &mut Session, uuid: &str) -> Result<()> {
    use retp_client::notifications::unsubscribe_notifications;
    let uuid = retp_client::rest::uuid_of(uuid)
        .ok_or_else(|| anyhow::anyhow!("`{uuid}` is not a uuid (8-4-4-4-12 hex)"))?;
    match unsubscribe_notifications(session, uuid)? {
        Ok(reason) => println!("ended\t{reason}"),
        Err(error) => eprintln!("refused: {} ({})", error.message, error.code),
    }
    Ok(())
}

/// Poll a stream for `wait` seconds - each poll gives the transport a
/// moment - and print what came, typed.
fn polled<T>(
    session: &mut Session,
    wait: u64,
    mut take: impl FnMut(&mut Session) -> Result<Vec<T>>,
    mut say: impl FnMut(&T),
) -> Result<usize> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(wait);
    let mut heard = 0;
    loop {
        for one in take(session)? {
            say(&one);
            heard += 1;
        }
        if std::time::Instant::now() >= deadline {
            return Ok(heard);
        }
    }
}

fn said_notifications(session: &mut Session, wait: u64) -> Result<()> {
    use retp_client::notifications::{Notification, notifications, uuid_text};
    let heard = polled(
        session,
        wait,
        |s| Ok(notifications(s)?),
        |one| match one {
            Notification::Changed { change, subscription } => println!(
                "changed\t{}\t{:?}\t{}\t{}",
                uuid_text(subscription),
                change.change_kind,
                retp_client::rest::iso(change.change_time),
                change.data_object.resource.uri
            ),
            Notification::Deleted {
                uri,
                change_time,
                subscription,
            } => {
                println!(
                    "deleted\t{}\t{}\t{uri}",
                    uuid_text(subscription),
                    retp_client::rest::iso(*change_time)
                )
            }
            Notification::AccessRevoked {
                uri,
                change_time,
                subscription,
            } => {
                println!(
                    "revoked\t{}\t{}\t{uri}",
                    uuid_text(subscription),
                    retp_client::rest::iso(*change_time)
                )
            }
            Notification::ActiveStatusChanged {
                resource,
                status,
                change_time,
                subscription,
            } => println!(
                "status\t{}\t{status:?}\t{}\t{}",
                uuid_text(subscription),
                retp_client::rest::iso(*change_time),
                resource.uri
            ),
            Notification::Ended { reason, subscription } => {
                println!("ended\t{}\t{reason}", uuid_text(subscription))
            }
            Notification::Unsolicited(kept) => {
                println!("kept\t{} subscription(s) the store still holds", kept.len())
            }
            Notification::Other(delivery) => println!("other\t{:?}", delivery.body),
            Notification::Session(event) => eprintln!("session: {event:?}"),
        },
    )?;
    eprintln!("{heard} notification(s)");
    Ok(())
}

fn changes_since_cmd(session: &mut Session, args: &ChangesArgs) -> Result<()> {
    use retp_client::notifications::changes_since;
    let since = if args.since == "watermark" {
        session.watermark().ok_or_else(|| {
            anyhow::anyhow!("no watermark yet: nothing has been heard from this server in this session")
        })?
    } else {
        retp_client::rest::micros_of(&args.since).ok_or_else(|| {
            anyhow::anyhow!(
                "`{}` is not an ISO 8601 UTC time (2026-09-17T10:00:00Z), nor `watermark`",
                args.since
            )
        })?
    };
    let changes = changes_since(session, &dataspace_uri(&args.dataspace), since, &args.types)?;
    for resource in &changes.written {
        println!(
            "written\t{}\t{}\t{}",
            retp_client::rest::iso(resource.store_last_write),
            resource.uri,
            resource.name
        );
    }
    for deleted in &changes.deleted {
        println!(
            "deleted\t{}\t{}",
            retp_client::rest::iso(deleted.deleted_time),
            deleted.uri
        );
    }
    eprintln!(
        "{} written, {} deleted since {}",
        changes.written.len(),
        changes.deleted.len(),
        retp_client::rest::iso(since)
    );
    Ok(())
}

fn channels(session: &mut Session, uris: &[String]) -> Result<()> {
    use retp_client::channels::channel_metadata;
    for (uri, answer) in uris.iter().zip(channel_metadata(session, uris)?) {
        match answer {
            Ok(record) => println!(
                "channel\t{}\t{}\t{}\t{:?}\t{}\t{}",
                record.id,
                record.channel_name,
                record.uom,
                record.data_kind,
                record
                    .indexes
                    .iter()
                    .map(|i| format!("{}:{:?}", i.name, i.index_kind))
                    .collect::<Vec<_>>()
                    .join(","),
                record.uri
            ),
            Err(error) => eprintln!("{uri}: {} ({})", error.message, error.code),
        }
    }
    Ok(())
}

fn subscribe_channels_cmd(session: &mut Session, ids: &[i64], changes: bool) -> Result<()> {
    use retp_client::channels::subscribe_channels;
    use retp_types::datatypes::channel_data::ChannelSubscribeInfo;
    let asked: Vec<ChannelSubscribeInfo> = ids
        .iter()
        .map(|id| ChannelSubscribeInfo {
            channel_id: *id,
            data_changes: changes,
            ..Default::default()
        })
        .collect();
    for (id, answer) in ids.iter().zip(subscribe_channels(session, &asked)?) {
        match answer {
            Ok(()) => println!("subscribed\t{id}"),
            Err(error) => eprintln!("{id}: {} ({})", error.message, error.code),
        }
    }
    Ok(())
}

fn unsubscribe_channels_cmd(session: &mut Session, ids: &[i64]) -> Result<()> {
    use retp_client::channels::unsubscribe_channels;
    for (id, answer) in ids.iter().zip(unsubscribe_channels(session, ids)?) {
        match answer {
            Ok(()) => println!("unsubscribed\t{id}"),
            Err(error) => eprintln!("{id}: {} ({})", error.message, error.code),
        }
    }
    Ok(())
}

fn said_channel_data(session: &mut Session, wait: u64) -> Result<()> {
    use retp_client::channels::{CHANNEL_STREAMING, CHANNEL_SUBSCRIBE, ChannelEvent, channel_events};
    let heard = polled(
        session,
        wait,
        |s| {
            let mut all = channel_events(s, CHANNEL_SUBSCRIBE)?;
            all.extend(channel_events(s, CHANNEL_STREAMING)?);
            Ok(all)
        },
        |one| match one {
            ChannelEvent::Data(items) => {
                for item in items {
                    println!(
                        "data\t{}\t{}\t{:?}",
                        item.channel_id,
                        item.indexes
                            .iter()
                            .map(|i| format!("{:?}", i.item))
                            .collect::<Vec<_>>()
                            .join(","),
                        item.value.item
                    );
                }
            }
            ChannelEvent::Metadata(channels) => {
                for record in channels {
                    println!(
                        "channel\t{}\t{}\t{}\t{:?}\t{}",
                        record.id, record.channel_name, record.uom, record.data_kind, record.uri
                    );
                }
            }
            ChannelEvent::RangeReplaced {
                channel_ids, data, ..
            } => println!("replaced\t{channel_ids:?}\t{} item(s)", data.len()),
            ChannelEvent::Truncated { channels, .. } => println!("truncated\t{} channel(s)", channels.len()),
            ChannelEvent::Stopped { reason, channel_ids } => println!("stopped\t{channel_ids:?}\t{reason}"),
            ChannelEvent::Other(delivery) => println!("other\t{:?}", delivery.body),
            ChannelEvent::Session(event) => eprintln!("session: {event:?}"),
        },
    )?;
    eprintln!("{heard} event(s)");
    Ok(())
}

fn streaming(session: &mut Session, on: bool) -> Result<()> {
    use retp_client::channels::{start_streaming, stop_streaming};
    if on {
        start_streaming(session)?;
        eprintln!("streaming asked: read what comes with `channel-data --wait N`");
    } else {
        stop_streaming(session)?;
        eprintln!("streaming stopped");
    }
    Ok(())
}

fn prefetch(session: &mut Session, args: &PrefetchArgs) -> Result<bool> {
    let got = session.prefetch(&args.uris, !args.no_arrays)?;
    for (uri, object) in &got.objects {
        let asked = if args.uris.contains(uri) {
            "asked"
        } else {
            "referenced"
        };
        println!("object\t{uri}\t{asked}\t{} bytes", object.len());
    }
    for (id, meta) in &got.arrays {
        println!(
            "array\t{}\t{}\t{:?}\t{:?} as {:?}",
            id.uri, id.path_in_resource, meta.dimensions, meta.logical_array_type, meta.transport_array_type
        );
    }
    for (uri, xml) in &got.without_json {
        println!("object\t{uri}\tasked, as XML only\t{} bytes", xml.len());
        eprintln!(
            "no JSON: {uri}: the server holds it but gives no JSON for it, so neither what it references nor its arrays came"
        );
    }
    for uri in &got.missing {
        eprintln!("not found: {uri}");
    }
    eprintln!(
        "{} object(s), {} array(s), {} without JSON, {} missing",
        got.objects.len(),
        got.arrays.len(),
        got.without_json.len(),
        got.missing.len()
    );
    Ok(got.missing.is_empty() && got.without_json.is_empty())
}

/// A dataspace as an EPC. The objects go into the archive; the arrays go
/// into the HDF5 files the package names, which only a build with `hdf5` can
/// write - said, never silently left out.
fn download_epc(session: &mut Session, args: &PackArgs) -> Result<bool> {
    let wanted = energyml_etp_store::pack::Wanted {
        types: args.only.clone(),
        uris: Vec::new(),
        arrays: !args.no_arrays,
        references: args.with_references,
    };
    let registry = energyml_schemas::all();
    let packed = retp_client::blocking(energyml_etp_store::pack::pack(
        session,
        &args.dataspace,
        &registry,
        &wanted,
    ))?;
    std::fs::write(&args.out, &packed.epc).with_context(|| format!("writing {}", args.out.display()))?;
    println!(
        "{}\t{} object(s)\t{} bytes",
        args.out.display(),
        packed.objects,
        packed.epc.len()
    );
    let mut written = 0;
    for array in &packed.arrays {
        let file = args
            .out
            .parent()
            .unwrap_or(std::path::Path::new("."))
            .join(&array.file);
        write_array(&file, array).with_context(|| format!("writing {} in {}", array.path, file.display()))?;
        written += 1;
    }
    if written > 0 {
        println!("{written} array(s) written");
    }
    for said in &packed.left_out {
        eprintln!("left out: {said}");
    }
    Ok(packed.left_out.is_empty())
}

/// One array into its HDF5 file - with the `hdf5` feature; without it, the
/// arrays cannot be written here and the command says so rather than leaving
/// a package that quietly names files nobody wrote.
#[cfg(feature = "hdf5")]
fn write_array(file: &std::path::Path, array: &energyml_etp_store::pack::PackedArray) -> Result<()> {
    use energyml_storage::array::{ArrayData, ArrayMetadata};
    use energyml_storage::backend::ArrayBackend;
    let data = ArrayData {
        metadata: ArrayMetadata::new(
            array.dimensions.iter().map(|d| *d as i64).collect(),
            array.values.element_type().to_string(),
        ),
        values: array.values.clone(),
    };
    energyml_storage::hdf5::Hdf5Backend
        .write(file, &array.path, &data)
        .map_err(|why| anyhow::anyhow!("{why}"))
}

#[cfg(not(feature = "hdf5"))]
fn write_array(file: &std::path::Path, array: &energyml_etp_store::pack::PackedArray) -> Result<()> {
    anyhow::bail!(
        "this build cannot write HDF5, so {} of {} stays unwritten: build with `--features hdf5`, or ask for `--no-arrays`",
        array.path,
        file.display()
    )
}

fn ping(session: &mut Session) -> Result<()> {
    let rtt = session.ping()?;
    println!("ping         {} ms", rtt.as_millis());
    Ok(())
}

fn uuid(bytes: &[u8; 16]) -> String {
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

#[cfg(test)]
mod tests {
    use super::{EtpCommand, Line, Server, split_line};
    use clap::{CommandFactory, Parser};

    /// Every command builds: no two arguments of one command share a name
    /// (`--scope` was both the token's and ETP's, and `resources` panicked).
    /// clap checks a command only when it is built - this builds them all.
    #[test]
    fn every_command_and_shell_line_is_well_formed() {
        #[derive(Parser)]
        struct Etp {
            #[command(subcommand)]
            command: EtpCommand,
        }
        Etp::command().debug_assert();
        Line::command().debug_assert();
    }

    /// `push --plan` writes nothing, so a protected server asks no
    /// confirmation for it; a push without it does. Off unless given.
    #[test]
    fn a_push_plan_writes_nothing() {
        #[derive(Parser)]
        struct Etp {
            #[command(subcommand)]
            command: EtpCommand,
        }
        let command_of = |line: &[&str]| {
            let mut words = vec!["retp", "push", "wss://etp.example.com/etp", "model.epc", "demo"];
            words.extend_from_slice(line);
            Etp::try_parse_from(words).unwrap().command
        };
        let plain = command_of(&[]);
        assert!(matches!(&plain, EtpCommand::Push { args, .. } if !args.plan));
        assert_eq!(super::writing_name(&plain), Some("push"));
        let planned = command_of(&["--plan"]);
        assert!(matches!(&planned, EtpCommand::Push { args, .. } if args.plan));
        assert_eq!(super::writing_name(&planned), None);
    }

    /// `push`'s flags reach the library's options under the same meaning,
    /// and none given is the library's default: a push as it always went.
    #[test]
    fn the_push_flags_are_the_librarys_options() {
        use energyml_etp_store::push::{Options, Split};
        #[derive(Parser)]
        struct Etp {
            #[command(subcommand)]
            command: EtpCommand,
        }
        let args_of = |line: &[&str]| {
            let mut words = vec!["retp", "push", "wss://etp.example.com/etp", "model.epc", "demo"];
            words.extend_from_slice(line);
            match Etp::try_parse_from(words).unwrap().command {
                EtpCommand::Push { args, .. } => args,
                _ => unreachable!("a push was parsed"),
            }
        };
        let registry = energyml_schemas::all();

        let plain = args_of(&[]);
        let options = super::push_options(&plain, &registry, None);
        let default = Options::default();
        assert!(!options.skip_present && options.journal.is_none());
        assert_eq!(options.split, default.split);
        assert_eq!(options.split_limit, default.split_limit);
        assert!(
            !options.strip_obj_prefix_fallback,
            "the obj_ fallback is off unless asked"
        );
        assert!(
            super::push_options(&args_of(&["--strip-obj-prefix-fallback"]), &registry, None)
                .strip_obj_prefix_fallback
        );
        assert_eq!(plain.reconnect, 0, "no reconnection unless asked");

        for (word, split) in [("halve", Split::Halve), ("single", Split::Single)] {
            let asked = args_of(&[
                "--skip-present",
                "--journal",
                "push.jsonl",
                "--split",
                word,
                "--split-limit",
                "3",
                "--reconnect",
                "2",
                "--reconnect-pause",
                "0.5",
            ]);
            let options = super::push_options(&asked, &registry, None);
            assert!(options.skip_present);
            assert_eq!(options.journal, Some(std::path::Path::new("push.jsonl")));
            assert_eq!(options.split, split, "--split {word}");
            assert_eq!(options.split_limit, 3);
            assert_eq!((asked.reconnect, asked.reconnect_pause), (2, 0.5));
        }
    }

    /// `--resume-session` is the library's `Resuming::ask`, off unless
    /// given; alone, without `--reconnect`, or over REST, it is refused by
    /// name rather than ignored.
    #[test]
    fn resume_session_is_the_connectors_ask_and_needs_reconnect() {
        #[derive(Parser)]
        struct Etp {
            #[command(subcommand)]
            command: EtpCommand,
        }
        let parsed = |line: &[&str]| {
            let mut words = vec!["retp", "push", "wss://etp.example.com/etp", "model.epc", "demo"];
            words.extend_from_slice(line);
            match Etp::try_parse_from(words).unwrap().command {
                EtpCommand::Push { server, args } => (server, args),
                _ => unreachable!("a push was parsed"),
            }
        };

        let (server, plain) = parsed(&["--reconnect", "2"]);
        assert!(!plain.resume_session, "off unless asked");
        assert!(!super::push_connector(&server, &plain).ask);
        assert!(super::check_resume_session(&plain, false).is_ok());

        let (server, asked) = parsed(&["--reconnect", "2", "--resume-session"]);
        assert!(super::push_connector(&server, &asked).ask);
        assert!(super::check_resume_session(&asked, false).is_ok());
        let over_rest = super::check_resume_session(&asked, true).unwrap_err();
        assert!(over_rest.to_string().contains("REST"), "{over_rest}");

        let (_, alone) = parsed(&["--resume-session"]);
        let refused = super::check_resume_session(&alone, false).unwrap_err();
        assert!(refused.to_string().contains("--reconnect"), "{refused}");
    }

    /// ETP's URIs carry single quotes: they stay, unquoted; double quotes
    /// group, and go.
    #[test]
    fn a_shell_line_keeps_the_quotes_of_an_etp_uri() {
        assert_eq!(
            split_line("resources --uri eml:///dataspace('demo') --depth 2").unwrap(),
            ["resources", "--uri", "eml:///dataspace('demo')", "--depth", "2"]
        );
        assert_eq!(
            split_line(r#"get "eml:///dataspace('a b')/resqml20.obj_X(1)"  --out "my dir""#).unwrap(),
            [
                "get",
                "eml:///dataspace('a b')/resqml20.obj_X(1)",
                "--out",
                "my dir"
            ]
        );
        assert_eq!(split_line("  ").unwrap(), Vec::<String>::new());
        assert_eq!(split_line(r#"get """#).unwrap(), ["get", ""]);
        assert!(split_line(r#"get "eml:///"#).is_err());
    }

    /// What the headers refuse is said before the login, which costs a
    /// request: the token URL here is one nobody answers, and an attempt on
    /// it would be the error.
    #[test]
    fn a_header_the_server_cannot_be_sent_is_refused_before_the_login() {
        #[derive(Parser)]
        struct Cli {
            #[command(flatten)]
            server: Server,
        }
        const SECRET: &str = "s3cret-of-the-client";
        const KEY: &str = "k3y-of-the-header";
        let key = format!("x-api-key={KEY}");
        let cases: [(&[&str], &str); 5] = [
            // The partition is a header: given twice.
            (
                &[
                    "--header",
                    "data-partition-id=opendes",
                    "--header",
                    "data-partition-id=other",
                ],
                "data-partition-id",
            ),
            (
                &[
                    "--rest",
                    "-H",
                    "data-partition-id=opendes",
                    "-H",
                    "data-partition-id=other",
                ],
                "data-partition-id",
            ),
            // The option of before is gone, and says what to write.
            (&["--partition", "opendes"], "--header data-partition-id=VALUE"),
            (
                &["--rest", "--partition", "opendes"],
                "--header data-partition-id=VALUE",
            ),
            // A front end has no header: a secret would be written in the URL.
            (&["--as-browser", "--header", &key], "x-api-key"),
        ];
        for (extra, named) in cases {
            let mut words = vec![
                "retp",
                "wss://etp.example.org/",
                "--token-url",
                "http://127.0.0.1:9/token",
                "--client-id",
                "app",
                "--client-secret",
                SECRET,
            ];
            words.extend_from_slice(extra);
            let server = Cli::try_parse_from(words).expect("the options parse").server;
            let why = match server.endpoint() {
                Ok(_) => panic!("{extra:?} must be refused"),
                Err(why) => format!("{why:#}"),
            };
            assert!(why.contains(named), "{extra:?}: {why}");
            assert!(!why.contains("logging in"), "the login was tried first: {why}");
            assert!(
                !why.contains(SECRET) && !why.contains(KEY),
                "a value is shown: {why}"
            );
        }
    }
}
