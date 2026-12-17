//! A server by name (`retp.connect(server=...)`), as plain Rust: the entry is fabricated, the
//! secrets are read from a map, nothing is read from the user's catalogue and nothing leaves.
//!
//! Each test says the line that breaks it.

use retp_catalog::{AuthSpec, CatalogError, Entry, OsSecrets, SecretRef, ServerSpec};
use retp_python::named::{NamedCall, catalog_failure, prepare};
use retp_python::session::Kind;

fn secrets() -> OsSecrets {
    OsSecrets::with_env(|name| (name == "WAVE3_TOKEN").then(|| "tok-123".to_string()))
}

fn bearer(url: &str) -> Entry {
    Entry::new(
        ServerSpec::etp(url),
        AuthSpec::Bearer {
            token: SecretRef::Env("WAVE3_TOKEN".into()),
        },
    )
}

fn call(name: &str) -> NamedCall {
    NamedCall {
        name: name.to_string(),
        ..NamedCall::default()
    }
}

/// An entry resolves to its URL, with the credentials its reference points at, and the session
/// choices of the entry. Breaks if `prepare` ignores the entry's `types`/`keepalive`/`at_once`
/// (the shape) or drops the credentials.
#[test]
fn an_entry_becomes_an_endpoint_and_a_shape() {
    let mut entry = bearer("wss://etp.example.org/");
    entry.server.keepalive = Some(20);
    entry.server.at_once = Some(4);
    entry.server.types = vec!["resqml20.obj_Grid2dRepresentation".into()];
    let prepared = prepare("example", &entry, &secrets(), &call("example")).expect("resolved");
    assert_eq!(prepared.url, "wss://etp.example.org/");
    assert!(prepared.endpoint.credentials.is_some());
    assert_eq!(prepared.shape.keepalive, Some(20));
    assert_eq!(prepared.shape.at_once, Some(4));
    assert_eq!(
        prepared.shape.types,
        vec!["resqml20.obj_Grid2dRepresentation".to_string()]
    );
    assert!(!prepared.shape.rest && !prepared.shape.writing);
}

/// A secret that cannot be read is a local failure, named after the reference, and **the value of
/// the other secrets is not in it**. Breaks if the mapping sends it to `BadArgument`.
#[test]
fn a_secret_that_cannot_be_read_is_a_local_failure() {
    let entry = Entry::new(
        ServerSpec::etp("wss://etp.example.org/"),
        AuthSpec::Bearer {
            token: SecretRef::Env("NOT_SET_ANYWHERE".into()),
        },
    );
    let refusal = prepare("example", &entry, &secrets(), &call("example"))
        .err()
        .expect("unresolved");
    assert_eq!(refusal.kind, Kind::Local);
    assert!(
        refusal.message.contains("NOT_SET_ANYWHERE"),
        "{}",
        refusal.message
    );
    assert!(!refusal.message.contains("tok-123"), "{}", refusal.message);
}

/// A protected server takes a session that writes only when the caller names it; a session that
/// only reads needs no confirmation. Breaks if `confirm_write` is skipped (first assert), or run
/// for a read (last).
#[test]
fn a_protected_server_wants_its_name_for_a_write() {
    let mut entry = bearer("wss://etp.example.org/");
    entry.server.protected = true;
    let mut writing = call("prod");
    writing.writing = true;

    let refusal = prepare("prod", &entry, &secrets(), &writing)
        .err()
        .expect("not confirmed");
    assert_eq!(refusal.kind, Kind::BadArgument);
    assert!(refusal.message.contains("prod"), "{}", refusal.message);

    writing.confirm = Some("other".into());
    assert_eq!(
        prepare("prod", &entry, &secrets(), &writing)
            .err()
            .expect("wrong name")
            .kind,
        Kind::BadArgument
    );

    writing.confirm = Some("prod".into());
    let prepared = prepare("prod", &entry, &secrets(), &writing).expect("confirmed");
    assert!(prepared.shape.writing);

    prepare("prod", &entry, &secrets(), &call("prod")).expect("a read needs no confirmation");
}

/// An entry that is not protected takes a write without a word. Breaks if every write is asked
/// to be confirmed.
#[test]
fn an_unprotected_server_takes_a_write() {
    let entry = bearer("wss://etp.example.org/");
    let mut writing = call("dev");
    writing.writing = true;
    prepare("dev", &entry, &secrets(), &writing).expect("no confirmation asked");
}

/// An offer file is the command line's: refused by name, not ignored. Breaks if `offer` is dropped
/// silently (the session would offer something else than the entry says).
#[test]
fn an_offer_file_is_refused_by_name() {
    let mut entry = bearer("wss://etp.example.org/");
    entry.server.offer = Some("offer.json".into());
    let refusal = prepare("x", &entry, &secrets(), &call("x"))
        .err()
        .expect("refused");
    assert_eq!(refusal.kind, Kind::Unsupported);
    assert!(refusal.message.contains("offer"), "{}", refusal.message);
}

/// Over REST there is nothing to keep alive or negotiate: asking for it is refused, the entry's
/// own keepalive is left out. Breaks if `rest` still carries the keepalive into the shape.
#[test]
fn rest_has_no_keepalive_or_types() {
    let mut entry = Entry::new(
        ServerSpec::rest("https://etp.example.org/api/reservoir-ddms/v2"),
        AuthSpec::Bearer {
            token: SecretRef::Env("WAVE3_TOKEN".into()),
        },
    );
    entry.server.keepalive = Some(20);
    let prepared = prepare("r", &entry, &secrets(), &call("r")).expect("resolved");
    assert!(prepared.shape.rest);
    assert_eq!(prepared.shape.keepalive, None);

    let mut asked = call("r");
    asked.keepalive = Some(5);
    let refusal = prepare("r", &entry, &secrets(), &asked).err().expect("refused");
    assert_eq!(refusal.kind, Kind::BadArgument);
    assert!(refusal.message.contains("keepalive"), "{}", refusal.message);
}

/// The catalogue's refusals are sorted for the caller: what the call said is a `BadArgument`, what
/// the files or the secrets are is `Local`. Breaks if a variant moves to the other side.
#[test]
fn the_catalogs_refusals_are_sorted_for_the_caller() {
    let unknown = catalog_failure(CatalogError::Unknown {
        word: "nowhere".into(),
        near: vec![],
    });
    assert_eq!(unknown.kind, Kind::BadArgument);
    assert!(unknown.message.contains("nowhere"), "{}", unknown.message);
    let protected = catalog_failure(CatalogError::Protected {
        entry: "prod".into(),
        command: "write".into(),
    });
    assert_eq!(protected.kind, Kind::BadArgument);
    let login = catalog_failure(CatalogError::Login {
        entry: "e".into(),
        message: "no".into(),
    });
    assert_eq!(login.kind, Kind::AuthorizationNeeded);
    let broken = catalog_failure(CatalogError::Broken {
        name: "e".into(),
        why: "not toml".into(),
    });
    assert_eq!(broken.kind, Kind::Local);
}
