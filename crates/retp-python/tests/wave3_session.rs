//! Wave 3, the session: what a caller can read of it (`negotiated`, `probe`, the names of an ETP
//! error code), what it can ask of it (`headers`, `expected`/`overwrite`, `active_status`,
//! `changes_since`, `prefetch`) and what it is told as it goes (progress). With no server and no
//! interpreter: what is tested is the conversion and the refusals, the library's work being the
//! library's.
//!
//! Each test says the line that breaks it.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use energyml_etp_store::push::{Conflict, Progress, Report};
use retp_client::arrays::ArrayProgress;
use retp_client::native::ProbeError;
use retp_client::notifications::Changes;
use retp_client::rest::Prefetch;
use retp_python::describe::{ServerInfo, code_name, data_values, probe, probe_failure};
use retp_python::session::{
    ArrayEvent, ConnectOptions, Kind, PushChoices, PushEvent, PushReport, changes_row, lasts_from,
    parse_active_status, prefetch_row,
};
use retp_python::tokens::{FnSource, Given};
use retp_types::datatypes::data_array_types::{DataArrayIdentifier, DataArrayMetadata};
use retp_types::datatypes::object::{ActiveStatusKind, DeletedResource};
use retp_types::datatypes::{
    AnyArrayType, AnyLogicalArrayType, Contact, DataValue, DataValueItem, ServerCapabilities,
    SupportedDataObject, SupportedProtocol, Version,
};

fn options(url: &str) -> ConnectOptions {
    ConnectOptions {
        url: url.to_string(),
        ..ConnectOptions::default()
    }
}

// ---- headers=, token_source= ------------------------------------------------------------

/// `headers=` reach the endpoint. Breaks if `endpoint()` stops applying `ConnectOptions::headers`
/// (the `ExtraHeaders::with` loop): the endpoint's list would be empty.
#[test]
fn headers_given_reach_the_endpoint() {
    let mut given = options("wss://etp.example.org/");
    given.headers = vec![("x-routing-key".to_string(), "blue".to_string())];
    let (endpoint, _) = given.endpoint().expect("accepted");
    let shown = format!("{:?}", endpoint.headers);
    assert!(shown.contains("x-routing-key"), "{shown}");
}

/// A header that is refused is refused by name, and **its value is not in the message**.
/// Breaks if the refusal message is built from the pair instead of the library's `HeaderRefusal`.
#[test]
fn a_refused_header_never_shows_its_value() {
    let mut given = options("wss://etp.example.org/");
    given.headers = vec![("authorization".to_string(), "s3cret\r\nvalue".to_string())];
    let refusal = given.endpoint().expect_err("a line break in a value");
    assert_eq!(refusal.kind, Kind::BadArgument);
    assert!(refusal.message.contains("header"), "{}", refusal.message);
    assert!(!refusal.message.contains("s3cret"), "{}", refusal.message);

    let mut bad_name = options("wss://etp.example.org/");
    bad_name.headers = vec![("bad name".to_string(), "v".to_string())];
    assert_eq!(
        bad_name.endpoint().expect_err("a space in a name").kind,
        Kind::BadArgument
    );
}

/// A token source replaces the token and the other logins: giving both is refused, by name.
/// Breaks if `endpoint()` lets the token win silently (the source would never be asked).
#[test]
fn a_token_source_and_a_token_are_not_given_together() {
    let source = Arc::new(FnSource::new(|_| {
        Ok(Given {
            token: "t".into(),
            lasts: None,
        })
    }));
    let mut given = options("wss://etp.example.org/");
    given.token = Some("t".to_string());
    given.token_source = Some(source.clone());
    let refusal = given.endpoint().expect_err("both ways in");
    assert_eq!(refusal.kind, Kind::BadArgument);
    assert!(refusal.message.contains("token source"), "{}", refusal.message);

    let mut alone = options("wss://etp.example.org/");
    alone.token_source = Some(source);
    let (endpoint, _) = alone.endpoint().expect("a source alone");
    assert!(
        endpoint.credentials.is_none(),
        "the source is asked when the session opens, the endpoint holds no token"
    );
}

// ---- error codes ----------------------------------------------------------------------------

/// A code of the specification has its name and its words; a code it does not define has none, and
/// is not given a made-up one. Breaks if `code_name` invents a name for 9999, or if 11 loses its.
#[test]
fn an_error_code_is_named_when_the_specification_names_it() {
    let (name, description) = code_name(11).expect("ENOT_FOUND is defined");
    assert_eq!(name, "ENOT_FOUND");
    assert!(!description.is_empty());
    assert_eq!(code_name(9999), None);
    assert_eq!(code_name(-1), None);
}

// ---- active status, resources -------------------------------------------------------------

/// `active_status=` is `active`, `inactive` (any case) or nothing; another word is refused and
/// the refusal lists the two. Breaks if the match loses its case folding or accepts any word.
#[test]
fn the_active_status_filter_takes_two_words() {
    assert_eq!(parse_active_status(None).unwrap(), None);
    assert_eq!(
        parse_active_status(Some("Active")).unwrap(),
        Some(ActiveStatusKind::Active)
    );
    assert_eq!(
        parse_active_status(Some("INACTIVE")).unwrap(),
        Some(ActiveStatusKind::Inactive)
    );
    let refused = parse_active_status(Some("dormant")).unwrap_err();
    assert_eq!(refused.kind, Kind::BadArgument);
    assert!(
        refused.message.contains("dormant") && refused.message.contains("inactive"),
        "{}",
        refused.message
    );
}

// ---- expected= / overwrite= ---------------------------------------------------------------

/// `expected` and `overwrite` reach the library's options; with neither, a push goes as it always
/// went. Breaks if `PushChoices::options` forgets either field.
#[test]
fn expected_and_overwrite_are_the_librarys_options() {
    let registry = energyml_schemas::all();
    let plain = PushChoices::default();
    let options = plain.options(&registry, None);
    assert!(options.expected.is_none() && !options.overwrite);

    let mut times = BTreeMap::new();
    times.insert("eml:///dataspace('d')/resqml20.obj_X(1)".to_string(), 42_i64);
    let asked = PushChoices {
        expected: Some(times.clone()),
        overwrite: true,
        ..PushChoices::default()
    };
    asked.check().expect("both given are consistent");
    let options = asked.options(&registry, None);
    assert_eq!(options.expected, Some(&times));
    assert!(options.overwrite);
}

/// An empty `expected` and an `overwrite` with nothing to compare are refused by name (they would
/// say "check nothing" and "overwrite what nothing was checked on"). Breaks if `check` drops either.
#[test]
fn expected_and_overwrite_refuse_what_would_check_nothing() {
    let empty = PushChoices {
        expected: Some(BTreeMap::new()),
        ..PushChoices::default()
    };
    let refused = empty.check().unwrap_err();
    assert_eq!(refused.kind, Kind::BadArgument);
    assert!(refused.message.contains("expected"), "{}", refused.message);

    let alone = PushChoices {
        overwrite: true,
        ..PushChoices::default()
    };
    let refused = alone.check().unwrap_err();
    assert_eq!(refused.kind, Kind::BadArgument);
    assert!(refused.message.contains("overwrite"), "{}", refused.message);
}

/// A conflict crosses with the time the caller knew and the store's now (`None`: deleted since).
/// Breaks if `PushReport::of` leaves `conflicts` empty.
#[test]
fn a_report_carries_its_conflicts() {
    let report = Report {
        conflicts: vec![
            Conflict {
                uri: "eml:///dataspace('d')/resqml20.obj_X(1)".into(),
                taken: 10,
                store: Some(20),
            },
            Conflict {
                uri: "eml:///dataspace('d')/resqml20.obj_Y(2)".into(),
                taken: 10,
                store: None,
            },
        ],
        ..Report::default()
    };
    let flat = PushReport::of(report);
    assert_eq!(flat.conflicts.len(), 2);
    assert_eq!((flat.conflicts[0].taken, flat.conflicts[0].store), (10, Some(20)));
    assert_eq!(flat.conflicts[1].store, None);
}

// ---- progress ---------------------------------------------------------------------------------

/// Each library progress is one event with its own name and numbers. Breaks if a variant is mapped
/// to another (the names are the keys Python callbacks switch on).
#[test]
fn push_progress_is_told_in_the_librarys_numbers() {
    let planned = PushEvent::of(Progress::Planned {
        islands: 3,
        objects: 9,
    });
    assert_eq!(
        planned,
        PushEvent::Planned {
            islands: 3,
            objects: 9
        }
    );
    assert_eq!(planned.name(), "planned");
    let sent = PushEvent::of(Progress::Sent { island: 1, of: 3 });
    assert_eq!(
        (sent.name(), sent),
        ("sent", PushEvent::Sent { island: 1, of: 3 })
    );
    let split = PushEvent::of(Progress::Split { island: 2, into: 4 });
    assert_eq!(
        (split.name(), split),
        ("split", PushEvent::Split { island: 2, into: 4 })
    );
    assert_eq!(PushEvent::Setback("x".into()).name(), "setback");
}

/// The same for an array's reading and writing. Breaks if `Read` and `Written` swap.
#[test]
fn array_progress_is_told_in_the_librarys_numbers() {
    let planned = ArrayEvent::of(ArrayProgress::Planned {
        path: "p".into(),
        blocks: 4,
        bytes: Some(80),
    });
    assert_eq!(planned.name(), "planned");
    assert_eq!(
        planned,
        ArrayEvent::Planned {
            path: "p".into(),
            blocks: 4,
            bytes: Some(80)
        }
    );
    let read = ArrayEvent::of(ArrayProgress::Read { done: 1, total: 4 });
    assert_eq!(
        (read.name(), read),
        ("read", ArrayEvent::Read { done: 1, total: 4 })
    );
    let written = ArrayEvent::of(ArrayProgress::Written {
        path: "p".into(),
        done: 2,
        of: 4,
    });
    assert_eq!(written.name(), "written");
}

// ---- changes_since, prefetch --------------------------------------------------------------

fn text(value: &str) -> DataValue {
    DataValue {
        item: DataValueItem::String(value.to_string()),
    }
}

/// A deletion crosses with its time and its custom data; breaks if `changes_row` drops either.
#[test]
fn changes_cross_with_what_was_deleted() {
    let mut custom_data = BTreeMap::new();
    custom_data.insert("why".to_string(), text("cleanup"));
    let row = changes_row(Changes {
        written: Vec::new(),
        deleted: vec![DeletedResource {
            uri: "eml:///dataspace('d')/resqml20.obj_X(1)".into(),
            deleted_time: 77,
            custom_data,
        }],
    });
    assert!(row.written.is_empty());
    assert_eq!(row.deleted.len(), 1);
    assert_eq!(row.deleted[0].deleted_time, 77);
    assert_eq!(
        row.deleted[0].custom_data,
        vec![("why".to_string(), "\"cleanup\"".to_string())]
    );
}

/// Objects and XML cross as text, arrays by the URI of the object that holds them, the missing
/// as named; a body that is not text is refused by name. Breaks if `prefetch_row` lossy-converts
/// instead of refusing (the second half), or loses an array's owner (the first).
#[test]
fn a_prefetch_crosses_as_text_and_refuses_what_is_not() {
    let mut objects = BTreeMap::new();
    objects.insert("eml:///a".to_string(), br#"{"x":1}"#.to_vec());
    let found = Prefetch {
        objects,
        arrays: vec![(
            DataArrayIdentifier {
                uri: "eml:///a".into(),
                path_in_resource: "/p".into(),
            },
            DataArrayMetadata {
                dimensions: vec![2, 3],
                preferred_subarray_dimensions: vec![],
                transport_array_type: AnyArrayType::ArrayOfDouble,
                logical_array_type: AnyLogicalArrayType::ArrayOfDouble64Le,
                store_last_write: 1,
                store_created: 1,
                custom_data: BTreeMap::new(),
            },
        )],
        without_json: BTreeMap::new(),
        missing: vec!["eml:///gone".into()],
    };
    let row = prefetch_row(found).expect("text");
    assert_eq!(
        row.objects,
        vec![("eml:///a".to_string(), r#"{"x":1}"#.to_string())]
    );
    assert_eq!(row.arrays.len(), 1);
    assert_eq!(row.arrays[0].0, "eml:///a");
    assert_eq!(row.arrays[0].1.dimensions, vec![2, 3]);
    assert_eq!(row.missing, vec!["eml:///gone".to_string()]);

    let mut broken = BTreeMap::new();
    broken.insert("eml:///b".to_string(), vec![0xff, 0xfe]);
    let refused = prefetch_row(Prefetch {
        objects: broken,
        arrays: Vec::new(),
        without_json: BTreeMap::new(),
        missing: Vec::new(),
    })
    .unwrap_err();
    assert_eq!(refused.kind, Kind::AnswerRefused);
    assert!(refused.message.contains("eml:///b"), "{}", refused.message);
}

/// How long credentials last, from now: none said is none, a past end is 0. Breaks if a past end
/// goes negative or panics.
#[test]
fn how_long_a_renewed_token_lasts() {
    let now = SystemTime::now();
    assert_eq!(lasts_from(None, now), None);
    assert_eq!(lasts_from(Some(now + Duration::from_secs(30)), now), Some(30.0));
    assert_eq!(lasts_from(Some(now - Duration::from_secs(5)), now), Some(0.0));
}

// ---- probe ----------------------------------------------------------------------------------

fn announced() -> ServerCapabilities {
    let mut capabilities = BTreeMap::new();
    capabilities.insert(
        "MaxWebSocketMessagePayloadSize".to_string(),
        DataValue {
            item: DataValueItem::Long(4096),
        },
    );
    ServerCapabilities {
        application_name: "a-server".into(),
        application_version: "1.2".into(),
        contact_information: Contact {
            organization_name: "Org".into(),
            contact_name: "".into(),
            contact_phone: "".into(),
            contact_email: "ops@example.org".into(),
        },
        supported_compression: vec!["gzip".into()],
        supported_encodings: vec!["binary".into()],
        supported_formats: vec!["xml".into()],
        supported_data_objects: vec![SupportedDataObject {
            qualified_type: "resqml20.obj_Grid2dRepresentation".into(),
            data_object_capabilities: BTreeMap::new(),
        }],
        supported_protocols: vec![SupportedProtocol {
            protocol: 4,
            protocol_version: Version {
                major: 1,
                minor: 2,
                revision: 0,
                patch: 0,
            },
            role: "store".into(),
            protocol_capabilities: BTreeMap::new(),
        }],
        endpoint_capabilities: capabilities,
    }
}

/// The capabilities document crosses in the server's words. Breaks if the protocol's version,
/// role or number is dropped, or the endpoint capability loses its value.
#[test]
fn a_probe_reads_the_servers_words() {
    let info = ServerInfo::of("wss://etp.example.org/".into(), announced());
    assert_eq!(info.application_name, "a-server");
    assert_eq!(info.contact[3], "ops@example.org");
    assert_eq!(info.compression, vec!["gzip".to_string()]);
    assert_eq!(
        info.data_objects,
        vec!["resqml20.obj_Grid2dRepresentation".to_string()]
    );
    assert_eq!(info.protocols.len(), 1);
    assert_eq!(info.protocols[0].protocol, 4);
    assert_eq!(info.protocols[0].version, (1, 2, 0, 0));
    assert_eq!(info.protocols[0].role, "store");
    assert_eq!(
        info.capabilities.rows,
        vec![("MaxWebSocketMessagePayloadSize".to_string(), "4096".to_string())]
    );
}

/// A value plain JSON does not carry is named, not dropped silently. Breaks if `data_values`
/// returns a row for it or says nothing.
#[test]
fn a_value_json_cannot_carry_is_named() {
    let mut values = BTreeMap::new();
    values.insert(
        "blob".to_string(),
        DataValue {
            item: DataValueItem::Bytes(vec![1, 2, 3]),
        },
    );
    let flat = data_values(&values, "capability");
    assert!(flat.rows.is_empty(), "{:?}", flat.rows);
    assert_eq!(flat.notes.len(), 1);
    assert!(flat.notes[0].contains("blob"), "{}", flat.notes[0]);
}

/// A probe wants an ETP WebSocket URL and says so before any request; a REST URL has no such
/// document. Breaks if the check moves after the request (this test has no network).
#[test]
fn a_probe_refuses_a_url_that_is_not_a_websocket() {
    let refused = probe(options("https://etp.example.org/api/reservoir-ddms/v2")).unwrap_err();
    assert_eq!(refused.kind, Kind::BadArgument);
    assert!(refused.message.contains("WebSocket"), "{}", refused.message);
    let mut rest = options("wss://etp.example.org/");
    rest.rest = true;
    assert_eq!(probe(rest).unwrap_err().kind, Kind::BadArgument);
}

/// An HTTP failure of the probe is a refused session; the library's words are kept. Breaks if
/// the mapping sends it to `Local` or `Other`.
#[test]
fn a_probe_that_fails_over_http_is_a_session_refused() {
    let failure = probe_failure(ProbeError::Http("HTTP 503".into()));
    assert_eq!(failure.kind, Kind::SessionRefused);
    assert!(failure.message.contains("503"), "{}", failure.message);
}
