//! A packed dataspace to disk (`download_epc(path=...)`) and a directory download's report: what the
//! bridge makes of the library's `pack::save_with` and `download::DownloadReport`, with no server.
//!
//! The arrays are written by a backend of this file that remembers what it was asked, so that no
//! HDF5 library is needed. Files go under the test target directory of the build, inside the
//! repository's `target`, and are removed after.

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use energyml_etp_store::pack::{Packed, PackedArray};
use energyml_storage::array::{ArrayBuffer, ArrayData, ArrayMetadata, ArrayValues};
use energyml_storage::backend::ArrayBackend;
use energyml_storage::error::{Error, Result};
use retp_client::download::{DownloadReport, Stopped};
use retp_client::resume::{RunError, Setback};
use retp_python::session::{DownloadSummary, Kind, download_stopped, save_packed, setback_note};
use retp_types::datatypes::ErrorInfo;

/// A backend that only writes, and remembers what: `(file, path in file, number of values)`.
#[derive(Default)]
struct Recording {
    written: Mutex<Vec<(PathBuf, String, usize)>>,
}

impl ArrayBackend for Recording {
    fn name(&self) -> &'static str {
        "recording"
    }

    fn handles(&self, _mime: Option<&str>, _file: &Path) -> bool {
        false
    }

    fn metadata(&self, file: &Path, path_in_file: &str) -> Result<ArrayMetadata> {
        Err(Error::NotFound(format!("{}:{path_in_file}", file.display())))
    }

    fn read(&self, file: &Path, path_in_file: &str, _start: &[i64], _count: &[i64]) -> Result<ArrayData> {
        Err(Error::NotFound(format!("{}:{path_in_file}", file.display())))
    }

    fn read_into(
        &self,
        file: &Path,
        path_in_file: &str,
        _start: &[i64],
        _count: &[i64],
        _out: &mut ArrayBuffer<'_>,
    ) -> Result<ArrayMetadata> {
        Err(Error::NotFound(format!("{}:{path_in_file}", file.display())))
    }

    fn writes(&self) -> bool {
        true
    }

    fn write(&self, file: &Path, path_in_file: &str, data: &ArrayData) -> Result<()> {
        self.written
            .lock()
            .unwrap()
            .push((file.to_path_buf(), path_in_file.to_string(), data.values.len()));
        Ok(())
    }
}

/// A folder of its own under the build's test directory, empty.
fn folder(name: &str) -> PathBuf {
    let folder = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("retp-python-packages")
        .join(name);
    let _ = std::fs::remove_dir_all(&folder);
    std::fs::create_dir_all(&folder).unwrap();
    folder
}

fn package(file: &str) -> Packed {
    Packed {
        epc: b"PK-the-archive".to_vec(),
        arrays: vec![PackedArray {
            file: file.to_string(),
            path: "/RESQML/points".to_string(),
            dimensions: vec![2, 3],
            values: ArrayValues::F64(vec![0.0; 6]),
        }],
        objects: 1,
        left_out: Vec::new(),
        taken: Default::default(),
    }
}

/// The archive is written at the path, and each array into the file the package names for it,
/// beside the archive.
#[test]
fn a_package_is_written_with_its_arrays_beside_it() {
    let folder = folder("written");
    let epc = folder.join("out.epc");
    let backend = Recording::default();
    let saved = save_packed(&package("points.h5"), epc.to_str().unwrap(), &backend).unwrap();
    assert_eq!(std::fs::read(&epc).unwrap(), b"PK-the-archive");
    assert_eq!(saved.epc, epc);
    assert_eq!(saved.arrays, [folder.join("points.h5")]);
    assert_eq!(
        *backend.written.lock().unwrap(),
        [(folder.join("points.h5"), "/RESQML/points".to_string(), 6)]
    );
    let _ = std::fs::remove_dir_all(&folder);
}

/// A file name that leaves the archive's folder is refused by the library, as a local failure
/// (`LocalError`), **before anything is written**: not the archive, not an array.
#[test]
fn a_file_name_that_leaves_the_folder_is_refused_and_nothing_is_written() {
    let folder = folder("escape");
    let epc = folder.join("out.epc");
    let backend = Recording::default();
    for name in ["../escape.h5", "/etc/escape.h5", ""] {
        let refusal = save_packed(&package(name), epc.to_str().unwrap(), &backend).unwrap_err();
        assert_eq!(refusal.kind, Kind::Local, "{name}: {}", refusal.message);
        assert!(refusal.message.contains("refused"), "{name}: {}", refusal.message);
    }
    assert!(
        !epc.exists(),
        "the archive was written for a package that is refused"
    );
    assert!(backend.written.lock().unwrap().is_empty());
    let _ = std::fs::remove_dir_all(&folder);
}

#[test]
fn a_path_that_names_no_file_is_a_wrong_argument() {
    let refusal = save_packed(&package("points.h5"), "", &Recording::default()).unwrap_err();
    assert_eq!(refusal.kind, Kind::BadArgument);
}

// ---- the directory download ---------------------------------------------------

#[test]
fn a_download_report_crosses_with_its_failures_and_its_setbacks() {
    let report = DownloadReport {
        listed: 4,
        written: 2,
        already_there: 1,
        failed: vec![(
            "eml:///dataspace('d')/x.A(1)".into(),
            ErrorInfo {
                message: "gone".into(),
                code: 11,
            },
        )],
        unnamed: vec!["eml:///dataspace('d')".into()],
        listing_cut_short: None,
    };
    let flat = DownloadSummary::of(report, vec!["a new session".into()]);
    assert_eq!((flat.listed, flat.written, flat.already_there), (4, 2, 1));
    assert_eq!(flat.failed[0].1.kind, Kind::Server);
    assert_eq!(flat.failed[0].1.code, Some(11));
    assert_eq!(flat.unnamed.len(), 1);
    assert_eq!(flat.setbacks, ["a new session"]);
    assert!(!flat.complete, "a failed object makes the download incomplete");

    let whole = DownloadSummary::of(
        DownloadReport {
            listed: 1,
            written: 1,
            ..DownloadReport::default()
        },
        Vec::new(),
    );
    assert!(whole.complete);
}

/// A listing cut short is kept, with its code, and the download is not complete.
#[test]
fn a_listing_cut_short_is_kept_and_says_incomplete() {
    let report = DownloadReport {
        listing_cut_short: Some(ErrorInfo {
            message: "too busy".into(),
            code: 6,
        }),
        ..DownloadReport::default()
    };
    let flat = DownloadSummary::of(report, Vec::new());
    let cut = flat.listing_cut_short.as_ref().expect("kept");
    assert_eq!((cut.kind, cut.code), (Kind::Server, Some(6)));
    assert!(!flat.complete);
}

#[test]
fn a_setback_is_said_in_words() {
    let note = setback_note(&Setback::Reconnecting {
        step: "batch 3".into(),
        attempt: 1,
        max: 3,
        pause: std::time::Duration::from_secs(2),
        why: "the connection fell".into(),
    });
    assert!(
        note.contains("batch 3") && note.contains("a new session in 2 s") && note.contains("1 of 3"),
        "{note}"
    );
    let reopened = setback_note(&Setback::Reopened {
        resumed: false,
        refused: Some("ENOT_FOUND".into()),
        since: None,
        too_late: false,
    });
    assert!(
        reopened.contains("a new session") && reopened.contains("ENOT_FOUND"),
        "{reopened}"
    );
}

/// A run that gave up is a lost connection; one that could not write a file is a local failure; both
/// say how many files were written before, because they stay.
#[test]
fn a_download_that_stopped_says_what_was_written_before() {
    let gave_up = Stopped {
        why: RunError::GaveUp {
            step: "batch 2".into(),
            attempts: 3,
            last: "the connection fell".into(),
        },
        report: DownloadReport {
            written: 5,
            ..DownloadReport::default()
        },
    };
    let failure = download_stopped(&gave_up);
    assert_eq!(failure.kind, Kind::ConnectionLost);
    assert!(failure.message.contains("5 written"), "{}", failure.message);

    let io = Stopped {
        why: RunError::Final(retp_client::download::DownloadError::Io {
            path: PathBuf::from("out/x.xml"),
            why: std::io::Error::other("disk full"),
        }),
        report: DownloadReport::default(),
    };
    let failure = download_stopped(&io);
    assert_eq!(failure.kind, Kind::Local);
    assert!(failure.message.contains("disk full"), "{}", failure.message);
}

/// What `Incomplete` says of a download that is not complete: the counts, and every reason.
/// Break: leave the cut-short listing out of `incomplete_words` - the second assertion fails.
#[test]
fn an_incomplete_download_says_why_in_words() {
    let report = DownloadReport {
        listed: 4,
        written: 2,
        already_there: 1,
        failed: vec![(
            "eml:///dataspace('d')/x.A(1)".into(),
            ErrorInfo {
                message: "gone".into(),
                code: 11,
            },
        )],
        listing_cut_short: Some(ErrorInfo {
            message: "too busy".into(),
            code: 6,
        }),
        ..DownloadReport::default()
    };
    let words = DownloadSummary::of(report, Vec::new()).incomplete_words();
    assert!(
        words.contains("2 of 4") && words.contains("1 object(s)"),
        "{words}"
    );
    assert!(words.contains("listing was cut short: too busy"), "{words}");
}
