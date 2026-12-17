//! `pack::save`: a downloaded package to disk, on fabricated data. Nothing
//! here reads a fixture or opens a session.
//!
//! The rule under test: the archive goes where the caller said, each array
//! beside it under the name the package gives it, and a name that would leave
//! the archive's folder is refused before anything is written.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use energyml_etp_store::pack::{Packed, PackedArray, packed_array_data, save};
use energyml_storage::array::ArrayValues;

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// A folder of its own under the system's temporary one.
fn scratch() -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "retp-pack-save-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn array(file: &str, path: &str) -> PackedArray {
    PackedArray {
        file: file.into(),
        path: path.into(),
        dimensions: vec![2, 3],
        values: ArrayValues::F32(vec![0.0, 1.0, 2.0, 3.0, 4.0, 5.0]),
    }
}

fn packed(arrays: Vec<PackedArray>) -> Packed {
    Packed {
        epc: b"fabricated archive bytes".to_vec(),
        arrays,
        objects: 1,
        left_out: Vec::new(),
        taken: BTreeMap::new(),
    }
}

#[test]
fn the_archive_and_each_array_are_written_beside_each_other() {
    let dir = scratch();
    let target = dir.join("out").join("model.epc");
    let package = packed(vec![array("model.h5", "/a"), array("sub/more.h5", "/b")]);
    let mut seen: Vec<(PathBuf, String)> = Vec::new();
    let saved = save(&package, &target, |file: &Path, one: &PackedArray| {
        seen.push((file.to_path_buf(), one.path.clone()));
        std::fs::write(file, b"x").map_err(|why| why.to_string())
    })
    .unwrap();
    assert_eq!(std::fs::read(&target).unwrap(), b"fabricated archive bytes");
    assert_eq!(saved.epc, target);
    assert_eq!(
        seen,
        vec![
            (dir.join("out").join("model.h5"), "/a".to_string()),
            (dir.join("out").join("sub").join("more.h5"), "/b".to_string()),
        ]
    );
    assert_eq!(saved.arrays, vec![seen[0].0.clone(), seen[1].0.clone()]);
    assert!(dir.join("out").join("sub").join("more.h5").is_file());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_file_name_that_leaves_the_archive_folder_is_refused_before_anything_is_written() {
    let dir = scratch();
    for bad in ["../escape.h5", "a/../../escape.h5", "", "/etc/escape.h5"] {
        let target = dir.join("model.epc");
        let package = packed(vec![array("fine.h5", "/a"), array(bad, "/b")]);
        let mut called = 0;
        let why = save(&package, &target, |_: &Path, _: &PackedArray| {
            called += 1;
            Ok(())
        })
        .unwrap_err();
        assert!(why.contains("refused") && why.contains("/b"), "{bad:?}: {why}");
        assert_eq!(called, 0, "{bad:?}: nothing is written once a name is refused");
        assert!(!target.exists(), "{bad:?}: not even the archive");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_failing_array_stops_the_save_and_names_itself() {
    let dir = scratch();
    let target = dir.join("model.epc");
    let package = packed(vec![array("one.h5", "/first"), array("two.h5", "/second")]);
    let why = save(&package, &target, |_: &Path, one: &PackedArray| {
        if one.path == "/second" {
            Err("disk full".to_string())
        } else {
            Ok(())
        }
    })
    .unwrap_err();
    assert!(why.contains("/second") && why.contains("disk full"), "{why}");
    assert!(
        target.is_file(),
        "the archive is written first, so that it names what is missing"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_packed_array_becomes_the_storage_array_of_its_shape_and_type() {
    let data = packed_array_data(&array("a.h5", "/a"));
    assert_eq!(data.metadata.dimensions, vec![2, 3]);
    assert_eq!(data.metadata.element_type, "float");
    assert_eq!(data.values.len(), 6);
}
