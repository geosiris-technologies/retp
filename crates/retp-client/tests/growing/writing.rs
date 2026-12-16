//! Continuous writing and watching (`growing::rows`, `growing::writer`,
//! `growing::watch`, `growing::journal`) against the store double. Each test
//! names the line of the library to break to make it fail.

use std::cell::Cell;
use std::path::PathBuf;
use std::time::Duration;

use retp_client::growing::journal::{Journal, ReceivedRecord, SentRecord, acknowledged_uids, read_lines};
use retp_client::growing::rows::{NewPart, PartsFrom, RowFormat, RowParser, StationUnits};
use retp_client::growing::watch::{PartWatcher, Via, WatchOptions};
use retp_client::growing::writer::{
    FollowedFile, FromParts, GrowingWriter, ParsedLines, Stop, WriterOptions,
};

use super::*;

/// A path of its own in the temporary directory, for one test.
fn scratch(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("retp-growing-{}-{name}", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path
}

fn new_part(uid: &str, min: f64, max: f64) -> NewPart {
    NewPart {
        uid: uid.into(),
        index: Some(min),
        data: part(uid, min, max).data,
    }
}

fn sections(count: usize) -> Vec<NewPart> {
    (0..count)
        .map(|i| new_part(&format!("s{i:02}"), 100.0 * i as f64, 100.0 * i as f64 + 50.0))
        .collect()
}

fn options(batch_size: usize) -> WriterOptions {
    WriterOptions {
        batch_size,
        poll: Duration::from_millis(1),
        ..WriterOptions::default()
    }
}

/// The CSV row of a station and its JSON Lines row are the same part: the
/// XML of a WITSML 2.1 `TrajectoryStation` whose index is the row's own
/// measured depth, and whose uid derives from it (`md-1000`).
/// Break: in `station_part`, write `index: None` - the first assertion on
/// the index fails.
#[test]
fn a_station_row_is_a_part_indexed_by_its_own_depth() {
    let stations = PartsFrom::TrajectoryStation(StationUnits::default());
    let mut csv = RowParser::new(stations.clone(), RowFormat::Csv).created_at(T0);
    assert_eq!(csv.parse("MD;Incl;Azi").unwrap(), None);
    let from_csv = csv.parse("1000;1.5;90").unwrap().unwrap();
    assert_eq!(from_csv.index, Some(1000.0));
    assert_eq!(from_csv.uid, "md-1000");
    let xml = String::from_utf8(from_csv.data.clone()).unwrap();
    assert!(
        xml.contains("<eml:Md><eml:MeasuredDepth uom=\"m\">1000</eml:MeasuredDepth></eml:Md>"),
        "{xml}"
    );
    assert!(
        xml.contains("<Incl uom=\"dega\">1.5</Incl><Azi uom=\"dega\">90</Azi>"),
        "{xml}"
    );
    let mut jsonl = RowParser::new(stations, RowFormat::JsonLines).created_at(T0);
    let from_json = jsonl
        .parse(r#"{"md": 1000, "incl": "1.5", "Azimuth": 90}"#)
        .unwrap()
        .unwrap();
    assert_eq!(from_json, from_csv);
    // A row with a value short is said with its line.
    let short = csv.parse("1010;2").unwrap_err();
    assert_eq!(short.line, 3);
}

/// A line of XML goes as given, its uid read from its root element; one
/// whose root has none is refused with its line - never sent with a uid
/// made up.
/// Break: in `root_uid`, accept a `uid` preceded by anything (drop the
/// whitespace test) - `<p xuid="..">` then gives a uid.
#[test]
fn raw_xml_goes_as_given_and_a_part_without_uid_is_refused() {
    let mut parser = RowParser::new(PartsFrom::Xml, RowFormat::JsonLines);
    let line = "<p uid=\"x1\" min=\"1\" max=\"2\"/>";
    let given = parser.parse(line).unwrap().unwrap();
    assert_eq!(given.uid, "x1");
    assert_eq!(given.data, line.as_bytes());
    let error = parser.parse("<p xuid=\"x2\" min=\"1\" max=\"2\"/>").unwrap_err();
    assert_eq!(error.line, 2);
}

/// Parts in batches of `batch_size`, one `PutParts` each, and a send
/// journal of one line per part, acknowledged.
/// Break: in `GrowingWriter::run`, send when `batch.len() > size` - the
/// batches are then of 4 and 3, two `PutParts`.
#[test]
fn the_writer_sends_in_batches_and_journals_each_part() {
    let (mut client, puts) = open(None);
    put_growing_headers(&mut client, &[header(false)]).unwrap();
    let path = scratch("batches.jsonl");
    let mut writer = GrowingWriter::new(GROWN, options(3)).journal(Journal::create(&path).unwrap());
    let mut batches = Vec::new();
    let report = writer.run(
        &mut client,
        &mut FromParts(sections(7).into_iter()),
        &mut |records| batches.push(records.len()),
    );
    assert_eq!(report.stopped, Stop::SourceEnded);
    assert_eq!((report.sent, report.acknowledged, report.batches), (7, 7, 3));
    assert_eq!(batches, [3, 3, 1]);
    assert_eq!(puts.load(Ordering::SeqCst), 3);
    let journal: Vec<SentRecord> = read_lines(&path)
        .unwrap()
        .iter()
        .map(|line| SentRecord::from_json(line).unwrap())
        .collect();
    assert_eq!(journal.len(), 7);
    assert!(journal.iter().all(|r| r.outcome.is_ok()));
    assert_eq!(journal[6].batch, 3);
    let all = md_interval(0.0, 1000.0, "ft", "");
    assert_eq!(
        get_parts_by_range(&mut client, GROWN, &all, false, "xml")
            .unwrap()
            .items
            .len(),
        7
    );
    let _ = std::fs::remove_file(&path);
}

/// One uid once per message (§23.34.6): a part given again starts the next
/// batch, and goes as an update.
/// Break: in `GrowingWriter::run`, drop the cut before a repeated uid - one
/// `PutParts` carries `a` twice, and the count of `PutParts` is 1.
#[test]
fn a_part_given_again_goes_in_the_next_message() {
    let (mut client, puts) = open(None);
    put_growing_headers(&mut client, &[header(false)]).unwrap();
    let parts = vec![
        new_part("a", 0.0, 1.0),
        new_part("b", 1.0, 2.0),
        new_part("a", 0.0, 1.5),
    ];
    let mut writer = GrowingWriter::new(GROWN, options(10));
    let report = writer.run(&mut client, &mut FromParts(parts.into_iter()), &mut |_| {});
    assert_eq!(report.stopped, Stop::SourceEnded);
    assert_eq!(puts.load(Ordering::SeqCst), 2);
    let back = get_parts(&mut client, GROWN, &["a".to_string()], "xml").unwrap();
    assert_eq!(back["a"].as_ref().unwrap().data, part("a", 0.0, 1.5).data);
}

/// The store refuses a part: the writer stops there, and says which part
/// and why - nothing after it is sent.
/// Break: in `GrowingWriter::send`, drop the `keep_going` test - the writer
/// goes on and stops `SourceEnded`.
#[test]
fn a_refused_part_stops_the_writer_by_name() {
    let (mut client, puts) = open(None);
    put_growing_headers(&mut client, &[header(false)]).unwrap();
    let bad = NewPart {
        uid: "bad".into(),
        index: None,
        data: b"<p uid=\"bad\"/>".to_vec(),
    };
    let parts = vec![new_part("a", 0.0, 1.0), bad, new_part("c", 2.0, 3.0)];
    let mut writer = GrowingWriter::new(GROWN, options(1));
    let report = writer.run(&mut client, &mut FromParts(parts.into_iter()), &mut |_| {});
    match &report.stopped {
        Stop::Refused { uid, error } => {
            assert_eq!(uid, "bad");
            assert_eq!(error.code, EtpError::EINVALID_OBJECT.code());
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    assert!(!report.stopped.is_clean());
    assert_eq!(puts.load(Ordering::SeqCst), 2);
}

/// A second run reads the journal of the first and leaves out what the
/// store acknowledged: a writer stopped half way starts again where it was.
/// Break: in `GrowingWriter::run`, drop the `self.done` test - the second
/// run sends the 5 parts again.
#[test]
fn a_second_run_skips_what_the_journal_says_was_acknowledged() {
    let (mut client, puts) = open(None);
    put_growing_headers(&mut client, &[header(false)]).unwrap();
    let path = scratch("resume.jsonl");
    let first = WriterOptions {
        max_parts: Some(2),
        ..options(1)
    };
    let mut writer = GrowingWriter::new(GROWN, first).journal(Journal::create(&path).unwrap());
    let report = writer.run(&mut client, &mut FromParts(sections(5).into_iter()), &mut |_| {});
    assert_eq!((report.stopped.clone(), report.sent), (Stop::MaxParts, 2));
    let done = acknowledged_uids(&path).unwrap();
    assert_eq!(done.len(), 2);
    let mut again = GrowingWriter::new(GROWN, options(1))
        .journal(Journal::append(&path).unwrap())
        .skipping(done);
    let report = again.run(&mut client, &mut FromParts(sections(5).into_iter()), &mut |_| {});
    assert_eq!((report.skipped, report.sent), (2, 3));
    assert_eq!(puts.load(Ordering::SeqCst), 5);
    assert_eq!(read_lines(&path).unwrap().len(), 5);
    let _ = std::fs::remove_file(&path);
}

/// A file followed as it grows: what is added after the writer started is
/// sent too, up to the end line.
/// Break: in `ParsedLines::poll`, give `End` for `Polled::Nothing` - the
/// writer stops after the first station.
#[test]
fn a_followed_file_is_written_as_it_grows() {
    let (mut client, _) = open(None);
    put_growing_headers(&mut client, &[header(false)]).unwrap();
    let path = scratch("followed.csv");
    std::fs::write(&path, "md,incl,azi\n100,1,2\n").unwrap();
    let parser = RowParser::new(
        PartsFrom::TrajectoryStation(StationUnits::default()),
        RowFormat::Csv,
    )
    .created_at(T0);
    let mut source = ParsedLines::new(FollowedFile::new(&path), parser).ending_at("END");
    let grown = Cell::new(false);
    let mut writer = GrowingWriter::new(GROWN, options(1));
    let report = writer.run(&mut client, &mut source, &mut |_| {
        // The file grows once the first station is acknowledged.
        if !grown.replace(true) {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new().append(true).open(&path).unwrap();
            file.write_all(b"110,1.5,3\nEND\n").unwrap();
        }
    });
    assert_eq!(report.stopped, Stop::SourceEnded);
    assert_eq!(report.acknowledged, 2);
    let back = get_parts(
        &mut client,
        GROWN,
        &["md-100".to_string(), "md-110".to_string()],
        "xml",
    )
    .unwrap();
    assert!(back.values().all(Result::is_ok), "{back:?}");
    let _ = std::fs::remove_file(&path);
}

/// A watcher on another session hears what the writer writes - by
/// GrowingObjectNotification (7) when the session agreed it -, and its
/// receive journal names each part; `stop` ends the subscription.
/// Break: in `PartWatcher::next`, keep the notifications whose subscription
/// is *not* this watch's - nothing is heard.
#[test]
fn a_watcher_hears_the_writer_and_journals_each_part() {
    let hub = Hub::default();
    let (mut writing, _) = open_on(&hub, 1, None);
    let (mut watching, _) = open_on(&hub, 2, None);
    put_growing_headers(&mut writing, &[header(false)]).unwrap();
    let path = scratch("heard.jsonl");
    let mut options_7 = WatchOptions::new(Uuid([0x77; 16]));
    options_7.include_object_data = true;
    let mut watcher = PartWatcher::start(&mut watching, GROWN, options_7)
        .unwrap()
        .unwrap()
        .journal(Journal::create(&path).unwrap());
    assert_eq!(watcher.via(), Via::Parts);
    let mut writer = GrowingWriter::new(GROWN, options(2));
    writer.run(&mut writing, &mut FromParts(sections(4).into_iter()), &mut |_| {});
    let mut events = Vec::new();
    for _ in 0..10 {
        events.extend(watcher.next(&mut watching).unwrap());
    }
    assert_eq!(events.len(), 2, "{events:?}");
    let heard: Vec<ReceivedRecord> = read_lines(&path)
        .unwrap()
        .iter()
        .map(|line| ReceivedRecord::from_json(line).unwrap())
        .collect();
    let uids: Vec<String> = heard.iter().flat_map(|r| r.uids.clone()).collect();
    assert_eq!(uids, ["s00", "s01", "s02", "s03"]);
    assert!(
        heard
            .iter()
            .all(|r| r.event == "PartsChanged" && r.kind.as_deref() == Some("insert"))
    );
    assert!(
        heard
            .iter()
            .flat_map(|r| r.fingerprints.iter())
            .all(Option::is_some)
    );
    assert_eq!(
        watcher.stop(&mut watching).unwrap(),
        Ok("unsubscribed by the customer".to_string())
    );
    assert_eq!(hub.subscriptions(), 0);
    let _ = std::fs::remove_file(&path);
}
