//! The two-client scenario of `examples/growing_scenarios.rs`, in process:
//! a writer, two watchers - one with the parts' data, one without - and a
//! third session that reads back, on one store double. The three sources
//! (send journal, receive journals, the final `GetPartsByRange`) are
//! confronted by `growing::check::confront`.

use std::collections::BTreeMap;
use std::time::Duration;

use retp_client::growing::check::synthetic::Plan;
use retp_client::growing::check::{Discrepancy, confront};
use retp_client::growing::journal::{ReceivedRecord, SentRecord};
use retp_client::growing::watch::{PartWatcher, WatchOptions};
use retp_client::growing::writer::{FromParts, GrowingWriter, Stop, WriterOptions};

use super::*;

/// A WITSML 2.1 trajectory, the growing data object of the scenario.
const TRAJECTORY: &str = "eml:///witsml21.Trajectory(6a000000-0000-4000-8000-0000000000aa)";

fn trajectory_header() -> DataObject {
    DataObject {
        resource: Resource {
            uri: TRAJECTORY.into(),
            ..Default::default()
        },
        format: "xml".into(),
        data: b"<Trajectory/>".to_vec(),
        ..Default::default()
    }
}

struct Run {
    sent: Vec<SentRecord>,
    heard: Vec<Vec<ReceivedRecord>>,
    held: Vec<ObjectPart>,
    revisions: BTreeMap<String, u32>,
    plan: Plan,
}

/// Write `count` stations in batches of `batch`, then rewrite the first
/// `rewrite` of them (revision 1) - updates, heard as such -; two watchers
/// listen; a third session reads back.
fn run(count: u64, batch: usize, rewrite: u64) -> Run {
    let hub = Hub::default();
    let (mut writing, _) = open_on(&hub, 1, None);
    let (mut with_data, _) = open_on(&hub, 2, None);
    let (mut uids_only, _) = open_on(&hub, 3, None);
    let (mut reading, _) = open_on(&hub, 4, None);
    let created = retp_client::growing::writer::create(&mut writing, &trajectory_header()).unwrap();
    assert_eq!(created, Ok(()));

    let mut first = WatchOptions::new(Uuid([0xA1; 16]));
    first.include_object_data = true;
    let mut watchers = [
        PartWatcher::start(&mut with_data, TRAJECTORY, first)
            .unwrap()
            .unwrap(),
        PartWatcher::start(&mut uids_only, TRAJECTORY, WatchOptions::new(Uuid([0xA2; 16])))
            .unwrap()
            .unwrap(),
    ];

    let plan = Plan::default();
    let options = WriterOptions {
        batch_size: batch,
        poll: Duration::from_millis(1),
        ..WriterOptions::default()
    };
    let mut sent = Vec::new();
    let mut writer = GrowingWriter::new(TRAJECTORY, options);
    let report = writer.run(
        &mut writing,
        &mut FromParts(plan.parts(0..count, 0).into_iter()),
        &mut |r| sent.extend_from_slice(r),
    );
    assert_eq!(report.stopped, Stop::SourceEnded);
    let mut revisions = BTreeMap::new();
    if rewrite > 0 {
        let report = writer.run(
            &mut writing,
            &mut FromParts(plan.parts(0..rewrite, 1).into_iter()),
            &mut |r| sent.extend_from_slice(r),
        );
        assert_eq!(report.stopped, Stop::SourceEnded);
        for rank in 0..rewrite {
            revisions.insert(plan.uid(rank), 1);
        }
    }

    let mut heard = Vec::new();
    for (watcher, session) in watchers.iter_mut().zip([&mut with_data, &mut uids_only]) {
        let mut records = Vec::new();
        for _ in 0..(count as usize + 10) {
            for event in watcher.next(session).unwrap() {
                records.push(event.record(0, retp_client::growing::journal::monotonic_micros()));
            }
        }
        heard.push(records);
    }
    let (held, cut) = plan.read_back(&mut reading, TRAJECTORY, 0..count, 7).unwrap();
    assert_eq!(cut, None);
    Run {
        sent,
        heard,
        held,
        revisions,
        plan,
    }
}

impl Run {
    fn confront(&self) -> Vec<Discrepancy> {
        let check = |part: &ObjectPart| self.plan.check(part, &self.revisions);
        confront(&self.sent, &self.heard, &self.held, &check, None).discrepancies
    }
}

/// Twenty-five stations in batches of four, the first six rewritten: the
/// three sources agree - no gap, no duplicate, the order kept, the values
/// those of the plan, the watcher with data heard the last version.
/// Break: in `PartNotification::of`, give `parts: Vec::new()` for a
/// `PartsChanged` - no watcher hears of a part, and `NotHeard` comes back.
#[test]
fn a_writer_two_watchers_and_a_reader_agree() {
    let run = run(25, 4, 6);
    assert_eq!(run.held.len(), 25);
    assert_eq!(run.sent.len(), 31);
    assert_eq!(run.confront(), vec![]);
    // The rewritten ones were heard as updates.
    let updates: usize = run.heard[0]
        .iter()
        .filter(|r| r.kind.as_deref() == Some("update"))
        .map(|r| r.uids.len())
        .sum();
    assert_eq!(updates, 6);
}

/// The checker can fail: a part lost from what the store holds is a gap,
/// a watcher that missed a notification is a gap, a part whose value was
/// changed is a wrong value, and two notifications swapped is an order.
/// Break: in `confront`, drop the `Missing` push - the first assertion
/// fails.
#[test]
fn the_checker_finds_what_was_broken_on_purpose() {
    let mut run = run(12, 3, 0);
    assert_eq!(run.confront(), vec![]);
    let lost = run.held.remove(5);
    assert!(run.confront().contains(&Discrepancy::Missing {
        uid: lost.uid.clone()
    }));
    run.held.insert(5, lost);

    let missed = run.heard[1].remove(1);
    let found = run.confront();
    for uid in &missed.uids {
        assert!(
            found.contains(&Discrepancy::NotHeard {
                watcher: 1,
                uid: uid.clone()
            }),
            "{found:?}"
        );
    }
    run.heard[1].insert(1, missed);

    let original = run.held[2].data.clone();
    let text = String::from_utf8(original.clone()).unwrap();
    let tampered = text.replacen("<Azi uom=\"dega\">", "<Azi uom=\"dega\">1", 1);
    run.held[2].data = tampered.into_bytes();
    assert!(matches!(
        run.confront().as_slice(),
        [Discrepancy::WrongValue { .. }]
    ));
    run.held[2].data = original;

    // The same part written again by a store under its own prefixes is the
    // same part: the values are read by local name, not by the text of a tag.
    // Break: in `element_number`, compare the qualified name, not the local
    // one - this assertion fails.
    let original = run.held[3].data.clone();
    let text = String::from_utf8(original.clone()).unwrap();
    let prefixed = text
        .replace(
            "<Incl ",
            "<w:Incl xmlns:w=\"http://www.energistics.org/energyml/data/witsmlv2\" ",
        )
        .replace("</Incl>", "</w:Incl>")
        .replace(
            "<Azi ",
            "<w:Azi xmlns:w=\"http://www.energistics.org/energyml/data/witsmlv2\" ",
        )
        .replace("</Azi>", "</w:Azi>");
    assert_ne!(prefixed, text, "the part has unprefixed Incl and Azi to prefix");
    run.held[3].data = prefixed.into_bytes();
    assert_eq!(run.confront(), vec![]);
    run.held[3].data = original;

    run.heard[0].swap(0, 2);
    assert!(
        run.confront()
            .iter()
            .any(|d| matches!(d, Discrepancy::OutOfOrder { watcher: 0, .. })),
        "{:?}",
        run.confront()
    );
}
