//! Two clients and more on one growing data object: one writes, others are
//! subscribed to its parts, a last one reads back - and three sources of the
//! same facts are confronted.
//!
//! A test of a server's GrowingObject (protocol 6) and
//! GrowingObjectNotification (protocol 7), ETP v1.2 chapters 11 and 12:
//!
//! 1. **append** - a writer appends synthetic trajectory stations in batches,
//!    a pause between two; watcher A (with the parts' data) and watcher B (uids
//!    only), each on its own session, listen;
//! 2. **rewrite** - the writer rewrites the first stations with new values:
//!    the watchers hear updates (`PartsChanged`, `update`, §12.2.2 row 12.2),
//!    and watcher C, subscribed only now, hears those and nothing before;
//! 3. **read back** - a fourth session reads every part (`GetPartsByRange`).
//!
//! The send journal (what the store acknowledged), the receive journals
//! (what each watcher heard) and the parts read back are confronted
//! (`retp_client::growing::check::confront`): gaps, duplicates, order, values
//! (recomputed from each station's own depth, never read from a journal)
//! and latency, against the store's `ChangePropagationPeriod` (§3.3.2.2)
//! and a margin. The first scenario with a discrepancy prints them and exits
//! with 1.
//!
//! The server and its credentials come from the environment, never from the
//! code; the scenario **writes**, so it does nothing unless a dataspace made
//! for the test is named:
//!
//! ```text
//! RETP_URL=wss://host/etp RETP_TOKEN=... RETP_WRITE_DATASPACE=scratch \
//!   cargo run --example growing_scenarios
//! ```
//!
//! | Variable | Meaning |
//! |---|---|
//! | `RETP_URL` | the ETP endpoint, `wss://...` |
//! | `RETP_TOKEN` | a bearer token, without its scheme (optional) |
//! | `RETP_INSECURE` | `1` skips the certificate check |
//! | `RETP_PARTITION` | an OSDU data partition (`data-partition-id`) |
//! | `RETP_WRITE_DATASPACE` | a dataspace made for the test: the object is written there, and deleted at the end |
//! | `RETP_GROWING_COUNT` | how many stations (50) |
//! | `RETP_GROWING_BATCH` | stations per `PutParts` (5) |
//! | `RETP_GROWING_PERIOD_MS` | the pause between two `PutParts` (200) |
//! | `RETP_GROWING_MARGIN_MS` | added to `ChangePropagationPeriod` for the latency bound (2000) |
//! | `RETP_GROWING_HEADER` | a file with the header XML of the trajectory, `{uuid}` replaced by its uuid; a minimal one otherwise |
//! | `RETP_GROWING_JOURNALS` | a directory where the journals are written (`sent.jsonl`, `heard-A.jsonl`...) |
//!
//! The values are a function of each station's rank and revision
//! (`check::synthetic::Plan`): the same run writes the same values.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use retp_client::growing::check::synthetic::Plan;
use retp_client::growing::check::{Confrontation, confront};
use retp_client::growing::journal::{Journal, ReceivedRecord, SentRecord, monotonic_micros};
use retp_client::growing::watch::{PartWatcher, WatchOptions};
use retp_client::growing::writer::{FromParts, GrowingWriter, Stop, WriterOptions, create};
use retp_client::native::{self, CertificateCheck, Connect, Endpoint};
use retp_client::notifications::uuid_text;
use retp_client::{Client, Clock, ExtraHeaders, SystemClock, delete_data_objects, writing_client};
use retp_proto::capabilities::names;
use retp_proto::credentials::Credentials;
use retp_types::datatypes::object::{DataObject, Resource};

/// Where the server is, from the environment.
#[derive(Clone)]
struct Server {
    url: String,
    token: Option<String>,
    insecure: bool,
    partition: Option<String>,
}

impl Server {
    /// A new session, writing.
    fn open(&self, name: &str) -> Result<Client<native::WebSocketTransport, SystemClock>, String> {
        let mut endpoint = Endpoint::new(&self.url);
        if let Some(token) = &self.token {
            endpoint.credentials = Some(Credentials::bearer(token).map_err(|why| why.to_string())?);
        }
        if self.insecure {
            endpoint.certificates = CertificateCheck::Skip;
        }
        if let Some(partition) = &self.partition {
            endpoint.headers = ExtraHeaders::new()
                .with("data-partition-id", partition)
                .map_err(|why| why.to_string())?;
        }
        let (offer, handlers) = writing_client(name, env!("CARGO_PKG_VERSION"), native::random_uuid(), &[]);
        native::connect(Connect {
            endpoint,
            offer,
            handlers,
            max_message: None,
        })
        .map_err(|why| format!("{name}: {why}"))
    }
}

fn variable(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

fn number(name: &str, default: u64) -> Result<u64, String> {
    match variable(name) {
        Some(text) => text
            .trim()
            .parse()
            .map_err(|_| format!("{name}={text} is not a number")),
        None => Ok(default),
    }
}

/// A watcher on its own session and thread: what it heard, once told to stop.
struct Listening {
    stop: Arc<AtomicBool>,
    heard: thread::JoinHandle<Result<Vec<ReceivedRecord>, String>>,
}

/// Subscribe `name` to `uri` on a new session, and listen until told to
/// stop; returns once the subscription is answered.
fn listen(
    server: &Server,
    uri: &str,
    name: &str,
    with_data: bool,
    journals: Option<PathBuf>,
) -> Result<Listening, String> {
    let (ready, started) = mpsc::channel();
    let stop = Arc::new(AtomicBool::new(false));
    let (server, uri, label) = (server.clone(), uri.to_string(), name.to_string());
    let name = label.clone();
    let stopping = Arc::clone(&stop);
    let heard = thread::spawn(move || -> Result<Vec<ReceivedRecord>, String> {
        let mut session = match server.open(&format!("watcher {name}")) {
            Ok(session) => session,
            Err(why) => {
                let _ = ready.send(Err(why.clone()));
                return Err(why);
            }
        };
        let mut options = WatchOptions::new(native::random_uuid());
        options.include_object_data = with_data;
        let mut watcher = match PartWatcher::start(&mut session, &uri, options) {
            Ok(Ok(watcher)) => watcher,
            Ok(Err(error)) => {
                let why = format!(
                    "watcher {name}: subscription refused: error {}: {}",
                    error.code, error.message
                );
                let _ = ready.send(Err(why.clone()));
                return Err(why);
            }
            Err(why) => {
                let why = format!("watcher {name}: {why}");
                let _ = ready.send(Err(why.clone()));
                return Err(why);
            }
        };
        if let Some(dir) = &journals {
            let path = dir.join(format!("heard-{name}.jsonl"));
            watcher =
                watcher.journal(Journal::create(&path).map_err(|why| format!("{}: {why}", path.display()))?);
        }
        let _ = ready.send(Ok(()));
        let mut records = Vec::new();
        while !stopping.load(Ordering::SeqCst) {
            for event in watcher
                .next(&mut session)
                .map_err(|why| format!("watcher {name}: {why}"))?
            {
                records.push(event.record(SystemClock.now(), monotonic_micros()));
            }
        }
        let _ = watcher.stop(&mut session);
        let _ = session.close("done");
        Ok(records)
    });
    match started.recv() {
        Ok(Ok(())) => Ok(Listening { stop, heard }),
        Ok(Err(why)) => Err(why),
        Err(_) => Err(format!("watcher {label} ended before it was ready")),
    }
}

impl Listening {
    fn finish(self) -> Result<Vec<ReceivedRecord>, String> {
        self.stop.store(true, Ordering::SeqCst);
        self.heard.join().map_err(|_| "a watcher panicked".to_string())?
    }
}

/// Print a confrontation; whether it found nothing.
fn said(scenario: &str, found: &Confrontation, watchers: &[&str]) -> bool {
    if let Some([min, median, p95, max]) = found.latency_summary() {
        println!(
            "{scenario}: latency min {} ms, median {} ms, p95 {} ms, max {} ms",
            min.as_millis(),
            median.as_millis(),
            p95.as_millis(),
            max.as_millis()
        );
    }
    if found.discrepancies.is_empty() {
        println!("{scenario}: the three sources agree");
        return true;
    }
    println!("{scenario}: {} discrepancy(ies)", found.discrepancies.len());
    for discrepancy in found.discrepancies.iter().take(20) {
        // The watchers are numbered in the order given; say their names.
        let text = discrepancy.to_string();
        let text = watchers.iter().enumerate().fold(text, |text, (i, name)| {
            text.replace(&format!("watcher {i} "), &format!("watcher {name} "))
        });
        println!("  {text}");
    }
    false
}

/// The default header: a WITSML 2.1 trajectory with the elements its XSD
/// requires - a citation, an active status, an index by measured depth in
/// metres, and a wellbore (referenced, not written).
fn default_header(uuid: &str, wellbore: &str, now: &str) -> String {
    format!(
        "<Trajectory xmlns=\"{witsml}\" xmlns:eml=\"{eml}\" uuid=\"{uuid}\" schemaVersion=\"2.1\">\
<eml:Citation><eml:Title>retp growing scenario</eml:Title><eml:Originator>retp</eml:Originator>\
<eml:Creation>{now}</eml:Creation><eml:Format>retp growing_scenarios</eml:Format></eml:Citation>\
<eml:ActiveStatus>inactive</eml:ActiveStatus>\
<eml:Index><eml:IndexKind>measured depth</eml:IndexKind><eml:Uom>m</eml:Uom><eml:Direction>increasing</eml:Direction></eml:Index>\
<Wellbore><eml:Uuid>{wellbore}</eml:Uuid><eml:QualifiedType>witsml21.Wellbore</eml:QualifiedType>\
<eml:Title>retp growing scenario</eml:Title></Wellbore>\
</Trajectory>",
        witsml = retp_client::growing::rows::WITSML2_NAMESPACE,
        eml = retp_client::growing::rows::COMMON2_NAMESPACE,
    )
}

fn run() -> Result<bool, String> {
    let Some(url) = variable("RETP_URL") else {
        println!("RETP_URL is not set: nothing to test");
        return Ok(true);
    };
    let Some(dataspace) = variable("RETP_WRITE_DATASPACE") else {
        println!(
            "RETP_WRITE_DATASPACE is not set: this scenario writes, and runs only in a dataspace made for it"
        );
        return Ok(true);
    };
    let server = Server {
        url,
        token: variable("RETP_TOKEN"),
        insecure: variable("RETP_INSECURE").as_deref() == Some("1"),
        partition: variable("RETP_PARTITION"),
    };
    let count = number("RETP_GROWING_COUNT", 50)?;
    let batch = number("RETP_GROWING_BATCH", 5)? as usize;
    let period = Duration::from_millis(number("RETP_GROWING_PERIOD_MS", 200)?);
    let margin = Duration::from_millis(number("RETP_GROWING_MARGIN_MS", 2000)?);
    let journals = variable("RETP_GROWING_JOURNALS").map(PathBuf::from);
    if let Some(dir) = &journals {
        std::fs::create_dir_all(dir).map_err(|why| format!("{}: {why}", dir.display()))?;
    }
    let rewrite = (count / 5).max(1);

    let uuid = uuid_text(&native::random_uuid());
    let uri = format!("eml:///dataspace('{dataspace}')/witsml21.Trajectory({uuid})");
    let mut writing = server.open("writer")?;
    let propagation = writing
        .negotiated()
        .theirs
        .long(names::CHANGE_PROPAGATION_PERIOD)
        .unwrap_or(5);
    let bound = Duration::from_secs(propagation.max(0) as u64) + margin;
    println!(
        "{uri}: {count} stations, {batch} per PutParts, {} ms apart; latency bound {} ms",
        period.as_millis(),
        bound.as_millis()
    );

    let now = retp_client::rest::iso(SystemClock.now());
    let header = match variable("RETP_GROWING_HEADER") {
        Some(path) => std::fs::read_to_string(&path)
            .map_err(|why| format!("{path}: {why}"))?
            .replace("{uuid}", &uuid),
        None => default_header(&uuid, &uuid_text(&native::random_uuid()), &now),
    };
    let header = DataObject {
        resource: Resource {
            uri: uri.clone(),
            name: "retp growing scenario".into(),
            ..Default::default()
        },
        format: "xml".into(),
        data: header.into_bytes(),
        ..Default::default()
    };
    match create(&mut writing, &header).map_err(|why| why.to_string())? {
        Ok(()) => println!("{uri}: header put"),
        Err(error) => {
            return Err(format!(
                "the header was refused: error {}: {}",
                error.code, error.message
            ));
        }
    }

    let outcome = scenarios(
        &server,
        &mut writing,
        &uri,
        count,
        batch,
        rewrite,
        period,
        bound,
        journals,
    );
    // The object goes, whatever happened.
    match delete_data_objects(&mut writing, std::slice::from_ref(&uri), false) {
        Ok(answers) if answers.values().all(Result::is_ok) => println!("{uri}: deleted"),
        Ok(answers) => println!("{uri}: not deleted: {answers:?}"),
        Err(why) => println!("{uri}: not deleted: {why}"),
    }
    let _ = writing.close("done");
    outcome
}

#[allow(clippy::too_many_arguments)]
fn scenarios(
    server: &Server,
    writing: &mut Client<native::WebSocketTransport, SystemClock>,
    uri: &str,
    count: u64,
    batch: usize,
    rewrite: u64,
    period: Duration,
    bound: Duration,
    journals: Option<PathBuf>,
) -> Result<bool, String> {
    let plan = Plan::default();
    let a = listen(server, uri, "A", true, journals.clone())?;
    let b = listen(server, uri, "B", false, journals.clone())?;

    let options = WriterOptions {
        batch_size: batch.max(1),
        period,
        ..WriterOptions::default()
    };
    let mut writer = GrowingWriter::new(uri, options);
    if let Some(dir) = &journals {
        let path = dir.join("sent.jsonl");
        writer = writer.journal(Journal::create(&path).map_err(|why| format!("{}: {why}", path.display()))?);
    }
    let sent = Arc::new(Mutex::new(Vec::<SentRecord>::new()));
    let keep = |records: &[SentRecord]| {
        sent.lock()
            .unwrap_or_else(|p| p.into_inner())
            .extend_from_slice(records)
    };

    // 1. append
    let report = writer.run(
        writing,
        &mut FromParts(plan.parts(0..count, 0).into_iter()),
        &mut |r| keep(r),
    );
    println!(
        "append: {} sent in {} PutParts, {} acknowledged",
        report.sent, report.batches, report.acknowledged
    );
    if report.stopped != Stop::SourceEnded {
        let _ = (a.finish(), b.finish());
        return Err(format!("append stopped: {:?}", report.stopped));
    }
    let appended = sent.lock().unwrap_or_else(|p| p.into_inner()).len();

    // 2. rewrite, with a third watcher subscribed now.
    let c = listen(server, uri, "C", true, journals.clone())?;
    let report = writer.run(
        writing,
        &mut FromParts(plan.parts(0..rewrite, 1).into_iter()),
        &mut |r| keep(r),
    );
    println!(
        "rewrite: {} sent in {} PutParts, {} acknowledged",
        report.sent, report.batches, report.acknowledged
    );
    if report.stopped != Stop::SourceEnded {
        let _ = (a.finish(), b.finish(), c.finish());
        return Err(format!("rewrite stopped: {:?}", report.stopped));
    }

    // What was sent last may still be on its way: wait the bound.
    thread::sleep(bound);
    let heard_a = a.finish()?;
    let heard_b = b.finish()?;
    let heard_c = c.finish()?;

    // 3. read back, on a session of its own.
    let mut reading = server.open("reader")?;
    let (held, cut) = plan
        .read_back(&mut reading, uri, 0..count, 100)
        .map_err(|why| why.to_string())?;
    let _ = reading.close("done");
    if let Some(error) = cut {
        println!("read back: cut short: error {}: {}", error.code, error.message);
        return Ok(false);
    }
    println!("read back: {} part(s)", held.len());

    let sent = sent.lock().unwrap_or_else(|p| p.into_inner()).clone();
    let revisions: BTreeMap<String, u32> = (0..rewrite).map(|rank| (plan.uid(rank), 1)).collect();
    let check = |part: &retp_types::datatypes::object::ObjectPart| plan.check(part, &revisions);

    let all = confront(&sent, &[heard_a, heard_b], &held, &check, Some(bound));
    if !said("append and rewrite (A, B)", &all, &["A", "B"]) {
        return Ok(false);
    }
    // Watcher C came after the append: only the rewrite is its to hear.
    let late = confront(&sent[appended..], &[heard_c], &held, &check, Some(bound));
    // What the store holds was checked above; here only what C heard counts.
    let late = Confrontation {
        discrepancies: late
            .discrepancies
            .into_iter()
            .filter(|d| !matches!(d, retp_client::growing::check::Discrepancy::Unexpected { .. }))
            .collect(),
        latencies: late.latencies,
    };
    Ok(said("subscribed late (C)", &late, &["C"]))
}

fn main() -> ExitCode {
    match run() {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(why) => {
            eprintln!("{why}");
            ExitCode::from(2)
        }
    }
}
