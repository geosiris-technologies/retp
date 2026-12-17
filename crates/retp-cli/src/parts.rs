//! `put-parts`, `get-parts`, `delete-parts`, `replace-parts`, `watch-parts`
//! and `parts-changes`: the parts of a growing data object (GrowingObject,
//! protocol 6; GrowingObjectNotification, protocol 7).
//!
//! The rows, the batches, the pace, the journals and the watch are
//! `retp_client::growing`'s; this file parses the options and prints.

use std::io::BufReader;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::{Args, ValueEnum};
use retp_client::growing::journal::{Journal, acknowledged_uids, monotonic_micros};
use retp_client::growing::rows::{PartsFrom, RowFormat, RowParser, StationUnits};
use retp_client::growing::watch::{PartWatcher, Via, WatchEvent, WatchOptions, change_kind};
use retp_client::growing::writer::{
    FollowedFile, GrowingWriter, LineSource, ParsedLines, PartSource, Polled, ReadLines, Stop, WriterOptions,
};
use retp_client::growing::{
    change_annotations, delete_parts, get_parts, get_parts_by_range, md_interval, parts_metadata,
    replace_parts_by_range,
};
use retp_client::native;
use retp_client::notifications::uuid_text;
use retp_client::{Clock, SystemClock};
use retp_types::datatypes::object::{DataObject, ObjectPart, Resource};
use retp_types::datatypes::{IndexValue, IndexValueItem};

use super::Session;

/// What a row is turned into.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum PartsKind {
    /// The part's XML as given: a line of XML, or JSON Lines with `uid` and
    /// `xml` (and `index`).
    Xml,
    /// A WITSML 2.1 `TrajectoryStation` built from `md`, `incl`, `azi`
    /// (and `uid`) columns or keys.
    TrajectoryStation,
}

/// How the rows are written.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Rows {
    /// One JSON object (or one line of XML) per line.
    Jsonl,
    /// A header line naming the columns, then one row per line; `,`, `;` or
    /// tab between values.
    Csv,
}

/// The options that say how rows become parts.
#[derive(Args, Debug, Clone)]
pub struct RowsArgs {
    /// What a row is.
    #[arg(long, value_enum, default_value = "trajectory-station")]
    pub parts: PartsKind,
    /// How the rows are written; from the file's extension by default
    /// (`.csv`, `.tsv`: csv), JSON Lines otherwise.
    #[arg(long, value_enum)]
    pub rows: Option<Rows>,
    /// The unit of a station's measured depth.
    #[arg(long, default_value = "m")]
    pub md_uom: String,
    /// The unit of a station's angles.
    #[arg(long, default_value = "dega")]
    pub angle_uom: String,
    /// A station's `TypeTrajStation`.
    #[arg(long, default_value = "MD INCL and AZI")]
    pub station_type: String,
    /// The format of the parts' data, as the session agreed it.
    #[arg(long, default_value = "xml")]
    pub format: String,
}

impl RowsArgs {
    fn parser(&self, input: Option<&str>) -> RowParser {
        let from = match self.parts {
            PartsKind::Xml => PartsFrom::Xml,
            PartsKind::TrajectoryStation => PartsFrom::TrajectoryStation(StationUnits {
                md_uom: self.md_uom.clone(),
                angle_uom: self.angle_uom.clone(),
                station_type: self.station_type.clone(),
            }),
        };
        let by_extension = input
            .map(|name| name.to_ascii_lowercase())
            .is_some_and(|name| name.ends_with(".csv") || name.ends_with(".tsv"));
        let format = match self.rows {
            Some(Rows::Csv) => RowFormat::Csv,
            Some(Rows::Jsonl) => RowFormat::JsonLines,
            None if by_extension => RowFormat::Csv,
            None => RowFormat::JsonLines,
        };
        RowParser::new(from, format)
    }
}

/// What `put-parts` takes.
#[derive(Args, Debug)]
pub struct PutPartsArgs {
    /// The growing data object, by URI.
    pub uri: String,
    /// The rows: a file, or `-` (the default) for standard input.
    #[arg(default_value = "-")]
    pub input: String,
    #[command(flatten)]
    pub rows: RowsArgs,
    /// Follow the file as it grows (`tail -f`): what is added later is sent
    /// too, until the end line, the idle time or a bound.
    #[arg(long)]
    pub follow: bool,
    /// A line that ends the input (spaces around it aside), e.g. `END`.
    #[arg(long, value_name = "TEXT")]
    pub end_line: Option<String>,
    /// Stop when nothing new came for this long, in seconds.
    #[arg(long, value_name = "SECONDS")]
    pub idle_timeout: Option<f64>,
    /// At most this many parts per `PutParts`.
    #[arg(long, default_value_t = 1)]
    pub batch_size: usize,
    /// Send a batch not full this long after its first part, in seconds.
    #[arg(long, value_name = "SECONDS", default_value_t = 0.0)]
    pub batch_wait: f64,
    /// At least this long between two `PutParts`, in seconds.
    #[arg(long, value_name = "SECONDS", default_value_t = 0.0)]
    pub period: f64,
    /// Before the first part, put the object's header from this XML file
    /// (`PutGrowingDataObjectsHeader`, without parts).
    #[arg(long, value_name = "HEADER_XML")]
    pub create: Option<PathBuf>,
    /// Record each part sent - uid, index, time, the store's answer - in
    /// this file, one JSON object per line.
    #[arg(long, value_name = "PATH")]
    pub journal: Option<PathBuf>,
    /// Leave out the parts the journal says were acknowledged, and add to
    /// it: a run that stopped goes on where it was.
    #[arg(long, requires = "journal")]
    pub resume: bool,
    /// Stop after this many parts.
    #[arg(long)]
    pub max_parts: Option<usize>,
    /// Stop after this many seconds.
    #[arg(long, value_name = "SECONDS")]
    pub max_seconds: Option<f64>,
    /// Go on after a part the store refused (it stops at the first by
    /// default).
    #[arg(long)]
    pub keep_going: bool,
    /// Print each part sent as a JSON object on standard output.
    #[arg(long)]
    pub json: bool,
}

/// An interval of the index, from the command line.
#[derive(Args, Debug, Clone)]
pub struct RangeArgs {
    /// The start of the interval.
    #[arg(long, allow_hyphen_values = true)]
    pub from: Option<f64>,
    /// The end of the interval.
    #[arg(long, allow_hyphen_values = true)]
    pub to: Option<f64>,
    /// The unit of the index.
    #[arg(long, default_value = "m")]
    pub uom: String,
    /// The vertical datum of the index, if the object has one.
    #[arg(long, default_value = "")]
    pub datum: String,
    /// Only the parts wholly inside the interval; by default the parts that
    /// overlap it are taken too (§11.2.2.1).
    #[arg(long)]
    pub contained: bool,
}

/// What `get-parts` takes.
#[derive(Args, Debug)]
pub struct GetPartsArgs {
    /// The growing data object, by URI.
    pub uri: String,
    /// These parts, by uid (repeatable); otherwise the interval, or every part.
    #[arg(long = "uid", value_name = "UID")]
    pub uids: Vec<String>,
    #[command(flatten)]
    pub range: RangeArgs,
    /// Say the object's index - kind, interval, unit - instead of its parts.
    #[arg(long)]
    pub metadata: bool,
    /// The format of the parts' data.
    #[arg(long, default_value = "xml")]
    pub format: String,
}

/// What `delete-parts` takes.
#[derive(Args, Debug)]
pub struct DeletePartsArgs {
    /// The growing data object, by URI.
    pub uri: String,
    /// The parts, by uid.
    #[arg(required = true)]
    pub uids: Vec<String>,
}

/// What `replace-parts` takes.
#[derive(Args, Debug)]
pub struct ReplacePartsArgs {
    /// The growing data object, by URI.
    pub uri: String,
    /// The replacement rows: a file, or `-` for standard input.
    #[arg(default_value = "-")]
    pub input: String,
    #[command(flatten)]
    pub range: RangeArgs,
    #[command(flatten)]
    pub rows: RowsArgs,
}

/// Which protocol `watch-parts` listens with.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum ViaArg {
    /// GrowingObjectNotification (7) when the session agreed it, else
    /// StoreNotification (5).
    Auto,
    /// GrowingObjectNotification (7): the parts, pushed.
    Parts,
    /// StoreNotification (5): the object's status, and the new parts read.
    Store,
}

/// How `watch-parts` prints.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum WatchFormat {
    /// One line a person reads per event.
    Text,
    /// One JSON object per event - the receive journal's line.
    Jsonl,
}

/// What `watch-parts` takes.
#[derive(Args, Debug)]
pub struct WatchPartsArgs {
    /// The growing data object, by URI.
    pub uri: String,
    /// Have each notification carry the parts' data.
    #[arg(long)]
    pub with_data: bool,
    /// The protocol to listen with.
    #[arg(long, value_enum, default_value = "auto")]
    pub via: ViaArg,
    /// How events are printed on standard output.
    #[arg(long, value_enum, default_value = "text")]
    pub format: WatchFormat,
    /// Also record each event in this file, one JSON object per line.
    #[arg(long, value_name = "PATH")]
    pub journal: Option<PathBuf>,
    /// Stop after this many seconds; otherwise until the store ends the
    /// subscription or the process is stopped.
    #[arg(long, value_name = "SECONDS")]
    pub max_seconds: Option<f64>,
    /// Stop after this many events.
    #[arg(long)]
    pub max_events: Option<usize>,
    /// With StoreNotification (5): also read the new parts every this many
    /// seconds, not only when the store says something.
    #[arg(long, value_name = "SECONDS")]
    pub read_every: Option<f64>,
}

/// What `parts-changes` takes.
#[derive(Args, Debug)]
pub struct PartsChangesArgs {
    /// The growing data objects, by URI.
    #[arg(required = true)]
    pub uris: Vec<String>,
    /// Since when: an ISO 8601 UTC time (`2026-09-17T10:00:00Z`).
    #[arg(long)]
    pub since: String,
    /// Only the latest change of each object.
    #[arg(long)]
    pub latest_only: bool,
}

fn seconds(value: f64, what: &str) -> Result<Duration> {
    Duration::try_from_secs_f64(value).with_context(|| format!("{what}: {value} is not a number of seconds"))
}

fn optional_seconds(value: Option<f64>, what: &str) -> Result<Option<Duration>> {
    value.map(|v| seconds(v, what)).transpose()
}

/// GrowingObject is an ETP protocol: the REST API has none.
pub fn refuse_rest(rest: bool) -> Result<()> {
    if rest {
        bail!(
            "the parts of a growing data object are read and written over the ETP WebSocket (protocols 6 and 7); the REST API has no such route"
        );
    }
    Ok(())
}

pub fn put(session: &mut Session, args: &PutPartsArgs) -> Result<bool> {
    if let Some(path) = &args.create {
        let header = DataObject {
            resource: Resource {
                uri: args.uri.clone(),
                ..Default::default()
            },
            format: args.rows.format.clone(),
            data: std::fs::read(path).with_context(|| format!("reading {}", path.display()))?,
            ..Default::default()
        };
        match retp_client::growing::writer::create(session, &header)? {
            Ok(()) => eprintln!("{}: header put", args.uri),
            Err(error) => {
                eprintln!(
                    "{}: the header was refused: error {}: {}",
                    args.uri, error.code, error.message
                );
                return Ok(false);
            }
        }
    }
    // `WriterOptions` is `#[non_exhaustive]`: set the fields on its default.
    let mut options = WriterOptions::default();
    options.format = args.rows.format.clone();
    options.batch_size = args.batch_size.max(1);
    options.batch_wait = seconds(args.batch_wait, "--batch-wait")?;
    options.period = seconds(args.period, "--period")?;
    options.idle_timeout = optional_seconds(args.idle_timeout, "--idle-timeout")?;
    options.max_parts = args.max_parts;
    options.max_duration = optional_seconds(args.max_seconds, "--max-seconds")?;
    options.keep_going = args.keep_going;
    let mut writer = GrowingWriter::new(&args.uri, options);
    if let Some(path) = &args.journal {
        if args.resume {
            let done = if path.exists() {
                acknowledged_uids(path).with_context(|| format!("reading {}", path.display()))?
            } else {
                Default::default()
            };
            eprintln!(
                "{} part(s) acknowledged in {}: left out",
                done.len(),
                path.display()
            );
            writer = writer
                .skipping(done)
                .journal(Journal::append(path).with_context(|| format!("opening {}", path.display()))?);
        } else {
            writer = writer
                .journal(Journal::create(path).with_context(|| format!("creating {}", path.display()))?);
        }
    }
    let parser = args
        .rows
        .parser((args.input != "-").then_some(args.input.as_str()));
    if args.follow {
        if args.input == "-" {
            bail!("--follow follows a file: give its path (standard input is read as it comes already)");
        }
        let lines = FollowedFile::new(&args.input);
        return write_from(session, &mut writer, lines, parser, args);
    }
    if args.input == "-" {
        let lines = ReadLines(std::io::stdin().lock());
        return write_from(session, &mut writer, lines, parser, args);
    }
    let file = std::fs::File::open(&args.input).with_context(|| format!("opening {}", args.input))?;
    write_from(
        session,
        &mut writer,
        ReadLines(BufReader::new(file)),
        parser,
        args,
    )
}

fn write_from<L: LineSource>(
    session: &mut Session,
    writer: &mut GrowingWriter,
    lines: L,
    parser: RowParser,
    args: &PutPartsArgs,
) -> Result<bool> {
    let mut source = ParsedLines::new(lines, parser);
    if let Some(end) = &args.end_line {
        source = source.ending_at(end.clone());
    }
    let json = args.json;
    let report = writer.run(session, &mut source, &mut |records| {
        for record in records {
            if json {
                println!("{}", record.to_json());
            }
            if let Err(error) = &record.outcome {
                eprintln!("{}: refused: error {}: {}", record.uid, error.code, error.message);
            }
        }
        if !json && let (Some(first), Some(last)) = (records.first(), records.last()) {
            let acknowledged = records.iter().filter(|r| r.outcome.is_ok()).count();
            eprintln!(
                "batch {}: {acknowledged}/{} acknowledged ({} .. {})",
                first.batch,
                records.len(),
                first.uid,
                last.uid
            );
        }
    });
    let why = match &report.stopped {
        Stop::SourceEnded => "the input ended".to_string(),
        Stop::IdleTimeout => "nothing new for --idle-timeout".to_string(),
        Stop::MaxParts => "--max-parts reached".to_string(),
        Stop::MaxDuration => "--max-seconds reached".to_string(),
        Stop::Refused { uid, error } => {
            format!("part {uid} refused: error {}: {}", error.code, error.message)
        }
        Stop::Failed(why) => why.clone(),
        // `Stop` is `#[non_exhaustive]`: a reason this build does not know is
        // said as it is, never as a clean end.
        other => format!("{other:?}"),
    };
    eprintln!(
        "{} part(s) sent in {} message(s): {} acknowledged, {} refused, {} left out; stopped: {why}",
        report.sent, report.batches, report.acknowledged, report.refused, report.skipped
    );
    Ok(report.stopped.is_clean() && report.refused == 0)
}

fn index_text(value: &IndexValue) -> String {
    match &value.item {
        IndexValueItem::Double(v) => v.to_string(),
        IndexValueItem::Long(v) => v.to_string(),
        IndexValueItem::Null => "null".into(),
        other => format!("{other:?}"),
    }
}

fn index_number(value: &IndexValue) -> Option<f64> {
    match &value.item {
        IndexValueItem::Double(v) => Some(*v),
        IndexValueItem::Long(v) => Some(*v as f64),
        _ => None,
    }
}

fn print_part(part: &ObjectPart) {
    println!("{}\t{}", part.uid, String::from_utf8_lossy(&part.data));
}

pub fn get(session: &mut Session, args: &GetPartsArgs) -> Result<bool> {
    if args.metadata {
        let answers = parts_metadata(session, std::slice::from_ref(&args.uri))?;
        let mut complete = true;
        for (uri, answer) in answers {
            match answer {
                Ok(info) => {
                    let interval = &info.index.interval;
                    println!(
                        "{uri}\t{}\t{:?}\t{} .. {} {}",
                        info.name,
                        info.index.index_kind,
                        index_text(&interval.start_index),
                        index_text(&interval.end_index),
                        interval.uom
                    );
                }
                Err(error) => {
                    complete = false;
                    eprintln!("{uri}: error {}: {}", error.code, error.message);
                }
            }
        }
        return Ok(complete);
    }
    if !args.uids.is_empty() {
        let answers = get_parts(session, &args.uri, &args.uids, &args.format)?;
        let mut complete = true;
        for (uid, answer) in answers {
            match answer {
                Ok(part) => print_part(&part),
                Err(error) => {
                    complete = false;
                    eprintln!("{uid}: error {}: {}", error.code, error.message);
                }
            }
        }
        return Ok(complete);
    }
    let interval = match (args.range.from, args.range.to) {
        (Some(from), Some(to)) => md_interval(from, to, &args.range.uom, &args.range.datum),
        (None, None) => {
            // Every part: the interval the store says the object covers.
            let answers = parts_metadata(session, std::slice::from_ref(&args.uri))?;
            let info = match answers.into_values().next() {
                Some(Ok(info)) => info,
                Some(Err(error)) => bail!("{}: error {}: {}", args.uri, error.code, error.message),
                None => bail!("{}: the store said nothing of its index", args.uri),
            };
            let interval = info.index.interval;
            match (
                index_number(&interval.start_index),
                index_number(&interval.end_index),
            ) {
                (Some(from), Some(to)) => md_interval(from, to, &interval.uom, &interval.depth_datum),
                _ => {
                    eprintln!("{}: no parts (the store gives no index interval)", args.uri);
                    return Ok(true);
                }
            }
        }
        _ => bail!("--from and --to go together"),
    };
    let list = get_parts_by_range(session, &args.uri, &interval, !args.range.contained, &args.format)?;
    for part in &list.items {
        print_part(part);
    }
    Ok(super::counted(list.items.len(), list.ended_by))
}

pub fn delete(session: &mut Session, args: &DeletePartsArgs) -> Result<bool> {
    let answers = delete_parts(session, &args.uri, &args.uids)?;
    let mut complete = true;
    for (uid, answer) in answers {
        match answer {
            Ok(()) => println!("{uid}\tdeleted"),
            Err(error) => {
                complete = false;
                eprintln!("{uid}: error {}: {}", error.code, error.message);
            }
        }
    }
    Ok(complete)
}

/// Every part of an input, read to its end.
fn all_parts(input: &str, rows: &RowsArgs) -> Result<Vec<ObjectPart>> {
    let parser = rows.parser((input != "-").then_some(input));
    let parts = if input == "-" {
        collect(ParsedLines::new(ReadLines(std::io::stdin().lock()), parser))?
    } else {
        let file = std::fs::File::open(input).with_context(|| format!("opening {input}"))?;
        collect(ParsedLines::new(ReadLines(BufReader::new(file)), parser))?
    };
    Ok(parts)
}

fn collect(mut source: impl PartSource) -> Result<Vec<ObjectPart>> {
    let mut parts = Vec::new();
    loop {
        match source.poll() {
            Ok(Polled::Item(part)) => parts.push(part.object_part()),
            Ok(Polled::End) => return Ok(parts),
            Ok(Polled::Nothing) => continue,
            Err(fault) => bail!("{fault}"),
        }
    }
}

pub fn replace(session: &mut Session, args: &ReplacePartsArgs) -> Result<bool> {
    let (Some(from), Some(to)) = (args.range.from, args.range.to) else {
        bail!("replace-parts deletes an interval: give --from and --to");
    };
    let parts = all_parts(&args.input, &args.rows)?;
    let interval = md_interval(from, to, &args.range.uom, &args.range.datum);
    match replace_parts_by_range(
        session,
        &args.uri,
        &interval,
        !args.range.contained,
        &parts,
        &args.rows.format,
    )? {
        Ok(()) => {
            eprintln!(
                "{}: {from} .. {to} {} replaced by {} part(s)",
                args.uri,
                args.range.uom,
                parts.len()
            );
            Ok(true)
        }
        Err(error) => {
            eprintln!("{}: refused: error {}: {}", args.uri, error.code, error.message);
            Ok(false)
        }
    }
}

/// `3 part(s): a, b, c`.
fn listed<'a>(uids: impl Iterator<Item = &'a str>) -> String {
    let uids: Vec<&str> = uids.collect();
    format!("{} part(s): {}", uids.len(), uids.join(", "))
}

/// One line a person reads, for one event.
fn said(event: &WatchEvent) -> String {
    use retp_client::growing::notification::PartNotification as P;
    use retp_client::notifications::Notification as N;
    match event {
        WatchEvent::Parts(P::PartsChanged { uri, kind, parts, .. }) => format!(
            "PartsChanged {} {uri} {}",
            change_kind(*kind),
            listed(parts.iter().map(|p| p.uid.as_str()))
        ),
        WatchEvent::Parts(P::PartsDeleted { uri, uids, .. }) => {
            format!("PartsDeleted {uri} {}", listed(uids.iter().map(String::as_str)))
        }
        WatchEvent::Parts(P::PartsReplacedByRange {
            uri,
            deleted_interval,
            parts,
            ..
        }) => format!(
            "PartsReplacedByRange {uri} {} .. {} {}: {}",
            index_text(&deleted_interval.start_index),
            index_text(&deleted_interval.end_index),
            deleted_interval.uom,
            listed(parts.iter().map(|p| p.uid.as_str()))
        ),
        WatchEvent::Parts(P::PartSubscriptionEnded { reason, .. }) => {
            format!("PartSubscriptionEnded: {reason}")
        }
        WatchEvent::Store(N::ActiveStatusChanged { resource, status, .. }) => {
            format!("ObjectActiveStatusChanged {} {status:?}", resource.uri)
        }
        WatchEvent::Store(N::Changed { change, .. }) => format!(
            "ObjectChanged {} {}",
            change_kind(change.change_kind),
            change.data_object.resource.uri
        ),
        WatchEvent::Store(N::Ended { reason, .. }) => format!("SubscriptionEnded: {reason}"),
        WatchEvent::PartsRead { parts, ended_by } => {
            let mut line = format!("PartsRead {}", listed(parts.iter().map(|p| p.uid.as_str())));
            if let Some(error) = ended_by {
                line.push_str(&format!(" (cut short: error {}: {})", error.code, error.message));
            }
            line
        }
        other => format!("{other:?}"),
    }
}

pub fn watch(session: &mut Session, args: &WatchPartsArgs) -> Result<bool> {
    let mut options = WatchOptions::new(native::random_uuid());
    options.include_object_data = args.with_data;
    options.via = match args.via {
        ViaArg::Auto => None,
        ViaArg::Parts => Some(Via::Parts),
        ViaArg::Store => Some(Via::Store),
    };
    let mut watcher = match PartWatcher::start(session, &args.uri, options)? {
        Ok(watcher) => watcher,
        Err(error) => {
            eprintln!(
                "{}: the subscription was refused: error {}: {}",
                args.uri, error.code, error.message
            );
            return Ok(false);
        }
    };
    eprintln!(
        "watching {} by {} - subscription {}",
        args.uri,
        match watcher.via() {
            Via::Parts => "GrowingObjectNotification (7)",
            Via::Store => "StoreNotification (5)",
            _ => "a protocol this build does not name",
        },
        uuid_text(&watcher.subscription())
    );
    if let Some(path) = &args.journal {
        watcher =
            watcher.journal(Journal::create(path).with_context(|| format!("creating {}", path.display()))?);
    }
    let until = optional_seconds(args.max_seconds, "--max-seconds")?.map(|most| Instant::now() + most);
    let read_every = optional_seconds(args.read_every, "--read-every")?;
    let mut last_read = Instant::now();
    let mut count = 0usize;
    let subscription = watcher.subscription();
    loop {
        let mut events = watcher.wait(session, Duration::from_millis(500))?;
        if watcher.via() == Via::Store && read_every.is_some_and(|every| last_read.elapsed() >= every) {
            last_read = Instant::now();
            events.extend(watcher.read_new(session)?);
        }
        let mut ended = false;
        for event in &events {
            match args.format {
                WatchFormat::Text => println!("{}", said(event)),
                WatchFormat::Jsonl => {
                    let record = event.record(SystemClock.now(), monotonic_micros());
                    println!("{}", record.to_json());
                }
            }
            count += 1;
            ended |= event.ends(subscription);
        }
        if ended {
            eprintln!("the store ended the subscription");
            return Ok(true);
        }
        let enough = args.max_events.is_some_and(|most| count >= most);
        let late = until.is_some_and(|until| Instant::now() >= until);
        if enough || late {
            break;
        }
    }
    match watcher.stop(session)? {
        Ok(reason) => eprintln!("{count} event(s); unsubscribed: {reason}"),
        Err(error) => eprintln!(
            "{count} event(s); the unsubscribe was refused: error {}: {}",
            error.code, error.message
        ),
    }
    Ok(true)
}

pub fn changes(session: &mut Session, args: &PartsChangesArgs) -> Result<bool> {
    let Some(since) = retp_client::rest::micros_of(&args.since) else {
        bail!("--since takes an ISO 8601 UTC time, such as 2026-09-17T10:00:00Z");
    };
    let answers = change_annotations(session, &args.uris, since, args.latest_only)?;
    let mut complete = true;
    for (uri, answer) in answers {
        match answer {
            Ok(info) => {
                let mut said_any = false;
                for annotations in info.changes.values() {
                    for annotation in annotations {
                        said_any = true;
                        println!(
                            "{uri}\t{}\t{} .. {} {}",
                            retp_client::rest::iso(annotation.change_time),
                            index_text(&annotation.interval.start_index),
                            index_text(&annotation.interval.end_index),
                            annotation.interval.uom
                        );
                    }
                }
                if !said_any {
                    eprintln!(
                        "{uri}: no change annotated since {} (an append at the end makes none, §11.1.4)",
                        args.since
                    );
                }
            }
            Err(error) => {
                complete = false;
                eprintln!("{uri}: error {}: {}", error.code, error.message);
            }
        }
    }
    Ok(complete)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser)]
    struct Put {
        #[command(flatten)]
        args: PutPartsArgs,
    }

    #[derive(Parser)]
    struct Watch {
        #[command(flatten)]
        args: WatchPartsArgs,
    }

    /// The streaming options parse as the documentation writes them.
    /// Break: give `--batch-wait` another name - the line no longer parses.
    #[test]
    fn put_parts_takes_the_documented_options() {
        let put = Put::try_parse_from([
            "put-parts",
            "eml:///dataspace('demo')/witsml21.Trajectory(6a000000-0000-4000-8000-000000000001)",
            "stations.csv",
            "--follow",
            "--end-line",
            "END",
            "--batch-size",
            "10",
            "--batch-wait",
            "0.5",
            "--period",
            "1",
            "--journal",
            "sent.jsonl",
            "--resume",
        ])
        .unwrap()
        .args;
        assert!(put.follow);
        assert_eq!((put.batch_size, put.batch_wait, put.period), (10, 0.5, 1.0));
        assert_eq!(put.end_line.as_deref(), Some("END"));
        // CSV from the extension.
        let mut parser = put.rows.parser(Some(put.input.as_str()));
        assert!(parser.parse("md,incl,azi").unwrap().is_none());
        assert_eq!(parser.parse("10,1,2").unwrap().unwrap().uid, "md-10");
    }

    /// `--resume` reads a journal: without one it is refused by clap.
    /// Break: drop `requires = "journal"` from `--resume`.
    #[test]
    fn resume_needs_a_journal() {
        assert!(Put::try_parse_from(["put-parts", "eml:///x", "--resume"]).is_err());
    }

    #[test]
    fn watch_parts_takes_jsonl() {
        let watch = Watch::try_parse_from(["watch-parts", "eml:///x", "--format", "jsonl", "--via", "store"])
            .unwrap()
            .args;
        assert_eq!((watch.format, watch.via), (WatchFormat::Jsonl, ViaArg::Store));
    }
}
