//! GrowingObject (6): the plain-Rust layer of the bridge, **conversion and nothing else**.
//!
//! The nine operations are `retp_client::growing`'s, on any [`Blocking`] client; the writer is
//! `retp_client::growing::writer::GrowingWriter`. What lies here is what crosses: the shape of an
//! argument (a part is a uid and bytes, an interval is the ETP Avro JSON encoding the library
//! reads), what each answer comes to (a keyed answer back **in the order asked**, an answer cut
//! short kept with the parts that came), and the choices of a write read into the library's
//! `WriterOptions`. `cargo test` runs it against a store double, with no interpreter.
//!
//! Times are seconds (floats) at this boundary, UTC microseconds (integers) where the store
//! states them (`since_change_time`).
//!
//! Concurrency (issue #33) is not part of this: one session, one request at a time.

use std::time::Duration;

use retp_avro::Avro;
use retp_client::Blocking;
use retp_client::growing::journal::{Journal, SentRecord, acknowledged_uids};
use retp_client::growing::rows::{NewPart, PartsFrom, RowFormat, RowParser, StationUnits};
use retp_client::growing::writer::{
    GrowingWriter, Listen, ParsedLines, PartSource, Polled, SourceFault, Stop, WriterOptions,
};
use retp_client::growing::{self, md_interval};
use retp_types::datatypes::object::{DataObject, IndexInterval, ObjectPart, Resource};

use crate::session::{Failure, Outcomes, Session, in_order, refuse_repeated, refuse_unless_writing};

// ---------------------------------------------------------------------------
// What crosses
// ---------------------------------------------------------------------------

/// An interval of measured depths as the ETP Avro JSON encoding of an `IndexInterval`
/// (`retp_client::growing::md_interval`): what `get_parts_by_range` and `replace_parts_by_range`
/// take, and what `retp.md_interval` returns.
pub fn md_interval_json(min: f64, max: f64, uom: &str, depth_datum: &str) -> Result<String, Failure> {
    if min.is_nan() || max.is_nan() {
        return Err(Failure::bad_argument("an interval's ends are numbers, not NaN"));
    }
    Ok(md_interval(min, max, uom, depth_datum).to_json_string())
}

/// An interval read from its Avro JSON encoding; refused by name, before anything is sent.
pub fn interval_from_json(text: &str) -> Result<IndexInterval, Failure> {
    IndexInterval::from_json_str(text).map_err(|why| {
        Failure::bad_argument(format!(
            "the interval is not an IndexInterval in the ETP Avro JSON encoding (`retp.md_interval` makes one): {why}"
        ))
    })
}

/// A header to put: the URI of the growing data object, its name, its format and its bytes (the
/// object **without parts**, §11.2.1.5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeaderIn {
    /// The object's URI.
    pub uri: String,
    /// Its name (`Resource.name`).
    pub name: String,
    /// The format of `data`; one the session agreed.
    pub format: String,
    /// The header as text in that format.
    pub data: Vec<u8>,
}

/// A header the store returned: what `GetGrowingDataObjectsHeader` carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeaderRow {
    /// The object's URI.
    pub uri: String,
    /// The format of `data`.
    pub format: String,
    /// The header, without its parts.
    pub data: Vec<u8>,
    /// Its `Resource`, as the Avro JSON text of the library.
    pub resource: String,
}

/// Parts of a range read: in the order they arrived, and the error that ended the answer early.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartsRange {
    /// `(uid, data)`.
    pub parts: Vec<(String, Vec<u8>)>,
    /// `ERESPONSECOUNT_EXCEEDED` (30) after `MaxResponseCount` parts, say: the parts above are
    /// real, and the range is **not** whole. Never dropped.
    pub ended_by: Option<Failure>,
}

fn object_parts(parts: &[(String, Vec<u8>)]) -> Vec<ObjectPart> {
    parts
        .iter()
        .map(|(uid, data)| ObjectPart {
            uid: uid.clone(),
            data: data.clone(),
        })
        .collect()
}

fn uids_of(parts: &[(String, Vec<u8>)]) -> Vec<String> {
    parts.iter().map(|(uid, _)| uid.clone()).collect()
}

// ---------------------------------------------------------------------------
// The nine operations, on any blocking client
// ---------------------------------------------------------------------------

/// `GetPartsMetadata`: the index of the parts of each object, by URI, each as the Avro JSON text of
/// a `PartsMetadataInfo`. `retp_client::growing::parts_metadata`.
pub fn parts_metadata<K: Blocking>(client: &mut K, uris: &[String]) -> Result<Outcomes<String>, Failure> {
    refuse_repeated("URI", uris)?;
    let answers = growing::parts_metadata(client, uris)?;
    Ok(in_order(
        uris,
        answers
            .into_iter()
            .map(|(uri, answer)| (uri, answer.map(|info| info.to_json_string())))
            .collect(),
    ))
}

/// `GetGrowingDataObjectsHeader`: each object without its parts, by URI.
/// `retp_client::growing::get_growing_headers`.
pub fn growing_headers<K: Blocking>(
    client: &mut K,
    uris: &[String],
    format: &str,
) -> Result<Outcomes<HeaderRow>, Failure> {
    refuse_repeated("URI", uris)?;
    let answers = growing::get_growing_headers(client, uris, format)?;
    Ok(in_order(
        uris,
        answers
            .into_iter()
            .map(|(uri, answer)| {
                (
                    uri,
                    answer.map(|object| HeaderRow {
                        uri: object.resource.uri.clone(),
                        format: object.format.clone(),
                        resource: object.resource.to_json_string(),
                        data: object.data,
                    }),
                )
            })
            .collect(),
    ))
}

/// `PutGrowingDataObjectsHeader`: add each object, or replace its whole header, by URI. An object
/// the store holds already must come without parts: with them the store answers
/// `EUPDATEGROWINGOBJECT_DENIED` (23) for its URI. `retp_client::growing::put_growing_headers`.
pub fn put_growing_headers<K: Blocking>(
    client: &mut K,
    headers: &[HeaderIn],
) -> Result<Outcomes<()>, Failure> {
    let uris: Vec<String> = headers.iter().map(|h| h.uri.clone()).collect();
    refuse_repeated("URI", &uris)?;
    let objects: Vec<DataObject> = headers
        .iter()
        .map(|header| DataObject {
            resource: Resource {
                uri: header.uri.clone(),
                name: header.name.clone(),
                ..Default::default()
            },
            format: header.format.clone(),
            data: header.data.clone(),
            ..Default::default()
        })
        .collect();
    let answers = growing::put_growing_headers(client, &objects)?;
    Ok(in_order(&uris, answers))
}

/// `GetParts`: parts of the object at `uri`, by uid; a uid the store does not hold comes back with
/// its own error. `retp_client::growing::get_parts`.
pub fn get_parts<K: Blocking>(
    client: &mut K,
    uri: &str,
    uids: &[String],
    format: &str,
) -> Result<Outcomes<Vec<u8>>, Failure> {
    refuse_repeated("uid", uids)?;
    let answers = growing::get_parts(client, uri, uids, format)?;
    Ok(in_order(
        uids,
        answers
            .into_iter()
            .map(|(uid, answer)| (uid, answer.map(|part| part.data)))
            .collect(),
    ))
}

/// `GetPartsByRange`: the parts of the object at `uri` within `interval` (its Avro JSON text), in
/// the order they arrived. `retp_client::growing::get_parts_by_range`.
pub fn get_parts_by_range<K: Blocking>(
    client: &mut K,
    uri: &str,
    interval: &str,
    include_overlapping_intervals: bool,
    format: &str,
) -> Result<PartsRange, Failure> {
    let interval = interval_from_json(interval)?;
    let list = growing::get_parts_by_range(client, uri, &interval, include_overlapping_intervals, format)?;
    Ok(PartsRange {
        parts: list.items.into_iter().map(|part| (part.uid, part.data)).collect(),
        ended_by: list.ended_by.map(Failure::of_error),
    })
}

/// `PutParts`: add or replace parts (an upsert, part by part), and say what became of each, by uid,
/// in the order given. One message per call. `retp_client::growing::put_parts`.
pub fn put_parts<K: Blocking>(
    client: &mut K,
    uri: &str,
    parts: &[(String, Vec<u8>)],
    format: &str,
) -> Result<Outcomes<()>, Failure> {
    let uids = uids_of(parts);
    refuse_repeated("part", &uids)?;
    let answers = growing::put_parts(client, uri, &object_parts(parts), format)?;
    Ok(in_order(&uids, answers))
}

/// `DeleteParts`: delete parts by uid. The object itself is deleted by `delete_objects` only.
/// `retp_client::growing::delete_parts`.
pub fn delete_parts<K: Blocking>(
    client: &mut K,
    uri: &str,
    uids: &[String],
) -> Result<Outcomes<()>, Failure> {
    refuse_repeated("uid", uids)?;
    let answers = growing::delete_parts(client, uri, uids)?;
    Ok(in_order(uids, answers))
}

/// `ReplacePartsByRange`: delete the parts within `interval` and put `parts` in their place,
/// atomically: all of it, or nothing and one error (raised here). `parts` empty deletes the range.
/// `retp_client::growing::replace_parts_by_range`.
pub fn replace_parts_by_range<K: Blocking>(
    client: &mut K,
    uri: &str,
    interval: &str,
    include_overlapping_intervals: bool,
    parts: &[(String, Vec<u8>)],
    format: &str,
) -> Result<(), Failure> {
    let interval = interval_from_json(interval)?;
    let refused = growing::replace_parts_by_range(
        client,
        uri,
        &interval,
        include_overlapping_intervals,
        &object_parts(parts),
        format,
    )?;
    refused.map_err(Failure::of_error)
}

/// `GetChangeAnnotations` of GrowingObject: the intervals of each object that changed since
/// `since_change_time` (UTC microseconds), by URI, each as the Avro JSON text of a
/// `ChangeResponseInfo`. An append at the end makes no annotation (§11.1.4).
/// `retp_client::growing::change_annotations`.
pub fn change_annotations<K: Blocking>(
    client: &mut K,
    uris: &[String],
    since_change_time: i64,
    latest_only: bool,
) -> Result<Outcomes<String>, Failure> {
    refuse_repeated("URI", uris)?;
    let answers = growing::change_annotations(client, uris, since_change_time, latest_only)?;
    Ok(in_order(
        uris,
        answers
            .into_iter()
            .map(|(uri, answer)| (uri, answer.map(|info| info.to_json_string())))
            .collect(),
    ))
}

// ---------------------------------------------------------------------------
// The continuous writer
// ---------------------------------------------------------------------------

/// What a caller chooses for a write: `WriterOptions` and the journal, with seconds as floats.
#[derive(Debug, Clone, PartialEq)]
pub struct WriteChoices {
    /// The format of the parts; one the session agreed.
    pub format: String,
    /// At most this many parts per `PutParts`.
    pub batch_size: usize,
    /// A batch not full leaves this long (seconds) after its first part.
    pub batch_wait: f64,
    /// At least this long (seconds) between two `PutParts`.
    pub period: f64,
    /// Stop when the source has given nothing for this long (seconds).
    pub idle_timeout: Option<f64>,
    /// Stop after this many parts taken from the source.
    pub max_parts: Option<usize>,
    /// Stop after this long (seconds).
    pub max_duration: Option<f64>,
    /// How long (seconds) to listen before asking a source that had nothing again.
    pub poll: f64,
    /// Go on after a part the store refused.
    pub keep_going: bool,
    /// A JSON Lines file recording each part sent and its answer.
    pub journal: Option<String>,
    /// With a journal: leave out the parts it records acknowledged, and add to it.
    pub resume: bool,
}

impl Default for WriteChoices {
    /// The library's own defaults (`WriterOptions::default`).
    fn default() -> Self {
        let options = WriterOptions::default();
        WriteChoices {
            format: options.format,
            batch_size: options.batch_size,
            batch_wait: options.batch_wait.as_secs_f64(),
            period: options.period.as_secs_f64(),
            idle_timeout: None,
            max_parts: None,
            max_duration: None,
            poll: options.poll.as_secs_f64(),
            keep_going: false,
            journal: None,
            resume: false,
        }
    }
}

fn seconds(name: &str, value: f64) -> Result<Duration, Failure> {
    Duration::try_from_secs_f64(value).map_err(|_| {
        Failure::bad_argument(format!(
            "{name} is a number of seconds, zero or more, not {value}"
        ))
    })
}

impl WriteChoices {
    /// The library's options; refused by name before anything is sent.
    pub fn options(&self) -> Result<WriterOptions, Failure> {
        if self.batch_size == 0 {
            return Err(Failure::bad_argument("batch_size is at least 1"));
        }
        if self.resume && self.journal.is_none() {
            return Err(Failure::bad_argument(
                "resume=True reads a journal: give journal=",
            ));
        }
        let mut options = WriterOptions::default();
        options.format = self.format.clone();
        options.batch_size = self.batch_size;
        options.batch_wait = seconds("batch_wait", self.batch_wait)?;
        options.period = seconds("period", self.period)?;
        options.idle_timeout = self
            .idle_timeout
            .map(|v| seconds("idle_timeout", v))
            .transpose()?;
        options.max_parts = self.max_parts;
        options.max_duration = self
            .max_duration
            .map(|v| seconds("max_duration", v))
            .transpose()?;
        options.poll = seconds("poll", self.poll)?;
        options.keep_going = self.keep_going;
        Ok(options)
    }
}

/// What a write did: `WriteReport` flattened, and why it stopped by name.
#[derive(Debug, Clone, PartialEq)]
pub struct WriteSummary {
    /// Parts sent.
    pub sent: usize,
    /// Parts the store acknowledged.
    pub acknowledged: usize,
    /// Parts the store refused, or said nothing of.
    pub refused: usize,
    /// Parts left out because the journal records them acknowledged.
    pub skipped: usize,
    /// `PutParts` messages sent.
    pub batches: usize,
    /// `source_ended`, `idle_timeout`, `max_parts`, `max_duration`, `refused`, `failed`, or
    /// `unknown` (a reason a later version of the library added).
    pub stopped: &'static str,
    /// The words of a `failed` or `unknown` stop.
    pub detail: Option<String>,
    /// The part the store refused and the writer stopped at (`refused`), with its answer.
    pub refusal: Option<(String, Failure)>,
    /// `WriteReport::is_complete`: the writer stopped cleanly and no part was refused.
    pub complete: bool,
}

impl WriteSummary {
    /// Why this write is not complete, in words (the message of `Incomplete`): what was sent
    /// before the stop is real, and the report says how many.
    pub fn incomplete_words(&self) -> String {
        let how = match &self.detail {
            Some(detail) => format!("stopped ({}): {detail}", self.stopped),
            None => format!("stopped ({})", self.stopped),
        };
        format!(
            "the write is not complete, {how}; {} sent, {} acknowledged, {} refused",
            self.sent, self.acknowledged, self.refused
        )
    }
}

/// A source of parts from a closure (the bridge's Python iterator, a test's list).
pub struct Feed<F>(pub F);

impl<F: FnMut() -> Result<Polled<NewPart>, SourceFault>> PartSource for Feed<F> {
    fn poll(&mut self) -> Result<Polled<NewPart>, SourceFault> {
        (self.0)()
    }
}

/// A source of lines from a closure.
pub struct LineFeed<F>(pub F);

impl<F: FnMut() -> std::io::Result<Polled<String>>> retp_client::growing::writer::LineSource for LineFeed<F> {
    fn poll_line(&mut self) -> std::io::Result<Polled<String>> {
        (self.0)()
    }
}

/// A part from what a caller gave: refused by name when the uid is empty.
pub fn new_part(uid: String, data: Vec<u8>, index: Option<f64>) -> Result<NewPart, Failure> {
    if uid.is_empty() {
        return Err(Failure::bad_argument("a part's uid is not empty"));
    }
    Ok(NewPart { uid, index, data })
}

/// How the rows of `write_rows` are read.
#[derive(Debug, Clone, PartialEq)]
pub struct RowChoices {
    /// `xml` (the row carries the part) or `trajectory-station` (the row carries md, incl, azi).
    pub parts: String,
    /// `jsonl` or `csv`.
    pub rows: String,
    /// Unit of the measured depth, for `trajectory-station`.
    pub md_uom: String,
    /// Unit of the angles, for `trajectory-station`.
    pub angle_uom: String,
    /// `TypeTrajStation`, for `trajectory-station`.
    pub station_type: String,
    /// A line that ends the source.
    pub end_line: Option<String>,
    /// The `Creation` of every station built (UTC microseconds); the time of the call otherwise.
    pub created_at: Option<i64>,
}

impl Default for RowChoices {
    /// The library's own defaults (`StationUnits::default`), parts carried as XML in JSON Lines.
    fn default() -> Self {
        let units = StationUnits::default();
        RowChoices {
            parts: "xml".into(),
            rows: "jsonl".into(),
            md_uom: units.md_uom,
            angle_uom: units.angle_uom,
            station_type: units.station_type,
            end_line: None,
            created_at: None,
        }
    }
}

impl RowChoices {
    /// The library's row parser; a name it does not know is refused, listing the ones it does.
    pub fn parser(&self) -> Result<RowParser, Failure> {
        let from = match self.parts.as_str() {
            "xml" => PartsFrom::Xml,
            "trajectory-station" => PartsFrom::TrajectoryStation(StationUnits {
                md_uom: self.md_uom.clone(),
                angle_uom: self.angle_uom.clone(),
                station_type: self.station_type.clone(),
            }),
            other => {
                return Err(Failure::bad_argument(format!(
                    "parts `{other}` is not one of: xml, trajectory-station"
                )));
            }
        };
        let format = match self.rows.as_str() {
            "jsonl" => RowFormat::JsonLines,
            "csv" => RowFormat::Csv,
            other => {
                return Err(Failure::bad_argument(format!(
                    "rows `{other}` is not one of: jsonl, csv"
                )));
            }
        };
        let parser = RowParser::new(from, format);
        Ok(match self.created_at {
            Some(micros) => parser.created_at(micros),
            None => parser,
        })
    }
}

/// Send what `source` gives, as `GrowingWriter::run` does, and say what was done. A write the
/// library could not even start (a journal that does not open) is a `Failure`; one that stopped is
/// a [`WriteSummary`], whatever the reason: the parts sent before it are real, and a raised
/// exception would hide how many.
pub fn write_parts<K: Listen>(
    client: &mut K,
    uri: &str,
    source: &mut dyn PartSource,
    choices: &WriteChoices,
) -> Result<WriteSummary, Failure> {
    let options = choices.options()?;
    let mut writer = GrowingWriter::new(uri, options);
    if let Some(path) = &choices.journal {
        if choices.resume {
            let done = acknowledged_uids(path)
                .map_err(|why| Failure::local(format!("reading the journal {path}: {why}")))?;
            let journal = Journal::append(path)
                .map_err(|why| Failure::local(format!("opening the journal {path}: {why}")))?;
            writer = writer.skipping(done).journal(journal);
        } else {
            let journal = Journal::create(path)
                .map_err(|why| Failure::local(format!("creating the journal {path}: {why}")))?;
            writer = writer.journal(journal);
        }
    }
    let report = writer.run(client, source, &mut |_: &[SentRecord]| {});
    let (stopped, detail, refusal) = match &report.stopped {
        Stop::SourceEnded => ("source_ended", None, None),
        Stop::IdleTimeout => ("idle_timeout", None, None),
        Stop::MaxParts => ("max_parts", None, None),
        Stop::MaxDuration => ("max_duration", None, None),
        Stop::Refused { uid, error } => (
            "refused",
            Some(format!("part {uid} refused: {}", error.message)),
            Some((uid.clone(), Failure::of_error(error.clone()))),
        ),
        Stop::Failed(why) => ("failed", Some(why.clone()), None),
        // `Stop` is non-exhaustive: a reason this build does not know is said as it is, and is
        // not complete, never taken for a clean end.
        other => ("unknown", Some(format!("{other:?}")), None),
    };
    Ok(WriteSummary {
        sent: report.sent,
        acknowledged: report.acknowledged,
        refused: report.refused,
        skipped: report.skipped,
        batches: report.batches,
        stopped,
        detail,
        refusal,
        complete: report.is_complete() && stopped != "unknown",
    })
}

/// [`write_parts`] over rows (lines of text) parsed by the library's `RowParser`.
pub fn write_rows<K: Listen, L: retp_client::growing::writer::LineSource>(
    client: &mut K,
    uri: &str,
    lines: L,
    rows: &RowChoices,
    choices: &WriteChoices,
) -> Result<WriteSummary, Failure> {
    let mut parsed = ParsedLines::new(lines, rows.parser()?);
    if let Some(end) = &rows.end_line {
        parsed = parsed.ending_at(end.clone());
    }
    write_parts(client, uri, &mut parsed, choices)
}

// ---------------------------------------------------------------------------
// The session's methods
// ---------------------------------------------------------------------------

impl Session {
    /// [`parts_metadata`] on this session.
    pub fn parts_metadata(&mut self, uris: &[String]) -> Result<Outcomes<String>, Failure> {
        parts_metadata(self.remote()?, uris)
    }

    /// [`growing_headers`] on this session.
    pub fn growing_headers(&mut self, uris: &[String], format: &str) -> Result<Outcomes<HeaderRow>, Failure> {
        growing_headers(self.remote()?, uris, format)
    }

    /// [`put_growing_headers`] on this session; it writes, so needs `writing`.
    pub fn put_growing_headers(&mut self, headers: &[HeaderIn]) -> Result<Outcomes<()>, Failure> {
        refuse_unless_writing(self.writing(), "put the header of a growing data object")?;
        put_growing_headers(self.remote()?, headers)
    }

    /// [`get_parts`] on this session.
    pub fn get_parts(
        &mut self,
        uri: &str,
        uids: &[String],
        format: &str,
    ) -> Result<Outcomes<Vec<u8>>, Failure> {
        get_parts(self.remote()?, uri, uids, format)
    }

    /// [`get_parts_by_range`] on this session.
    pub fn get_parts_by_range(
        &mut self,
        uri: &str,
        interval: &str,
        include_overlapping_intervals: bool,
        format: &str,
    ) -> Result<PartsRange, Failure> {
        get_parts_by_range(
            self.remote()?,
            uri,
            interval,
            include_overlapping_intervals,
            format,
        )
    }

    /// [`put_parts`] on this session; it writes, so needs `writing`.
    pub fn put_parts(
        &mut self,
        uri: &str,
        parts: &[(String, Vec<u8>)],
        format: &str,
    ) -> Result<Outcomes<()>, Failure> {
        refuse_unless_writing(self.writing(), "put parts of a growing data object")?;
        put_parts(self.remote()?, uri, parts, format)
    }

    /// [`delete_parts`] on this session; it writes, so needs `writing`.
    pub fn delete_parts(&mut self, uri: &str, uids: &[String]) -> Result<Outcomes<()>, Failure> {
        refuse_unless_writing(self.writing(), "delete parts of a growing data object")?;
        delete_parts(self.remote()?, uri, uids)
    }

    /// [`replace_parts_by_range`] on this session; it writes, so needs `writing`.
    pub fn replace_parts_by_range(
        &mut self,
        uri: &str,
        interval: &str,
        include_overlapping_intervals: bool,
        parts: &[(String, Vec<u8>)],
        format: &str,
    ) -> Result<(), Failure> {
        refuse_unless_writing(self.writing(), "replace parts of a growing data object")?;
        replace_parts_by_range(
            self.remote()?,
            uri,
            interval,
            include_overlapping_intervals,
            parts,
            format,
        )
    }

    /// [`change_annotations`] on this session.
    pub fn parts_changes(
        &mut self,
        uris: &[String],
        since_change_time: i64,
        latest_only: bool,
    ) -> Result<Outcomes<String>, Failure> {
        change_annotations(self.remote()?, uris, since_change_time, latest_only)
    }

    /// [`write_parts`] on this session; it writes, so needs `writing`.
    pub fn write_parts(
        &mut self,
        uri: &str,
        source: &mut dyn PartSource,
        choices: &WriteChoices,
    ) -> Result<WriteSummary, Failure> {
        refuse_unless_writing(self.writing(), "write parts of a growing data object")?;
        write_parts(self.remote()?, uri, source, choices)
    }

    /// [`write_rows`] on this session; it writes, so needs `writing`.
    pub fn write_rows<L: retp_client::growing::writer::LineSource>(
        &mut self,
        uri: &str,
        lines: L,
        rows: &RowChoices,
        choices: &WriteChoices,
    ) -> Result<WriteSummary, Failure> {
        refuse_unless_writing(self.writing(), "write rows as parts of a growing data object")?;
        write_rows(self.remote()?, uri, lines, rows, choices)
    }
}
