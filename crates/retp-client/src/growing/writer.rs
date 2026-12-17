//! Continuous writing of a growing data object: parts from a source, sent in
//! batches with `PutParts` (GrowingObject, protocol 6), each acknowledgement
//! journaled.
//!
//! A source gives parts as they come ([`PartSource`]): an iterator
//! ([`FromParts`]), the lines of a reader ([`ReadLines`] - a file, standard
//! input), or a file followed as it grows ([`FollowedFile`], `tail -f`),
//! each line made a part by a [`RowParser`]
//! ([`ParsedLines`]). The writer ([`GrowingWriter`]) batches them:
//!
//! - at most `batch_size` parts per `PutParts`, and never one uid twice in a
//!   message (§23.34.6) - a part given again starts the next batch;
//! - a batch leaves when full, or `batch_wait` after its first part, or when
//!   the source ends;
//! - two batches leave at least `period` apart;
//! - a batch bigger than one message is cut to fit the negotiated size
//!   (`MaxWebSocketMessagePayloadSize`), and a part bigger than the store's
//!   `MaxPartSize` is refused before it leaves (§3.3.2.5).
//!
//! **Before the first write** the object must exist: [`create`] puts its
//! header with `PutGrowingDataObjectsHeader` (§11.2.1.5), without parts. An
//! existing growing data object is never written by `PutDataObjects`: ETP
//! v1.2 §9.2.2 row 21 point 4.a (p. 190-191), the store answers
//! `EUPDATEGROWINGOBJECT_DENIED` (23).
//!
//! The writer waits by listening on its session ([`Listen`]), so that a
//! long `period` does not let the session go quiet: pings are answered and
//! a keepalive goes out when due.

use std::collections::BTreeSet;
use std::io::{BufRead, Read, Seek, SeekFrom};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use retp_types::datatypes::ErrorInfo;
use retp_types::datatypes::object::{DataObject, ObjectPart};

use super::journal::{Journal, SentRecord, monotonic_micros};
use super::rows::{NewPart, RowError, RowParser, fingerprint};
use crate::caller::Blocking;
use crate::operations::asynchronous::nothing_said;
use crate::{Client, ClientError, Clock, SystemClock, Transport};

/// What a source gave when asked.
#[derive(Debug, Clone, PartialEq)]
pub enum Polled<T> {
    /// One thing.
    Item(T),
    /// Nothing yet: ask again later.
    Nothing,
    /// Nothing ever again.
    End,
}

/// Why a source could not give.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SourceFault {
    /// Reading failed.
    Io(String),
    /// A row is not a part.
    Row(RowError),
}

impl std::fmt::Display for SourceFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SourceFault::Io(why) => write!(f, "reading the source: {why}"),
            SourceFault::Row(why) => write!(f, "{why}"),
        }
    }
}

impl std::error::Error for SourceFault {}

/// Where parts come from, one at a time.
pub trait PartSource {
    /// The next part, or nothing yet, or the end.
    fn poll(&mut self) -> Result<Polled<NewPart>, SourceFault>;
}

/// Parts the application made, from an iterator: every part, then the end.
pub struct FromParts<I>(pub I);

impl<I: Iterator<Item = NewPart>> PartSource for FromParts<I> {
    fn poll(&mut self) -> Result<Polled<NewPart>, SourceFault> {
        Ok(self.0.next().map_or(Polled::End, Polled::Item))
    }
}

/// Where lines come from, one at a time.
pub trait LineSource {
    /// The next whole line, without its end; nothing yet; or the end.
    fn poll_line(&mut self) -> std::io::Result<Polled<String>>;
}

/// The lines of a reader - a file, standard input - up to its end.
pub struct ReadLines<R>(pub R);

impl<R: BufRead> LineSource for ReadLines<R> {
    fn poll_line(&mut self) -> std::io::Result<Polled<String>> {
        let mut line = String::new();
        if self.0.read_line(&mut line)? == 0 {
            return Ok(Polled::End);
        }
        Ok(Polled::Item(line.trim_end_matches(['\r', '\n']).to_string()))
    }
}

/// A file followed as it grows, as `tail -f` follows it: a line is given
/// once it ends with a newline, never half of it; a file cut shorter than
/// what was read (truncated, or replaced by a new one) is read again from
/// its start; a file not there yet, or gone for a moment, is *nothing yet*.
/// It never ends by itself: the writer stops it by an end line, an idle
/// time or a count.
pub struct FollowedFile {
    path: PathBuf,
    position: u64,
    pending: Vec<u8>,
    ready: std::collections::VecDeque<String>,
}

impl FollowedFile {
    /// Follow `path` from its start.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        FollowedFile {
            path: path.into(),
            position: 0,
            pending: Vec::new(),
            ready: std::collections::VecDeque::new(),
        }
    }

    /// What was added to the file since the last read.
    fn read_more(&mut self) -> std::io::Result<()> {
        let mut file = match std::fs::File::open(&self.path) {
            Ok(file) => file,
            Err(why) if why.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(why) => return Err(why),
        };
        let length = file.metadata()?.len();
        if length < self.position {
            // Truncated or replaced: what is there now is new.
            self.position = 0;
            self.pending.clear();
        }
        if length == self.position {
            return Ok(());
        }
        file.seek(SeekFrom::Start(self.position))?;
        let mut added = Vec::new();
        file.take(length - self.position).read_to_end(&mut added)?;
        self.position += added.len() as u64;
        self.pending.extend_from_slice(&added);
        while let Some(end) = self.pending.iter().position(|b| *b == b'\n') {
            let line: Vec<u8> = self.pending.drain(..=end).collect();
            let text = String::from_utf8_lossy(&line);
            self.ready
                .push_back(text.trim_end_matches(['\r', '\n']).to_string());
        }
        Ok(())
    }
}

impl LineSource for FollowedFile {
    fn poll_line(&mut self) -> std::io::Result<Polled<String>> {
        if self.ready.is_empty() {
            self.read_more()?;
        }
        Ok(self.ready.pop_front().map_or(Polled::Nothing, Polled::Item))
    }
}

/// Lines made parts by a [`RowParser`]. A line equal to `end_line`, when
/// one is set, ends the source: what a program that writes the followed file
/// says when it is done.
pub struct ParsedLines<L> {
    lines: L,
    parser: RowParser,
    end_line: Option<String>,
}

impl<L: LineSource> ParsedLines<L> {
    /// `lines`, each parsed by `parser`.
    pub fn new(lines: L, parser: RowParser) -> Self {
        ParsedLines {
            lines,
            parser,
            end_line: None,
        }
    }

    /// End at a line equal to `end_line` (spaces around it aside).
    pub fn ending_at(mut self, end_line: impl Into<String>) -> Self {
        self.end_line = Some(end_line.into());
        self
    }
}

impl<L: LineSource> PartSource for ParsedLines<L> {
    fn poll(&mut self) -> Result<Polled<NewPart>, SourceFault> {
        loop {
            let line = match self.lines.poll_line() {
                Ok(Polled::Item(line)) => line,
                Ok(Polled::Nothing) => return Ok(Polled::Nothing),
                Ok(Polled::End) => return Ok(Polled::End),
                Err(why) => return Err(SourceFault::Io(why.to_string())),
            };
            if self
                .end_line
                .as_deref()
                .is_some_and(|end| line.trim() == end.trim())
            {
                return Ok(Polled::End);
            }
            match self.parser.parse(&line) {
                Ok(Some(part)) => return Ok(Polled::Item(part)),
                Ok(None) => continue,
                Err(why) => return Err(SourceFault::Row(why)),
            }
        }
    }
}

/// A session a writer or a watcher can wait on: time passes **listening**,
/// so that the session answers its pings and sends its keepalive while
/// nothing is to be sent.
pub trait Listen: Blocking {
    /// Let `wait` go by, listening.
    fn listen(&mut self, wait: Duration) -> Result<(), ClientError>;
}

impl<T: Transport, C: Clock> Listen for Client<T, C> {
    fn listen(&mut self, wait: Duration) -> Result<(), ClientError> {
        Client::idle(self, wait)
    }
}

impl Listen for crate::native::Remote {
    fn listen(&mut self, wait: Duration) -> Result<(), ClientError> {
        self.idle(wait)
    }
}

/// How a writer batches and paces.
/// Built from [`WriterOptions::default`], then each field set: a field may be
/// added.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct WriterOptions {
    /// The format of the parts - one the session agreed.
    pub format: String,
    /// At most this many parts per `PutParts`; at least 1.
    pub batch_size: usize,
    /// A batch not full leaves this long after its first part.
    pub batch_wait: Duration,
    /// At least this long between two `PutParts`.
    pub period: Duration,
    /// Stop when the source has given nothing for this long.
    pub idle_timeout: Option<Duration>,
    /// Stop after this many parts taken from the source.
    pub max_parts: Option<usize>,
    /// Stop after this long.
    pub max_duration: Option<Duration>,
    /// How long to listen before asking a source that had nothing again.
    pub poll: Duration,
    /// Go on after a part the store refused; by default the writer stops
    /// at the first refusal, said by name.
    pub keep_going: bool,
}

impl Default for WriterOptions {
    fn default() -> Self {
        WriterOptions {
            format: "xml".into(),
            batch_size: 1,
            batch_wait: Duration::ZERO,
            period: Duration::ZERO,
            idle_timeout: None,
            max_parts: None,
            max_duration: None,
            poll: Duration::from_millis(200),
            keep_going: false,
        }
    }
}

/// Why a writer stopped.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Stop {
    /// The source ended, and everything taken from it was sent.
    SourceEnded,
    /// The source gave nothing for `idle_timeout`.
    IdleTimeout,
    /// `max_parts` were taken.
    MaxParts,
    /// `max_duration` went by.
    MaxDuration,
    /// The store refused a part (and `keep_going` was off).
    Refused {
        /// The part.
        uid: String,
        /// The store's answer.
        error: ErrorInfo,
    },
    /// The source, the session or the journal failed.
    Failed(String),
}

impl Stop {
    /// Whether everything asked for was done: the source ended, or a bound
    /// the caller set was reached.
    pub fn is_clean(&self) -> bool {
        matches!(
            self,
            Stop::SourceEnded | Stop::IdleTimeout | Stop::MaxParts | Stop::MaxDuration
        )
    }
}

/// What a writer did.
/// Made by the writer only, never by the caller: a field may be added.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct WriteReport {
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
    /// Why it stopped.
    pub stopped: Stop,
}

impl WriteReport {
    /// Whether everything asked for was done and the store took everything
    /// sent: the writer stopped cleanly ([`Stop::is_clean`]) **and** no part
    /// was refused. A run with `keep_going` can stop cleanly after refusals,
    /// which this says is not complete.
    pub fn is_complete(&self) -> bool {
        self.stopped.is_clean() && self.refused == 0
    }
}

/// Put the header of a growing data object, **without parts**, before the
/// first write (`PutGrowingDataObjectsHeader`, §11.2.1.5) - and say what the
/// store answered. The header of an object the store holds already is
/// replaced whole (point 2.b.iii); its parts stay.
pub fn create<K: Blocking>(
    client: &mut K,
    header: &DataObject,
) -> Result<Result<(), ErrorInfo>, ClientError> {
    let answers = super::put_growing_headers(client, std::slice::from_ref(header))?;
    Ok(answers
        .into_iter()
        .next()
        .map_or_else(|| Err(nothing_said()), |(_, answer)| answer))
}

/// A writer of the parts of one growing data object.
pub struct GrowingWriter {
    uri: String,
    options: WriterOptions,
    journal: Option<Journal>,
    done: BTreeSet<String>,
    seq: u64,
    batch: u64,
    last_send: Option<Instant>,
}

impl GrowingWriter {
    /// A writer of the object at `uri`.
    pub fn new(uri: impl Into<String>, options: WriterOptions) -> Self {
        GrowingWriter {
            uri: uri.into(),
            options,
            journal: None,
            done: BTreeSet::new(),
            seq: 0,
            batch: 0,
            last_send: None,
        }
    }

    /// Record each part sent in `journal`.
    pub fn journal(mut self, journal: Journal) -> Self {
        self.journal = Some(journal);
        self
    }

    /// Leave out the parts of these uids - those a journal of an earlier run
    /// records as acknowledged ([`super::journal::acknowledged_uids`]).
    pub fn skipping(mut self, uids: BTreeSet<String>) -> Self {
        self.done = uids;
        self
    }

    /// Send what `source` gives until it ends or a bound is reached; tell
    /// `observer` of each batch once the store answered it.
    pub fn run<K: Listen>(
        &mut self,
        client: &mut K,
        source: &mut dyn PartSource,
        observer: &mut dyn FnMut(&[SentRecord]),
    ) -> WriteReport {
        let mut report = WriteReport {
            sent: 0,
            acknowledged: 0,
            refused: 0,
            skipped: 0,
            batches: 0,
            stopped: Stop::SourceEnded,
        };
        let started = Instant::now();
        let mut last_part = Instant::now();
        let mut taken = 0usize;
        let mut batch: Vec<NewPart> = Vec::new();
        let mut batch_started = Instant::now();
        let size = self.options.batch_size.max(1);
        let stopped = loop {
            if self
                .options
                .max_duration
                .is_some_and(|most| started.elapsed() >= most)
            {
                break Stop::MaxDuration;
            }
            if self.options.max_parts.is_some_and(|most| taken >= most) {
                break Stop::MaxParts;
            }
            let polled = match source.poll() {
                Ok(polled) => polled,
                Err(fault) => {
                    if let Some(stop) = self.send(client, &mut batch, &mut report, observer) {
                        break stop;
                    }
                    break Stop::Failed(fault.to_string());
                }
            };
            match polled {
                Polled::Item(part) => {
                    taken += 1;
                    last_part = Instant::now();
                    if self.done.contains(&part.uid) {
                        report.skipped += 1;
                        continue;
                    }
                    // One uid once per message (§23.34.6): a part given
                    // again goes in the next.
                    if batch.iter().any(|held| held.uid == part.uid)
                        && let Some(stop) = self.send(client, &mut batch, &mut report, observer)
                    {
                        break stop;
                    }
                    if batch.is_empty() {
                        batch_started = Instant::now();
                    }
                    batch.push(part);
                    if batch.len() >= size
                        && let Some(stop) = self.send(client, &mut batch, &mut report, observer)
                    {
                        break stop;
                    }
                }
                Polled::Nothing => {
                    if !batch.is_empty() && batch_started.elapsed() >= self.options.batch_wait {
                        if let Some(stop) = self.send(client, &mut batch, &mut report, observer) {
                            break stop;
                        }
                        continue;
                    }
                    if self
                        .options
                        .idle_timeout
                        .is_some_and(|idle| last_part.elapsed() >= idle)
                    {
                        break Stop::IdleTimeout;
                    }
                    let mut wait = self.options.poll;
                    if !batch.is_empty() {
                        wait = wait.min(self.options.batch_wait.saturating_sub(batch_started.elapsed()));
                    }
                    if let Err(why) = client.listen(wait.max(Duration::from_millis(1))) {
                        break Stop::Failed(why.to_string());
                    }
                }
                Polled::End => break Stop::SourceEnded,
            }
        };
        // What was taken leaves before the writer stops - unless the stop is
        // a failure of the session, which nothing more can be sent on.
        report.stopped = match stopped {
            failed @ (Stop::Failed(_) | Stop::Refused { .. }) => failed,
            clean => self
                .send(client, &mut batch, &mut report, observer)
                .unwrap_or(clean),
        };
        report
    }

    /// Send `batch` - cut to fit a message -, journal each part, and say
    /// why the writer must stop, if it must.
    fn send<K: Listen>(
        &mut self,
        client: &mut K,
        batch: &mut Vec<NewPart>,
        report: &mut WriteReport,
        observer: &mut dyn FnMut(&[SentRecord]),
    ) -> Option<Stop> {
        if batch.is_empty() {
            return None;
        }
        let parts = std::mem::take(batch);
        let budget = crate::arrays::message_budget(&client.negotiated(), 16 * 1024 * 1024)
            .saturating_sub(self.uri.len() as u64 + 64)
            .max(1);
        for piece in pieces(parts, budget) {
            if let Some(last) = self.last_send {
                let due = last + self.options.period;
                let now = Instant::now();
                if due > now
                    && let Err(why) = client.listen(due - now)
                {
                    return Some(Stop::Failed(why.to_string()));
                }
            }
            self.batch += 1;
            self.last_send = Some(Instant::now());
            let wire: Vec<ObjectPart> = piece.iter().map(NewPart::object_part).collect();
            let sent = SystemClock.now();
            let sent_mono = monotonic_micros();
            let answers = match super::put_parts(client, &self.uri, &wire, &self.options.format) {
                Ok(answers) => answers,
                Err(why) => return Some(Stop::Failed(why.to_string())),
            };
            let answered_mono = monotonic_micros();
            report.batches += 1;
            let mut records = Vec::with_capacity(piece.len());
            for part in &piece {
                self.seq += 1;
                let outcome = answers
                    .get(&part.uid)
                    .cloned()
                    .unwrap_or_else(|| Err(nothing_said()));
                report.sent += 1;
                match &outcome {
                    Ok(()) => report.acknowledged += 1,
                    Err(_) => report.refused += 1,
                }
                records.push(SentRecord {
                    seq: self.seq,
                    batch: self.batch,
                    uid: part.uid.clone(),
                    index: part.index,
                    bytes: part.data.len(),
                    fingerprint: fingerprint(&part.data),
                    sent,
                    sent_mono,
                    answered_mono,
                    outcome,
                });
            }
            if let Some(journal) = self.journal.as_mut() {
                for record in &records {
                    if let Err(why) = journal.write(&record.to_json()) {
                        return Some(Stop::Failed(format!("writing the journal: {why}")));
                    }
                }
            }
            observer(&records);
            if !self.options.keep_going
                && let Some(refused) = records.iter().find(|r| r.outcome.is_err())
            {
                return Some(Stop::Refused {
                    uid: refused.uid.clone(),
                    error: refused.outcome.clone().unwrap_err(),
                });
            }
        }
        None
    }
}

/// `parts` in runs whose bytes fit `budget`, in order; a part alone bigger
/// than it goes alone, and the store's `MaxPartSize` - checked by
/// `put_parts` before anything leaves - says whether it may.
fn pieces(parts: Vec<NewPart>, budget: u64) -> Vec<Vec<NewPart>> {
    let mut out: Vec<Vec<NewPart>> = Vec::new();
    let mut size = 0u64;
    for part in parts {
        let cost = (part.data.len() + part.uid.len() + 16) as u64;
        match out.last_mut() {
            Some(last) if size + cost <= budget => {
                last.push(part);
                size += cost;
            }
            _ => {
                out.push(vec![part]);
                size = cost;
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn part(uid: &str, bytes: usize) -> NewPart {
        NewPart {
            uid: uid.into(),
            index: None,
            data: vec![b'x'; bytes],
        }
    }

    /// Runs that fit, in order, and a part bigger than the budget alone.
    /// Break: start a new run only when `out` is empty - everything goes
    /// in one run and the first assertion fails.
    #[test]
    fn a_batch_is_cut_into_runs_that_fit_a_message() {
        let runs = pieces(
            vec![part("a", 40), part("b", 40), part("c", 200), part("d", 10)],
            100,
        );
        let uids: Vec<Vec<&str>> = runs
            .iter()
            .map(|run| run.iter().map(|p| p.uid.as_str()).collect())
            .collect();
        assert_eq!(uids, vec![vec!["a"], vec!["b"], vec!["c"], vec!["d"]]);
        let runs = pieces(vec![part("a", 10), part("b", 10), part("c", 10)], 100);
        assert_eq!(runs.len(), 1);
    }

    /// A run that stopped cleanly after a refusal (`keep_going`) is not
    /// complete.
    /// Break: in `is_complete`, drop `&& self.refused == 0` - the second
    /// assertion fails.
    #[test]
    fn a_clean_stop_after_a_refusal_is_not_complete() {
        let mut report = WriteReport {
            sent: 3,
            acknowledged: 3,
            refused: 0,
            skipped: 0,
            batches: 1,
            stopped: Stop::SourceEnded,
        };
        assert!(report.is_complete());
        report.acknowledged = 2;
        report.refused = 1;
        assert!(!report.is_complete());
        report.refused = 0;
        report.stopped = Stop::Failed("gone".into());
        assert!(!report.is_complete());
    }

    /// A followed file gives whole lines only, and starts again when it is
    /// cut shorter.
    /// Break: in `read_more`, push `pending` as a line at the end of the
    /// read - the half line `"3"` is given before its end.
    #[test]
    fn a_followed_file_gives_whole_lines_and_survives_a_truncation() {
        let path = std::env::temp_dir().join(format!("retp-followed-{}.txt", std::process::id()));
        std::fs::write(&path, "1\n2\n3").unwrap();
        let mut followed = FollowedFile::new(&path);
        assert_eq!(followed.poll_line().unwrap(), Polled::Item("1".into()));
        assert_eq!(followed.poll_line().unwrap(), Polled::Item("2".into()));
        assert_eq!(followed.poll_line().unwrap(), Polled::Nothing);
        std::fs::write(&path, "1\n2\n3\n4\n").unwrap();
        assert_eq!(followed.poll_line().unwrap(), Polled::Item("3".into()));
        assert_eq!(followed.poll_line().unwrap(), Polled::Item("4".into()));
        std::fs::write(&path, "9\n").unwrap();
        assert_eq!(followed.poll_line().unwrap(), Polled::Item("9".into()));
        let _ = std::fs::remove_file(&path);
    }
}
