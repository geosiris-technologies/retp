//! The journals of a writer and of a watcher: one JSON object per line,
//! written in one call and flushed, so that a reader never sees half a line.
//!
//! The **send journal** has a line per part sent: its uid, its index, the
//! fingerprint of its bytes, when it left and when the store answered, and
//! the answer. The **receive journal** has a line per notification heard.
//! Each records two times: the wall clock (UTC, for a person) and a
//! monotonic clock of the process (for a latency: two wall clocks are never
//! compared, and the store's `changeTime` is reported, never subtracted).

use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::sync::OnceLock;
use std::time::Instant;

use retp_types::datatypes::ErrorInfo;
use serde_json::{Value, json};

/// Microseconds of a monotonic clock, from the first call in this process:
/// what two journals written by one process can subtract.
pub fn monotonic_micros() -> i64 {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    let epoch = EPOCH.get_or_init(Instant::now);
    i64::try_from(epoch.elapsed().as_micros()).unwrap_or(i64::MAX)
}

/// A file of JSON Lines, appended to.
#[derive(Debug)]
pub struct Journal {
    file: File,
}

impl Journal {
    /// A new journal: an existing file is emptied.
    pub fn create(path: impl AsRef<Path>) -> std::io::Result<Journal> {
        Ok(Journal {
            file: File::create(path)?,
        })
    }

    /// A journal that goes on after what the file holds.
    pub fn append(path: impl AsRef<Path>) -> std::io::Result<Journal> {
        Ok(Journal {
            file: OpenOptions::new().create(true).append(true).open(path)?,
        })
    }

    /// One line, written and flushed.
    pub fn write(&mut self, record: &Value) -> std::io::Result<()> {
        let mut line = record.to_string();
        line.push('\n');
        self.file.write_all(line.as_bytes())?;
        self.file.flush()
    }
}

/// The JSON objects of a journal, one per line; a line that is not one is
/// left out (a line cut by a crash is the last one, and holds nothing sure).
pub fn read_lines(path: impl AsRef<Path>) -> std::io::Result<Vec<Value>> {
    let file = File::open(path)?;
    let mut out = Vec::new();
    for line in BufReader::new(file).lines() {
        if let Ok(value) = serde_json::from_str::<Value>(&line?) {
            out.push(value);
        }
    }
    Ok(out)
}

/// One part sent, and what the store said of it.
#[derive(Debug, Clone, PartialEq)]
pub struct SentRecord {
    /// Its rank among the parts this writer sent, from 1.
    pub seq: u64,
    /// The `PutParts` it went in, from 1.
    pub batch: u64,
    /// The part's uid.
    pub uid: String,
    /// Its index, when the data gave one.
    pub index: Option<f64>,
    /// The size of its data.
    pub bytes: usize,
    /// [`super::rows::fingerprint`] of its data.
    pub fingerprint: String,
    /// When it left, UTC microseconds.
    pub sent: i64,
    /// When it left, [`monotonic_micros`].
    pub sent_mono: i64,
    /// When the store's answer came, [`monotonic_micros`].
    pub answered_mono: i64,
    /// The store's answer for this part.
    pub outcome: Result<(), ErrorInfo>,
}

impl SentRecord {
    /// The line of the send journal.
    pub fn to_json(&self) -> Value {
        let mut record = json!({
            "seq": self.seq,
            "batch": self.batch,
            "uid": self.uid,
            "index": self.index,
            "bytes": self.bytes,
            "fingerprint": self.fingerprint,
            "sent": crate::rest::iso(self.sent),
            "sent_us": self.sent,
            "sent_mono_us": self.sent_mono,
            "answered_mono_us": self.answered_mono,
        });
        match &self.outcome {
            Ok(()) => record["result"] = json!("acknowledged"),
            Err(error) => {
                record["result"] = json!("refused");
                record["code"] = json!(error.code);
                record["message"] = json!(error.message);
            }
        }
        record
    }

    /// A line of the send journal read back; `None` for a line that is not
    /// one.
    pub fn from_json(value: &Value) -> Option<SentRecord> {
        let outcome = match value.get("result")?.as_str()? {
            "acknowledged" => Ok(()),
            _ => Err(ErrorInfo {
                code: value.get("code").and_then(Value::as_i64).unwrap_or(0) as i32,
                message: value
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
            }),
        };
        Some(SentRecord {
            seq: value.get("seq")?.as_u64()?,
            batch: value.get("batch")?.as_u64()?,
            uid: value.get("uid")?.as_str()?.to_string(),
            index: value.get("index").and_then(Value::as_f64),
            bytes: value.get("bytes").and_then(Value::as_u64).unwrap_or(0) as usize,
            fingerprint: value
                .get("fingerprint")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            sent: value.get("sent_us").and_then(Value::as_i64).unwrap_or(0),
            sent_mono: value.get("sent_mono_us").and_then(Value::as_i64).unwrap_or(0),
            answered_mono: value.get("answered_mono_us").and_then(Value::as_i64).unwrap_or(0),
            outcome,
        })
    }
}

/// One notification heard by a watcher.
#[derive(Debug, Clone, PartialEq)]
pub struct ReceivedRecord {
    /// The message: `PartsChanged`, `PartsDeleted`, `PartsReplacedByRange`,
    /// `PartSubscriptionEnded`, or for a watch by StoreNotification
    /// `ObjectChanged`, `ObjectActiveStatusChanged`, `PartsRead`...
    pub event: String,
    /// `insert` or `update` for a `PartsChanged`; the status for an
    /// `ObjectActiveStatusChanged`.
    pub kind: Option<String>,
    /// The subscription's uuid, as text.
    pub subscription: Option<String>,
    /// The growing data object.
    pub uri: Option<String>,
    /// The uids of the parts it names.
    pub uids: Vec<String>,
    /// For each of them, the fingerprint of its data when the notification
    /// carried it.
    pub fingerprints: Vec<Option<String>>,
    /// The store's time of the change, as it said it.
    pub change_time: Option<i64>,
    /// The store's reason, for an end.
    pub reason: Option<String>,
    /// When it was heard, UTC microseconds.
    pub received: i64,
    /// When it was heard, [`monotonic_micros`].
    pub received_mono: i64,
}

impl ReceivedRecord {
    /// The line of the receive journal.
    pub fn to_json(&self) -> Value {
        json!({
            "event": self.event,
            "kind": self.kind,
            "subscription": self.subscription,
            "uri": self.uri,
            "uids": self.uids,
            "fingerprints": self.fingerprints,
            "changeTime": self.change_time,
            "reason": self.reason,
            "received": crate::rest::iso(self.received),
            "received_us": self.received,
            "received_mono_us": self.received_mono,
        })
    }

    /// A line of the receive journal read back.
    pub fn from_json(value: &Value) -> Option<ReceivedRecord> {
        let text = |key: &str| value.get(key).and_then(Value::as_str).map(str::to_string);
        Some(ReceivedRecord {
            event: value.get("event")?.as_str()?.to_string(),
            kind: text("kind"),
            subscription: text("subscription"),
            uri: text("uri"),
            uids: value
                .get("uids")
                .and_then(Value::as_array)
                .map(|uids| {
                    uids.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default(),
            fingerprints: value
                .get("fingerprints")
                .and_then(Value::as_array)
                .map(|all| all.iter().map(|f| f.as_str().map(str::to_string)).collect())
                .unwrap_or_default(),
            change_time: value.get("changeTime").and_then(Value::as_i64),
            reason: text("reason"),
            received: value.get("received_us").and_then(Value::as_i64).unwrap_or(0),
            received_mono: value.get("received_mono_us").and_then(Value::as_i64).unwrap_or(0),
        })
    }
}

/// The uids a send journal records as acknowledged: what a writer run again
/// with the same journal leaves out. `PutParts` is an upsert (§11.2.1.6
/// point 1.b), so a part sent again would do no harm; leaving it out spares
/// the store an update and its watchers a notification.
pub fn acknowledged_uids(path: impl AsRef<Path>) -> std::io::Result<std::collections::BTreeSet<String>> {
    Ok(read_lines(path)?
        .iter()
        .filter_map(SentRecord::from_json)
        .filter(|record| record.outcome.is_ok())
        .map(|record| record.uid)
        .collect())
}
