//! Three sources of one fact, confronted: what a writer sent (its send
//! journal), what each watcher heard (its receive journal), and what the
//! store holds at the end (a `GetPartsByRange` by a third session).
//!
//! No source checks itself. Each finding says which two disagree:
//!
//! - **gaps**: a part acknowledged and not in the store, or never heard of
//!   by a watcher;
//! - **duplicates**: one uid twice in the store (a part's uid is unique in
//!   its object, §23.34.6; `PutParts` is an upsert, §11.2.1.6 point 1.b);
//! - **order**: a watcher that hears of a part only after one the writer
//!   had acknowledged later - for one object the store notifies in the order
//!   of its operations (§12.2.2 row 8, p. 273);
//! - **values**: a part whose content is not what was sent - the caller's
//!   own test of a part, which recomputes the values from the index rather
//!   than trusting either journal - and a watcher whose last data of a part
//!   is an earlier version sent (a store may merge notifications, never
//!   lose the latest state: §11.2.1.6 point 4.c);
//! - **latency**: from the moment a part left to the moment a watcher heard
//!   of it, against a bound the caller sets - the store's
//!   `ChangePropagationPeriod` (§3.3.2.2; §12.2.2 row 11.4) and a margin.
//!
//! One notification per write is **not** asked for: merging is allowed.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use retp_types::datatypes::object::ObjectPart;

use super::journal::{ReceivedRecord, SentRecord};

/// One disagreement between the sources.
/// New kinds of disagreement may be added: match with a `_` arm.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Discrepancy {
    /// The store refused a part the writer sent.
    Refused {
        /// The part.
        uid: String,
        /// The store's code.
        code: i32,
        /// The store's message.
        message: String,
    },
    /// Acknowledged by the store, and not in what it holds.
    Missing {
        /// The part.
        uid: String,
    },
    /// In what the store holds, and never sent.
    Unexpected {
        /// The part.
        uid: String,
    },
    /// One uid more than once in what the store holds.
    Duplicate {
        /// The part.
        uid: String,
        /// How many times.
        count: usize,
    },
    /// What the store holds of a part is not what was sent.
    WrongValue {
        /// The part.
        uid: String,
        /// How it differs.
        why: String,
    },
    /// A watcher never heard of a part the store acknowledged.
    NotHeard {
        /// The watcher, from 0.
        watcher: usize,
        /// The part.
        uid: String,
    },
    /// A watcher heard of a part only after one acknowledged later.
    OutOfOrder {
        /// The watcher, from 0.
        watcher: usize,
        /// The part acknowledged earlier, and heard of later.
        uid: String,
        /// The part acknowledged later, and heard of first.
        after: String,
    },
    /// The last data a watcher heard of a part is an earlier version sent,
    /// not the last.
    StaleData {
        /// The watcher, from 0.
        watcher: usize,
        /// The part.
        uid: String,
    },
    /// A watcher heard of a part later than the bound.
    Late {
        /// The watcher, from 0.
        watcher: usize,
        /// The part.
        uid: String,
        /// From its sending to its hearing.
        latency: Duration,
        /// The bound.
        bound: Duration,
    },
}

impl std::fmt::Display for Discrepancy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Discrepancy::Refused { uid, code, message } => {
                write!(f, "refused: the store refused part {uid}: {message} ({code})")
            }
            Discrepancy::Missing { uid } => write!(
                f,
                "gap: part {uid} was acknowledged and the store does not hold it"
            ),
            Discrepancy::Unexpected { uid } => {
                write!(f, "unexpected: the store holds part {uid}, which was never sent")
            }
            Discrepancy::Duplicate { uid, count } => {
                write!(f, "duplicate: the store holds part {uid} {count} times")
            }
            Discrepancy::WrongValue { uid, why } => write!(f, "value: part {uid}: {why}"),
            Discrepancy::NotHeard { watcher, uid } => {
                write!(f, "gap: watcher {watcher} never heard of part {uid}")
            }
            Discrepancy::OutOfOrder { watcher, uid, after } => write!(
                f,
                "order: watcher {watcher} heard of part {after} before part {uid}, which was acknowledged earlier"
            ),
            Discrepancy::StaleData { watcher, uid } => write!(
                f,
                "value: the last data watcher {watcher} heard of part {uid} is not the last data sent"
            ),
            Discrepancy::Late {
                watcher,
                uid,
                latency,
                bound,
            } => write!(
                f,
                "latency: watcher {watcher} heard of part {uid} {} ms after it was sent, more than {} ms",
                latency.as_millis(),
                bound.as_millis()
            ),
        }
    }
}

/// What the confrontation found, and the latencies it measured.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Confrontation {
    /// Every disagreement, in the order found.
    pub discrepancies: Vec<Discrepancy>,
    /// For each watcher, the latency of each part it heard of.
    pub latencies: Vec<Vec<Duration>>,
}

impl Confrontation {
    /// The latencies of all the watchers: minimum, median, 95th percentile,
    /// maximum. `None` when nothing was heard.
    pub fn latency_summary(&self) -> Option<[Duration; 4]> {
        let mut all: Vec<Duration> = self.latencies.iter().flatten().copied().collect();
        if all.is_empty() {
            return None;
        }
        all.sort();
        let at = |q: f64| all[((all.len() - 1) as f64 * q).round() as usize];
        Some([all[0], at(0.5), at(0.95), all[all.len() - 1]])
    }
}

/// Confront the three sources.
///
/// `check_part` is the caller's test of one part as the store holds it:
/// the values recomputed from its index, compared with what the part
/// carries. `latency_bound`, when given, is the most a watcher may take.
pub fn confront(
    sent: &[SentRecord],
    heard: &[Vec<ReceivedRecord>],
    held: &[ObjectPart],
    check_part: &dyn Fn(&ObjectPart) -> Result<(), String>,
    latency_bound: Option<Duration>,
) -> Confrontation {
    let mut found = Vec::new();
    // The writer's own word: what it was refused.
    for record in sent {
        if let Err(error) = &record.outcome {
            found.push(Discrepancy::Refused {
                uid: record.uid.clone(),
                code: error.code,
                message: error.message.clone(),
            });
        }
    }
    // The last acknowledged version of each uid, and its rank.
    let mut acknowledged: BTreeMap<&str, &SentRecord> = BTreeMap::new();
    for record in sent.iter().filter(|r| r.outcome.is_ok()) {
        acknowledged.insert(record.uid.as_str(), record);
    }
    let written: BTreeSet<&str> = sent.iter().map(|r| r.uid.as_str()).collect();
    // Every version of each uid the store acknowledged, by fingerprint.
    let mut versions: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for record in sent.iter().filter(|r| r.outcome.is_ok()) {
        versions
            .entry(record.uid.as_str())
            .or_default()
            .insert(record.fingerprint.as_str());
    }

    // The writer against the store.
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    for part in held {
        *counts.entry(part.uid.as_str()).or_default() += 1;
    }
    for uid in acknowledged.keys() {
        if !counts.contains_key(uid) {
            found.push(Discrepancy::Missing { uid: uid.to_string() });
        }
    }
    for (uid, count) in &counts {
        if *count > 1 {
            found.push(Discrepancy::Duplicate {
                uid: uid.to_string(),
                count: *count,
            });
        }
        if !written.contains(uid) {
            found.push(Discrepancy::Unexpected { uid: uid.to_string() });
        }
    }
    for part in held {
        if acknowledged.contains_key(part.uid.as_str()) {
            // The bytes may differ - a store may write the XML its own
            // way -: the caller's test reads the values.
            let checked = if part.data.is_empty() {
                Err("the store gives it without data".to_string())
            } else {
                check_part(part)
            };
            if let Err(why) = checked {
                found.push(Discrepancy::WrongValue {
                    uid: part.uid.clone(),
                    why,
                });
            }
        }
    }

    // The writer against each watcher.
    let mut latencies = Vec::with_capacity(heard.len());
    for (watcher, records) in heard.iter().enumerate() {
        let mut first_heard: BTreeMap<&str, i64> = BTreeMap::new();
        let mut last_data: BTreeMap<&str, &str> = BTreeMap::new();
        let mut heard_order: Vec<&str> = Vec::new();
        for record in records {
            // Only what tells of a part written: a deletion is no hearing.
            if !matches!(
                record.event.as_str(),
                "PartsChanged" | "PartsReplacedByRange" | "PartsRead"
            ) {
                continue;
            }
            for (i, uid) in record.uids.iter().enumerate() {
                if !first_heard.contains_key(uid.as_str()) {
                    first_heard.insert(uid.as_str(), record.received_mono);
                    heard_order.push(uid.as_str());
                }
                if let Some(Some(print)) = record.fingerprints.get(i) {
                    last_data.insert(uid.as_str(), print.as_str());
                }
            }
        }
        let mut measured = Vec::new();
        for (uid, record) in &acknowledged {
            let Some(at) = first_heard.get(uid) else {
                found.push(Discrepancy::NotHeard {
                    watcher,
                    uid: uid.to_string(),
                });
                continue;
            };
            let latency = Duration::from_micros(u64::try_from(at - record.sent_mono).unwrap_or(0));
            measured.push(latency);
            if let Some(bound) = latency_bound
                && latency > bound
            {
                found.push(Discrepancy::Late {
                    watcher,
                    uid: uid.to_string(),
                    latency,
                    bound,
                });
            }
            // Stale only when proven: the last data heard is the bytes of
            // an earlier version sent. Bytes the store wrote its own way
            // match no version, and prove nothing.
            if let Some(print) = last_data.get(uid)
                && *print != record.fingerprint
                && versions.get(uid).is_some_and(|sent| sent.contains(print))
            {
                found.push(Discrepancy::StaleData {
                    watcher,
                    uid: uid.to_string(),
                });
            }
        }
        // Order: the uids as first heard follow the order they were first
        // acknowledged in. Parts of one message come together, in any order.
        let mut first_rank: BTreeMap<&str, (u64, u64)> = BTreeMap::new();
        for record in sent.iter().filter(|r| r.outcome.is_ok()) {
            first_rank
                .entry(record.uid.as_str())
                .or_insert((record.batch, record.seq));
        }
        let mut highest: Option<(u64, &str)> = None;
        for uid in heard_order {
            let Some((batch, _)) = first_rank.get(uid) else {
                continue;
            };
            match highest {
                Some((top, after)) if *batch < top => found.push(Discrepancy::OutOfOrder {
                    watcher,
                    uid: uid.to_string(),
                    after: after.to_string(),
                }),
                Some((top, _)) if *batch == top => {}
                _ => highest = Some((*batch, uid)),
            }
        }
        latencies.push(measured);
    }
    Confrontation {
        discrepancies: found,
        latencies,
    }
}

/// Synthetic, deterministic stations for a test of writing and watching:
/// every value is a function of the station's rank and of how many times it
/// was rewritten, so a checker recomputes what a part must hold from its
/// own measured depth - from neither journal.
pub mod synthetic {
    use std::collections::BTreeMap;

    use retp_types::datatypes::object::ObjectPart;

    use crate::caller::Blocking;
    use crate::growing::rows::{NewPart, Station, StationUnits, station_part, uid_from_md};
    use crate::growing::{get_parts_by_range, md_interval};
    use crate::{ClientError, Clock, SystemClock};

    /// Where the stations are.
    #[derive(Debug, Clone, PartialEq)]
    pub struct Plan {
        /// The measured depth of station 0.
        pub start_md: f64,
        /// From one station to the next.
        pub step: f64,
        /// The units of the stations built.
        pub units: StationUnits,
    }

    impl Default for Plan {
        fn default() -> Self {
            Plan {
                start_md: 1000.0,
                step: 10.0,
                units: StationUnits::default(),
            }
        }
    }

    impl Plan {
        /// The measured depth of station `rank`.
        pub fn md(&self, rank: u64) -> f64 {
            self.start_md + self.step * rank as f64
        }

        /// The uid of station `rank`.
        pub fn uid(&self, rank: u64) -> String {
            uid_from_md(self.md(rank))
        }

        /// Station `rank`, `revision` times rewritten: its inclination and
        /// azimuth are binary fractions, written and read back exactly.
        pub fn station(&self, rank: u64, revision: u32) -> Station {
            Station {
                uid: None,
                md: self.md(rank),
                incl: Some((rank % 120) as f64 * 0.75 + f64::from(revision) * 0.5),
                azi: Some(((rank * 37) % 360) as f64 + f64::from(revision) * 0.25),
            }
        }

        /// The parts of stations `ranks`, at `revision`.
        pub fn parts(&self, ranks: std::ops::Range<u64>, revision: u32) -> Vec<NewPart> {
            let created = SystemClock.now();
            ranks
                .map(|rank| {
                    station_part(&self.station(rank, revision), &self.units, created)
                        .expect("a synthetic station is finite and its uid short")
                })
                .collect()
        }

        /// Whether `part` holds what station of its own depth must hold at
        /// the revision `revisions` gives its uid (0 when absent).
        pub fn check(&self, part: &ObjectPart, revisions: &BTreeMap<String, u32>) -> Result<(), String> {
            let text = String::from_utf8_lossy(&part.data);
            let md = element_number(&text, "MeasuredDepth").ok_or("no measured depth in the part")?;
            let rank = ((md - self.start_md) / self.step).round();
            if rank < 0.0 || self.md(rank as u64) != md {
                return Err(format!("measured depth {md} is no station of the plan"));
            }
            let rank = rank as u64;
            if part.uid != self.uid(rank) {
                return Err(format!(
                    "the uid is `{}`, the depth {md} says `{}`",
                    part.uid,
                    self.uid(rank)
                ));
            }
            let revision = revisions.get(&part.uid).copied().unwrap_or(0);
            let want = self.station(rank, revision);
            for (name, tag, got_want) in [("inclination", "Incl", want.incl), ("azimuth", "Azi", want.azi)] {
                let got = element_number(&text, tag);
                if got != got_want {
                    return Err(format!(
                        "{name} {got:?}, station {rank} at revision {revision} has {got_want:?}"
                    ));
                }
            }
            Ok(())
        }

        /// Every part the store holds between stations `ranks`, read
        /// `chunk` stations at a time - a store may cut a long answer
        /// (`MaxResponseCount`, §11.2.1.4 point 2.d) -, and the first
        /// refusal, if any.
        pub fn read_back<K: Blocking>(
            &self,
            client: &mut K,
            uri: &str,
            ranks: std::ops::Range<u64>,
            chunk: u64,
        ) -> Result<(Vec<ObjectPart>, Option<retp_types::datatypes::ErrorInfo>), ClientError> {
            let mut parts = Vec::new();
            let chunk = chunk.max(1);
            let mut from = ranks.start;
            while from < ranks.end {
                let to = (from + chunk).min(ranks.end) - 1;
                // Half a step around the stations: a depth printed and read
                // back is never on the edge.
                let half = self.step.abs() / 2.0;
                let range = md_interval(self.md(from) - half, self.md(to) + half, &self.units.md_uom, "");
                let read = get_parts_by_range(client, uri, &range, false, "xml")?;
                parts.extend(read.items);
                if read.ended_by.is_some() {
                    return Ok((parts, read.ended_by));
                }
                from = to + 1;
            }
            Ok((parts, None))
        }
    }

    /// The number in the first element whose local name is `name`, under
    /// any prefix or none: a prefix is the writer's choice (Namespaces in
    /// XML 1.0, section 4), and a store may write the part again with its
    /// own (`<witsml:Incl>` for the `<Incl>` it was sent).
    pub fn element_number(text: &str, name: &str) -> Option<f64> {
        let mut rest = text;
        while let Some(open) = rest.find('<') {
            rest = &rest[open + 1..];
            let end = rest.find(|c: char| c.is_whitespace() || c == '>' || c == '/')?;
            let qualified = &rest[..end];
            let local = qualified.rsplit_once(':').map_or(qualified, |(_, local)| local);
            if local == name {
                let content = &rest[rest.find('>')? + 1..];
                return content[..content.find('<')?].trim().parse().ok();
            }
        }
        None
    }
}
