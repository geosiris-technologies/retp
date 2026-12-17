# Growing data objects: write parts as they come, watch them arrive

A *growing data object* - a WITSML trajectory, a mud log, a wellbore geology -
is a header and a list of *parts* (trajectory stations, intervals...), each
with a `uid` and an index (its measured depth). ETP v1.2 reads and writes the
parts one by one with **GrowingObject** (protocol 6, chapter 11) and tells a
subscriber of each change with **GrowingObjectNotification** (protocol 7,
chapter 12).

`retp` does both from the command line, and the same from Rust
(`retp_client::growing`). This page is all you need to stream a CSV of
stations into a server from one terminal and see them arrive in another.

## In two terminals

Terminal 1 - watch the trajectory:

```sh
export ETP_TOKEN=...   # a bearer token; see "Logging in" in the command line page
retp watch-parts wss://etp.example.com/etp \
  "eml:///dataspace('demo')/witsml21.Trajectory(2b7e5c4e-0f0b-4c55-9e7d-1f3c8f0e6a01)"
```

Terminal 2 - create it, then stream the stations of a CSV file as it grows:

```sh
retp put-parts wss://etp.example.com/etp \
  "eml:///dataspace('demo')/witsml21.Trajectory(2b7e5c4e-0f0b-4c55-9e7d-1f3c8f0e6a01)" \
  stations.csv --create trajectory.xml --follow --end-line END \
  --batch-size 10 --batch-wait 2 --period 1 --journal sent.jsonl
```

`stations.csv` has a header line, then one station per line; another program
may still be adding lines to it:

```text
md,incl,azi
1000,0.5,12
1010,0.75,12.5
```

Terminal 1 prints, as the store tells it:

```text
watching eml:///dataspace('demo')/witsml21.Trajectory(...) by GrowingObjectNotification (7) - subscription ...
PartsChanged insert eml:///dataspace('demo')/witsml21.Trajectory(...) 2 part(s): md-1000, md-1010
```

Write `END` on a line of its own in the file (or stop with Ctrl-C) to end
`put-parts`. Read everything back with:

```sh
retp get-parts wss://etp.example.com/etp "eml:///dataspace('demo')/witsml21.Trajectory(...)"
```

## `put-parts`

`retp put-parts <url> <URI> [FILE|-]` appends parts to the growing data object
at `<URI>`, read from a file or from standard input (`-`, the default).

| Option | Effect |
|---|---|
| `--parts trajectory-station` | (default) each row is a WITSML 2.1 `TrajectoryStation`, built from its `md`, `incl`, `azi` (and optional `uid`) columns or keys |
| `--parts xml` | each row is the part's XML as given: a line of XML whose root element has a `uid` attribute, or a JSON object `{"uid": ..., "xml": ..., "index": ...}` |
| `--rows csv\|jsonl` | how rows are written; from the extension by default (`.csv`, `.tsv`: CSV), JSON Lines otherwise. A CSV file starts with a header line; values are separated by `,`, `;` or a tab |
| `--md-uom`, `--angle-uom`, `--station-type` | the units of a station (`m`, `dega`) and its `TypeTrajStation` |
| `--follow` | follow the file as it grows (`tail -f`): lines added later are sent too. A line is sent once it ends with a newline; a file cut shorter is read again from its start |
| `--end-line TEXT` | a line that ends the input |
| `--idle-timeout S` | stop when nothing new came for S seconds |
| `--batch-size N` | at most N parts per `PutParts` (1 by default) |
| `--batch-wait S` | a batch that is not full leaves S seconds after its first part |
| `--period S` | at least S seconds between two `PutParts` |
| `--create HEADER.xml` | first put the object's header (`PutGrowingDataObjectsHeader`, without parts) |
| `--journal FILE` | one JSON line per part sent: `uid`, `index`, `bytes`, `fingerprint`, `sent`, `result` (`acknowledged` or `refused`, with `code` and `message`) |
| `--resume` | with `--journal`: leave out the parts the journal says were acknowledged, and add to it - a run that stopped starts again where it was |
| `--max-parts N`, `--max-seconds S` | stop after N parts, or S seconds |
| `--keep-going` | go on after a part the store refused; by default the first refusal stops the run, named |
| `--json` | print each part's journal line on standard output |

The **index of a part comes from the data**, never from a counter: a station
is indexed by its own measured depth, and a station without a `uid` takes
`md-<depth>`. The same row sent twice is therefore the same part: `PutParts` is
an upsert (ETP v1.2 §11.2.1.6), and the second send is an update, never a
duplicate. A part given twice in one batch goes in the next message: a message
names each part once.

While it waits (`--batch-wait`, `--period`, `--follow`), `put-parts` listens on
its session: pings are answered and the keepalive goes, so a long pause does
not lose the connection. Standard input is read as it comes; a program that
writes slowly is better followed through a file (`--follow`), which lets
`--batch-wait` and `--idle-timeout` work between lines.

**Create before writing.** An object must exist before its parts are put.
`--create` puts the header without parts. An existing growing data object is
never updated by `PutDataObjects`: a store answers `EUPDATEGROWINGOBJECT_DENIED`
(23) (§9.2.2 row 21, point 4.a).

The exit code is 0 when the input ended (or a bound was reached) with every
part acknowledged, 1 when a part was refused, 2 on an error.

## `watch-parts`

`retp watch-parts <url> <URI>` subscribes to the parts of one growing data
object and prints each change as the store tells it.

| Option | Effect |
|---|---|
| `--format text\|jsonl` | a line a person reads (default), or one JSON object per event: `event`, `kind`, `subscription`, `uri`, `uids`, `fingerprints`, `changeTime`, `received` |
| `--journal FILE` | also write each event, in JSON Lines, to FILE |
| `--with-data` | have each notification carry the parts' data (without it, uids only, §12.3.3) |
| `--via auto\|parts\|store` | GrowingObjectNotification (7) when the session agreed it (`auto`, default), or StoreNotification (5) |
| `--read-every S` | with protocol 5: also read the new parts every S seconds |
| `--max-seconds S`, `--max-events N` | stop after S seconds or N events, and unsubscribe |

The events are those of ETP v1.2 chapter 12: `PartsChanged` (`insert` or
`update` - one `PutParts` that does both gives two), `PartsDeleted`,
`PartsReplacedByRange` (one event for the whole range), and
`PartSubscriptionEnded` (the store ended the subscription, for instance because
the object was deleted; `watch-parts` then stops).

**Without protocol 7.** StoreNotification (5) does not carry parts: a
`PutParts` makes at most an `ObjectActiveStatusChanged`, when the object goes
active. With `--via store` (or `auto` on a server without protocol 7),
`watch-parts` prints those events and, when the session has GrowingObject (6),
reads the parts added at the end of the index after each of them and every
`--read-every` seconds (`PartsRead`). A part updated in place is not seen this
way.

A subscription has no starting point: what was there before is read with
`get-parts`.

## The other commands

| Command | What it does |
|---|---|
| `get-parts <url> <URI>` | every part; `--uid UID` (repeatable) by uid; `--from A --to B [--uom m] [--contained]` by index interval (the parts that overlap it, or with `--contained` only those inside); `--metadata` the object's index instead |
| `delete-parts <url> <URI> <UID>...` | delete parts by uid |
| `replace-parts <url> <URI> [FILE\|-] --from A --to B` | delete an index interval and put the parts of the file in its place, in one operation (`ReplacePartsByRange`); the rows options of `put-parts` apply |
| `parts-changes <url> <URI>... --since TIME [--latest-only]` | the intervals that changed since TIME (`GetChangeAnnotations`); an append at the end makes no annotation (§11.1.4) |

`put-parts`, `delete-parts` and `replace-parts` write: a protected catalogue
server asks before running them (`--yes` to confirm in a script). None of these
commands runs over `--rest`: the REST API has no route to parts.

## From Rust

The command line is a thin layer over `retp_client::growing`:

```rust,ignore
use retp_client::growing::rows::{PartsFrom, RowFormat, RowParser, StationUnits};
use retp_client::growing::writer::{FollowedFile, GrowingWriter, ParsedLines, WriterOptions};
use retp_client::growing::journal::Journal;
use std::time::Duration;

let parser = RowParser::new(PartsFrom::TrajectoryStation(StationUnits::default()), RowFormat::Csv);
let mut source = ParsedLines::new(FollowedFile::new("stations.csv"), parser).ending_at("END");
let options = WriterOptions { batch_size: 10, batch_wait: Duration::from_secs(2), ..WriterOptions::default() };
let mut writer = GrowingWriter::new(uri, options).journal(Journal::create("sent.jsonl")?);
let report = writer.run(&mut session, &mut source, &mut |batch| println!("{} sent", batch.len()));
```

A source is anything that implements `PartSource`: `FromParts` wraps an
iterator of parts the application builds. `growing::watch::PartWatcher`
subscribes and gives typed events; `growing::notification` holds the protocol 7
operations themselves (`subscribe_parts`, `part_notifications`,
`unsubscribe_parts`).

### Watching without holding the session

`PartWatcher` listens on the client it is given: while it waits, that session can do nothing
else. On a live session (feature `live` of `retp-client`) the subscription is routed instead,
to a destination called on the session's dispatcher thread, and the session stays free for
other requests:

```rust,ignore
use std::sync::Arc;
use retp_client::growing::notification::{PartNotification, PartSubscription};
use retp_client::live::Queue;

let (queue, arrivals) = Queue::bounded(1024);
// The route is set before the request leaves, so no notification is lost.
let route = session
    .subscribe_parts_to(&PartSubscription::of(uri, request_uuid).with_data(), Arc::new(queue))??;
while let Ok(event) = arrivals.recv() {
    println!("{:?}", PartNotification::of(event));
}
session.unsubscribe_parts_from(request_uuid, route)??;
```

The route is by the subscription's request uuid (`Filter::PartSubscription`), so two
subscriptions each have their destination. Only protocol 7 is routed: `PartWatcher`'s fallback
on StoreNotification (5) reads the new parts by requests, which a destination cannot do, and a
session without protocol 7 is refused by name. A subscription has no starting point: what was
written before the answer is read with `get_parts_by_range`.

## Testing a server: two clients and more

`crates/retp-client/examples/growing_scenarios.rs` runs a writer, three
watchers and a reader against a real server, and confronts the send journal,
the receive journals and the parts read back: gaps, duplicates, order, values
(recomputed from each station's depth) and latency (against the store's
`ChangePropagationPeriod`). It writes only when a dataspace made for the test is
named:

```sh
RETP_URL=wss://etp.example.com/etp RETP_TOKEN=... RETP_WRITE_DATASPACE=scratch \
  cargo run --example growing_scenarios
```

Its other variables are listed at the top of the file. The same scenario runs in
the test suite against in-memory store doubles.
