# GrowingObject (protocol 6)

Some data objects **grow**: a WITSML trajectory gets a new station every few seconds
while a well is drilled, a log gets new rows. ETP does not make you read or write such
an object whole. It treats it as a **header** (the object without its parts) and a
list of **parts**, each part identified by a `uid` and placed on an **index** (a
measured depth, a time). GrowingObject reads and writes the header, then the parts one
by one, by `uid`, or by a **range** of the index.

Specification: ETP v1.2, chapter 11 (page 225); the key concepts are in section 11.1
(page 226), the message sequences in section 11.2.1 (page 230), the general
requirements in section 11.2.2 (page 238) and the capabilities in section 11.2.3
(page 249).

Three rules to know before the calls:

- **A range is atomic when it replaces** (section 11.1.3, page 227):
  `ReplacePartsByRange` deletes a range and puts new parts in its place, all or
  nothing.
- **An append makes no change annotation** (section 11.1.4, page 227): a store records
  which intervals were *changed*, not which were *added at the end*. To follow a
  growing object, compare the end of its index (`parts_metadata`) as well as its change
  annotations (`parts_changes`).
- **A call that writes needs `retp.connect(..., writing=True)`**: without it the call
  is refused by name (`retp.Unsupported`) before anything is sent.

## The messages

| Message | Id | Sent by | In Python | Spec |
|---|---|---|---|---|
| `GetPartsMetadata` | 8 | customer | `Session.parts_metadata(uris)` | 11.3.13, p. 263 |
| `GetPartsMetadataResponse` | 9 | store, multipart | the `found` dictionary of `parts_metadata` | 11.3.14, p. 263 |
| `GetGrowingDataObjectsHeader` | 14 | customer | `Session.growing_headers(uris, format=)` | 11.3.3, p. 254 |
| `GetGrowingDataObjectsHeaderResponse` | 15 | store, multipart | the `found` dictionary of `growing_headers` | 11.3.4, p. 255 |
| `PutGrowingDataObjectsHeader` | 16 | customer | `Session.put_growing_headers(headers)` | 11.3.7, p. 257 |
| `PutGrowingDataObjectsHeaderResponse` | 17 | store, multipart | the `written` list of `put_growing_headers` | 11.3.8, p. 258 |
| `GetParts` | 3 | customer | `Session.get_parts(uri, uids, format=)` | 11.3.1, p. 253 |
| `GetPartsResponse` | 6 | store, multipart | the `parts` dictionary of `get_parts` | 11.3.2, p. 253 |
| `GetPartsByRange` | 4 | customer | `Session.get_parts_by_range(uri, interval, overlapping=, format=)` | 11.3.11, p. 260 |
| `GetPartsByRangeResponse` | 10 | store, multipart | the `parts` dictionary of `get_parts_by_range` | 11.3.12, p. 262 |
| `PutParts` | 5 | customer | `Session.put_parts(uri, parts, format=)` | 11.3.5, p. 256 |
| `PutPartsResponse` | 13 | store, multipart | the `written` list of `put_parts` | 11.3.6, p. 257 |
| `DeleteParts` | 1 | customer | `Session.delete_parts(uri, uids)` | 11.3.9, p. 259 |
| `DeletePartsResponse` | 11 | store, multipart | the `deleted` list of `delete_parts` | 11.3.10, p. 260 |
| `ReplacePartsByRange` | 7 | customer, multipart | `Session.replace_parts_by_range(uri, interval, parts, overlapping=, format=)` | 11.3.15, p. 264 |
| `ReplacePartsByRangeResponse` | 18 | store | none: `replace_parts_by_range` returns `None` when it arrives | 11.3.16, p. 266 |
| `GetChangeAnnotations` | 19 | customer | `Session.parts_changes(uris, since, latest_only=)` | 11.3.17, p. 266 |
| `GetChangeAnnotationsResponse` | 20 | store, multipart | the `found` dictionary of `parts_changes` | 11.3.18, p. 267 |

Two calls send many of these messages for you: `Session.write_parts` and
`Session.write_rows` (see [Writing continuously](#writing-continuously)).
`retp.md_interval` builds an index interval; it sends nothing.

## What the test server offers

The server these examples run against, open-etp-server (OSDU Reservoir DDMS), speaks
RESQML. **It does not offer GrowingObject**: the session does not agree protocol 6, so
every call of this page is refused **by name, before anything is sent**, with
`retp.NotSent`. The blocks that would talk to a store that offers protocol 6 are
shown and not run, each with its reason; what is run is the refusal, and the local
parts (`md_interval`). Whether a store
offers it is read from `session.negotiated["protocols"]` (see [Core](core.md)), as the
first block below does.

## Setting up

```python
import json
import os
import retp

URL = os.environ["RETP_DOC_URL"]
TOKEN = os.environ.get("RETP_DOC_TOKEN")
SPACE = "docs-growing-object"
TYPE = "witsml21.Trajectory"
UUID = "00000000-0000-4000-8000-0000000000f1"
GROWING = retp.uri(SPACE, TYPE, UUID)
GROWING_OBJECT = 6

# Both ends of an interval of measured depth are included.
INTERVAL = retp.md_interval(1000.0, 4000.0, "ft")


def offers_growing_object(session):
    """Whether the session agreed protocol 6: read it, do not guess it."""
    return GROWING_OBJECT in {p["protocol"] for p in session.negotiated["protocols"]}
```

## The index interval: `retp.md_interval`

An interval is a dictionary in the ETP Avro JSON encoding of an `IndexInterval`.
`retp.md_interval(min, max, uom, depth_datum="")` makes one for a **measured depth**
(a time index is not offered by a helper yet): `uom` is the unit of the depth (`"m"`,
`"ft"`), `depth_datum` names the datum when you want one. Both ends are included
(section 3.12.8, page 86: a range request on a growing object is inclusive).

```python
assert isinstance(INTERVAL, dict)
text = json.dumps(INTERVAL)
assert "ft" in text, text                   # the unit travels in the interval
print(INTERVAL)
```

## `GetPartsMetadata`: `parts_metadata`

Before reading parts, ask what the object holds. `parts_metadata(uris)` returns
`(found, errors)`: `found` maps each URI the store answered for to its
`PartsMetadataInfo` (a dictionary in the ETP Avro JSON encoding: what the store says of the
object's index and of the parts it holds), and
`errors` maps each URI it did not answer for to
`{"kind", "code", "name", "description", "message"}`. Plural-call rules are those of
the [index](README.md#conventions-of-every-page).

```python
# doc-example: skip (open-etp-server offers no GrowingObject protocol, and the
# bridge cannot make a WITSML trajectory appear in a store that has none)
with retp.connect(URL, token=TOKEN) as session:
    found, errors = session.parts_metadata([GROWING])
    for uri, info in found.items():
        print(uri, info)
    for uri, why in errors.items():
        print(uri, why["kind"], why["code"], why["name"], why["message"])
```

## `GetGrowingDataObjectsHeader`: `growing_headers`

The header of a growing object is the object without its parts. `growing_headers(uris,
format="xml")` returns `(found, errors)`; each `found[uri]` is
`{"uri", "format", "data", "resource"}`: `data` is the object's **bytes** in the
format the session agreed (`"xml"` by default; the store may refuse another), and
`resource` is the Discovery record of the object (see [Discovery](discovery.md)).

```python
# doc-example: skip (open-etp-server offers no GrowingObject protocol)
with retp.connect(URL, token=TOKEN) as session:
    found, errors = session.growing_headers([GROWING])
    header = found[GROWING]
    print(header["format"], len(header["data"]), header["resource"]["name"])
```

## `PutGrowingDataObjectsHeader`: `put_growing_headers`

Creates the growing object (without parts), or replaces its header. Each header is a
dictionary: `{"uri": ..., "data": the object's XML, "name": ..., "format": "xml"}`.
`put_growing_headers(headers)` returns `(written, errors)`: the URIs the store took and,
for the others, the error keyed by URI. Writing is an upsert (see [Store](store.md)), but
**a store that holds the object already refuses a header that carries parts**:
`errors[uri]["code"] == 23` (`EUPDATEGROWINGOBJECT_DENIED`, section 11.2.1.5, page
232). Send parts with `put_parts`. A successful put may trigger an `ObjectChanged`
notification of [StoreNotification](store-notification.md).

```python
# doc-example: skip (open-etp-server offers no GrowingObject protocol)
header = {"uri": GROWING, "name": "a trajectory", "format": "xml",
          "data": b"<Trajectory xmlns='http://www.energistics.org/energyml/data/witsmlv2' uuid='...'/>"}
with retp.connect(URL, token=TOKEN, writing=True) as session:
    written, errors = session.put_growing_headers([header])
    assert not errors, errors
```

## `GetParts`: `get_parts`

`get_parts(uri, uids, format="xml")` asks for parts by `uid`. It returns
`(parts, errors)`: `parts` maps each uid to its **bytes**, in the order the store sent
them (a store keeps the order of the domain standard), and `errors` the uids it did not
return (for example `11`, `ENOT_FOUND`). A uid given twice is refused with a
`ValueError` before anything is sent.

```python
# doc-example: skip (open-etp-server offers no GrowingObject protocol)
with retp.connect(URL, token=TOKEN) as session:
    parts, errors = session.get_parts(GROWING, ["md-1000", "md-1010"])
    for uid, data in parts.items():
        print(uid, len(data))
```

## `GetPartsByRange`: `get_parts_by_range`

`get_parts_by_range(uri, interval, overlapping=False, format="xml")` asks for the parts
inside an interval. With `overlapping=True` the store also returns a part that only
overlaps it (section 11.2.2.1, page 242). It returns the parts, `{uid: bytes}`.

**A range cut short raises.** A store limits the parts it sends to its `MaxResponseCount`
capability (section 11.2.3, page 249) and, when the range holds more, stops its answer
with the error `ERESPONSECOUNT_EXCEEDED` (`30`) **after the parts it sent**
(section 11.2.1.4, page 231). The parts are real but the range is **not whole**, so the
call raises `retp.Incomplete`: `.report["parts"]` holds what came and
`.report["ended_by"]` the failure (`{"kind", "code", "name", "description", "message"}`).
An interval with no part gives an empty dictionary.

```python
# doc-example: skip (open-etp-server offers no GrowingObject protocol)
with retp.connect(URL, token=TOKEN) as session:
    try:
        parts = session.get_parts_by_range(GROWING, INTERVAL)
    except retp.Incomplete as err:    # the store stopped early: ask again from the last part
        ended_by = err.report["ended_by"]
        print("not the whole range:", ended_by["code"], ended_by["name"], ended_by["message"])
        parts = err.report["parts"]
    for uid, data in parts.items():
        print(uid, len(data))
```

## `PutParts`: `put_parts`

`put_parts(uri, parts, format="xml")` takes a dictionary `{uid: data}` (`bytes`, or a
`str` that is sent as UTF-8) and sends one `PutParts`. It is an **upsert**: a part
that exists is replaced, one that does not is added (section 11.2.1.6, page 233). It
does not work on a range; to replace a range use `replace_parts_by_range`. It returns
`(written, errors)`.

```python
# doc-example: skip (open-etp-server offers no GrowingObject protocol)
with retp.connect(URL, token=TOKEN, writing=True) as session:
    station = b"<TrajectoryStation uid='md-1000'><Md uom='ft'>1000</Md></TrajectoryStation>"
    written, errors = session.put_parts(GROWING, {"md-1000": station})
    assert not errors, errors
```

## `DeleteParts`: `delete_parts`

`delete_parts(uri, uids)` deletes parts by `uid` (section 11.2.1.7, page 234) and
returns `(deleted, errors)`. A uid the store does not hold is an error for that uid.

```python
# doc-example: skip (open-etp-server offers no GrowingObject protocol)
with retp.connect(URL, token=TOKEN, writing=True) as session:
    deleted, errors = session.delete_parts(GROWING, ["md-1000"])
    print(deleted, errors)
```

## `ReplacePartsByRange`: `replace_parts_by_range`

`replace_parts_by_range(uri, interval, parts=None, overlapping=False, format="xml")`
deletes the parts inside `interval` and puts `parts` in their place; with no `parts`
it is a plain delete of the range (section 11.2.1.8, page 235). **The whole request
succeeds or fails**: on a failure the store goes back to the state it had before. The
call returns `None` when `ReplacePartsByRangeResponse` arrives; a refusal **raises**
`retp.ServerError` (there is no plural answer to put it in), and nothing changed.
Two refusals are the caller's to avoid: a replacement part must lie **inside** the
interval (`overlapping=True` does not change that), and must not have the uid of a
part that stays; both give `32` (`EINVALID_OPERATION`).

```python
# doc-example: skip (open-etp-server offers no GrowingObject protocol)
corrected = {"md-1500": b"<TrajectoryStation uid='md-1500'><Md uom='ft'>1500</Md></TrajectoryStation>"}
with retp.connect(URL, token=TOKEN, writing=True) as session:
    session.replace_parts_by_range(GROWING, retp.md_interval(1400.0, 1600.0, "ft"), corrected)
```

## `GetChangeAnnotations`: `parts_changes`

`parts_changes(uris, since, latest_only=False)` asks which intervals of the parts of
each object changed after a time (section 11.1.4, page 227; the sequence is in section
11.2.1.9). `since` is a time in **microseconds since the epoch, on the store's clock**
(take it from `session.negotiated["server_time"]` or from a `store_last_write`; see
[Core](core.md) and [Discovery](discovery.md)). It returns `(found, errors)`: `found`
maps a URI to its `ChangeResponseInfo` (the annotations, each the interval that changed and the
time of the change; never the data itself). `latest_only=True` asks for the latest (last) change annotation only, for each object.
The sequence is in section 11.2.1.9 (page 237); `since` must be no older than the store's
`ChangeRetentionPeriod` capability.

The annotations track changes **inside** the index, not appends: for an object that
only grew, the annotations are empty and the end of the index in `parts_metadata` has
moved. A store keeps annotations for a limited time, its `ChangeRetentionPeriod`; the
oldest it can answer for is `session.negotiated["earliest_retained_change"]`.

```python
# doc-example: skip (open-etp-server offers no GrowingObject protocol)
with retp.connect(URL, token=TOKEN) as session:
    since = session.negotiated["server_time"] - 3_600_000_000      # an hour ago
    found, errors = session.parts_changes([GROWING], since)
    for uri, info in found.items():
        print(uri, info)
```

## Writing continuously

A rig sends a station every few seconds for days. `Session.write_parts` is that loop,
made once: it sends `PutParts` messages for the parts an iterable gives, in batches,
until the iterable ends or a bound is reached. The header must exist first
(`put_growing_headers`); the session needs `writing=True` and is **held for the whole
run** (another thread that calls it gets `retp.SessionBusy`).

The iterable gives, for each part, `{"uid", "data", "index"?}` or `(uid, data)`; **`None`
means "nothing yet"** (the writer waits `poll` seconds and asks again, so the session
stays alive).

| Keyword | Meaning |
|---|---|
| `batch_size`, `batch_wait` | at most this many parts per `PutParts`; wait at most this many seconds for a batch that is not full |
| `period` | seconds between two messages |
| `idle_timeout`, `max_parts`, `max_duration` | bounds: stop after this many seconds without a part, this many parts, this many seconds |
| `poll` | seconds between two asks when the iterable gives `None` |
| `keep_going` | do not stop at the first refused part (the default stops) |
| `journal`, `resume` | a JSON Lines file of each part sent and its answer; with `resume=True` the parts it records as acknowledged are left out |
| `format` | the format of the parts (`"xml"`) |

It returns a report when the write is whole. **A write that is not whole raises
`retp.Incomplete`**, and the same report is in `.report`, so that the count of what
went through is not lost:

```text
{"sent", "acknowledged", "refused", "skipped", "batches",
 "stopped",    # source_ended, idle_timeout, max_parts, max_duration, refused, failed, unknown
 "detail",     # a sentence, when there is one
 "refusal",    # the part the store refused and its answer, when it did
 "complete"}   # true only when it stopped cleanly and no part was refused
```

A write is not whole when it stopped on a refusal or a failure, or when, with
`keep_going=True`, it ended cleanly after refusals; an iterable that raises ends the
write as `failed` with its words in `detail` (a `KeyboardInterrupt` is raised again,
after the writer stopped). What stops
a write from starting raises (a journal that does not open, a bad option, a session
without `writing=True`).

```python
# doc-example: skip (open-etp-server offers no GrowingObject protocol)
def stations():
    for md in range(1000, 1100, 10):
        yield {"uid": f"md-{md}", "index": float(md),
               "data": f"<TrajectoryStation uid='md-{md}'><Md uom='ft'>{md}</Md></TrajectoryStation>"}

with retp.connect(URL, token=TOKEN, writing=True) as session:
    try:
        report = session.write_parts(GROWING, stations(), batch_size=10, period=0.5,
                                     journal="sent.jsonl")
    except retp.Incomplete as err:
        report = err.report
        print(report["stopped"], report["detail"], report["refusal"])
```

`Session.write_rows(uri, lines, row_format="jsonl" | "csv", part_format="xml" | "trajectory-station",
...)` is the same over **rows of text** (the lines an iterable gives; `None` is "nothing
yet", and `end_line` names a line that ends the write). With `part_format="xml"` each row
carries the XML of a part; with `part_format="trajectory-station"` each row carries the
numbers of a WITSML 2.1 trajectory station (`md`, `incl`, `azi`) and the library builds
the XML, with `md_uom`, `angle_uom` and `station_type`. A row that is not a part ends the
write as `failed`, naming its line. It takes the keywords of `write_parts` too.

```python
# doc-example: skip (open-etp-server offers no GrowingObject protocol)
rows = ['{"md": 1000.0, "incl": 2.5, "azi": 140.0}',
        '{"md": 1010.0, "incl": 2.6, "azi": 141.0}']
with retp.connect(URL, token=TOKEN, writing=True) as session:
    report = session.write_rows(GROWING, rows, part_format="trajectory-station",
                                md_uom="ft", angle_uom="dega")
    assert report["complete"], report
```

## Errors

| Exception | When |
|---|---|
| `retp.NotSent` | the store did not agree protocol 6: nothing is sent |
| `retp.Unsupported` | a call that writes on a session opened without `writing=True`, or a format the session did not agree |
| `ValueError` | a uid or a URI given twice, an interval that is not an interval, no part given: refused before anything is sent |
| `retp.ServerError` | `replace_parts_by_range` refused (`32` `EINVALID_OPERATION`, `12` `ELIMIT_EXCEEDED`, `6` `EREQUEST_DENIED`...); a singular error of the store. Its `.code`, `.name` and `.description` say which |
| entries of `errors` | the plural calls: `{"kind", "code", "name", "description", "message"}` for each uid or URI the store did not take (`11` `ENOT_FOUND`, `23` `EUPDATEGROWINGOBJECT_DENIED`...) |
| `retp.Incomplete` | `get_parts_by_range`: the answer was cut short (`30` `ERESPONSECOUNT_EXCEEDED`), the range is not whole; `write_parts`, `write_rows`: the write is not whole. `.report` holds what went through |

## Examples that run

Protocol 6 is not offered by the test server, so the run proves the refusal: **each
call is refused by name, and nothing is sent**.

```python
with retp.connect(URL, token=TOKEN, writing=True) as session:
    if offers_growing_object(session):
        print("this server offers GrowingObject: see the blocks above that are not run")
    else:
        calls = {
            "parts_metadata": lambda: session.parts_metadata([GROWING]),
            "growing_headers": lambda: session.growing_headers([GROWING]),
            "put_growing_headers": lambda: session.put_growing_headers(
                [{"uri": GROWING, "name": "docs", "format": "xml", "data": b"<Trajectory/>"}]),
            "get_parts": lambda: session.get_parts(GROWING, ["md-1000"]),
            "get_parts_by_range": lambda: session.get_parts_by_range(GROWING, INTERVAL),
            "put_parts": lambda: session.put_parts(GROWING, {"md-1000": b"<TrajectoryStation/>"}),
            "delete_parts": lambda: session.delete_parts(GROWING, ["md-1000"]),
            "replace_parts_by_range": lambda: session.replace_parts_by_range(GROWING, INTERVAL),
            "parts_changes": lambda: session.parts_changes([GROWING], 0),
        }
        for name, call in calls.items():
            try:
                call()
            except retp.NotSent as err:
                print(name, "refused by name:", err)
            else:
                raise AssertionError(f"{name}: a server without protocol 6 must refuse by name")
```

The continuous writers: a write that cannot start raises; one that starts and stops
raises `retp.Incomplete` with its report. Against a server without protocol 6, either
answer is a refusal, never a silent success:

```python
with retp.connect(URL, token=TOKEN, writing=True) as session:
    if not offers_growing_object(session):
        try:
            report = session.write_parts(GROWING, [("md-1000", b"<TrajectoryStation/>")])
        except retp.NotSent as err:
            print("refused by name:", err)
        except retp.Incomplete as err:
            assert not err.report["complete"], err.report
            print(err.report["stopped"], err.report["detail"])
        else:
            raise AssertionError(f"a write without protocol 6 must be refused: {report}")
```

A read-only session refuses to write, by name, before anything else:

```python
with retp.connect(URL, token=TOKEN) as reader:
    try:
        reader.put_parts(GROWING, {"md-1000": b"<TrajectoryStation/>"})
    except (retp.Unsupported, retp.NotSent) as err:
        print(type(err).__name__, err)
    else:
        raise AssertionError("a read-only session must refuse to write")
```

## Live subscriptions

To be told of a new part as it arrives, instead of asking, subscribe to the parts of the
object: `Session.subscribe_parts` (GrowingObjectNotification, protocol 7). It is described
in [Python bridge](../python.md#live-subscriptions-channels-streaming-parts).
