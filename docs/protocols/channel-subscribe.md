# ChannelSubscribe (protocol 21), metadata and ranges

A **channel** is a series of values indexed by time or depth (a well log curve, a
sensor, a production rate). ChannelSubscribe lets a customer find a store's
channels, read a stretch of their values, and subscribe to values as they are
appended.

Only **two of its requests** are bridged: asking what a channel is
(`channel_metadata`) and reading a range of its values (`get_ranges`). Subscribing to
live values, and the messages that follow, are not (see the table and the
[index](README.md)).

Specification: ETP v1.2, chapter 19 (page 344); the message sequences are in section
19.2.1 (page 346) and the general requirements in section 19.2.2 (page 352).

## The messages

| Message | Id | Sent by | In Python | Spec |
|---|---|---|---|---|
| `GetChannelMetadata` | 1 | customer | `Session.channel_metadata(uris)` | 19.3.1, p. 360 |
| `GetChannelMetadataResponse` | 2 | store, multipart | the `records` of `channel_metadata` | 19.3.2, p. 360 |
| `GetRanges` | 9 | customer | `Session.get_ranges(ranges)` | 19.3.10, p. 368 |
| `GetRangesResponse` | 10 | store, multipart | the list of data items `get_ranges` returns | 19.3.11, p. 369 |
| `SubscribeChannels` | 3 | customer | not bridged yet | 19.3.3, p. 361 |
| `SubscribeChannelsResponse` | 12 | store, multipart | not bridged yet | 19.3.4, p. 362 |
| `ChannelData` | 4 | store | not bridged yet | 19.3.5, p. 362 |
| `ChannelsTruncated` | 13 | store | not bridged yet | 19.3.6, p. 364 |
| `RangeReplaced` | 6 | store, multipart | not bridged yet | 19.3.7, p. 365 |
| `UnsubscribeChannels` | 7 | customer | not bridged yet | 19.3.8, p. 367 |
| `SubscriptionsStopped` | 8 | store, multipart | not bridged yet | 19.3.9, p. 367 |
| `CancelGetRanges` | 11 | customer | not bridged yet | 19.3.12, p. 370 |
| `GetChangeAnnotations`, `GetChangeAnnotationsResponse` | 14, 15 | customer, store | not bridged yet | 19.3.13 and 19.3.14, p. 371 |

## How records cross

Records, ranges and data items cross in the **ETP Avro JSON encoding** that the Rust
library writes (ETP v1.2 section 3.8.1, page 77): camel-case field names exactly as
the specification spells them, and a union as a one-entry object naming its branch
(`{"long": 0}`, `{"double": 1.5}`). They are plain Python dictionaries.

## `GetChannelMetadata`: `channel_metadata`

The customer gives URIs of channel sets, logs or channels; the store answers with a
`ChannelMetadataRecord` for each channel it holds there (its `id`, `channelName`,
`uom`, the `indexes` it is indexed by, its data type, its start and end index...).

```text
channel_metadata(uris) -> (records, errors)

records: {uri: record dictionary}      errors: {uri: {"kind", "code", "name", "description", "message"}}
```

The same URI twice is refused before sending (`ValueError`), because it would be one
key in the answer. Take the `id` of a record to ask for its values.

## `GetRanges`: `get_ranges`

The customer asks for the values of channels over an **index interval**. Each range
is a `ChannelRangeInfo`:

```python
# doc-example: skip (a fragment: it needs a channel id from a metadata record)
range_ = {
    "channelIds": [channel_id],                     # from the metadata record's "id"
    "interval": {
        "startIndex": {"item": {"long": 0}},        # a union: one entry, named by its branch
        "endIndex": {"item": {"long": 1000}},
        "uom": "m",                                 # the index's unit
        "depthDatum": "",
    },
    "secondaryIntervals": [],
}
```

`get_ranges(ranges)` takes a list of such dictionaries (or their JSON text), sends
`GetRanges` with a request uuid it draws itself, reads every `GetRangesResponse`
message, and returns the data items in a flat list: each is a dictionary with
`channelId`, `indexes` and `value` (and the attributes of the value, if any). A
range that does not read as a `ChannelRangeInfo` raises `ValueError` naming it.

### Errors

| Exception | When |
|---|---|
| `retp.NotSent` | the store offers no ChannelSubscribe protocol: refused by name, nothing is sent |
| `retp.ServerError` | the store answered `ProtocolException` (for example `11` `ENOT_FOUND` for a URI that holds no channel, `1002` `EINVALID_CHANNELID`, `5` `EINVALID_ARGUMENT`) |
| `ValueError` | no URI or no range given, the same URI twice, a range that is not a `ChannelRangeInfo` |

## Examples

A run needs channels in the store. The test server holds none, and the bridge cannot
create any (the protocol that writes channel values, ChannelDataLoad, is not bridged),
so the happy path is shown in a block that is not run, and what is run is the error
path against an object that is not a channel.

```python
import os
import retp

URL = os.environ["RETP_DOC_URL"]
TOKEN = os.environ.get("RETP_DOC_TOKEN")
SPACE = "docs-channel"
TYPE = "resqml20.obj_GeneticBoundaryFeature"
UUID = "00000000-0000-4000-8000-0000000000c2"
URI = retp.uri(SPACE, TYPE, UUID)


def feature(uuid, title):
    """A small RESQML 2.0.1 object, as the dictionary `put_objects` takes."""
    return {
        "$type": TYPE,
        "uuid": uuid,
        "schemaVersion": "2.0",
        "Citation": {
            "$type": "eml20.Citation",
            "Title": title,
            "Originator": "retp docs",
            "Creation": "2026-01-01T00:00:00Z",
            "Format": "retp docs",
        },
        "GeneticBoundaryKind": "horizon",
    }


with retp.connect(URL, token=TOKEN, writing=True) as session:
    session.put_dataspaces([SPACE])
    session.put_objects(SPACE, [feature(UUID, "not a channel")])
```

The happy path, on a log (a WITSML `Log` or a channel set):

```python
# doc-example: skip (needs a log or channel set in the store; the test server holds
# none, and writing channel values is not bridged)
with retp.connect(URL, token=TOKEN) as session:
    records, errors = session.channel_metadata([log_uri])        # GetChannelMetadata
    for uri, record in records.items():
        print(record["id"], record["channelName"], record["uom"])

    items = session.get_ranges([{                                 # GetRanges
        "channelIds": [record["id"]],
        "interval": {"startIndex": {"item": {"long": 0}},
                     "endIndex": {"item": {"long": 1000}},
                     "uom": "m", "depthDatum": ""},
        "secondaryIntervals": [],
    }])
    for item in items:
        print(item["channelId"], item["indexes"], item["value"])
```

A URI that holds no channel. A store may answer for each URI (the entry is in
`errors`), refuse the whole request, or not offer the protocol at all:

```python
with retp.connect(URL, token=TOKEN) as session:
    try:
        records, errors = session.channel_metadata([URI])
    except retp.NotSent as err:
        print("this server offers no ChannelSubscribe:", err)
    except retp.ServerError as err:
        print("the whole request was refused:", err.code, err)
    else:
        assert URI not in records
        for uri, why in errors.items():
            print(uri, why["kind"], why["code"], why["message"])

    # The same URI twice would be one key in the answer: refused before sending.
    try:
        session.channel_metadata([URI, URI])
    except ValueError as err:
        print("refused before sending:", err)
    else:
        raise AssertionError("a repeated URI must be refused")

    # A range that is not a ChannelRangeInfo is named, not guessed at.
    try:
        session.get_ranges([{"not": "a range"}])
    except ValueError as err:
        print("refused before sending:", err)
    else:
        raise AssertionError("a malformed range must be refused")
```

## Cleaning up

```python
with retp.connect(URL, token=TOKEN, writing=True) as session:
    transaction = session.start_transaction([SPACE])
    session.delete_objects([URI])
    session.commit_transaction(transaction)
    deleted, errors = session.delete_dataspaces([SPACE])
    print(deleted, errors)
```
