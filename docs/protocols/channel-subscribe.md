# ChannelSubscribe (protocol 21)

A **channel** is a series of values indexed by time or depth (a well log curve, a
sensor, a production rate). ChannelSubscribe lets a customer find a store's
channels, read a stretch of their values, and subscribe to values as they are
appended.

Three things are bridged: asking what a channel is (`channel_metadata`), reading a
range of its values (`get_ranges`), and **subscribing** to live values
(`subscribe_channels`), whose messages arrive as events of a `Subscription`. Two
requests are not (see the table and the [index](README.md)): `CancelGetRanges` and
`GetChangeAnnotations`.

Specification: ETP v1.2, chapter 19 (page 344); the message sequences are in section
19.2.1 (page 346) and the general requirements in section 19.2.2 (page 352).

## The messages

| Message | Id | Sent by | In Python | Spec |
|---|---|---|---|---|
| `GetChannelMetadata` | 1 | customer | `Session.channel_metadata(uris)` | 19.3.1, p. 360 |
| `GetChannelMetadataResponse` | 2 | store, multipart | the `records` of `channel_metadata` | 19.3.2, p. 360 |
| `GetRanges` | 9 | customer | `Session.get_ranges(ranges)` | 19.3.10, p. 368 |
| `GetRangesResponse` | 10 | store, multipart | the list of data items `get_ranges` returns | 19.3.11, p. 369 |
| `SubscribeChannels` | 3 | customer | `Session.subscribe_channels(channels)` | 19.3.3, p. 361 |
| `SubscribeChannelsResponse` | 12 | store, multipart | consumed by `subscribe_channels`: it fills `Subscription.channels` and `Subscription.refused` | 19.3.4, p. 362 |
| `ChannelData` | 4 | store | an event, `message == "ChannelData"` | 19.3.5, p. 362 |
| `ChannelsTruncated` | 13 | store | an event, `message == "ChannelsTruncated"` | 19.3.6, p. 364 |
| `RangeReplaced` | 6 | store, multipart | an event, `message == "RangeReplaced"` | 19.3.7, p. 365 |
| `UnsubscribeChannels` | 7 | customer | `Subscription.close()`, or leaving its `with` block | 19.3.8, p. 367 |
| `SubscriptionsStopped` | 8 | store, multipart | an event, `message == "SubscriptionsStopped"` | 19.3.9, p. 367 |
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

## `SubscribeChannels`: `subscribe_channels`

`subscribe_channels(channels, *, to=None)` subscribes to the live values of channels
you already know the ids of (from `channel_metadata`). Each entry is a
`ChannelSubscribeInfo` (a dictionary or its JSON text, in the same encoding as the
ranges above):

```python
# doc-example: skip (a fragment: it needs a channel id from a metadata record)
info = {
    "channelId": channel_id,                       # from the metadata record's "id"
    "startIndex": {"item": {"long": 0}},           # where to start, a union
    "dataChanges": True,                           # also tell me when old values change
    "requestLatestIndexCount": None,               # or: the last N indexes first
}
```

The store answers for each channel: the accepted ones are
`Subscription.channels` (a list of ids), the refused ones `Subscription.refused`
(`{id: {"kind", "code", "message"}}`, never dropped). **A store that accepts none
raises `retp.ServerError`**, naming each channel and its reason.

The events then arrive like those of [StoreNotification](store-notification.md): to a
queue you read from the `Subscription` (`get(timeout=...)`, or iterate it), to a
path (JSON Lines) or to a callable (`to=`), on the session's own thread, so the
session goes on answering requests. A channel has no subscription uuid on the wire:
the route is the protocol's, so a `Subscription` hears **every** channel event of
the session, whichever call subscribed it, and `close()` sends `UnsubscribeChannels`
for the channels it had accepted.

Each event is a dictionary `{"received", "protocol", "message", "subscription",
"body"}` as for StoreNotification, `body` being the message's fields in the ETP Avro JSON encoding:

| `message` | `body` fields |
|---|---|
| `ChannelData` | `data`: the data items, each `channelId`, `indexes`, `value` |
| `ChannelsTruncated` | `channels` (each with its `channelId` and `newEndIndex`), `changeTime` |
| `RangeReplaced` | `changeTime`, `channelIds`, `changedInterval`, `data` |
| `SubscriptionsStopped` | `reason`, `channelIds` |

`subscribe_channels` raises `retp.NotSent` on a store with no ChannelSubscribe and
`retp.Unsupported` on a REST session; `ValueError` for a channel that does not read
as a `ChannelSubscribeInfo`.

```python
# doc-example: skip (needs a store that holds a channel and appends to it; the
# test server holds none)
with retp.connect(URL, token=TOKEN) as session:
    records, errors = session.channel_metadata([log_uri])
    channel_id = next(iter(records.values()))["id"]
    info = {"channelId": channel_id, "startIndex": {"item": {"long": 0}},
            "dataChanges": True, "requestLatestIndexCount": None}
    with session.subscribe_channels([info]) as values:           # SubscribeChannels
        print(values.channels, values.refused)
        for event in values:                                     # ChannelData, ...
            print(event["message"], event["body"])
            if event["message"] == "ChannelData":
                break
    # leaving the block sent UnsubscribeChannels
```

## Examples

A run needs channels in the store. The test server holds none, and the bridge cannot
create any (the protocol that writes channel values, ChannelDataLoad, is not bridged),
so the happy paths are shown in blocks that are not run, and what is run is the
error paths: an object that is not a channel, and a channel id nobody has.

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

A subscription to a channel id that exists nowhere. A store may refuse the whole
request (`ServerError`: it accepted no channel), or not offer the protocol
(`NotSent`); a store that answers with the channel in `refused` is also fine:

```python
with retp.connect(URL, token=TOKEN) as session:
    info = {"channelId": 987654, "startIndex": {"item": {"long": 0}},
            "dataChanges": False, "requestLatestIndexCount": None}
    try:
        subscription = session.subscribe_channels([info])
    except retp.NotSent as err:
        print("this server offers no ChannelSubscribe:", err)
    except retp.ServerError as err:
        print("no channel accepted:", err.code, err)
    else:
        with subscription:
            assert 987654 not in subscription.channels
            print("refused:", subscription.refused)

    # A channel that is not a ChannelSubscribeInfo is named, not guessed at.
    try:
        session.subscribe_channels([{"not": "a subscription"}])
    except retp.NotSent as err:
        print("this server offers no ChannelSubscribe:", err)
    except ValueError as err:
        print("refused before sending:", err)
    else:
        raise AssertionError("a malformed channel must be refused")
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
