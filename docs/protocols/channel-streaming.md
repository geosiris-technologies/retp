# ChannelStreaming (protocol 1)

ChannelStreaming is the simplest way to receive **live channel values**: a
*producer* (a rig, a gateway, a store that mirrors one) streams every channel it has
to a *consumer*, with no choice of channels and no history. The Python session is
the **consumer**: it says it is ready, and whatever the producer sends arrives as
events. (To pick channels, start at an index and read the past, use
[ChannelSubscribe](channel-subscribe.md); to push values to a store, ChannelDataLoad,
which is not bridged.)

In Python, `Session.start_streaming(to=None)` sends `StartStreaming`, and the
producer's messages come back as **dictionaries** to a queue you read, a path (JSON
Lines) or a callable, as for [StoreNotification](store-notification.md). The session
goes on answering requests meanwhile.

Specification: ETP v1.2, chapter 6 (page 127); the message sequence is in section
6.2.1 (page 131) and the general requirements in section 6.2.2 (page 133).

## The messages

| Message | Id | Sent by | In Python | Spec |
|---|---|---|---|---|
| `StartStreaming` | 3 | consumer | `Session.start_streaming(to=None)` | 6.3.1, p. 136 |
| `ChannelMetadata` | 1 | producer | an event, `message == "ChannelMetadata"` | 6.3.3, p. 136 |
| `ChannelData` | 2 | producer | an event, `message == "ChannelData"` | 6.3.4, p. 137 |
| `TruncateChannels` | 5 | producer | an event, `message == "TruncateChannels"` | 6.3.5, p. 139 |
| `StopStreaming` | 4 | consumer | `Subscription.close()`, or leaving its `with` block | 6.3.2, p. 136 |

## `StartStreaming`: `start_streaming`

```text
start_streaming(*, to=None) -> Subscription
```

`StartStreaming` expects **no answer**: the producer answers with
`ChannelMetadata` (the channels it will stream, each with the integer `id` that
`ChannelData` then uses instead of its URI) and then streams `ChannelData` as values
appear. So nothing says the producer took the request up but its first message; a
producer that cannot refuses with `EREQUEST_DENIED` (6), which arrives as an error of
the session. The producer sends nothing before `StartStreaming` (section 6.2.1,
page 132).

A producer is a *simple streamer*: it streams all its channels. To receive only some
channels, use [ChannelSubscribe](channel-subscribe.md).

The returned `Subscription` has `kind`, `id` (`None`), `uri` (`None`), `closed`,
`lost` (how many events were dropped because its queue of 1024 was full), and
`get(timeout=None)`, iteration, `close()` (which sends `StopStreaming`), as for
StoreNotification. `start_streaming` raises `retp.NotSent` on a server with no
ChannelStreaming protocol, and `retp.Unsupported` on a REST session.

## What arrives

Each event is a dictionary, `{"received", "protocol", "message", "subscription",
"body"}`, `body` being the message's fields in the ETP Avro JSON encoding (camel-case
names, a union as a one-entry object naming its branch):

| `message` | `body` fields |
|---|---|
| `ChannelMetadata` | `channels`: the `ChannelMetadataRecord`s (`id`, `uri`, `indexes`, `channelName`, `uom`, `dataType`...) |
| `ChannelData` | `data`: the data items, each `channelId`, `indexes`, `value` (a union) |
| `TruncateChannels` | `channels`: each `channelId` and `newEndIndex`; drop what you kept after that index |

### Errors

| Exception | When |
|---|---|
| `retp.NotSent` | the server offers no ChannelStreaming protocol, or the session is busy (`retp.SessionBusy`) |
| `retp.Unsupported` | a REST session |
| `TypeError` | `to` is neither `None`, a path nor a callable |

## Examples

The test server of this chapter is not a producer, so what is run is the request
itself (a store that is not a producer either refuses it by name, or takes it and
never sends a value); the stream of values is shown, not run.

```python
import os
import retp

URL = os.environ["RETP_DOC_URL"]
TOKEN = os.environ.get("RETP_DOC_TOKEN")

with retp.connect(URL, token=TOKEN) as session:
    try:
        stream = session.start_streaming()                 # StartStreaming
    except retp.NotSent as err:
        print("this server offers no ChannelStreaming:", err)
    else:
        with stream:                                       # leaving sends StopStreaming
            event = stream.get(timeout=2.0)                # None: nothing for 2 seconds
            print("first event:", None if event is None else event["message"])
        assert stream.closed
```

What a producer's stream looks like to the consumer:

```python
# doc-example: skip (needs a producer of channels, which the test server is not)
channels = {}                                              # id -> metadata record
with retp.connect(URL, token=TOKEN) as session:
    with session.start_streaming() as stream:
        for event in stream:
            body = event["body"]
            if event["message"] == "ChannelMetadata":
                for record in body["channels"]:
                    channels[record["id"]] = record
            elif event["message"] == "ChannelData":
                for item in body["data"]:
                    print(channels[item["channelId"]]["channelName"], item["indexes"], item["value"])
            elif event["message"] == "TruncateChannels":
                print("truncated:", body["channels"])
```
