# GrowingObjectNotification (protocol 7)

A **growing data object** is an object that gets new **parts** over time (a WITSML
trajectory and its stations, a log and its rows). GrowingObjectNotification tells
you **when its parts change**, instead of making you poll: the customer subscribes
to a growing object, and the store sends a message each time parts are added or
changed, deleted, or replaced by a range.

In Python, `Session.subscribe_parts(uri, ...)` sends the subscription and the
notifications come back as **dictionaries**, to a queue you read, a path (JSON Lines)
or a callable, as for [StoreNotification](store-notification.md). The session goes on
answering requests meanwhile. Writing the parts (GrowingObject, protocol 6) is not
bridged here, so what changes the object is another client or another route.

Specification: ETP v1.2, chapter 12 (page 269); the message sequences are in section
12.2.1 (page 270) and the general requirements in section 12.2.2 (page 272).

## The messages

| Message | Id | Sent by | In Python | Spec |
|---|---|---|---|---|
| `SubscribePartNotifications` | 7 | customer | `Session.subscribe_parts(uri, ...)` | 12.3.1, p. 277 |
| `SubscribePartNotificationsResponse` | 10 | store, multipart | consumed by `subscribe_parts`: it returns once the store agreed | 12.3.2, p. 279 |
| `PartsChanged` | 2 | store | an event, `message == "PartsChanged"` | 12.3.3, p. 279 |
| `PartsDeleted` | 3 | store | an event, `message == "PartsDeleted"` | 12.3.4, p. 281 |
| `PartsReplacedByRange` | 6 | store, multipart | an event, `message == "PartsReplacedByRange"` | 12.3.6, p. 282 |
| `UnsubscribePartNotification` | 4 | customer | `Subscription.close()`, or leaving its `with` block | 12.3.5, p. 282 |
| `PartSubscriptionEnded` | 8 | store | an event, `message == "PartSubscriptionEnded"`: the answer to an unsubscribe, or the store ending a subscription (for example the growing object was deleted) | 12.3.7, p. 284 |
| `UnsolicitedPartNotifications` | 9 | store | no call; see below | 12.3.8, p. 285 |

## `SubscribePartNotifications`: `subscribe_parts`

```text
subscribe_parts(uri, *, with_data=False, format="xml", to=None) -> Subscription
```

| Keyword | `SubscriptionInfo` field | Meaning |
|---|---|---|
| `uri` | `context.uri` | the URI of the growing data object |
| `with_data` | `includeObjectData` | ask the store to send the parts themselves with each notification |
| `format` | `format` | `"xml"` or `"json"`: the format of the parts sent, one the session agreed |
| `to` | none | where the events go: `None` (a queue you read from the `Subscription`), a path (JSON Lines) or a callable |

It returns a `Subscription` once the store has answered; `Subscription.id` is the
subscription's request uuid and `Subscription.uri` the object's URI. **A
subscription has no starting point**: what was written before the answer is read with
the growing object's own requests (GrowingObject, not bridged yet). A server that
offers no protocol 7 is refused by name (`retp.NotSent`) and a refusal by the store
raises `retp.ServerError` (for example `11` `ENOT_FOUND` for a URI it cannot
resolve, `12` `ELIMIT_EXCEEDED` past its subscription limit).

## What arrives

Each event is a dictionary, `{"received", "protocol", "message", "subscription",
"body"}`, `body` being the message's fields in the ETP Avro JSON encoding:

| `message` | `body` fields |
|---|---|
| `PartsChanged` | `uri`, `requestUuid`, `changeKind`, `changeTime`, `format`, `parts` (each part's `uid`, and its `data` if `with_data`) |
| `PartsDeleted` | `uri`, `requestUuid`, `uids`, `changeTime` |
| `PartsReplacedByRange` | `uri`, `requestUuid`, `changeTime`, `deletedInterval`, `includeOverlappingIntervals`, `format`, `parts` |
| `PartSubscriptionEnded` | `reason`, `requestUuid` |

`UnsolicitedPartNotifications` is a message by which a store tells a customer, at
connection, about subscriptions it made on its behalf. The bridge has no call for it
(TODO(verify): whether it reaches a `Subscription`).

### Errors

| Exception | When |
|---|---|
| `retp.NotSent` | the server offers no GrowingObjectNotification, or the session is busy (`retp.SessionBusy`) |
| `retp.Unsupported` | a REST session |
| `retp.ServerError` | the store refused the subscription |
| `TypeError` | `to` is neither `None`, a path nor a callable |

## Examples

The test server holds no growing data object and the bridge cannot write parts, so
the stream of parts is shown, not run. What is run is the request against an object
that is not a growing one: a store answers for it (`ServerError`), refuses the
protocol by name (`NotSent`), or takes the subscription and has nothing to send.

```python
import os
import retp

URL = os.environ["RETP_DOC_URL"]
TOKEN = os.environ.get("RETP_DOC_TOKEN")
SPACE = "docs-growing"
TYPE = "resqml20.obj_GeneticBoundaryFeature"
UUID = "00000000-0000-4000-8000-0000000000d1"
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
    session.put_objects(SPACE, [feature(UUID, "not a growing object")])
```

```python
with retp.connect(URL, token=TOKEN) as session:
    try:
        parts = session.subscribe_parts(URI)               # SubscribePartNotifications
    except retp.NotSent as err:
        print("this server offers no GrowingObjectNotification:", err)
    except retp.ServerError as err:
        print("the subscription was refused:", err.code, err)
    else:
        with parts:                                        # leaving sends UnsubscribePartNotification
            assert parts.uri == URI
            event = parts.get(timeout=1.0)                 # None: nothing for 1 second
            print("first event:", None if event is None else event["message"])
        assert parts.closed
```

What the notifications of a growing object look like:

```python
# doc-example: skip (needs a growing data object, such as a WITSML trajectory,
# changed by another client; the test server holds none)
with retp.connect(URL, token=TOKEN) as session:
    with session.subscribe_parts(trajectory_uri, with_data=True) as parts:
        for event in parts:
            body = event["body"]
            if event["message"] == "PartsChanged":
                print("changed:", [part["uid"] for part in body["parts"]])
            elif event["message"] == "PartsDeleted":
                print("deleted:", body["uids"])
            elif event["message"] == "PartSubscriptionEnded":
                print("ended:", body["reason"])
                break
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
