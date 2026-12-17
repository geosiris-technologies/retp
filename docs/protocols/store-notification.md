# StoreNotification (protocol 5)

StoreNotification tells you **when data changes**, instead of making you poll. The
customer *subscribes* to a context (a dataspace, or an object and its neighbours in
the graph); from then on the store sends a message each time an object in that
context is created, changed, deleted, loses its access rights or changes its active
status.

In Python, `Session.subscribe(uri, ...)` sends the subscription, and the
notifications come back as **dictionaries**, to a queue you read, a callable you
give, or a JSON Lines file. The session goes on answering requests meanwhile:
subscribe on one session, write with another, as the examples do.

Specification: ETP v1.2, chapter 10 (page 203); the message sequences are in section
10.2.1 (page 205) and the general requirements in section 10.2.2 (page 207).

## The messages

| Message | Id | Sent by | In Python | Spec |
|---|---|---|---|---|
| `SubscribeNotifications` | 6 | customer | `Session.subscribe(uri, ...)` | 10.3.6, p. 220 |
| `SubscribeNotificationsResponse` | 10 | store, multipart | consumed by `subscribe`: it returns once the store agreed | 10.3.7, p. 221 |
| `UnsubscribeNotifications` | 4 | customer | `Subscription.close()`, or leaving its `with` block | 10.3.1, p. 215 |
| `SubscriptionEnded` | 7 | store | an event, `message == "SubscriptionEnded"`: the answer to an unsubscribe, or the store ending a subscription by itself | 10.3.5, p. 219 |
| `ObjectChanged` | 2 | store, multipart | an event, `message == "ObjectChanged"`: an object was created or changed | 10.3.2, p. 216 |
| `ObjectDeleted` | 3 | store | an event, `message == "ObjectDeleted"` | 10.3.3, p. 217 |
| `ObjectAccessRevoked` | 5 | store | an event, `message == "ObjectAccessRevoked"` | 10.3.4, p. 218 |
| `ObjectActiveStatusChanged` | 11 | store | an event, `message == "ObjectActiveStatusChanged"` | 10.3.8, p. 221 |
| `UnsolicitedStoreNotifications` | 8 | store | no call; see below | 10.3.9, p. 222 |
| `Chunk` | 9 | store, multipart | none: the library joins the pieces of an object sent with a notification | 10.3.10, p. 223 |

## `SubscribeNotifications`: `Session.subscribe`

```text
subscribe(uri, *, depth=1, scope="targetsOrSelf", types=None, with_data=False, to=None)
```

| Keyword | `SubscriptionInfo` field | Meaning |
|---|---|---|
| `uri` | `context.uri` | a dataspace URI (`eml:///dataspace('demo')`) or the URI of an object |
| `depth`, `scope`, `types` | `context.depth`, `scope`, `context.dataObjectTypes` | which part of the graph to watch, as for [Discovery](discovery.md) |
| `with_data` | `includeObjectData` | ask the store to send the object itself with each notification (large objects arrive in `Chunk` messages) |
| `to` | none | where the notifications go: `None` (a queue you read from the returned `Subscription`), a path (a JSON Lines file, one notification per line), or a callable |

It returns a `Subscription` once the store has answered
`SubscribeNotificationsResponse`. A store that offers no StoreNotification is refused
by name before anything is sent (`retp.NotSent`); a REST session raises
`retp.Unsupported`. A subscription that is not closed (no `close()`, no `with`)
keeps its route and its subscription on the server until the session ends.

## What arrives

Each notification is a dictionary, the JSON the Rust library writes for the message:

```text
{"received": "2026-12-17T10:00:00Z",     # when it arrived, on this side
 "protocol": 5,
 "message": "ObjectChanged",             # the message's name
 "subscription": "<uuid>",               # the subscription it belongs to
 "body": {...}}                          # the message's fields, in ETP's Avro JSON
```

The `body` fields are those of the specification:

| `message` | `body` fields |
|---|---|
| `ObjectChanged` | `change` (what changed: the kind of change, when, and the object's resource record, with its data if `with_data`), `requestUuid` |
| `ObjectDeleted` | `uri`, `changeTime`, `requestUuid` |
| `ObjectAccessRevoked` | `uri`, `changeTime`, `requestUuid` |
| `ObjectActiveStatusChanged` | `activeStatus`, `changeTime`, `resource`, `requestUuid` |
| `SubscriptionEnded` | `reason`, `requestUuid` |

A `Subscription` has `id`, `uri`, `closed` and `lost` (how many notifications were
dropped because its queue of 1024 was full), and:

- `get(timeout=None)`: the next notification, or `None` when `timeout` seconds pass
  with nothing;
- iteration (`for change in subscription`): blocks until each one comes;
- `close()` (or a `with` block): sends `UnsubscribeNotifications`.

### Reading the queue

```python
import os
import retp

URL = os.environ["RETP_DOC_URL"]
TOKEN = os.environ.get("RETP_DOC_TOKEN")
SPACE = "docs-notification"
SPACE_URI = f"eml:///dataspace('{SPACE}')"
TYPE = "resqml20.obj_GeneticBoundaryFeature"
UUID = "00000000-0000-4000-8000-0000000000f1"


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


def uri_of(session, uuid):
    """The URI the store lists for an object. A store may name the type
    differently from the one you wrote (open-etp-server drops `obj_`), so ask it
    rather than build the URI yourself."""
    for resource in session.resources(SPACE)["resources"]:
        if uuid in resource["uri"]:
            return resource["uri"]
    raise LookupError(uuid)


with retp.connect(URL, token=TOKEN, writing=True) as writer:
    writer.put_dataspaces([SPACE])
```

One session watches, another writes. The watcher subscribes to the dataspace, the
writer puts an object, and the watcher reads the `ObjectChanged` that follows.

```python
with retp.connect(URL, token=TOKEN) as watcher, \
        retp.connect(URL, token=TOKEN, writing=True) as writer:
    try:
        changes = watcher.subscribe(SPACE_URI)          # SubscribeNotifications
    except retp.NotSent as err:
        # A store without protocol 5: refused by name, nothing was sent.
        print("this server offers no StoreNotification:", err)
    else:
        with changes:                                    # leaving sends UnsubscribeNotifications
            writer.put_objects(SPACE, [feature(UUID, "watched")])
            seen = []
            while True:
                change = changes.get(timeout=10.0)       # None: nothing for 10 seconds
                if change is None:
                    break
                seen.append(change["message"])
                print(change["message"], change["body"])
                if change["message"] == "ObjectChanged":
                    break
        assert "ObjectChanged" in seen, f"no ObjectChanged arrived, only {seen}"
```

The same with a deletion, which arrives as `ObjectDeleted`. The delete is made
inside a transaction (see [Transaction](transaction.md)):

```python
with retp.connect(URL, token=TOKEN) as watcher, \
        retp.connect(URL, token=TOKEN, writing=True) as writer:
    try:
        changes = watcher.subscribe(SPACE_URI)
    except retp.NotSent as err:
        print("this server offers no StoreNotification:", err)
    else:
        with changes:
            transaction = writer.start_transaction([SPACE])
            writer.delete_objects([uri_of(writer, UUID)])
            writer.commit_transaction(transaction)
            seen = []
            while True:
                change = changes.get(timeout=10.0)
                if change is None:
                    break
                seen.append(change["message"])
                if change["message"] == "ObjectDeleted":
                    print("deleted:", change["body"]["uri"])
                    break
        assert "ObjectDeleted" in seen, f"no ObjectDeleted arrived, only {seen}"
```

### A callable, or a file

With a callable, each notification is passed to it **on the session's dispatcher
thread**, with the GIL: keep it short, and do not call the session it is attached to
from inside it. If it raises, that destination ends and the session says so once.
With a path, one JSON line per notification is written (the file is truncated when the
subscription starts). In both cases the returned `Subscription` only holds the
subscription: `close()` ends it.

```python
# doc-example: skip (the callable runs on another thread, so an example would
# have to wait for it with a sleep; a test must not depend on timing like that)
events = []
with retp.connect(URL, token=TOKEN) as watcher:
    subscription = watcher.subscribe(SPACE_URI, to=events.append)      # a callable
    other = watcher.subscribe(SPACE_URI, to="changes.jsonl")           # a JSON Lines file
    # ... later:
    subscription.close()
    other.close()
```

### The messages that are not requests of yours

- `SubscriptionEnded` also arrives on its own when the store stops a subscription
  (for example because the object it was rooted at was deleted): `body["reason"]` says
  why.
- `ObjectAccessRevoked` arrives only if you were connected when access was revoked.
- `UnsolicitedStoreNotifications` is a message by which a store tells a customer, at
  connection, about subscriptions that the store made on its behalf. The bridge has
  no call for it, and whether it reaches `Subscription` is not covered here
  (TODO(verify): with a store that makes such subscriptions).
- A message of a private protocol, which has no schema, arrives with `"message":
  None` and `"private_bytes"` instead of a `body`.

### Errors

| Exception | When |
|---|---|
| `retp.NotSent` | the store offers no StoreNotification, or the session is busy (`retp.SessionBusy`, a `NotSent`) |
| `retp.Unsupported` | a REST session: it has no notifications |
| `retp.ServerError` | the store refused the subscription (for example `5` `EINVALID_ARGUMENT`, `9` `EINVALID_URI`) |
| `TypeError` | `to` is neither `None`, a path nor a callable |

## Cleaning up

```python
with retp.connect(URL, token=TOKEN, writing=True) as session:
    deleted, errors = session.delete_dataspaces([SPACE])
    print(deleted, errors)
```
