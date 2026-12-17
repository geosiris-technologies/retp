# Core (protocol 0)

Core opens, keeps alive and closes the **session**, and carries the errors. Every
other protocol runs inside a session that Core opened. In Python the session is the
`retp.Session` that `retp.connect` returns.

Specification: ETP v1.2, chapter 5 (page 103); the message sequences are in section
5.2.1 (page 104), the authorization rules in section 3.13.5 (page 90) and chapter 4
(page 91).

## The messages

| Message | Id | Sent by | In Python | Spec |
|---|---|---|---|---|
| `RequestSession` | 1 | client | sent by `retp.connect(...)` | 5.3.1, p. 115 |
| `OpenSession` | 2 | server | the answer: `retp.connect` returns the `Session` | 5.3.2, p. 117 |
| `CloseSession` | 5 | either | `Session.close()`, or leaving a `with` block | 5.3.3, p. 120 |
| `Authorize` | 6 | client | `Session.reauthorize(token)` | 5.3.4, p. 121 |
| `AuthorizeResponse` | 7 | server | the answer to `reauthorize` | 5.3.7, p. 123 |
| `Ping` | 8 | either | `Session.ping()`, and the library's keepalive | 5.3.5, p. 122 |
| `Pong` | 9 | either | the answer to `Ping` | 5.3.6, p. 122 |
| `ProtocolException` | 1000 | either | raised as an exception, or an entry of an `errors` dictionary | 5.3.8, p. 124 |
| `Acknowledge` | 1001 | either | none: the library handles it | 5.3.9, p. 125 |

## Opening a session: `RequestSession` and `OpenSession`

The client opens a WebSocket to the server, then sends `RequestSession`: its
application name and version, the protocols it wants to speak, the data object
types it can read, the formats and compression it accepts. The server answers
`OpenSession` with what it agrees to (the protocols, types and formats of both
sides in common), its own name and version, and the session's id. `retp.connect`
does both and returns the `Session`; nothing else can be sent before the server has
answered.

What you can ask for in the offer:

| Keyword of `retp.connect` | What it changes in `RequestSession` |
|---|---|
| `writing=True` | adds the Transaction protocol (18), which a write needs. A session without it refuses to write, by name |
| `types=["resqml20.*"]` | the data object types you can read; every release when empty |
| `partition="opendes"` | the header an OSDU Reservoir DDMS wants (`data-partition-id`) |
| `keepalive=30` | not in the message: the library sends `Ping` when the session has been quiet this many seconds |
| `at_once=4` | not in the message: how many requests of one operation are in flight at once |

The token you pass travels with the connection request (ETP v1.2 section 4.1.4,
page 95), not in a message. It is kept nowhere else: not in `repr`, not in
`session.url`, not in an exception.

```python
import os
import retp

URL = os.environ["RETP_DOC_URL"]                 # for example ws://127.0.0.1:9002
TOKEN = os.environ.get("RETP_DOC_TOKEN")         # None: a server without authentication

# RequestSession goes out, OpenSession comes back, connect returns the session.
# Leaving the block sends CloseSession.
with retp.connect(URL, token=TOKEN) as session:
    print(session.url, "writing:", session.writing)
    print(session.warnings)        # plain text, an unchecked certificate...
    # Ping and Pong: the round trip in seconds.
    seconds = session.ping()
    assert seconds >= 0
```

A session that writes, with a keepalive, announces more:

```python
with retp.connect(URL, token=TOKEN, writing=True, keepalive=30, at_once=2) as session:
    assert session.writing
```

Errors of `retp.connect` (the session was not opened):

| Exception | When |
|---|---|
| `retp.SessionRefused` | the connection or the handshake failed: nothing listens, the WebSocket upgrade was refused (the message gives its HTTP status), the server agreed no protocol |
| `retp.AuthorizationNeeded` | the server wants credentials, or refused the ones it got |
| `ValueError` | the arguments are wrong (an HTTP URL without `rest=True`, a login without its password), before any socket is opened |

```python
# Nothing listens on port 1: the session cannot be opened.
try:
    retp.connect("ws://127.0.0.1:1")
except retp.RetpError as err:
    print("not opened:", type(err).__name__, err)
else:
    raise AssertionError("nothing listens there, the connection cannot have worked")
```

## Closing a session: `CloseSession`

Either side may send `CloseSession` (with a reason). `Session.close()` sends it, and
so does leaving a `with` block. If the *server* closes the session, your next call
raises `retp.ConnectionLost`; open a new session. If the connection falls while a
request is out, you get `retp.OutcomeUnknown` (a `ConnectionLost`): for a write, check
before you retry.

```python
session = retp.connect(URL, token=TOKEN)
try:
    session.ping()
finally:
    session.close()          # a `with` block does exactly this
```

## Keeping the session alive: `Ping` and `Pong`

`Session.ping()` sends `Ping` and returns the round trip, in seconds, when `Pong`
comes back. With `keepalive=N` the library pings by itself when nothing has been
sent for N seconds; there is nothing to call. A server that does not answer in time
makes the call raise `retp.TimedOut`.

## Renewing authorization: `Authorize` and `AuthorizeResponse`

A bearer token runs out. `Session.reauthorize(token)` sends `Authorize` with the new
token on the open session; the session stays the same one. The server answers
`AuthorizeResponse`: success returns `None`, a refusal raises
`retp.AuthorizationNeeded` and the session is still open. When to renew is yours:
do it before the token the server holds runs out (the spec's `AuthorizationExpiring`
warning, section 3.13.5, page 90, is not bridged: renew on your own clock).

```python
# doc-example: skip (the test server runs with authentication off, so it has
# no token to renew; against a server with authorization, call it before the
# token runs out)
with retp.connect(URL, token=TOKEN) as session:
    session.reauthorize(os.environ["RETP_DOC_NEW_TOKEN"])
```

## Errors: `ProtocolException`

When a store cannot do what a request asks, it answers with `ProtocolException`: an
error code (ETP v1.2 section 24.3, pages 482 to 485: `11` `ENOT_FOUND`, `5`
`EINVALID_ARGUMENT`, `9` `EINVALID_URI`, `27` `EAUTHORIZATION_REQUIRED`...) and a
message, for the whole request or, in a plural request, for each item (an `errors`
map). You never receive the message itself:

- a **singular** call raises `retp.ServerError`, whose `.code` is the ETP error code
  (`None` when the store gave none);
- a **plural** call puts it in `errors[key]` as `{"kind": "ServerError", "code": 11,
  "message": "..."}`;
- an error of the library or the connection raises the other classes of
  `retp.errors` (`TimedOut`, `ConnectionLost`, `NotSent`...: see
  [Failures](../python.md#failures)).

```python
MISSING = retp.uri("docs-core", "resqml20.obj_GeneticBoundaryFeature",
                   "00000000-0000-4000-8000-0000000000c1")

with retp.connect(URL, token=TOKEN) as session:
    try:
        session.get_object(MISSING)             # a ProtocolException comes back
    except retp.RetpError as err:
        # a ServerError carries the ETP error code, for example 11 (ENOT_FOUND)
        print(type(err).__name__, getattr(err, "code", None), err)
    else:
        raise AssertionError("an object nobody wrote cannot be read")
```

## Acknowledge and multipart answers

`Acknowledge` confirms that a message was received, for a message whose header asks
for it (ETP v1.2 section 3.5.4, page 55). The library sends and consumes it; no call
or event of the bridge shows it.

A request often has an answer in several messages (a "multipart" answer: the
resources of a dataspace, the objects of a large read). The library reads them all,
in order, and returns one list or dictionary, or the error that cut the answer
short (a list that a store cut short with an error is raised as `retp.ServerError`,
never returned as if it were complete). A message too large for the WebSocket is sent
in `Chunk` messages: see [Store](store.md).
