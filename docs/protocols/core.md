# Core (protocol 0)

Core opens, keeps alive and closes the **session**, and carries the errors. Every
other protocol runs inside a session that Core opened. In Python the session is the
`retp.Session` that `retp.connect` returns.

Specification: ETP v1.2, chapter 5 (page 103); the message sequences are in section
5.2.1 (page 104), the authorization rules in section 3.13.5 (page 90) and chapter 4
(page 91). What a server announces before any session (`retp.probe`) is section 4.3.1
(page 99).

## The messages

| Message | Id | Sent by | In Python | Spec |
|---|---|---|---|---|
| `RequestSession` | 1 | client | sent by `retp.connect(...)` | 5.3.1, p. 115 |
| `OpenSession` | 2 | server | the answer: `retp.connect` returns the `Session`; what it agreed is `Session.negotiated` | 5.3.2, p. 117 |
| `CloseSession` | 5 | either | `Session.close()`, or leaving a `with` block | 5.3.3, p. 120 |
| `Authorize` | 6 | client | `Session.reauthorize(token)`, `Session.renew()` | 5.3.4, p. 121 |
| `AuthorizeResponse` | 7 | server | the answer to `reauthorize` and `renew`; the `reauthorized` and `authorization_refused` events | 5.3.7, p. 123 |
| `Ping` | 8 | either | `Session.ping()`, and the library's keepalive | 5.3.5, p. 122 |
| `Pong` | 9 | either | the answer to `Ping` | 5.3.6, p. 122 |
| `ProtocolException` | 1000 | either | raised as an exception, or an entry of an `errors` dictionary; the session's `fault` event | 5.3.8, p. 124 |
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
| `headers={"x-routing-key": "blue"}` | not in the message: extra HTTP headers of the WebSocket upgrade request (see [Headers](#headers-of-the-connection-request)) |
| `token_source=callable` | not in the message: where the token comes from, asked again when it must be renewed (see [Token sources](#token-sources-and-the-sessions-own-events)) |
| `server="staging"`, `confirm="staging"` | not in the message: open an entry of the catalogue of the `retp` command line (see [A server by name](#a-server-by-name)) |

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

## What the session agreed: `Session.negotiated`

`OpenSession` carries the answer of the server to the offer: the protocols and data
object types both sides have in common, the formats and compression, its own name and
version, its capabilities, the session's id and its clock. `Session.negotiated` is that
answer as a dictionary, read once, nothing is sent:

```text
{"session_id", "server_application", "server_version",
 "protocols": [{"protocol", "name", "role", "version", "capabilities"}, ...],
 "data_objects": [...], "formats": [...], "compression", "max_message",
 "header_extensions", "capabilities",
 "ignored", "deviations", "server_time", "earliest_retained_change"}
```

- `protocols` lists what was agreed, with the `role` **this client** plays in each, the
  version and the protocol's capabilities. This is how to know that a server offers a
  protocol before you call it (the [GrowingObject](growing-object.md) page does).
- `max_message` is the smaller of the two ends' maximum message sizes; a larger object travels in `Chunk` messages.
- `server_time` is the server's clock when it opened the session (`currentDateTime`) and
  `earliest_retained_change` the oldest change it can still report
  (`earliestRetainedChangeTime`), both in microseconds since the epoch (section 3.11.3,
  page 81): a customer that asks for changes since an older time cannot be answered
  completely (see `Session.changes_since` in [Discovery](discovery.md)).
- `ignored` is what the server sent that this build does not know, and `deviations` what
  it said against the specification and was taken as meant: neither stops the session.
- `session_id` is `None` over REST, where there is no ETP session.

```python
with retp.connect(URL, token=TOKEN) as session:
    agreed = session.negotiated
    print(agreed["server_application"], agreed["server_version"], agreed["max_message"])
    numbers = {entry["protocol"] for entry in agreed["protocols"]}
    for entry in agreed["protocols"]:
        print(entry["protocol"], entry["name"], entry["role"], entry["version"])
    # The other pages of this chapter run on this server: it agreed these protocols.
    assert 3 in numbers and 4 in numbers, numbers
    assert isinstance(agreed["deviations"], list) and isinstance(agreed["ignored"], list)
```

## Before any session: `retp.probe`

A server publishes its capabilities as a document (`ServerCapabilities`) at a well-known
address, so that a client can **pre-discover** it before the WebSocket upgrade: the
`.well-known/etp-server-capabilities` path appended to the HTTP address of the endpoint
(`ws://host:9002` is read at `http://host:9002/.well-known/etp-server-capabilities`; ETP
v1.2 section 4.3.1, page 99). No session is opened and no ETP message is sent: it is one
HTTP request. `retp.probe(url, token=None, *, headers=, partition=, insecure=, ...)`
takes the keywords of `connect` that shape a request, and returns the document:

```text
{"url", "application_name", "application_version", "contact",
 "encodings", "formats", "compression", "protocols", "data_objects", "capabilities"}
```

A request that fails is `retp.SessionRefused`, a body that is not the document is
`retp.AnswerRefused`, a URL that is not an ETP WebSocket's is a `ValueError`. A server
that does not serve the document (it is required of v1.2 servers, but not every server
is one) is a refusal, not an empty answer.

```python
try:
    info = retp.probe(URL, token=TOKEN)
except (retp.SessionRefused, retp.AnswerRefused) as err:
    # open-etp-server may not serve the document: the refusal is the answer.
    print("no capabilities document:", type(err).__name__, err)
else:
    print(info["application_name"], info["application_version"])
    print([entry["protocol"] for entry in info["protocols"]])
    assert isinstance(info["protocols"], list)

try:
    retp.probe("http://127.0.0.1:1/")
except ValueError as err:
    print("not an ETP WebSocket URL:", err)
else:
    raise AssertionError("an HTTP address is not an ETP endpoint")
```

## Headers of the connection request

Some servers want more than a token on the upgrade request: a routing key, a tenant, a
gateway's own header. `retp.connect(..., headers={...})` sends them with the opening
request (and `retp.probe` accepts the same). A header that is malformed, or that the
client sets itself, is refused by name before any socket is opened; the value of a
sensitive header is never shown in an error.

```python
with retp.connect(URL, token=TOKEN, headers={"x-retp-docs": "core"}) as session:
    assert session.ping() >= 0

try:
    retp.connect(URL, token=TOKEN, headers={"not a header name": "x"})
except (ValueError, retp.RetpError) as err:
    print("refused before connecting:", type(err).__name__)
else:
    raise AssertionError("a malformed header name must be refused")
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
do it before the token the server holds runs out. The spec's `AuthorizationExpiring`
warning (section 3.13.5, page 90) is one of the [session events](#token-sources-and-the-sessions-own-events).

```python
# doc-example: skip (the test server runs with authentication off, so it has
# no token to renew; against a server with authorization, call it before the
# token runs out)
with retp.connect(URL, token=TOKEN) as session:
    session.reauthorize(os.environ["RETP_DOC_NEW_TOKEN"])
```

## Token sources and the session's own events

A token you pass to `connect` is fixed for the session. When it comes from somewhere
that issues new ones (an identity provider, a cache), give `connect` the **source**
instead: `token_source=callable`. The library calls it when the session opens and each
time a token is needed again, on the thread that needs it. The callable receives `None`
when a token is wanted and `"refused"` when the server refused the last one (drop what
you cached); it returns the token, or `(token, lifetime_in_seconds)`, or raises to give
up. `token_source` replaces `token` and the other logins (giving both is refused).

`Session.renew()` asks the source for a token and sends `Authorize` with it, as
`reauthorize` does with a token you hold; it returns how long the accepted token lasts,
in seconds, when the source said. A session opened without a source refuses it (`ValueError`: give a token to `reauthorize` instead). **When
to renew is the caller's.** To know when, listen to the session's own events:
`Session.events()` returns a subscription (its `kind` is `"session"`) that delivers
what happens to the session itself: `authorization_expiring` (the spec's warning of
section 3.13.5, page 90), `reauthorized`, `authorization_refused`, `timed_out`, `fault`,
`closed`... Nothing is sent to the server. Iterate it, call `get(timeout)` (`None` when
nothing came), or pass `to=` a callable or a JSON Lines path. The token itself is in no
event, message, log or exception.

```python
with retp.connect(URL, token=TOKEN) as session:
    with session.events() as events:
        assert events.kind == "session"
        session.ping()
        event = events.get(timeout=0.5)     # None: nothing happened to the session
        print(event)

    # A session opened with a plain token has no source to ask.
    try:
        session.renew()
    except ValueError as err:
        print("nothing to renew from:", type(err).__name__, err)
    else:
        raise AssertionError("a session without a token source cannot renew")
```

```python
# doc-example: skip (the test server runs with authentication off, so there is no token
# to issue or renew; against a server with authorization, this is the whole loop)
def token_source(ask):
    if ask == "refused":
        forget_cached_token()                 # your own cache
    token, lifetime = fetch_token()           # your identity provider
    return token, lifetime

session = retp.connect(URL, token_source=token_source)
with session.events() as events:
    for event in events:
        if event["event"] == "authorization_expiring":
            print("renewed for", session.renew(), "seconds")
        elif event["event"] == "closed":
            break
```

## A server by name

`retp.connect(server="staging")` opens an entry of the **catalogue** that the `retp`
command line keeps (one file per server; the secrets are references to an environment
variable or a file, never in the entry). The entry holds the URL and the login, so `url`,
`token`, `token_source` and the login keywords are refused beside it. A server marked
`protected` takes `writing=True` only when `confirm` is its own name. The catalogue is
not part of ETP: no message is involved, only the choice of where to connect. An
unreadable catalogue or secret is a `retp.LocalError`.

```python
# doc-example: skip (the catalogue is the command line's own file: the test server has
# no entry in it, and this page must not read the files of the machine it runs on)
with retp.connect(server="staging") as session:
    print(session.url)
with retp.connect(server="prod", writing=True, confirm="prod") as session:
    print(session.writing)
```

## Errors: `ProtocolException`

When a store cannot do what a request asks, it answers with `ProtocolException`: an
error code (ETP v1.2 section 24.3, pages 482 to 485: `11` `ENOT_FOUND`, `5`
`EINVALID_ARGUMENT`, `9` `EINVALID_URI`, `27` `EAUTHORIZATION_REQUIRED`...) and a
message, for the whole request or, in a plural request, for each item (an `errors`
map). You never receive the message itself:

- a **singular** call raises `retp.ServerError`, whose `.code` is the ETP error code
  (`None` when the store gave none), `.name` the specification's name of that code
  (`"ENOT_FOUND"`) and `.description` its wording; both are `None` when there is no
  code or the specification defines none;
- a **plural** call puts it in `errors[key]` as `{"kind": "ServerError", "code": 11,
  "name": "ENOT_FOUND", "description": "...", "message": "..."}`;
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
        if isinstance(err, retp.ServerError):
            print(err.code, err.name, err.description)
            if err.code == 11:
                assert err.name == "ENOT_FOUND", err.name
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
