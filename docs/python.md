# Python bridge

`retp` for Python is the Rust client behind a thin pyo3 layer, built with
maturin. It carries **no functionality the Rust library lacks**: an operation is
written in Rust first and bridged second. When Python needs something Rust does
not offer, the answer is to add it to Rust.

The distribution and the import are both named `retp`. The earlier pure-Python
projects (`etpclient`, `etpproto`, `etptypes` on PyPI) are separate and remain
available.

For each ETP protocol the bridge offers, with an example of every message, see
[ETP protocols by example](protocols/README.md).

## Install

```
pip install retp
```

`retp` is on PyPI since version 0.2.0 (2026-10-15). Wheels are `abi3` (one per
platform, Python 3.9 or later), carry HDF5, and need numpy. Development builds
go to TestPyPI (see [Releasing](releasing.md)).

## Connect

```python
import retp

with retp.connect("wss://etp.example.org/", token=token) as session:
    print(session.warnings)        # plain text, an unchecked certificate...
    print(session.ping())          # round trip, seconds
```

| Argument | Meaning |
|---|---|
| `url` | `ws://` or `wss://` URL of the ETP endpoint; with `rest=True`, the `http://` or `https://` URL of the Reservoir DDMS REST API. An HTTP URL without `rest=True` is refused (`ValueError`) |
| `token` | an OAuth 2.0 bearer token, without its scheme. It is handed to the Rust client and kept nowhere else: not in `repr`, not in `url`, not in an error |
| `partition` | an OSDU data partition, for OSDU's Reservoir DDMS: sent as the header `data-partition-id`. Other headers: `headers` |
| `insecure` | do not check the certificate (said in `session.warnings`) |
| `writing` | announce that this session writes (adds the Transaction protocol). A session without it refuses to write, by name |
| `types` | qualified types to ask for (`resqml22.*`); every release when empty, plus what the server announces |
| `keepalive` | ping when the session has been quiet this many seconds; 0 never |
| `at_once` | requests of one operation in flight at once (default 4; 1 sends them one after the other) |
| `rest` | talk to the Reservoir DDMS REST API instead of an ETP WebSocket (see below) |
| `user`, `password`, `token_url`, `azure_tenant`, `cognito_region`, `client_id`, `client_secret`, `oauth_scope` | the other logins of the command line, when no `token` is given (see below) |
| `headers` | HTTP headers sent with the opening request and every REST request, `{"name": "value"}`; one the client sets itself, or a malformed one, is refused by name, and the value of a sensitive one is never shown (see [Headers](#headers-error-codes-conflicts-progress)) |
| `token_source` | a callable that gives the token each time one is needed (opening, a REST request, `renew()`), instead of `token` and the other logins; giving both is refused (see below) |
| `server` | the name of a server of the command line's catalogue, instead of `url` and the login (see below) |
| `confirm` | with `server`, the server's own name, typed: what a catalogue entry marked `protected` asks before a session that writes |

A `url` that carries credentials (`wss://user:pass@host`) is refused by name
(`ValueError`): a URL is shown in `repr(session)`, in `session.url` and in error
messages, so a secret never goes in it. Give the token, or `user` and `password`.

Keep the token out of the command line and out of source files: read it from the
environment or a secret store.

The calls are blocking and release the Python GIL while they wait. From
`asyncio`, `await asyncio.to_thread(session.dataspaces)`. One session handles one
request at a time: a second thread that calls it while a request is out gets
`retp.SessionBusy` at once, and nothing is sent. Open one session per thread.
(Inside one call the library already keeps several requests in flight: see
`at_once`.) Concurrent requests on one session are a design of their own and are
not offered yet.

Leaving a `with` block closes the session. If the block is leaving on an exception,
a close that fails (a session another thread is using) does not replace that
exception: yours is the one raised, and the session stays as it is. A session whose
call panicked half way is refused by name (`ConnectionLost`): close it and open a
new one. A session that is dropped without `close()` is closed for you, but close
it: a `with` is what says when.

### Renewing the token

```python
session.reauthorize(new_token)
```

Over ETP, an `Authorize` on the open session (ETP v1.2 section 3.13.5): the
session stays the same one. Do it before the token the server holds runs out; a
server that is not told may close the session when it does, and nothing brings
it back. A refusal raises `retp.AuthorizationNeeded`, and the session is still
open. Over REST there is no session to renew: every request from then on
carries the new token. When to renew is the caller's: it knows when its token
changes.

### Logins

Without a token, the session logs in as the command line does
(`retp_client::login`), and the same fields choose the same login, in this
order: Cognito (`cognito_region`, with `client_id`, `user` and `password`); a
token endpoint (`token_url`, or Azure AD's for `azure_tenant`), with the
password grant when `user` is given and client credentials (`client_id`,
`client_secret`) otherwise; HTTP Basic for `user` and `password` alone.

```python
import os

session = retp.connect(
    url,
    token_url="https://login.example.org/oauth2/token",
    client_id=os.environ["ETP_CLIENT_ID"],
    client_secret=os.environ["ETP_CLIENT_SECRET"],
)
```

With a `url`, the bridge reads no environment variable itself: pass what `os.environ`
holds. With `server=`, it reads the secrets the catalogue's entry refers to (an
environment variable or a file; see the section on the catalogue below).
A login that lacks a part (a user without a password) raises `ValueError`
before any request; an authorization server that says no raises
`AuthorizationNeeded`; one that cannot be reached raises `SessionRefused`; a
step this client does not take (a Cognito challenge such as a new password)
raises `Unsupported`. No secret is kept, and none is in a message.

### The Reservoir DDMS REST API

```python
with retp.connect("https://rddms.example.org/api/reservoir-ddms/v2",
                  token=token, partition="opendes", rest=True) as session:
    print(session.dataspaces())
```

The same methods run over REST (`native::rest_client`). Nothing is opened: each
request goes on its own. What only an ETP session has is refused by name:
`keepalive` and `types` at `connect` (`ValueError`), notifications at
`subscribe` (`Unsupported`), and what the REST API has no counterpart for, as
the Rust REST client refuses it.

### Types

The package ships type stubs (`.pyi`, written by hand) and `py.typed`, so an editor
completes the methods of `Session` and their keywords, and `mypy` or `pyright` check
a call. The dictionaries that cross are described as `TypedDict`s in
`retp/_core.pyi`. Two conventions no annotation can carry: timestamps
(`store_last_write`, `store_created`, `last_changed`) are integers in the unit the
server sent them in, microseconds since the epoch, with no time zone invented and no
`datetime` made; and `errors[...]["kind"]` is an exception class name. The release
check compares the stubs with the compiled module, name by name and keyword by
keyword, so that they cannot drift unnoticed.

## Dataspaces and resources

```python
for space in session.dataspaces():
    print(space["path"], space["uri"])
    print(space["custom_data"].get("viewers"))     # an OSDU store's ACLs, as lists

listed = session.resources("demo")                 # a path, or a URI
for resource in listed["resources"]:
    print(resource["uri"], resource["name"])

# Which way, how far, which types, with edges and counts:
session.resources("demo", depth=2, scope="targets", types=["resqml22.*"],
                  edges=True, count=True)

# The types the dataspace holds, counted (scope "targets" or "sources"):
for kind in session.supported_types("demo", count=True):
    print(kind["data_object_type"], kind["object_count"])
```

`scope` is one of the five ETP names: `self`, `sources`, `targets`,
`sourcesOrSelf`, `targetsOrSelf`; `supported_types` takes `targets` or
`sources` only (ETP section 22.3.1), and refuses the others before sending
(`NotSent`). `supported_types(..., empty=True)` also lists the types the store
supports and holds none of. A listing that a server cut short with an error
raises `retp.Incomplete`, with what arrived in `.report` (`"dataspaces"`, `"resources"`
and `"edges"`, or `"types"`) and the server's error in `.report["ended_by"]`; it is
not returned as if it were complete.

Each dataspace carries its `custom_data` as plain values: a string, a number, a
flag, a list of strings (OSDU's `owners`, `viewers`, `legaltags`, and on some deployments
`otherRelevantDataCountries`). A value of
another kind is not turned into something else: its key is named in the
dataspace's `notes`.

To create and delete dataspaces, open the session with `writing=True`:

```python
with retp.connect(url, token=token, writing=True) as session:
    created, errors = session.put_dataspaces(
        ["demo", "carl/teapot"],
        custom_data={
            "owners": ["data.default.owners@example.org"],
            "viewers": ["data.default.viewers@example.org"],
            "legaltags": ["opendes-public-usa-dataset-1"],
            "otherRelevantDataCountries": ["US"],  # only where a deployment requires it
        },
    )
    deleted, errors = session.delete_dataspaces(["eml:///dataspace('old')"])
```

Each dataspace is a path or a URI. `custom_data` goes with each (an OSDU store
reads its ACLs and legal tags there; some OSDU deployments also require
`otherRelevantDataCountries`, a list of country codes, as in the Reservoir DDMS
API's own example): a list of strings goes as that list; a
string is read as the command line's `--custom KEY=VALUE` reads it, a text with a
comma a list of strings and any other text one string. Any other value is
refused (`ValueError`). Each dataspace answers for itself: the ones the store took
are in the list, in the order given, the others in `errors`
(`{"kind", "code", "message"}`; `kind` is the name of the exception class the same
failure raises, see [Failures](#failures)).

## Objects

Objects cross as **dictionaries** in the EnergyML JSON encoding: every node
carries its `$type`. There are no generated classes; the same convention as the
`energyml.rust` bridge, so an object read here can be put there.

```python
obj, notes = session.get_object(uri)
print(obj["$type"], obj["Citation"]["Title"])

objects, errors, notes = session.get_objects(uris)  # a URI that failed is in errors
for uri, why in errors.items():
    print(uri, why["kind"], why["code"], why["message"])
for uri, said in notes.items():
    print(uri, "was read with assumptions:", said)
```

**Reading notes.** Objects are read tolerantly: a type read under another name, a
field defaulted or repaired. What the reader had to assume comes back as a list of
strings, so that a tolerant reading is never taken for a clean one: `get_object`
returns `(object, notes)` with an empty list when nothing was assumed, and
`get_objects` returns `(objects, errors, notes)` where `notes` maps a URI to its
list and holds only the URIs that had something to say. Check them before you trust
an object that you will write back.

Objects are asked from the server as XML and read with the schemas the wheel
carries. A server that answers in another format is refused for that object, by
name (`errors[uri]["kind"] == "Unsupported"`).

In every `errors` dictionary, `kind` is the **name of the exception class** the same
failure raises from a singular call: `"ServerError"` (with its `code`), `"Unsupported"`,
`"SessionBusy"`, `"NotSent"`, `"TimedOut"`, `"AnswerRefused"`, `"LocalError"`,
`"ConnectionLost"`, `"OutcomeUnknown"`, `"AuthorizationNeeded"`, `"SessionRefused"`,
`"RetpError"` (a failure this version has no name for) or `"ValueError"`. The names
come from a table, so that renaming something inside the library cannot change them.

To write, open the session with `writing=True`:

```python
with retp.connect(url, token=token, writing=True) as session:
    report = session.put_objects("demo", [obj1, obj2])   # dicts, or JSON text
    print(report["sent"], "of", len(report["islands"]), "islands committed")

    deleted, errors = session.delete_objects([uri1, uri2])
    for uri, with_it in deleted.items():
        print(uri, "took", with_it)                      # contained objects included
```

The objects are planned by the Rust library: targets before sources, in islands
of transactions, so that a connection lost halfway costs one island and not the
model. If the push did not go through in full, `retp.PushIncomplete` is raised
and its `.report` says what was sent, what was refused, what was left out and
which references leave the batch. If the server agreed no Transaction protocol,
the report says so (`without_transactions`): a refused island may be partly
there.

`report["refusals"]` names **every** object or array of the island that stopped
that the store refused, each `{"uri", "array", "code", "message"}`: `uri` the
object in the destination dataspace, `array` the array's path when the refusal
is an array's, `code` the ETP error code the store answered with (`None` when
the refusal is this side's, an array that could not be read). A
`ProtocolException` that answered the whole request is every object's answer.
`report["stopped"]` quotes the first in a sentence; read the list, not the
sentence. Each refusal also carries `"cause"`, what its words name (below).

**Island numbers**: the sentence counts islands from 1 ("island 1 was refused"
is `report["islands"][0]`), while `report["stop"]["island"]`, the indexes of
`report["islands"]` and `report["splits"][*]["island"]` count from 0.

`report["stop"]` says why the push stopped, sorted for a program to act on:
`None` when every island went through, or

```python
{
    "island": 3,              # its index in report["islands"], counted from 0
    "kind": "refused",        # "refused", "failed", "timeout", "gave_up" or "journal"
    "message": "2 Missing reference(s)",  # a refusal: the store's own words
    "code": None,             # the ETP error code, when there is one
    "cause": {"kind": "missing_reference", "count": 2, "space": None,
              "named": [], "more": 0},
    "candidates": [(from_uri, to_uri), ...],
}
```

- `kind`: `timeout` is a request with no answer in time (the session may still
  stand); `failed` is a connection that fell or a session that closed;
  `gave_up`, a push that reconnected as many times as allowed; `journal`, a
  journal that would not serve;
- `message`: for a refusal, the store's words **alone**, without the hint
  `report["stopped"]` may add about the references that leave the package;
- `code`: for a refusal, the ETP error code when the store gave one. A
  transaction the store would not open because it answered with an exception
  (for instance `EINVALID_STATE` when another transaction is still open in the
  session) is a `refused` stop that carries that `code` and `message`. A
  refused commit carries no code, only a reason. The push rolls its own
  transaction back when its commit is refused, because some servers
  (open-etp-server) keep it open and refuse the next `StartTransaction`; the
  library never rolls back on its own anywhere else (`Session.commit` does
  not);
- `cause` (a refusal only, `None` otherwise) is read from those words, and only
  from the messages open-etp-server (the OSDU Reservoir DDMS server) is
  documented in its sources to use at commit or on a write outside a
  transaction: `missing_reference` (`count`, and `space` outside a
  transaction), `orphan_reference`, `missing_array`, `orphan_array` (with
  `count`), `missing_array_container` (with `containers`). Any other words are
  `{"kind": "unknown"}`: nothing is guessed for another server. A
  `missing_reference` also has `named` and `more`: from M27 (open-etp-server
  merge request !586) the server writes `N Missing reference(s): from
  <type>(<uuid>) to <type>(<uuid>) using <xpath>; ...`, at most 25 entries and
  then `; ... (+k more)`. `named` lists them, each `{"from_type", "from_uuid",
  "to_type", "to_uuid", "xpath"}`, and `more` is `k`; they are the server's
  statement. A list that does not parse whole, or whose entries and `more` do
  not add up to `count`, is `unknown`, not a count;
- `candidates`, for a missing reference **when the server named none** (the
  M26 form, `named` empty): the `report["dangling"]` pairs whose
  `from` is in the island that stopped. **This is the client's deduction, not
  the server's statement** (that server counts the missing references and names
  none): every target the package holds is sent before what references it, so
  a reference from that island can only miss when its target leaves the
  package, and every such reference is in `dangling`, `only=` included. A target
  already in the dataspace is not missing, so there may be more candidates than
  the server counts. The deduction is also wrong when a RESQML 2.0.1 reference
  names an object of the package under `obj_` (`obj_LocalDepth3dCrs`) and the
  server stores it without `obj_` (an OSDU RDDMS deployment, M26): the server
  counts that reference missing although its target is there.
  `strip_obj_prefix_fallback=True` works around it, off by default (see the
  keywords below); the server returned to `obj_` at M28, and the option goes
  once the deployments are past it.

`report["stopped"]` is unchanged, for the code that reads it.

### The plan, without a session

`retp.plan_push` says what `push_epc` would send, with no session and nothing
written: the package is read, written and weighed as the push does it, and
planned by the same code (`energyml_etp_store::push::dry_run`).

```python
plan = retp.plan_push("model.epc", "demo", objects_per_island=50, journal="model.push.jsonl")
for rank, island in enumerate(plan["islands"]):
    print(rank, island["objects"], island["arrays"], island["bytes"], island["cycles"])
    for source_uri, there in zip(island["uris"], island["destinations"]):
        print("   ", source_uri, "->", there)
print(plan["left_out"], plan["dangling"], plan["skipped"])
```

Its keywords are `push_epc`'s, with the same defaults, for what decides the
plan: `objects_per_island`, `bytes_per_island`, `only`, `well_known`, `format`,
`journal`. The dataspace is required: the destination URIs are in it, and a
journal is kept for one dataspace. A journal is read, never created nor
repaired; what it records is left out, in `plan["skipped"]`. `skip_present`
needs the server and raises `ValueError`.

Each island is a row of `report["islands"]` (`"state"` is `"planned"`), with
`"destinations"`: its objects' URIs in the dataspace, in the order of `"uris"`
(the package's). The rows of a push's report and of a plan both carry
`"objects"`, `"units"` (one object, or one cycle: a unit of more than one
object is a cycle) and `"cycles"` (the URIs of each cycle). A cycle is always
sent whole, whatever the budget. A push follows the plan unless the store
refuses an island and `split=` cuts it, or the connection keeps falling on one.

`put_objects` and `push_epc` take the command line's `push-epc` options:

| Keyword | Meaning |
|---|---|
| `objects_per_island`, `bytes_per_island` | at most this many objects, this many bytes, in one island (`--objects`, `--bytes`); a cycle larger than that still goes whole |
| `only` | these objects alone, each by URI (of the package, or of the same object in another dataspace) or by uuid (`--only`); a name the source does not hold is refused |
| `well_known` | also push the official dictionary's `PropertyKind`s the objects reference without holding (`--well-known`) |
| `one_by_one` | the arrays one per message, one after the other (`--one-by-one`) |
| `format` | `"xml"` (the default) or `"json"`: JSON Energistics, what the Reservoir DDMS REST API takes (`--json`). The older `json=True` still works, with a `DeprecationWarning`, and is refused together with `format` |
| `skip_present` | leave out what the dataspace holds already: an object listed there under its URI, each of its arrays there with the same dimensions (`--skip-present`); the content is not compared |
| `journal` | a file (a `str` or a path) where each island is recorded as it commits; a push given the same file leaves out what it records (`--journal`) |
| `split` | `"halve"` or `"single"`: an island the store refuses as a whole is sent again in two halves, or one object per transaction (`--split`); `None`, the default, stops at it |
| `split_limit` | how many times the pieces of one island may be split again, 8 by default (`--split-limit`) |
| `reconnect` | when the connection falls, open a new session and go on from the first island not committed, at most this many times in a row (`--reconnect`); 0, the default, stops at the fall |
| `reconnect_pause` | seconds before the first new session, 1 by default, doubling after each fall in a row up to 30 (`--reconnect-pause`) |
| `resume_session` | with `reconnect`: on each new connection, first ask the server to give the lost session back (OSDU's `ResumeSession`, an OSDU extension a server may not support), then open a new session if it will not (`--resume-session`); `False` by default, refused without `reconnect` and over REST |
| `strip_obj_prefix_fallback` | for a server that stores RESQML 2.0.1 without `obj_` (an OSDU RDDMS at M26) and refuses a reference that keeps it as missing: after a commit refused for missing references that the references leaving the package do not explain, send the island again, once, with the prefix removed from an EML 2.0 `ContentType` (`type=obj_X`) and from a `resqml20.obj_X` / `eml20.obj_X` `QualifiedType`, nothing else (never `[Content_Types].xml`, a root element name, an `xsi:type` or a 2.2 / 2.3 target); if the count of missing references does not go down, the original references are put back (`--strip-obj-prefix-fallback`); `False` by default, and said in `report["warnings"]` |

The client does not filter the objects by the types the server announced: what
the server will not take, it refuses, and the refusal is in the report.

To name an object, `retp.uri` builds its canonical URI (ETP v1.2 section
25.3.7), a quote in the dataspace written twice:

```python
retp.uri("osdu/project", "resqml20.obj_HorizonInterpretation", uuid)
# "eml:///dataspace('osdu/project')/resqml20.obj_HorizonInterpretation(<uuid>)"
```

`delete_objects` answers per URI: `deleted` maps each URI the store deleted to
the URIs it says went with it, `errors` the ones it did not delete.
`prune_contained=True` asks the store to drop the contained objects the
deletion would orphan; a store that refuses to orphan them answers that URI with
its error (`ENOCASCADE_DELETE`, 4003).

### Starting again where a push stopped

The last seven keywords of the table are off by default: a push goes as it
always went. A loading job that may be interrupted, or that pushes into a store
that refuses large transactions, can ask for each:

```python
report = session.push_epc(
    "model.epc", "demo",
    journal="model.push.jsonl",   # what committed is recorded, and left out next time
    skip_present=True,            # what the dataspace holds already is left out
    split="halve",                # a refused island is sent again in halves
    reconnect=3,                  # a fallen connection is reopened, three times in a row at most
)
for skipped in report["skipped"]:
    print(skipped["uri"], skipped["why"])          # "present" or "journal"
for split in report["splits"]:
    print(split["island"], split["into"], split["why"], split["refusals"])
print(report["reconnections"], "new session(s)")
for came in report["reopened"]:
    print("resumed" if came["resumed"] else "new session", came["refused"])
```

- **What is already there** (`skip_present`) is judged by the URI and the
  arrays' dimensions, never by the content: a store rewrites what it is given,
  so two writings of one object do not compare, and an object changed in the
  package since it was sent goes unseen. A listing the store cuts short stops
  the push by name before anything is written.
- **The journal** is JSON Lines: a first line naming the dataspace and a
  fingerprint of what is sent, then one line per committed island with its
  objects' URIs in the destination (the format is in the Rust documentation
  of `energyml_etp_store::push::journal`). A journal written for another
  dataspace, another package, or another selection of it (`only`) is refused
  by name: use a new file. A last line cut while it was written is dropped,
  and its island sent again.
- **A split** never cuts a cycle of objects that reference each other. The
  refusal that caused it is in `report["splits"]`; the one the push stopped
  on, if any, in `report["refusals"]` as before.
- **A reconnection** opens the session again the whole way (probe,
  handshake, authorization) with the credentials `connect` made, or the last
  token `reauthorize` accepted, and sends the interrupted island again whole:
  writing an object again replaces it. An island the connection falls on twice
  in a row is halved. When the connection still falls after `reconnect` new
  sessions in a row, the push stops and says so (`report["stopped"]`); the
  island's outcome is then unknown, and a next run with the journal sends that
  island again and nothing committed before it. The new session replaces the
  old one on the `Session`:
  subscriptions of the old session end with it, and a session opened by a
  login at a token endpoint reuses the token obtained then - renew it with
  `reauthorize` before it runs out.
- **Asking for the lost session** (`resume_session=True`, with `reconnect`)
  is an **OSDU extension**, OSDU's `ResumeSession` (protocol 2400), off by
  default. Each new connection is opened the whole way, with the same
  credentials, and first asks the server to give the lost session back by its
  `sessionId`. A server that refuses (`ENOT_FOUND`, *Session not found or
  expired*) or does not speak 2400 is asked a new session at once, and the push
  goes on as with `reconnect` alone; many servers do not support it. The
  interrupted island is sent again whole either way: a resumed session
  restores what was negotiated, not the requests in flight.
  `report["reopened"]` has one `{"resumed", "refused"}` per new session:
  `resumed` is `True` when the server gave the session back, and `refused`
  holds why it did not, when it was asked (`None` otherwise). A caution: with
  OSDU's resume, nothing on the client side tells which rights the server
  applies to a resumed session (OSDU issue #232); the client always sends its
  own credentials on the new connection.

### Transactions

`put_objects` and `push_epc` open their own transactions. For other writes, a
transaction can be held by hand:

```python
with retp.connect(url, token=token, writing=True) as session:
    transaction = session.start_transaction(["demo"], message="clean-up")
    try:
        session.delete_objects(uris)
    except BaseException:
        session.rollback_transaction(transaction)
        raise
    session.commit_transaction(transaction)
```

`start_transaction` returns a `retp.Transaction` (`uuid`, `dataspaces`,
`read_only`); only `commit_transaction` or `rollback_transaction` ends it. A
store that will not open one raises `ServerError` with its reason; a store
without transactions raises `Unsupported`. A refused commit raises
`ServerError`, and then the writes of the transaction are **not** in the store;
a commit whose connection fell raises `OutcomeUnknown`.

### From `energyml.rust` to a dataspace

```python
from energyml.rust.epc import Epc
import retp

epc = Epc.open("model.epc")
# ... edits ...
epc.save_as("model.epc")

with retp.connect(url, token=token, writing=True) as session:
    session.push_epc("model.epc", "demo")      # objects and arrays, planned in Rust
```

The two wheels are separate native modules and cannot share a Rust object, so
the hand-off is the file. To send some objects only, without arrays:
`session.put_objects("demo", [epc.get(uri) for uri in uris])`.

### From a dataspace to `energyml.rust`

```python
objects, errors, notes = session.get_objects(uris)
for obj in objects.values():
    epc.put(obj)
```

Objects only. Arrays follow by reading each with `read_array` and writing it with
`Epc.write_array`.

### A dataspace as an EPC

```python
packed = session.download_epc("demo")              # types=, uris=, arrays=, references=
with open("demo.epc", "wb") as out:
    out.write(packed["epc"])
for array in packed["arrays"]:                     # what the package's HDF5 files hold
    print(array["file"], array["path"], array["dimensions"], array["values"].dtype)
for said in packed["left_out"]:
    print("left out:", said)
```

`download_epc` is `energyml_etp_store::pack::pack`: the dataspace's objects in
one package, in memory. `types` and `uris` narrow what is taken; `references`
also takes what the kept objects reference, while the dataspace holds it;
`arrays=False` reads no array. The arrays come back beside the package, each with
the HDF5 file the package names for it, its path in that file, its dimensions
and its values (a flat numpy array): writing them is the caller's (h5py, or
`energyml.rust`), as the command line's `download-epc` writes them with its own
HDF5 backend. `left_out` says what could not be taken (an object that does not
read, an array the store refused): a package thinner than the dataspace is said,
never silent.

#### To disk, with its arrays

```python
saved = session.download_epc("demo", path="out/demo.epc")
print(saved["epc"], saved["arrays"], saved["objects"])
for said in saved["left_out"]:
    print("left out:", said)
```

With `path`, the package is written instead of returned: the archive at `path`
(folders created), and each array into the HDF5 file the package names for it,
**beside the archive**, through `energyml_etp_store::pack::save_with`. It returns
`{"epc", "arrays", "objects", "left_out", "taken"}`: the paths written (`arrays`,
in the order of the package's arrays) and what the package lacks, said as in
memory. A file name that is absolute or climbs out of the archive's folder (the
name comes from an object the server sent, and a server does not choose where on
disk a download writes) raises `LocalError` **before anything is written**; so does
a write that fails, and what was written stays. A build without the `hdf5` feature
(the published wheels have it) writes the archive and refuses the arrays by name.

### A dataspace into a directory

```python
try:
    report = session.download("demo", "out/demo", types=["resqml20.*"], reconnect=5)
except retp.Incomplete as incomplete:
    report = incomplete.report         # the same dictionary, `complete` is False
    print(report["failed"], report["unnamed"], report["listing_cut_short"])
```

`download` is `retp_client::download::download_resumable`, as `retp etp download`
is: one file per object (`<type>_<uuid>.<ext>`), by batches of `batch_size` objects.
**The files already there are its journal**: each is written under a temporary name
and renamed once complete, so a call made again goes on where a stopped one
stopped, even after the process died (`overwrite=True` writes them again). A lost
connection opens a new session (as `connect` opened this one) and asks the batch
again, a batch that keeps failing is halved, and after `reconnect` new sessions in a
row (0: never, as `push`'s `reconnect`) the call raises: `ConnectionLost` (naming how
many files were written before), or `LocalError` when a file cannot be written. It
returns `{"listed", "written", "already_there", "failed", "unnamed",
"listing_cut_short", "setbacks", "complete"}` (`failed` maps a URI to its `Failure`,
`setbacks` says in words what the run did to go on) **when the download is complete**.
One that is not (an object the store answered with an error, a listing cut short, a
listed URI that names no object) raises `retp.Incomplete`, with that same dictionary in
`.report`: the files written stay, and the same call goes on from them. Each file is the object as the server sent it (`format="xml"` or `"json"`,
one the session agreed), not an EnergyML dictionary.

## Arrays

An object does not contain its numbers: it names arrays, by a path inside the
resource. Take the path from the object.

```python
info, errors = session.array_metadata(uri, [path])
print(info[0]["dimensions"], info[0]["logical"])

values, dimensions = session.read_array(uri, path)
points = values.reshape(dimensions)            # flat, row-major, in the logical type

# One block (ETP's subarray): one entry per dimension
block, dims = session.read_array(uri, path, start=[0, 0], count=[10, 3])
```

`array_metadata` names each array's `logical` and `transport` types as the ETP
schema spells them (`"arrayOfFloat32LE"`, `"arrayOfFloat"`), and as the store
stated them. A store may name a logical type its transport cannot carry (one
OSDU store names `arrayOfBoolean` for floats carried as `arrayOfFloat`):
`read_array` then reads what the transport means and logs it.

`values` is a numpy array **copied** out of the Rust buffer, in the array's
logical type (`float64`, `int32`, `uint8`...), flat. Why flat and why copied is in
the crate's `ARCHITECTURE.md`. String arrays, and bytes of a type without a fixed
element size, are refused by name (`retp.Unsupported`); they are not returned as
an empty array.

### Writing arrays

Needs a session opened with `writing=True`.

```python
import numpy as np

points = np.arange(12, dtype="float64").reshape(4, 3)
done, errors = session.put_arrays(uri, {path: points, other_path: flags})
for failed_path, failure in errors.items():
    print(failed_path, failure["kind"], failure["message"])

# An array too big to send whole: declare it, then send it block by block
session.declare_array(uri, path, [1000000, 3], "float64", preferred=[1000, 3])
session.put_subarray(uri, path, [0, 0], points[:1000], declared=[1000000, 3])
```

`put_arrays(uri, arrays, one_by_one=False)` is DataArray's `PutDataArrays`
(`retp_client::arrays::write_arrays_with`): `arrays` maps each array's path in the
resource to a numpy array, whose **shape is the array's dimensions**. It returns
`(done, errors)`: `done` the paths the store took, `errors` keyed by path (as
`array_metadata`'s is, whose `found` is a list of infos, each carrying its `path`): nothing
asked is missing from both. Each array answers for itself: one whose values do not fill its
dimensions never leaves (`errors[path]["kind"]` is `"ValueError"`), one the store
refuses carries its code, and the others go through. The arrays go together, as
many per message as the negotiated size allows, and one too big for a message is
declared and sent block by block by the library; `one_by_one=True` sends each in a
message of its own.

The dtype is exactly one the wire has: `float64`, `float32`, `int64`, `int32`,
`int16`, `int8`, `uint64`, `uint32`, `uint16`, `uint8` or `bool`. Numpy does not
convert silently here, another dtype raises `TypeError`, and a string array does not
cross yet. How each type travels (an `int16` as `arrayOfInt`, a `uint32` as
`arrayOfLong`, ETP 1.2 section 13.2.2.1) and the shape check are
`energyml_etp_store::convert::arrays::array_to_wire`'s, the one door `push` uses
too.

`declare_array(uri, path, dimensions, dtype, preferred=None)` is
`PutUninitializedDataArrays` (the shape and the type, no value; `dtype` a numpy
dtype, type or name) and `put_subarray(uri, path, start, values, declared=None)`
is `PutDataSubarrays` (`values` is the block, its shape the block's; `start` where
it begins, one entry per dimension; with `declared`, a block that goes outside the
array is refused before it leaves, as a `ValueError`). Both raise on a refusal.

## Channels

```python
records, errors = session.channel_metadata([log_uri])
for uri, record in records.items():
    print(record["id"], record["channelName"], record["uom"])

items = session.get_ranges([{
    "channelIds": [record["id"]],
    "interval": {"startIndex": {"item": {"long": 0}},
                 "endIndex": {"item": {"long": 1000}},
                 "uom": "m", "depthDatum": ""},
    "secondaryIntervals": [],
}])
for item in items:
    print(item["channelId"], item["indexes"], item["value"])
```

`channel_metadata` asks ChannelSubscribe for the channels at some URIs (a log, a
channel set, a channel); `get_ranges` for their values over index intervals.
Records, ranges and data items cross in the ETP Avro JSON encoding the Rust
library writes (`retp_avro`, ETP section 3.8.1): camel-case field names, and a
union as a one-entry object naming its branch (`{"long": 0}`). A range that does
not read as a `ChannelRangeInfo` raises `ValueError` naming it.

Subscribing to channels, and ChannelStreaming, are under
[Live subscriptions](#live-subscriptions-channels-streaming-parts).

## Growing objects

A growing data object (a WITSML trajectory, a wellbore geometry) is read and written one
part at a time: GrowingObject, protocol 6. The session needs `writing=True` for the
requests that write.

```python
interval = retp.md_interval(1000.0, 4000.0, "ft")          # both ends included

found, errors = session.parts_metadata([growing_uri])       # index kind, unit, interval
parts, cut = session.get_parts_by_range(growing_uri, interval)
if cut:                                                     # the store stopped early
    print("not the whole range:", cut["message"])
for uid, data in parts.items():                             # uid -> bytes, in arrival order
    print(uid, len(data))

written, errors = session.put_parts(growing_uri, {"s1": b"<TrajectoryStation uid='s1'>...</TrajectoryStation>"})
deleted, errors = session.delete_parts(growing_uri, ["s1"])
session.replace_parts_by_range(growing_uri, interval, {"s2": new_xml})   # atomic
```

- `parts_metadata`, `growing_headers`, `get_parts`, `parts_changes` answer
  `(found, errors)` like `delete_objects`: `found` maps a URI (or a uid) to what the store
  said, `errors` maps the ones it did not take to `{"kind", "code", "message"}`. A
  `PartsMetadataInfo` or a `ChangeResponseInfo` is a dictionary in the ETP Avro JSON encoding
  (as channels are); a header is `{"uri", "format", "data", "resource"}`. `parts_changes`
  takes `since` in UTC microseconds, as the store states times, and an append at the end of
  the index makes no annotation: compare the end in `parts_metadata` too.
- An interval is a dictionary in the ETP Avro JSON encoding of an `IndexInterval`, which
  `retp.md_interval(min, max, uom, depth_datum="")` makes for measured depths.
- `get_parts_by_range` returns the parts, `{uid: bytes}`. A store that answers more than its
  `MaxResponseCount` stops with an error after the parts it sent: the parts are real and the
  range is **not whole**, so the call raises `retp.Incomplete`, with the parts that came in
  `.report["parts"]` and the error in `.report["ended_by"]`; it never returns them as if the
  range were whole. `overlapping=True` also brings a part that only overlaps the interval.
- `put_growing_headers([{"uri": ..., "data": xml, "name": ..., "format": "xml"}])` creates
  the object (without parts) or replaces its header; a store that holds it already refuses a
  header that carries parts (`EUPDATEGROWINGOBJECT_DENIED`, code 23).
- `put_parts` is an upsert, one message. `replace_parts_by_range` deletes the range and puts
  the parts in its place, all or nothing: a refusal raises `ServerError`, and nothing changed.
- A part's data is `bytes` or `str` (UTF-8) in a format the session agreed (`format="xml"`);
  the same uid twice, or a format not agreed, is refused before anything leaves.

### Writing continuously

```python
def stations():
    for md in range(1000, 1100, 10):
        yield {"uid": f"md-{md}", "data": station_xml(md), "index": float(md)}

try:
    report = session.write_parts(growing_uri, stations(), batch_size=10, period=0.5,
                                 journal="sent.jsonl")
except retp.Incomplete as incomplete:
    report = incomplete.report         # the same dictionary, `complete` is False
    print(report["stopped"], report["detail"], report["refusal"])
```

`write_parts` is the library's `GrowingWriter`: it takes the parts an iterable gives (`{"uid",
"data", "index"?}` or `(uid, data)`; `None` means nothing yet, and the writer listens and asks
again), sends them in batches (`batch_size` parts at most, `batch_wait` seconds for a batch
that is not full, `period` seconds between two messages) and stops when the iterable ends
or a bound is reached (`idle_timeout`, `max_parts`, `max_duration`, in seconds). The header
must exist first (`put_growing_headers`). It returns `{"sent", "acknowledged", "refused",
"skipped", "batches", "stopped", "detail", "refusal", "complete"}`; `stopped` is one of
`source_ended`, `idle_timeout`, `max_parts`, `max_duration`, `refused`, `failed`. The report
is **returned only when the write is complete**: it stopped cleanly and no part was refused
(with `keep_going=True` a run can end cleanly after refusals, and is not complete). Any other
end raises `retp.Incomplete` with the same dictionary in `.report`, so that the count of parts
sent is not lost: by default the writer stops at the first refused part, and `refusal` names
it with the store's answer; an iterable that raises an `Exception` ends the write as `failed`
with its words in `detail`. What the iterable raises that is not an `Exception`
(`KeyboardInterrupt`, `SystemExit`) is raised again once the writer has stopped.

`journal` records each part sent and its answer (JSON Lines); with `resume=True` the parts
it records as acknowledged are left out and the journal is added to. The session is held for
the whole run: another thread gets `SessionBusy`.

`write_rows(uri, lines, row_format="jsonl" | "csv", part_format="xml" | "trajectory-station", ...)` is the
same over rows of text (the lines an iterable gives), parsed as `retp etp put-parts` parses
them: rows that carry the part's XML, or the numbers of a WITSML 2.1 trajectory station
(`md`, `incl`, `azi`) from which the library builds it, with `md_uom`, `angle_uom`,
`station_type`. A row that is not a part ends the write as `failed`, naming its line.

## Failures

All exceptions derive from `retp.RetpError`, apart from `ValueError` for a wrong
argument (and `TypeError` for a `values` array whose element type does not cross, and
for a `to=` that is neither a path nor a callable).

| Exception | Meaning | What to do |
|---|---|---|
| `Unsupported` | the case is not supported; the message names it | use another route |
| `SessionRefused` | the session could not be opened (also a refused WebSocket upgrade: the message gives its HTTP status) | change the offer, the credential or the server |
| `AuthorizationNeeded` | the server wants credentials | log in again |
| `ConnectionLost` | the connection is gone | open a new session |
| `OutcomeUnknown` | the connection fell while a request was out (a `ConnectionLost`) | check before retrying a write |
| `NotSent` | not sent: the library would see the server refuse it | fix the request; the session is untouched |
| `SessionBusy` | not sent: another thread is using the session (a `NotSent`) | one session per thread, or wait |
| `ServerError` | the server answered with an error (`.code`, `.name`, `.description`; `None` when it sent none or the specification defines none) | depends on the code |
| `TimedOut` | no answer in time | retry or give up |
| `AnswerRefused` | the answer could not be taken | report it |
| `LocalError` | an object or a package could not be read or written locally | fix the data |
| `Incomplete` | a call did not go through in full: a download or a write that is not complete, a list or a range the server cut short (`.report` holds all of it) | read the report |
| `PushIncomplete` | a push did not go through in full (`.report`); an `Incomplete` | read the report |

A call never returns an empty result to mean "not supported" or "not found":
plural reads, deletions and dataspace writes return a pair, what went through
and `errors`, so that nothing is silently missing; a result that is not whole is
never returned as if it were: a push raises `PushIncomplete`, and a download, a write,
a list or a range raises `Incomplete`, when it did not go through in full (one rule,
and `PushIncomplete` is an `Incomplete`).

## Notifications

`Session.subscribe(uri, ...)` subscribes to the changes of a context
(StoreNotification) and sends them, as they arrive, where `to` says: a path (one
JSON line each), a callable (called with a dict, on a thread of its own), or
nothing - then iterate the subscription. The session goes on answering requests
meanwhile, and nothing polls: it is driven by a task of its own.

```python
with retp.connect(url, token=token) as session:
    with session.subscribe("eml:///dataspace('demo')") as changes:
        for change in changes:          # or changes.get(timeout=5.0)
            print(change["message"], change["body"])

    session.subscribe("eml:///dataspace('demo')", to="changes.jsonl")
    session.subscribe("eml:///dataspace('demo')", to=lambda change: print(change["message"]))
```

A subscription that is not closed (no `close()`, no `with`) keeps its route and
its subscription on the server until the session ends. `close()` that could not be
made (`SessionBusy`) leaves the subscription open: `closed` stays `False`, call it
again. On a session that was closed, `close()` marks the subscription closed and raises
`ConnectionLost` (it ended with the session); leaving a `with` block never raises for it.
A subscription made on an earlier connection of the same session (a push that reconnects
opens a new one) is ended without a request: its route would otherwise be taken for
another subscription's. A callback runs on the session's dispatcher thread, with the
GIL: a slow one delays every destination (not the answers to requests, which the session's
own thread reads). It may call the session it is attached to: the dispatcher thread only
calls destinations, so the request is served, or refused with `SessionBusy` when another
thread has a request out (one at a time per session). It must not close the session: closing
waits for the dispatcher thread, the one the callback runs on.

A server that offers no StoreNotification refuses by name (`NotSent`). Each
change is the JSON object the Rust library writes (`retp_client::live::as_json`):
`received`, `protocol`, `message`, `subscription`, `body`. A REST session sends
no notifications: `subscribe` raises `Unsupported`.

### Live subscriptions: channels, streaming, parts

Three more subscriptions, on the same footing as `subscribe`: the live session
routes what the store sends on its own to `to` (a path, a callable, or nothing:
iterate the subscription), on its dispatcher thread, **so the session goes on
answering requests meanwhile** and nothing polls. Each returns a `Subscription`
(`kind` says which; `close()` ends it by the library's ending of its kind, with the
rule above for a `close()` that could not be made).

```python
info = {"channelId": 7, "startIndex": {"item": {"long": 0}}, "dataChanges": True,
        "requestLatestIndexCount": None}

with session.subscribe_channels([info]) as values:
    print(values.channels, values.refused)      # accepted ids; {id: failure} for the others
    for event in values:                        # new values, replacements, truncations
        print(event["message"], event["body"])

with session.start_streaming(to=lambda event: print(event["message"])):
    ...                                         # leaving the block sends StopStreaming

with session.subscribe_parts(growing_uri, with_data=True) as parts:
    for event in parts:
        print(event["message"], event["body"])
```

- `subscribe_channels(channels, to=None)` is ChannelSubscribe's
  `SubscribeChannels` (`LiveSession::subscribe_channels_to`). Each channel is a
  `ChannelSubscribeInfo` (a dictionary or its JSON text) in the ETP Avro JSON
  encoding, as for `get_ranges`: `channelId`, `startIndex`, `dataChanges`,
  `requestLatestIndexCount`. The store answers per channel: the ones it accepted
  are `Subscription.channels`, the ones it refused `Subscription.refused`
  (`{id: failure}`, never dropped). **A store that accepts none raises
  `ServerError`** naming each channel and its reason. A channel has no
  subscription uuid on the wire, so the route is the protocol's: this subscription
  hears every channel event of the session, whichever call subscribed it, and
  `close()` sends `UnsubscribeChannels` for the accepted channels.
- `start_streaming(to=None)` is ChannelStreaming's `StartStreaming`
  (`LiveSession::start_streaming_to`): a message that expects no answer, so
  nothing says the producer took it up but its first arrival. `close()` sends
  `StopStreaming`.
- `subscribe_parts(uri, with_data=False, format="xml", to=None)` is
  GrowingObjectNotification's `SubscribePartNotifications`
  (`LiveSession::subscribe_parts_to`): the parts of the growing object at `uri`
  that appear, change, are deleted or are replaced. A subscription has no starting
  point: what was written before the answer is read with the growing object's own
  requests. A session without protocol 7 is refused by name, and a refusal by the
  store raises `ServerError`.

For these three `Subscription.id` is `None` (channels, streaming) or the
subscription's uuid (parts), and `Subscription.uri` is `None` for channels and
streaming. A REST session sends nothing unasked: each raises `Unsupported`.

## What the session agreed, and what a server announces

```python
info = session.negotiated
info["server_application"], info["max_message"]
for protocol in info["protocols"]:
    print(protocol["protocol"], protocol["name"], protocol["role"], protocol["version"])

server = retp.probe("wss://etp.example.org/", token=token)     # no session, one HTTP request
server["application_name"], server["data_objects"]
```

`Session.negotiated` is what the handshake settled (`Remote::negotiated`): the protocols and the
role **this client** plays in each, the data object types, formats and compression, the
`max_message` (the smaller of the two ends'), the server's capabilities, what it sent that this
build does not know (`ignored`) and what it said against the specification and was taken as meant
(`deviations`). Over REST it is what the client serves, and `session_id` is `None`.

`retp.probe(url, ...)` reads the capabilities document a server serves before any session
(ETP v1.2 section 4.3.1) with the keywords of `connect` for the request (`token`, `headers`,
`partition`, `insecure`, the logins). A failed request is `SessionRefused`, a body that is not the
document `AnswerRefused`, a URL that is not an ETP WebSocket's `ValueError`. The dictionary it
returns has a `"warnings"` list: what `connect` would warn of for the same arguments (plain
text, a certificate that was not checked with `insecure=True`).

## Headers, error codes, conflicts, progress

```python
session = retp.connect(url, token=token, headers={"x-routing-key": "blue"})

try:
    session.get_object(uri)
except retp.ServerError as error:
    print(error.code, error.name, error.description)    # 11 ENOT_FOUND No such resource...
```

`headers=` are sent with the opening request (and every REST request). A header that is malformed
or that the client sets itself is refused by name; the value of a sensitive one is never shown.
`ServerError.code`, `.name` and `.description` are always there (`None` when the server sent no
code, or one the specification does not define); an entry of an `errors` dictionary has the same
`name` and `description` keys.

```python
known = {r["uri"]: r["store_last_write"] for r in session.resources("demo")["resources"]}
try:
    session.put_objects("demo", objects, expected=known)   # refuses what changed since
except retp.PushIncomplete as stopped:
    stopped.report["conflicts"]    # [{"uri", "taken", "store"}], "store" None if deleted since
session.put_objects("demo", objects, expected=known, overwrite=True)   # send them anyway

changes = session.changes_since("demo", last_seen)
changes["written"], changes["deleted"]       # resources; {"uri", "deleted_time", ...}
```

`expected` maps a URI to the `store_last_write` the caller knew; an object the store changed
since is a conflict, and a push with a conflict and no `overwrite=True` writes nothing.
`overwrite` needs `expected`. `changes_since(dataspace, since, *, types=None)` is strictly after
`since` (microseconds, the store's clock).

```python
def show(event):
    print(event)          # {"event": "sent", "island": 0, "of": 3}

session.push_epc("in.epc", "demo", progress=show)
session.read_array(uri, "/values", progress=show)       # planned, read
session.put_arrays(uri, arrays, progress=show)          # planned, written
```

A push tells `planned` (`islands`, `objects`), `sent` (`island`, `of`), `split` (`island`,
`into`) and `setback` (`message`); an array tells `planned` (`path`, `blocks`, `bytes`), `read`
(`done`, `total`) and `written` (`path`, `done`, `of`). The callable runs with the GIL held for the
call; **one that raises is printed and not called again, and the operation goes on**.

`Session.resources(..., active_status="active" | "inactive")` filters on the status, and every
resource carries `alternate_uris`, `active_status`, `custom_data` and `notes`. Over REST,
`Session.prefetch(uris, arrays=True)` brings objects, what they reference and their arrays'
metadata in one request (`objects`, `arrays`, `without_json`, `missing`); any other session
refuses by name.

## Token sources and the session's own events

```python
def token_source(ask):
    # ask is None when a token is wanted, "refused" after the server refused the last one
    if ask == "refused":
        invalidate_cache()
    token, lifetime = fetch_token()
    return token, lifetime            # or just the token; raise to give up

session = retp.connect(url, token_source=token_source)

with session.events() as events:     # "authorization_expiring", "reauthorized", "closed", ...
    for event in events:
        if event["event"] == "authorization_expiring":
            session.renew()           # asks token_source, sends an Authorize
```

`token_source` replaces `token` and the other logins (giving both is refused). The library asks it
when the session opens, at each REST request, and when `Session.renew()` is called; the callable
runs on the thread that needs the token. `renew()` returns how long the accepted token lasts, in
seconds, when the callable said. **When to renew is the caller's**: the library does not decide
it. A session opened without a source refuses `renew()`; one that was reopened by a push's
`reconnect` keeps its source.

`Session.events(*, to=None)` delivers the session's own events as a subscription's arrivals are
(`to` a path or a callable, or iterate); its `kind` is `"session"`. Nothing is sent to the server.
A token that is wrong raises nothing here: it is not in any message, log or exception.

## A server by name

```python
session = retp.connect(server="staging")                          # the command line's catalogue
session = retp.connect(server="prod", writing=True, confirm="prod")
```

`server=` opens an entry of the catalogue `retp` the command line keeps (one file per server, the
secrets by reference to an environment variable or a file; none is in the entry). The entry holds
the URL and the login: `url`, `token`, `token_source` and the login keywords are refused with it.
`rest=None` is the entry's transport. A server marked `protected` takes `writing=True` only when
`confirm` is its own name (the command line asks at a terminal). A secret reaches the Rust client
and nowhere else; a catalogue or a secret that cannot be read is a `LocalError`. An entry that names
an offer file is `Unsupported`: that is the command line's.

## What is not there yet

Each of these waits for the Rust library first; the crate's `DESIGN.md`
(section 9) says what Rust must grow:

- string arrays from numpy (the convention is to fix in Rust for both bridges);
- the producer side of ChannelDataLoad (Rust has no `open_channels` yet).

Two things of the Rust side are left out on purpose: the library's logging (`tracing`/`log`) is
not forwarded to Python's `logging` (it would need a new direct dependency, which waits for the
maintainers), and several threads on one session are still refused by name (`SessionBusy`).

## Migrating

Changes that break a program written for an earlier release (the package is Alpha,
and these are grouped in one release). The next release after 0.5.0 carries them.

- **`get_objects` returns three values**, `(objects, errors, notes)`, not two. `notes`
  maps a URI to what the tolerant reading assumed (see [Objects](#objects)). Before:
  `objects, errors = session.get_objects(uris)`; now `objects, errors, notes = ...`,
  or `objects, errors, _ = ...` to ignore them (not recommended).
- **`get_object` returns `(object, notes)`**, not the object. Before:
  `obj = session.get_object(uri)`; now `obj, notes = session.get_object(uri)`.
- **`errors[uri]["kind"]` is an exception class name.** It used to be the name of an
  internal Rust variant: `"Server"`, `"Busy"`, `"Local"`, `"Other"`. It is now
  `"ServerError"`, `"SessionBusy"`, `"LocalError"`, `"RetpError"`; the other names
  (`"Unsupported"`, `"NotSent"`, `"TimedOut"`...) are unchanged. A bad argument is
  `"ValueError"`. Search your code for `["kind"] ==` on an `errors` dictionary.
- **A list the server cut short raises `Incomplete`, not `ServerError`.** `dataspaces`,
  `resources` and `supported_types` used to raise `ServerError` for a list that ended with
  an error and lose what had arrived. They now raise `retp.Incomplete` (a `RetpError`, not a
  `ServerError`), with what arrived in `.report` and the server's error in
  `.report["ended_by"]`. Search your code for `except retp.ServerError` around these calls.
  `retp.Incomplete` is also the base of `PushIncomplete`, so `except retp.Incomplete` catches
  both.
- **`json=True` of `put_objects`, `push_epc` and `plan_push` is deprecated** for
  `format="json"` (`format="xml"` is the default). The old keyword still works and raises a
  `DeprecationWarning`; giving both is a `ValueError`.
- **`get_objects` refuses a URI given twice** (`ValueError`), as the other plural calls do:
  it used to put the object in `objects` and in `errors`.
- **`push_epc` and `plan_push` take a path-like object** (`pathlib.Path`) as well as a `str`.
