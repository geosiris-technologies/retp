# Store (protocol 4)

Store reads, writes and deletes **data objects**: the RESQML, WITSML or PRODML
documents themselves. An object is named by its canonical URI, for example
`eml:///dataspace('demo')/resqml20.obj_GeneticBoundaryFeature(<uuid>)`; build one
with `retp.uri(dataspace, qualified_type, uuid)`.

Two things to know first:

- **Writing is an upsert.** Putting an object that exists replaces it (ETP v1.2
  section 9.1.1, page 178).
- **A write belongs in a transaction.** `put_objects` and `push_epc` open their own
  (see [Transaction](transaction.md)); for `delete_objects`, open one yourself, as
  the example below does. Some stores refuse a write outside a transaction.

Specification: ETP v1.2, chapter 9 (page 177); the message sequences are in section
9.2.1 (page 180) and the general requirements in section 9.2.2 (page 184).

## The messages

| Message | Id | Sent by | In Python | Spec |
|---|---|---|---|---|
| `GetDataObjects` | 1 | customer | `Session.get_object`, `Session.get_objects` | 9.3.1, p. 195 |
| `GetDataObjectsResponse` | 4 | store, multipart | the answer of those calls | 9.3.6, p. 200 |
| `PutDataObjects` | 2 | customer, multipart | `Session.put_objects`, `Session.push_epc` | 9.3.2, p. 196 |
| `PutDataObjectsResponse` | 9 | store, multipart | the push report: `report["sent"]`, `report["complete"]` | 9.3.3, p. 197 |
| `DeleteDataObjects` | 3 | customer | `Session.delete_objects` | 9.3.4, p. 198 |
| `DeleteDataObjectsResponse` | 10 | store, multipart | the `deleted` dictionary | 9.3.5, p. 199 |
| `Chunk` | 8 | either, multipart | none: the library splits and joins | 9.3.7, p. 201 |

## Setting up

```python
import os
import retp

URL = os.environ["RETP_DOC_URL"]
TOKEN = os.environ.get("RETP_DOC_TOKEN")
SPACE = "docs-store"
TYPE = "resqml20.obj_GeneticBoundaryFeature"
UUID = "00000000-0000-4000-8000-0000000000e1"
MISSING = retp.uri(SPACE, TYPE, "00000000-0000-4000-8000-0000000000e2")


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


with retp.connect(URL, token=TOKEN, writing=True) as session:
    session.put_dataspaces([SPACE])
```

## `PutDataObjects`: `Session.put_objects`

The customer sends the objects; the store answers `PutDataObjectsResponse` with the
objects it took (a "success only" answer: an object it refuses is an error, not an
entry). `put_objects(dataspace, objects)` takes a list of dictionaries (or their JSON
text), each with its `$type`. The Rust library plans the push: targets before
sources, in *islands* of objects, each island in one transaction, so that a
connection lost halfway costs one island and not the whole model. An object larger
than the WebSocket allows goes in several `Chunk` messages.

The session must be opened with `writing=True`: the Transaction protocol is agreed
only then.

The answer is the push report; the keys that matter first:

```text
{"islands": [...],        # what was planned, one row per transaction
 "sent": 1,               # how many islands went through
 "complete": True,        # everything went through
 "left_out": [...],       # objects the plan left out
 "dangling": [...],       # references that leave the batch: (from_uri, to_uri)
 "refusals": [...],       # what the store refused: {"uri", "array", "code", "message", "cause"}
 "stopped": None,         # a sentence saying why it stopped, when it did
 "stop": None, ...}       # the same, sorted for a program (see the Python bridge page)
```

When the push does not go through in full, `retp.PushIncomplete` is raised and its
`.report` holds that dictionary. The other keywords (`objects_per_island`, `only`,
`skip_present`, `journal`, `split`, `reconnect`...) are described in
[Python bridge](../python.md#objects).

```python
with retp.connect(URL, token=TOKEN, writing=True) as session:
    report = session.put_objects(SPACE, [feature(UUID, "first version")])
    print(report["sent"], "island(s) committed")
    assert report["complete"]
    URI = uri_of(session, UUID)       # the URI the store lists, used below
```

A session opened without `writing=True` refuses, by name and before sending anything:

```python
with retp.connect(URL, token=TOKEN) as reader:
    try:
        reader.put_objects(SPACE, [feature(UUID, "never sent")])
    except retp.Unsupported as err:
        print(err)
    else:
        raise AssertionError("a read-only session must refuse to write")
```

`push_epc(path, dataspace)` does the same for an EPC package, objects and arrays
together (the arrays go as `DataArray` messages: see [DataArray](data-array.md)).

```python
# doc-example: skip (needs an EPC package on disk, which the test server run does not have)
with retp.connect(URL, token=TOKEN, writing=True) as session:
    report = session.push_epc("model.epc", SPACE)
    print(report["sent"], report["complete"])
```

Errors: `retp.Unsupported` (read-only session, or an object that cannot be written),
`ValueError` (an object without `$type`, an unknown type, no object given),
`retp.PushIncomplete` (the store refused something, or the connection fell: read
`.report`), `retp.ConnectionLost` and `retp.OutcomeUnknown` (the connection fell).

## `GetDataObjects`: `get_object` and `get_objects`

The customer sends URIs; the store answers `GetDataObjectsResponse`, a map from each
URI it could answer to the object (and, for a URI it could not, an error for that
URI). The library asks for the XML form of each object and reads it with the
schemas the wheel carries; what you get is a dictionary.

```text
get_object(uri)   -> (object, notes)
get_objects(uris) -> (objects, errors, notes)

objects: {uri: object dictionary}     errors: {uri: {"kind", "code", "name", "description", "message"}}
notes:   {uri: [text, ...]}           only for the URIs that had something to say
```

`notes` lists what the tolerant reading had to assume (a type read under another
name, a field defaulted). An empty list means a clean reading; check it before you
write an object back.

```python
with retp.connect(URL, token=TOKEN) as session:
    obj, notes = session.get_object(URI)
    print(obj["$type"], obj["Citation"]["Title"], notes)
    assert obj["Citation"]["Title"] == "first version"

    # Several at once; the one the store does not hold is reported, not dropped.
    objects, errors, notes = session.get_objects([URI, MISSING])
    assert URI in objects
    assert MISSING in errors
    for uri, why in errors.items():
        print(uri, why["kind"], why["code"], why["message"])
```

A singular `get_object` of an object that is not there raises `retp.ServerError` (for
example code `11`, `ENOT_FOUND`); `get_objects` never raises for one URI, it fills
`errors`. A server that answers an object in a format other than XML is refused for
that object, by name: `errors[uri]["kind"] == "Unsupported"`. No URI at all is a
`ValueError`.

A large object arrives in `Chunk` messages (the store splits it when it is larger
than the WebSocket allows, ETP v1.2 section 9.3.7, page 201, with a `blobId` that
ties the pieces together); `get_object` joins them for you.

## `DeleteDataObjects`: `delete_objects`

The customer sends URIs; the store answers `DeleteDataObjectsResponse` with the URIs
it deleted. `delete_objects(uris, prune_contained=False)` returns
`(deleted, errors)`: `deleted` maps each URI the store deleted to the URIs it says
went with it, and `errors` the ones it did not delete. `prune_contained=True` asks
the store to drop the contained objects that the deletion would orphan; a store that
refuses answers that URI with its error (`ENOCASCADE_DELETE`, code 4003).

The session must be opened with `writing=True`. Open a transaction around the delete
(see [Transaction](transaction.md)):

```python
with retp.connect(URL, token=TOKEN, writing=True) as session:
    transaction = session.start_transaction([SPACE])
    deleted, errors = session.delete_objects([URI])
    session.commit_transaction(transaction)
    print(deleted, errors)
    assert not errors, errors

    objects, errors, notes = session.get_objects([URI])
    assert URI in errors            # it is gone
```

## A whole dataspace as a package: `download_epc`

`Session.download_epc(dataspace)` reads the objects of a dataspace (and, with
`arrays=True`, their arrays: see [DataArray](data-array.md)) and returns them as an
EPC package in memory: `{"epc": bytes, "objects": int, "arrays": [...], "left_out":
[...], "taken": {...}}`. What could not be taken is named in `left_out`, never
silently missing.

```python
with retp.connect(URL, token=TOKEN, writing=True) as session:
    session.put_objects(SPACE, [feature(UUID, "second version")])
    packed = session.download_epc(SPACE, arrays=False)
    print(packed["objects"], "object(s),", len(packed["epc"]), "bytes")
    assert packed["objects"] >= 1
    assert packed["epc"][:2] == b"PK"        # an EPC is a zip file
```

### To disk: `download_epc(path=...)`

With `path`, the package is written instead of returned: the archive at `path`
(folders created), and each array into the HDF5 file the package names for it,
**beside the archive**. It returns `{"epc", "arrays", "objects", "left_out",
"taken"}`: the paths written (`arrays`, in the order of the package's arrays) and
what the package lacks. A file name that is absolute or climbs out of the archive's
folder raises `retp.LocalError` before anything is written.

```python
import zipfile

with retp.connect(URL, token=TOKEN) as session:
    saved = session.download_epc(SPACE, arrays=False, path="out/space.epc")
    print(saved["epc"], saved["objects"], "object(s)", saved["left_out"])
    assert saved["objects"] >= 1
    assert os.path.exists(saved["epc"])
    assert zipfile.is_zipfile(saved["epc"])
```

## A whole dataspace into a directory: `download`

`Session.download(dataspace, directory, ...)` reads the objects of a dataspace into
**one file per object** (`<type>_<uuid>.<ext>`), by batches (`batch_size=50`), as the
server sent them (`format="xml"` or `"json"`). It is **resumable**: each file is
written under a temporary name and renamed once complete, so the files already there
are its journal, and a call made again goes on where a stopped one stopped, even
after the process died (`overwrite=True` writes them again). A lost connection opens
a new session and asks the batch again; a batch that keeps failing is halved; after
`reconnect` new sessions in a row (0: never) the call raises `retp.ConnectionLost`, or
`retp.LocalError` when a file cannot be written.

It returns `{"listed", "written", "already_there", "failed", "unnamed",
"listing_cut_short", "setbacks", "complete"}`: `failed` maps a URI to its failure,
`setbacks` says in words what the run did to go on. A download that is not complete (a
failed object, a listing cut short) raises `retp.Incomplete`, with that report in `.report`.

```python
with retp.connect(URL, token=TOKEN) as session:
    report = session.download(SPACE, "out/files")
    print(report)
    assert report["complete"], report
    assert report["written"] >= 1
    first = report["written"]

    # Again: what is there is not fetched again.
    again = session.download(SPACE, "out/files")
    assert again["complete"], again
    assert again["written"] == 0 and again["already_there"] == first
```

## Writing over what changed: `expected`, `overwrite`, `conflicts`

ETP has no conditional write: a put replaces whatever is there (section 9.1.1, page
178). A program that reads an object, edits it for an hour and puts it back would
silently erase what someone else wrote in between. `put_objects` and `push_epc` can
check before they write, with the store-managed field `storeLastWrite` of each object
(ETP v1.2 section 3.12.4, page 82), which the store updates at every write. This check
is the library's and not a message of the protocol: it lists the dataspace
(`GetResources` with a `storeLastWriteFilter`, and `GetDeletedResources`: see
[Discovery](discovery.md)) and compares.

- `expected={uri: store_last_write}` says, for each object, **the time of the version
  you took**. Take it from `Session.resources` (`store_last_write`), or from the `taken`
  dictionary of `download_epc`. The keys are the URIs **as the objects you put name
  them**.
- An object the store changed since (its `store_last_write` is later), or deleted, is a
  **conflict**. A push with a conflict and without `overwrite=True` **writes nothing**:
  it stops, the report says why, and `report["conflicts"]` lists
  `{"uri", "taken", "store"}` for each, `store` being the time the store holds, or `None`
  if it deleted the object. The push is `retp.PushIncomplete` and the same list is in
  `error.report["conflicts"]`.
- `overwrite=True` sends them anyway; the conflicts stay in the report, so that you know
  what you replaced. It needs `expected` (it is refused with a `ValueError` otherwise,
  like an empty `expected`).

```python
# doc-example: skip (open-etp-server lists URIs without the `obj_` prefix, so the URI of
# the object you put never equals the URI the store lists, and no conflict can be seen
# there; run it against a store that lists the types as written)
with retp.connect(URL, token=TOKEN, writing=True) as session:
    known = {r["uri"]: r["store_last_write"] for r in session.resources(SPACE)["resources"]}
    # ... someone else writes one of those objects ...
    try:
        report = session.put_objects(SPACE, objects, expected=known)
    except retp.PushIncomplete as err:
        for conflict in err.report["conflicts"]:
            print(conflict["uri"], conflict["taken"], conflict["store"])
        report = session.put_objects(SPACE, objects, expected=known, overwrite=True)
```

The arguments are checked before anything is sent, so a wrong combination is
refused by name on any server:

```python
with retp.connect(URL, token=TOKEN, writing=True) as session:
    for wrong in ({"overwrite": True}, {"expected": {}}):
        try:
            session.put_objects(SPACE, [feature(UUID, "never sent")], **wrong)
        except ValueError as err:
            print("refused before sending:", err)
        else:
            raise AssertionError(f"{wrong} must be refused")
```

## Following a push: `progress`

A push of a big model takes minutes. `progress=callable` is called with one dictionary
for each step, so that a program can show them: `planned` (`islands`, `objects`), then
`sent` (`island`, `of`) after each island that went through, `split` (`island`, `into`)
when an island was cut in two and `setback` (`message`) when the push met a problem it
went round. `read_array` and `put_arrays` take the same keyword (see
[Python bridge](../python.md#headers-error-codes-conflicts-progress)). The callable runs with the Python lock held, for the
duration of the call: keep it short. **A callable that raises is printed once and is not
called again; the operation goes on.**

```python
steps = []
with retp.connect(URL, token=TOKEN, writing=True) as session:
    report = session.put_objects(SPACE, [feature(UUID, "third version")], progress=steps.append)
    assert report["complete"]
print(steps)
assert steps[0]["event"] == "planned", steps
assert {step["event"] for step in steps} <= {"planned", "sent", "split", "setback"}, steps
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
