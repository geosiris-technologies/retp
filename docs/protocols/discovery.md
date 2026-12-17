# Discovery (protocol 3)

Discovery answers "what is in this dataspace, and what is it linked to?". The data
of a store is a **graph**: each data object is a node, each reference from one object
to another is an edge. Discovery starts from a dataspace or an object (the
*context*), walks the graph in one direction for a number of steps, and returns the
nodes (the **resources**) and, if asked, the edges.

Specification: ETP v1.2, chapter 8 (page 154); the graph model is in section 8.1.1
(page 155), the message sequences in section 8.2.1 (page 160).

## The messages

| Message | Id | Sent by | In Python | Spec |
|---|---|---|---|---|
| `GetResources` | 1 | customer | `Session.resources(...)` | 8.3.1, p. 170 |
| `GetResourcesResponse` | 4 | store, multipart | the `"resources"` list of the answer | 8.3.2, p. 172 |
| `GetResourcesEdgesResponse` | 7 | store, multipart | the `"edges"` list, with `edges=True` | 8.3.3, p. 173 |
| `GetDeletedResources` | 5 | customer | `Session.changes_since(...)`, with a `GetResources` of its own | 8.3.4, p. 174 |
| `GetDeletedResourcesResponse` | 6 | store, multipart | the `"deleted"` list of `changes_since` | 8.3.5, p. 175 |

## Setting up

The examples need a dataspace with two objects in it, so the first block writes them
(a session opened with `writing=True`; see [Store](store.md) and [Dataspace](dataspace.md)
for those calls). The objects are the small RESQML 2.0.1 object that every page of
this chapter uses.

```python
import os
import retp

URL = os.environ["RETP_DOC_URL"]
TOKEN = os.environ.get("RETP_DOC_TOKEN")
SPACE = "docs-discovery"
TYPE = "resqml20.obj_GeneticBoundaryFeature"
FIRST = "00000000-0000-4000-8000-0000000000d1"
SECOND = "00000000-0000-4000-8000-0000000000d2"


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
    report = session.put_objects(SPACE, [feature(FIRST, "first"), feature(SECOND, "second")])
    assert report["complete"]
```

## `GetResources`: `Session.resources`

The customer names a starting point and how to walk from it:

| Keyword | `GetResources` field | Meaning |
|---|---|---|
| first argument | `context.uri` | a dataspace path (`"demo"`) or URI, or the URI of an object |
| `depth` | `context.depth` | how many steps of the graph to walk, at least 1 (default 1) |
| `scope` | `scope` | which way: `"self"`, `"sources"` (objects that reference the start), `"targets"` (objects the start references), `"sourcesOrSelf"` or `"targetsOrSelf"`. Default `"targets"`, which from a dataspace is the objects it holds |
| `types` | `context.dataObjectTypes` | keep only these qualified types, for example `["resqml20.obj_GeneticBoundaryFeature"]` |
| `edges` | `includeEdges` | also return the relationships between the resources |
| `count` | `countObjects` | also count, for each resource, its sources and targets |
| `active_status` | `activeStatusFilter` | keep only the resources whose status is `"active"` or `"inactive"` (nothing: both) |

The call sends one `GetResources`, reads every `GetResourcesResponse` (and
`GetResourcesEdgesResponse`) message of the answer, and returns one dictionary:

```text
{"resources": [Resource, ...], "edges": [Edge, ...]}

Resource = {"uri", "name", "source_count", "target_count",
            "last_changed", "store_last_write", "store_created",
            "alternate_uris", "active_status", "custom_data", "notes"}
Edge     = {"source_uri", "target_uri", "relationship_kind"}
```

`source_count` and `target_count` are `None` unless `count=True`; `edges` is empty
unless `edges=True`. The four last fields of a resource are always there:
`alternate_uris` (other URIs of the same object, a list), `active_status` (`"active"` or
`"inactive"`, a store-managed field: see section 3.12.4, page 82), `custom_data` (the free key and value pairs of
the resource) and `notes` (what the library had to assume when it read the record, a
list of text; empty when nothing). The timestamps are integers in the unit the server sent them in
(microseconds since the epoch).

```python
with retp.connect(URL, token=TOKEN) as session:
    listed = session.resources(SPACE)               # a path, or a URI
    for resource in listed["resources"]:
        print(resource["uri"], resource["name"])
    uris = [resource["uri"] for resource in listed["resources"]]
    # The store may list more than you wrote (open-etp-server adds objects of its own)
    # and may name the type differently: look for the uuids you wrote.
    assert any(FIRST in uri for uri in uris)
    assert any(SECOND in uri for uri in uris)
```

Narrowing by type, counting and asking for the edges (two objects that do not
reference each other have no edge between them, so `edges` is empty here):

```python
with retp.connect(URL, token=TOKEN) as session:
    listed = session.resources(
        SPACE,
        depth=1,
        scope="targets",
        types=[TYPE],
        edges=True,
        count=True,
    )
    for resource in listed["resources"]:
        print(resource["name"], resource["source_count"], resource["target_count"])
    for edge in listed["edges"]:
        print(edge["source_uri"], "->", edge["target_uri"], edge["relationship_kind"])
```

Starting from one object instead of the dataspace gives its neighbours: with
`scope="sources"` the objects that reference it, with `scope="targets"` the objects
it references.

```python
with retp.connect(URL, token=TOKEN) as session:
    uri = uri_of(session, FIRST)
    around = session.resources(uri, scope="targetsOrSelf", depth=2)
    assert uri in [resource["uri"] for resource in around["resources"]]
```

Each resource carries its status and its other fields, and the status can be a filter:

```python
with retp.connect(URL, token=TOKEN) as session:
    for resource in session.resources(SPACE)["resources"]:
        assert resource["active_status"] in ("active", "inactive"), resource
        assert isinstance(resource["alternate_uris"], list)
        assert isinstance(resource["custom_data"], dict)
        assert isinstance(resource["notes"], list)
    try:
        active = session.resources(SPACE, active_status="active")["resources"]
    except retp.ServerError as err:
        # a store that does not filter on the status may refuse the request
        print("no status filter:", err.code, err.name, err)
    else:
        assert all(resource["active_status"] == "active" for resource in active)
        print(len(active), "active resource(s)")
```

### Errors

| Exception | When |
|---|---|
| `ValueError` | `depth` is below 1, or `scope` is not one of the five names (refused before sending) |
| `retp.ServerError` | the store answered `ProtocolException` (for example `9` `EINVALID_URI` for a malformed URI, `11` `ENOT_FOUND` for a context that does not exist) |
| `retp.Incomplete` | the store cut the answer short with an error: what arrived is in `.report["resources"]`, the error in `.report["ended_by"]` |

```python
with retp.connect(URL, token=TOKEN) as session:
    try:
        session.resources(SPACE, depth=0)
    except ValueError as err:
        print("refused before sending:", err)
    else:
        raise AssertionError("a depth of 0 must be refused")
```

## `GetDeletedResources`: `Session.changes_since`

`GetDeletedResources` lists the objects deleted from a dataspace after a given time
(section 8.3.4, page 174: the store keeps a *tombstone* of each deletion for the
`ChangeRetentionPeriod` capability, section 8.2.1.2, page 164), for a customer that
mirrors a store. A customer that wants to know **what changed** needs the other half
too: the objects written since. `Session.changes_since(dataspace, since, *, types=None)`
asks both and returns one dictionary:

```text
{"written": [Resource, ...],                       # GetResources with storeLastWriteFilter
 "deleted": [{"uri", "deleted_time", "custom_data", "notes"}, ...]}   # GetDeletedResources
```

`since` is a time in **microseconds since the epoch, on the store's clock**, and the
comparison is **strict**: what changed *after* `since` (section 3.12.8, page 86). Take
it from what the store told you, never from your own clock: the `store_last_write` of
the last resource you saw, or `session.negotiated["server_time"]` (see [Core](core.md)).
A `since` older than `session.negotiated["earliest_retained_change"]` may miss deletions
the store has forgotten. `types` keeps the qualified types you name.

```python
with retp.connect(URL, token=TOKEN) as session:
    try:
        changes = session.changes_since(SPACE, 0)
    except (retp.NotSent, retp.ServerError) as err:
        # A store may not offer GetDeletedResources, or refuse a filter it does not know.
        print("no change detection here:", type(err).__name__, err)
    else:
        written = [resource["uri"] for resource in changes["written"]]
        assert any(FIRST in uri for uri in written), written
        assert any(SECOND in uri for uri in written), written
        for gone in changes["deleted"]:
            print(gone["uri"], gone["deleted_time"])
```

## Cleaning up

```python
with retp.connect(URL, token=TOKEN, writing=True) as session:
    transaction = session.start_transaction([SPACE])
    session.delete_objects([uri_of(session, FIRST), uri_of(session, SECOND)])
    session.commit_transaction(transaction)
    deleted, errors = session.delete_dataspaces([SPACE])
    print(deleted, errors)
```
