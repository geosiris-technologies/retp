# SupportedTypes (protocol 25)

SupportedTypes answers "what kinds of data object does this dataspace hold, and how
many of each?" without listing the objects. It is the cheap way to size a dataspace
or to decide what to ask next: a list of qualified types (`resqml20.obj_Grid2dRepresentation`),
each with a count.

Like [Discovery](discovery.md) it starts from a context (a dataspace, or an object)
and walks the graph of references in one direction, but it returns **types**, not
resources.

Specification: ETP v1.2, chapter 22 (page 403); the graph model is in section 22.1.1
(page 403), the message sequence in section 22.2.1 (page 404) and the general
requirements in section 22.2.2 (page 405).

## The messages

| Message | Id | Sent by | In Python | Spec |
|---|---|---|---|---|
| `GetSupportedTypes` | 1 | customer | `Session.supported_types(...)` | 22.3.1, p. 407 |
| `GetSupportedTypesResponse` | 2 | store, multipart | the list `supported_types` returns | 22.3.2, p. 409 |

## `GetSupportedTypes`: `supported_types`

```text
supported_types(dataspace="", *, scope="targets", count=False, empty=False)
```

| Keyword | `GetSupportedTypes` field | Meaning |
|---|---|---|
| first argument | `uri` | a dataspace path or URI, or the URI of an object |
| `scope` | `scope` | `"targets"` (the types the context references; from a dataspace, the types it holds) or `"sources"` (the types that reference it). Only these two: the specification allows no other (section 22.3.1, page 407) |
| `count` | `countObjects` | also count the objects of each type |
| `empty` | `returnEmptyTypes` | also list the types the store supports and holds none of |

The answer is a list, one dictionary per type:

```text
[{"data_object_type": "resqml20.obj_GeneticBoundaryFeature",
  "object_count": 2,              # None unless count=True
  "relationship_kind": "Primary"}, ...]
```

A list that the store cut short with an error raises `retp.Incomplete`, with what arrived
in `.report["types"]` and the error in `.report["ended_by"]`; it is never returned as if it
were complete.

### Errors

| Exception | When |
|---|---|
| `retp.NotSent` | `scope` is any name but `targets` and `sources`: the library refuses before sending, since the store would |
| `retp.NotSent` | the store offers no SupportedTypes protocol |
| `retp.ServerError` | the store answered `ProtocolException` (for example `9` `EINVALID_URI`, `11` `ENOT_FOUND`) |
| `retp.Incomplete` | the store cut the list short with an error (`.report["ended_by"]`) |

## Examples

```python
import os
import retp

URL = os.environ["RETP_DOC_URL"]
TOKEN = os.environ.get("RETP_DOC_TOKEN")
SPACE = "docs-supported-types"
TYPE = "resqml20.obj_GeneticBoundaryFeature"
UUIDS = ["00000000-0000-4000-8000-0000000000d3", "00000000-0000-4000-8000-0000000000d4"]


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
    report = session.put_objects(
        SPACE, [feature(uuid, f"object {rank}") for rank, uuid in enumerate(UUIDS)]
    )
    assert report["complete"]
```

What the dataspace holds, counted:

```python
with retp.connect(URL, token=TOKEN) as session:
    try:
        kinds = session.supported_types(SPACE, count=True)
    except retp.NotSent as err:
        print("this server offers no SupportedTypes:", err)
    else:
        for kind in kinds:
            print(kind["data_object_type"], kind["object_count"], kind["relationship_kind"])
        # The store may list more than you wrote (open-etp-server adds objects of its
        # own) and may drop `obj_` from the type: look for the type you wrote.
        held = {kind["data_object_type"].replace(".obj_", "."): kind["object_count"] for kind in kinds}
        assert held.get(TYPE.replace(".obj_", ".")) == 2, held
```

With `empty=True` the types that the store supports and the dataspace holds none of
are listed too, so the answer is the store's whole vocabulary:

```python
with retp.connect(URL, token=TOKEN) as session:
    try:
        everything = session.supported_types(SPACE, count=True, empty=True)
    except retp.NotSent as err:
        print("this server offers no SupportedTypes:", err)
    else:
        print(len(everything), "types, of which",
              sum(1 for kind in everything if kind["object_count"]), "are held")
```

A scope the protocol does not have is refused before anything is sent:

```python
with retp.connect(URL, token=TOKEN) as session:
    try:
        session.supported_types(SPACE, scope="self")
    except retp.NotSent as err:
        print("refused before sending:", err)
    else:
        raise AssertionError("SupportedTypes takes targets or sources only")
```

## Cleaning up

```python
with retp.connect(URL, token=TOKEN, writing=True) as session:
    transaction = session.start_transaction([SPACE])
    session.delete_objects([uri_of(session, uuid) for uuid in UUIDS])
    session.commit_transaction(transaction)
    deleted, errors = session.delete_dataspaces([SPACE])
    print(deleted, errors)
```
