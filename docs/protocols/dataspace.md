# Dataspace (protocol 24)

A **dataspace** is a named container of data objects inside a store, like a folder:
it groups the objects of a project, a well or a model, and it is the unit that you
list, create and delete. The URI of a dataspace is `eml:///dataspace('name')`, and a
name may have a path (`"carl/teapot"`). In every call of the bridge a dataspace is
given either as its **path** (`"demo"`) or as its **URI**; the empty string is the
store's default dataspace.

Specification: ETP v1.2, chapter 21 (page 393); the message sequence is in section
21.2.1 (page 394) and the general requirements in section 21.2.2 (page 395).

## The messages

| Message | Id | Sent by | In Python | Spec |
|---|---|---|---|---|
| `GetDataspaces` | 1 | customer | `Session.dataspaces()` | 21.3.1, p. 398 |
| `GetDataspacesResponse` | 2 | store, multipart | the list `dataspaces()` returns | 21.3.2, p. 399 |
| `PutDataspaces` | 3 | customer | `Session.put_dataspaces(dataspaces, custom_data=None)` | 21.3.3, p. 399 |
| `PutDataspacesResponse` | 6 | store, multipart | `put_dataspaces` returns `(created, errors)` | 21.3.4, p. 400 |
| `DeleteDataspaces` | 4 | customer | `Session.delete_dataspaces(dataspaces)` | 21.3.5, p. 401 |
| `DeleteDataspacesResponse` | 5 | store, multipart | `delete_dataspaces` returns `(deleted, errors)` | 21.3.6, p. 402 |

`GetDataspaces` has an optional `storeLastWriteFilter` (only the dataspaces written
after a time); `dataspaces()` does not expose it.

## `GetDataspaces`: `dataspaces`

`dataspaces()` returns the list of dataspaces the store shows to this session, one
dictionary each:

```text
{"uri": "eml:///dataspace('demo')", "path": "demo",
 "store_last_write": 1766000000000000,   # integers, in the unit the server sent
 "store_created": 1766000000000000,      # (microseconds since the epoch in ETP 1.2)
 "custom_data": {...},                   # the store's own properties, as plain values
 "notes": [...]}                         # what could not be turned into a plain value
```

`custom_data` holds what the store attached (an OSDU store puts `owners`, `viewers`,
`legaltags` there, as lists of strings). A value of a kind the bridge does not turn
into a plain Python value is not turned into something else: its key is named in
`notes`. A list that the store cut short with an error raises `retp.Incomplete`, with
what arrived in `.report["dataspaces"]` and the error in `.report["ended_by"]`; it is not
returned as if it were complete.

## `PutDataspaces`: `put_dataspaces`

`put_dataspaces(dataspaces, *, custom_data=None)` creates dataspaces (or updates
them: it is an upsert). It writes, so the session must be opened with
`writing=True` (a read-only session raises `retp.Unsupported`). The answer is per
dataspace: `created` lists the ones the store took, in the order given, and `errors`
maps the ones it did not take to `{"kind", "code", "name", "description", "message"}`.

`custom_data` is sent with each dataspace. A list of strings goes as that list; a
string is read as the command line's `--custom KEY=VALUE` reads it (a text with a
comma is a list of strings, any other text one string); any other value is
refused (`ValueError`).

```python
import os
import retp

URL = os.environ["RETP_DOC_URL"]
TOKEN = os.environ.get("RETP_DOC_TOKEN")
FIRST = "docs-dataspace-one"
SECOND = "docs-dataspace-two"

with retp.connect(URL, token=TOKEN, writing=True) as session:
    created, errors = session.put_dataspaces([FIRST, SECOND])
    print("created:", created)
    print("refused:", errors)
    assert not errors
    assert len(created) == 2
```

An OSDU store reads its access control lists and legal tags from `custom_data`
(some deployments also want `otherRelevantDataCountries`); the test server of this
chapter wants none.

```python
# doc-example: skip (an OSDU deployment: its ACL groups and legal tags are
# those of your data partition, and the test server asks for none)
with retp.connect(URL, token=TOKEN, writing=True) as session:
    created, errors = session.put_dataspaces(
        ["demo", "carl/teapot"],
        custom_data={
            "owners": ["data.default.owners@example.org"],
            "viewers": ["data.default.viewers@example.org"],
            "legaltags": ["opendes-public-usa-dataset-1"],
            "otherRelevantDataCountries": ["US"],
        },
    )
```

## Listing them

```python
with retp.connect(URL, token=TOKEN) as session:
    spaces = session.dataspaces()                       # GetDataspaces
    for space in spaces:
        print(space["path"] or "(default)", space["uri"], space["custom_data"])
    # A store may add a suffix to the path (open-etp-server lists "name/default"):
    # the URIs that put_dataspaces returned are what to look for.
    uris = [space["uri"] for space in spaces]
    assert all(uri in uris for uri in created)
```

## `DeleteDataspaces`: `delete_dataspaces`

`delete_dataspaces(dataspaces)` deletes dataspaces. What a store does with the objects
of a dataspace that is not empty is its own rule (it may refuse, and then the
dataspace is in `errors`): delete the objects first, as the other pages of this
chapter do. It returns
`(deleted, errors)`, per dataspace like `put_dataspaces`. It writes, so the session
must be opened with `writing=True`.

```python
with retp.connect(URL, token=TOKEN, writing=True) as session:
    deleted, errors = session.delete_dataspaces([FIRST, SECOND])
    print("deleted:", deleted)
    print("refused:", errors)
    assert not errors

    uris = [space["uri"] for space in session.dataspaces()]
    assert not any(uri in uris for uri in created)
```

### Errors

| Exception | When |
|---|---|
| `retp.Unsupported` | the session was opened without `writing=True` and you asked to put or delete |
| `ValueError` | a `custom_data` value of a kind the bridge does not carry, or no dataspace given |
| `retp.ServerError` | the store answered `ProtocolException` for the whole request (for example `6` `EREQUEST_DENIED`, `27` `EAUTHORIZATION_REQUIRED`) |
| `retp.Incomplete` | the store cut a listing short with an error (`.report["ended_by"]`) |
| an entry of `errors` | the store refused one dataspace: `kind` names the exception class the same failure raises |

```python
with retp.connect(URL, token=TOKEN) as reader:
    try:
        reader.put_dataspaces(["docs-dataspace-refused"])
    except retp.Unsupported as err:
        print(err)
    else:
        raise AssertionError("a read-only session must refuse to create a dataspace")

# A dataspace that does not exist is an entry of `errors`, or counts as deleted,
# according to the store: the call answers for each dataspace, and does not raise.
with retp.connect(URL, token=TOKEN, writing=True) as session:
    deleted, errors = session.delete_dataspaces(["docs-dataspace-never-created"])
    print(deleted, errors)
```
