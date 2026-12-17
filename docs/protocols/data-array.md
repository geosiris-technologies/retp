# DataArray (protocol 9), reading

An EnergyML object does not contain its big numbers (the points of a surface, the
values of a property): it **names arrays** stored beside it, by a path inside a
resource (in an EPC package, a path in an HDF5 file). DataArray reads and writes
those arrays over ETP, whole or one block (a *subarray*) at a time.

Only the **reading** side is bridged: `array_metadata` and `read_array`. The
writing messages have no Python call of their own (`push_epc` does send the arrays
of an EPC package; see [Store](store.md)); they are listed on the
[index](README.md).

Specification: ETP v1.2, chapter 13 (page 287); the message sequences are in section
13.2.1 (page 288) and the general requirements in section 13.2.2 (page 290).

## The messages

| Message | Id | Sent by | In Python | Spec |
|---|---|---|---|---|
| `GetDataArrayMetadata` | 6 | customer | `Session.array_metadata(uri, paths)` | 13.3.11, p. 301 |
| `GetDataArrayMetadataResponse` | 7 | store, multipart | the answer of `array_metadata` | 13.3.12, p. 302 |
| `GetDataArrays` | 2 | customer | `Session.read_array(uri, path)` | 13.3.1, p. 294 |
| `GetDataArraysResponse` | 1 | store, multipart | the numpy array `read_array` returns | 13.3.2, p. 295 |
| `GetDataSubarrays` | 3 | customer | `Session.read_array(uri, path, start=..., count=...)` | 13.3.3, p. 296 |
| `GetDataSubarraysResponse` | 8 | store, multipart | the numpy array `read_array` returns | 13.3.4, p. 296 |
| `PutDataArrays`, `PutDataSubarrays`, `PutUninitializedDataArrays` and their responses | 4, 5, 9 and 10, 11, 12 | customer, store | not bridged yet | 13.3.5 to 13.3.10, p. 297 to 300 |

## Naming an array

An array is identified by **the URI of the object that names it** and **the path of
the array** (`PathInHdfFile` in RESQML 2.0.1, `PathInExternalFile` in 2.2): take the
path from the object, never guess it.

## `GetDataArrayMetadata`: `array_metadata`

Before reading a large array, ask its shape and types. `array_metadata(uri, paths)`
returns `(found, errors)`: one record per path the store knows and, for each it does
not, an entry of `errors` keyed by the path.

```text
found:  [{"path", "dimensions", "logical", "transport", "preferred_subarray_dimensions"}, ...]
errors: {path: {"kind", "code", "name", "description", "message"}}
```

- `dimensions`: the size of each dimension, `[16, 3]` for sixteen points of x, y, z.
- `logical`: the type the values mean (`"arrayOfFloat32LE"`, `"arrayOfDouble"`, as
  the ETP schema spells them) and `transport`: the type they travel as. A store may
  name a logical type its transport cannot carry; `read_array` then reads what the
  transport means.
- `preferred_subarray_dimensions`: the block size the store reads best, a hint for
  reading by blocks.

## `GetDataArrays` and `GetDataSubarrays`: `read_array`

`read_array(uri, path)` sends `GetDataArrays` and returns `(values, dimensions)`:
`values` is a **flat, row-major** numpy array, **copied** out of the Rust buffer, in
the array's logical type (`float64`, `int32`, `uint8`...); `dimensions` is its shape.

```python
# doc-example: skip (a fragment: it uses the names of the example further down)
values, dimensions = session.read_array(uri, path)
points = values.reshape(dimensions)                 # now [rows, 3]
```

With `start` and `count` (both, one entry per dimension) it sends `GetDataSubarrays`
and returns just that block, flat too, and the block's own dimensions:

```python
# doc-example: skip (a fragment: it uses the names of the example further down)
block, dims = session.read_array(uri, path, start=[0, 0], count=[10, 3])
```

A big array comes in several `GetDataArraysResponse` messages when it does not fit
one WebSocket message; the library joins them. String arrays, and bytes of a type
without a fixed element size, are refused by name (`retp.Unsupported`): they are
never returned as an empty array.

### Errors

| Exception | When |
|---|---|
| `retp.ServerError` | the store has no such array, or no such object (`11` `ENOT_FOUND`), or refused the request (`5` `EINVALID_ARGUMENT`: a block outside the array) |
| `retp.Unsupported` | a string array, or a type with no fixed size |
| `ValueError` | `start` and `count` have different lengths, or no path is given |
| `retp.NotSent` | the store has no DataArray protocol |

## Examples

A run needs an array in the store. The test server holds none and the bridge cannot
write one (writing arrays from numpy is not bridged yet), so the happy path is shown
in a block that is not run, and what is run is the error path against an object that
has no array.

```python
import os
import retp

URL = os.environ["RETP_DOC_URL"]
TOKEN = os.environ.get("RETP_DOC_TOKEN")
SPACE = "docs-data-array"
TYPE = "resqml20.obj_GeneticBoundaryFeature"
UUID = "00000000-0000-4000-8000-0000000000a1"
URI = retp.uri(SPACE, TYPE, UUID)
NO_SUCH_ARRAY = "/RESQML/00000000-0000-4000-8000-0000000000a1/no-such-array"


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
    session.put_objects(SPACE, [feature(UUID, "an object with no array")])
```

The happy path, on an object that names an array (a point set, a grid):

```python
# doc-example: skip (needs an object that names an array and the array in the
# store; the test server holds none, and writing arrays from numpy is not bridged)
with retp.connect(URL, token=TOKEN) as session:
    obj, notes = session.get_object(uri)             # the object names the path
    path = "/RESQML/.../points"                      # taken from the object

    found, errors = session.array_metadata(uri, [path])          # GetDataArrayMetadata
    print(found[0]["dimensions"], found[0]["logical"])

    values, dimensions = session.read_array(uri, path)           # GetDataArrays
    points = values.reshape(dimensions)

    block, dims = session.read_array(uri, path, start=[0, 0], count=[10, 3])  # GetDataSubarrays
```

An array that is not there. `array_metadata` answers for each path; a store may also
refuse the whole request, which raises:

```python
with retp.connect(URL, token=TOKEN) as session:
    try:
        found, errors = session.array_metadata(URI, [NO_SUCH_ARRAY])
    except retp.NotSent as err:
        print("this server offers no DataArray protocol:", err)
    except retp.ServerError as err:
        print("the whole request was refused:", err.code, err)
    else:
        assert not found
        for path, why in errors.items():
            print(path, why["kind"], why["code"], why["message"])
```

`read_array` of the same array raises, as a singular call:

```python
with retp.connect(URL, token=TOKEN) as session:
    try:
        session.read_array(URI, NO_SUCH_ARRAY)
    except retp.RetpError as err:
        print(type(err).__name__, getattr(err, "code", None), err)
    else:
        raise AssertionError("an array nobody wrote cannot be read")

    # start and count must have one entry per dimension, and the same number of each.
    try:
        session.read_array(URI, NO_SUCH_ARRAY, start=[0, 0], count=[1])
    except ValueError as err:
        print("refused before sending:", err)
    else:
        raise AssertionError("start and count of different lengths must be refused")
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
