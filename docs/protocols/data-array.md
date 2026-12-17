# DataArray (protocol 9)

An EnergyML object does not contain its big numbers (the points of a surface, the
values of a property): it **names arrays** stored beside it, by a path inside a
resource (in an EPC package, a path in an HDF5 file). DataArray reads and writes
those arrays over ETP, whole or one block (a *subarray*) at a time.

Both sides are bridged. **Reading**: `array_metadata` and `read_array`.
**Writing**: `put_arrays` (whole arrays), and, for an array too big to send at once,
`declare_array` then `put_subarray` (a block at a time). `push_epc` also sends the
arrays of an EPC package (see [Store](store.md)).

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
| `PutDataArrays` | 4 | customer | `Session.put_arrays(uri, arrays)` | 13.3.5, p. 297 |
| `PutDataArraysResponse` | 10 | store, multipart | the `(done, errors)` of `put_arrays` | 13.3.6, p. 298 |
| `PutUninitializedDataArrays` | 9 | customer | `Session.declare_array(uri, path, dimensions, dtype)` | 13.3.9, p. 300 |
| `PutUninitializedDataArraysResponse` | 12 | store, multipart | consumed by `declare_array`: it raises if the store refused | 13.3.10, p. 300 |
| `PutDataSubarrays` | 5 | customer | `Session.put_subarray(uri, path, start, values)` | 13.3.7, p. 298 |
| `PutDataSubarraysResponse` | 11 | store, multipart | consumed by `put_subarray`: it raises if the store refused | 13.3.8, p. 299 |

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

## `PutDataArrays`: `put_arrays`

Needs a session opened with `writing=True`. `put_arrays(uri, arrays, one_by_one=False)`
takes the URI of the object that names the arrays and a dictionary from each array's
**path** to a numpy array, whose **shape is the array's dimensions**. It returns
`(done, errors)`, keyed by path like `array_metadata`: every path you asked for is in
one of the two.

```text
done:   [path, ...]
errors: {path: {"kind", "code", "message"}}
```

The arrays go together, as many per message as the session's negotiated size
allows; one too big for a message is declared and sent block by block by the
library. `one_by_one=True` sends each in a message of its own. An array whose values
do not fill its dimensions never leaves (`errors[path]["kind"]` is `"ValueError"`).

The dtype is one the wire has: `float64`, `float32`, `int64`, `int32`, `int16`,
`int8`, `uint64`, `uint32`, `uint16`, `uint8` or `bool`. Numpy does not convert
silently: another dtype raises `TypeError`, and a string array is not carried.

## `PutUninitializedDataArrays` and `PutDataSubarrays`: `declare_array`, `put_subarray`

For an array too big to hold or to send whole, say first what it is, then send it
by blocks:

- `declare_array(uri, path, dimensions, dtype, preferred=None)` sends
  `PutUninitializedDataArrays`: the shape and the type, no value. `dtype` is a numpy
  dtype, type or name; `preferred` the block size you intend to write.
- `put_subarray(uri, path, start, values, declared=None)` sends `PutDataSubarrays`:
  `values` is the block (its shape is the block's), `start` where it begins, one
  entry per dimension. With `declared` (the array's dimensions), a block that goes
  outside the array is refused before it leaves, as a `ValueError`.

Both raise on a refusal (`retp.ServerError`), and `retp.NotSent` when the store has
no DataArray protocol.

### Errors of the writes

| Exception | When |
|---|---|
| `retp.Unsupported` | the session was opened without `writing=True` |
| an entry of `errors` | `put_arrays`: the store refused that array (`kind` names the exception class), or its values do not fill its dimensions (`"ValueError"`) |
| `retp.ServerError` | `declare_array` or `put_subarray`: the store refused (for example `5` `EINVALID_ARGUMENT`, `11` `ENOT_FOUND` for an unknown object) |
| `TypeError` | a dtype the wire does not have |
| `ValueError` | `put_subarray`: a block outside `declared`, or `start` of the wrong length |
| `retp.NotSent` | the store has no DataArray protocol |

## Examples

The examples write the object and the arrays they then read back.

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

The reading calls, on an object that names an array (a point set, a grid). The
real round trip, with arrays this page writes, is in the next section.

```python
# doc-example: skip (a fragment: it needs an object that names an array, which
# the object written above does not; the next section writes and reads one)
with retp.connect(URL, token=TOKEN) as session:
    obj, notes = session.get_object(uri)             # the object names the path
    path = "/RESQML/.../points"                      # taken from the object

    found, errors = session.array_metadata(uri, [path])          # GetDataArrayMetadata
    print(found[0]["dimensions"], found[0]["logical"])

    values, dimensions = session.read_array(uri, path)           # GetDataArrays
    points = values.reshape(dimensions)

    block, dims = session.read_array(uri, path, start=[0, 0], count=[10, 3])  # GetDataSubarrays
```

### Writing arrays, then reading them back

Where an array goes depends on the store. A RESQML 2.0.1 array belongs to an
`EpcExternalPartReference` (the "HDF proxy" the objects name their arrays through):
open-etp-server answers `5` `EINVALID_ARGUMENT` ("RESQML 2.0.1 arrays are put at
their EpcExternalPartReference") to an array put at any other object. So the example
first writes one. The store lists an object under its own spelling of the type
(open-etp-server drops `obj_`), so the URI is asked of the store, not built.

```python
import numpy as np

PROXY = "00000000-0000-4000-8000-0000000000a2"


def proxy(uuid):
    """The EpcExternalPartReference an array of a RESQML 2.0.1 object is put at."""
    return {
        "$type": "eml20.obj_EpcExternalPartReference",
        "uuid": uuid,
        "schemaVersion": "2.0",
        "Citation": {
            "$type": "eml20.Citation",
            "Title": "the arrays of the docs",
            "Originator": "retp docs",
            "Creation": "2026-01-01T00:00:00Z",
            "Format": "retp docs",
        },
        "MimeType": "application/x-hdf5",
    }


def uri_of(session, uuid):
    """The URI the store lists for an object (see the Store page)."""
    for resource in session.resources(SPACE)["resources"]:
        if uuid in resource["uri"]:
            return resource["uri"]
    raise LookupError(uuid)


POINTS = f"/RESQML/{UUID}/points"
COUNTS = f"/RESQML/{UUID}/counts"
points = np.arange(12, dtype="float64").reshape(4, 3)
counts = np.array([3, 1, 4, 1, 5], dtype="int32")

with retp.connect(URL, token=TOKEN, writing=True) as session:
    session.put_objects(SPACE, [proxy(PROXY)])
    uri = uri_of(session, PROXY)
    done, errors = session.put_arrays(uri, {POINTS: points, COUNTS: counts})   # PutDataArrays
    print("written:", done, "refused:", errors)
    assert not errors, errors
    assert sorted(done) == sorted([POINTS, COUNTS])

    found, errors = session.array_metadata(uri, [POINTS])                      # GetDataArrayMetadata
    assert not errors, errors
    assert found[0]["dimensions"] == [4, 3], found[0]

    values, dimensions = session.read_array(uri, POINTS)                       # GetDataArrays
    assert dimensions == [4, 3]
    assert np.array_equal(values.reshape(dimensions), points)
    values, dimensions = session.read_array(uri, COUNTS)
    assert np.array_equal(values, counts)
```

The same array written by blocks: declare it, send two blocks, read it whole.

```python
BIG = f"/RESQML/{UUID}/by-blocks"
with retp.connect(URL, token=TOKEN, writing=True) as session:
    uri = uri_of(session, PROXY)
    session.declare_array(uri, BIG, [4, 3], "float64", preferred=[2, 3])       # PutUninitializedDataArrays
    session.put_subarray(uri, BIG, [0, 0], points[:2], declared=[4, 3])        # PutDataSubarrays
    session.put_subarray(uri, BIG, [2, 0], points[2:], declared=[4, 3])

    values, dimensions = session.read_array(uri, BIG)
    assert dimensions == [4, 3]
    assert np.array_equal(values.reshape(dimensions), points)

    # A block outside the declared array is refused before it leaves.
    try:
        session.put_subarray(uri, BIG, [3, 0], points[:2], declared=[4, 3])
    except ValueError as err:
        print("refused before sending:", err)
    else:
        raise AssertionError("a block outside the array must be refused")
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
    session.delete_objects([URI, uri_of(session, PROXY)])
    session.commit_transaction(transaction)
    deleted, errors = session.delete_dataspaces([SPACE])
    print(deleted, errors)
```
