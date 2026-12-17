# retp (Python)

An [ETP v1.2](https://www.energistics.org/) client for Python, over the Rust
`retp` stack: open a session with an ETP server (or the Reservoir DDMS REST
API), list its dataspaces, resources and supported types, read, write and
delete EnergyML objects, create and delete dataspaces, hold transactions, read
data arrays and channel values into Python, subscribe to notifications, take
a dataspace as an EPC, and push an EPC package to one.

```python
import retp

with retp.connect("wss://etp.example.org/", token=token) as session:
    for space in session.dataspaces():
        print(space["path"], space["uri"])

    listed = session.resources("demo")
    objects, errors, notes = session.get_objects([r["uri"] for r in listed["resources"]])

    values, dimensions = session.read_array(uri, "/RESQML/.../points")
    points = values.reshape(dimensions)
```

**Pushing a package.** `session.push_epc(path, dataspace)` sends the objects and
arrays of an EPC in islands of short transactions, planned in Rust; the session
must be opened with `writing=True`. A push that did not go through raises
`retp.PushIncomplete`, whose `report["stop"]` says why it stopped in a form a
program can act on. A push that may be interrupted can start again:
`journal`, `skip_present`, `split`, `reconnect` and `resume_session`.
`retp.plan_push(path, dataspace)` says what a push would send, with no session.

```python
with retp.connect(url, token=token, writing=True) as session:
    report = session.push_epc("model.epc", "demo", journal="model.push.jsonl", reconnect=3)
```

**One thread at a time.** A session handles one request at a time: another
thread that calls it meanwhile gets `retp.SessionBusy`, and nothing is sent.

**Typed.** The package ships `.pyi` stubs and `py.typed`: editors and type checkers
know every method of `Session`, its keywords and the shape of what it returns.

**It is only a bridge.** Every operation is a call into the Rust library
(`retp-client`, `energyml-etp-store`); the Python layer converts arguments and
results and carries no feature the Rust library does not have. What Python
needs and Rust lacks is added in Rust first.

**Objects are dictionaries**, in the EnergyML JSON encoding: every node carries
its `$type`. No generated classes. This is the same convention as
`energyml-rust`'s Python bridge (`energyml.rust`), so an object read here can be
put there, and the other way round.

**Arrays are numpy arrays**, copied out of the Rust buffer, flat and row-major,
with the dimensions beside them.

**A failure is named.** Exceptions derive from `retp.RetpError` and tell apart
what a caller does differently: reconnect (`ConnectionLost`), log in again
(`AuthorizationNeeded`), check before retrying a write (`OutcomeUnknown`), give
up on a feature (`Unsupported`). A call never returns an empty result to mean
"not supported".

**No credential is stored**: the token, or the password and client secret of a
login, is handed to the Rust client and is in no `repr`, no attribute and no
error message.

The user guide, with the notes for moving from an earlier release, is
[docs/python.md](https://github.com/geosiris-technologies/retp/blob/main/docs/python.md);
the protocols one by one are in
[ETP protocols by example](https://github.com/geosiris-technologies/retp/blob/main/docs/protocols/README.md).

## Install

```
pip install retp
```

On PyPI since version 0.2.0. From a checkout of the repository (needs the HDF5
C library, or add `hdf5-static` to the features for CMake and a C compiler
instead):

```
pip install maturin
cd crates/retp-python
maturin develop
```

## License

Apache-2.0.
