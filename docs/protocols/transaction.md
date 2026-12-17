# Transaction (protocol 18)

A transaction groups writes so that they take effect **all together or not at all**.
The customer starts a transaction on one or more dataspaces, writes inside it, and
then **commits** (the writes become visible) or **rolls back** (they are discarded).
Between the start and the end the store may hold the dataspaces for this session.

`put_objects` and `push_epc` open and end their own transactions (one per island of
objects); you only call the three functions below to group other writes, such as
deletions, or several of your own calls.

Transactions are a protocol of their own that only a session which says it writes
agrees: open the session with `writing=True`. A read-only session refuses by name,
even for a read-only transaction.

Specification: ETP v1.2, chapter 18 (page 333); the message sequence is in section
18.1.1 (page 334) and the general requirements in section 18.1.2 (page 336).

## The messages

| Message | Id | Sent by | In Python | Spec |
|---|---|---|---|---|
| `StartTransaction` | 1 | customer | `Session.start_transaction(dataspaces, read_only=False, message="")` | 18.2.1, p. 338 |
| `StartTransactionResponse` | 2 | store | the `retp.Transaction` it returns, or the exception | 18.2.2, p. 339 |
| `CommitTransaction` | 3 | customer | `Session.commit_transaction(transaction)` | 18.2.3, p. 340 |
| `CommitTransactionResponse` | 5 | store | `None`, or the exception | 18.2.4, p. 340 |
| `RollbackTransaction` | 4 | customer | `Session.rollback_transaction(transaction)` | 18.2.5, p. 341 |
| `RollbackTransactionResponse` | 6 | store | `None`, or the exception | 18.2.6, p. 342 |

## `StartTransaction`

`start_transaction(dataspaces, *, read_only=False, message="")` sends the dataspaces
(paths or URIs) the transaction covers, whether it only reads (`readOnly`), and a
free text for the store's log (`message`). `StartTransactionResponse` says
`successful`, with the transaction's uuid, or not, with a `failureReason`. The call
returns a `retp.Transaction`, which has three read-only properties: `uuid`,
`dataspaces` and `read_only`. Only `commit_transaction` or `rollback_transaction`
ends it.

## `CommitTransaction` and `RollbackTransaction`

`commit_transaction(transaction)` makes the writes of the transaction part of the
store. If the store refuses the commit, the call raises `retp.ServerError` **and the
writes of the transaction are not in the store**. `rollback_transaction(transaction)`
discards them; if the store refuses the rollback, the writes may still be there, and
the message says so.

```python
import os
import retp

URL = os.environ["RETP_DOC_URL"]
TOKEN = os.environ.get("RETP_DOC_TOKEN")
SPACE = "docs-transaction"
TYPE = "resqml20.obj_GeneticBoundaryFeature"
UUID = "00000000-0000-4000-8000-0000000000b1"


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
    # put_objects runs its own transaction. Do it before holding one by hand:
    # a store may refuse to open a second while the first is open.
    report = session.put_objects(SPACE, [feature(UUID, "to delete")])
    assert report["complete"]
    URI = uri_of(session, UUID)       # the URI the store lists, used below
```

### Commit

```python
with retp.connect(URL, token=TOKEN, writing=True) as session:
    transaction = session.start_transaction([SPACE], message="delete one object")
    print(transaction.uuid, transaction.dataspaces, transaction.read_only)
    try:
        deleted, errors = session.delete_objects([URI])
    except BaseException:
        session.rollback_transaction(transaction)        # nothing of it is kept
        raise
    session.commit_transaction(transaction)             # now the delete is real
    assert not errors, errors

    objects, errors, notes = session.get_objects([URI])
    assert URI in errors                                # it is gone
```

### Rollback

A rolled-back transaction leaves the store as it was.

```python
with retp.connect(URL, token=TOKEN, writing=True) as session:
    session.put_objects(SPACE, [feature(UUID, "to keep")])

    transaction = session.start_transaction([SPACE])
    session.delete_objects([URI])
    session.rollback_transaction(transaction)           # the delete is discarded

    objects, errors, notes = session.get_objects([URI])
    assert URI in objects, f"the rollback should have kept it: {errors}"
```

### Errors

| Exception | When |
|---|---|
| `retp.Unsupported` | the session was opened without `writing=True`, or the store has no Transaction protocol |
| `retp.ServerError` | the store would not open the transaction (`failureReason`, or an exception such as `8` `EINVALID_STATE` when another transaction is still open in this session, `15` `EMAX_TRANSACTIONS_EXCEEDED`), or refused the commit or the rollback |
| `retp.OutcomeUnknown` | the connection fell while a commit was out: the writes may or may not be in the store, check before you retry |

```python
# Without writing=True the session refuses by name, before sending anything.
with retp.connect(URL, token=TOKEN) as reader:
    try:
        reader.start_transaction([SPACE])
    except retp.Unsupported as err:
        print(err)
    else:
        raise AssertionError("a read-only session must refuse to open a transaction")
```

```python
# A second transaction while one is open: a store may refuse it (code 8).
with retp.connect(URL, token=TOKEN, writing=True) as session:
    first = session.start_transaction([SPACE])
    try:
        second = session.start_transaction([SPACE])
    except retp.ServerError as err:
        print("refused:", err.code, err)
    else:
        session.rollback_transaction(second)            # this store allows several
    session.rollback_transaction(first)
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
