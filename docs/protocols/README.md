# ETP protocols by example

This chapter shows, for each ETP protocol that the Python bridge (`retp`)
offers, **each message of the protocol**: who sends it, what it is for, the Python
call that sends it (or the object that receives it), the shape of the answer and
the errors you can get. Every example is a Python block that is run, in the
interoperability workflow, against an open-source ETP server.

You do not need to know ETP to read it. The short version:

- ETP (Energistics Transfer Protocol) is a conversation over a WebSocket between
  a **customer** (your program) and a **store** (the server that holds the
  data). It is made of **messages**, grouped in **protocols** that each have a
  number (Store is 4, Discovery is 3...).
- You do not build messages in Python. You call a method of `retp.Session`; the
  library builds the request message, sends it, collects the answer (often
  several messages, a "multipart" answer) and gives you plain Python values:
  dictionaries, lists, numpy arrays.
- The messages that only the library needs (opening and closing the session,
  acknowledgements, errors) are explained on the [Core](core.md) page, with the
  Python call that triggers each one where there is one.

## Running the examples

```
pip install retp
export RETP_DOC_URL=ws://127.0.0.1:9002        # an ETP server you can write to
python scripts/doc-examples.py                  # from a clone of the repository
```

`RETP_DOC_URL` is the URL of the server; `RETP_DOC_TOKEN` is an optional OAuth 2.0
bearer token (read from the environment, never written in a page). The examples
create and delete dataspaces named `docs-*`: use a scratch server, not one that
holds data you keep. The workflow `.github/workflows/interop.yml` runs them
every night against the open-source Reservoir DDMS server of OSDU
(`open-etp-server`), started with authentication off.

Each page is run on its own, its blocks **in order and in one namespace**: a
block may use what the blocks above it defined. A block that begins with
`# doc-example: skip` is shown but not run; its first comment says why (it needs
data the test server does not hold, a server with authorization, or it does
something a test must not do).

## The pages

These are the protocols the bridge offers today. Names and numbers are those of
the ETP v1.2 specification.

| Protocol | Id | Page | What you call |
|---|---|---|---|
| Core | 0 | [Core](core.md) | `retp.connect`, `retp.probe`, `Session.negotiated`, `Session.close`, `Session.ping`, `Session.reauthorize`, `Session.renew`, `Session.events` |
| Discovery | 3 | [Discovery](discovery.md) | `Session.resources`, `Session.changes_since` |
| Store | 4 | [Store](store.md) | `get_object`, `get_objects`, `put_objects`, `push_epc`, `delete_objects`, `download_epc` |
| StoreNotification | 5 | [StoreNotification](store-notification.md) | `Session.subscribe` |
| GrowingObject | 6 | [GrowingObject](growing-object.md) | `parts_metadata`, `growing_headers`, `put_growing_headers`, `get_parts`, `get_parts_by_range`, `put_parts`, `delete_parts`, `replace_parts_by_range`, `parts_changes`, `retp.md_interval`, `write_parts`, `write_rows` |
| DataArray (read) | 9 | [DataArray](data-array.md) | `array_metadata`, `read_array` |
| Transaction | 18 | [Transaction](transaction.md) | `start_transaction`, `commit_transaction`, `rollback_transaction` |
| ChannelSubscribe (metadata and ranges) | 21 | [ChannelSubscribe](channel-subscribe.md) | `channel_metadata`, `get_ranges` |
| Dataspace | 24 | [Dataspace](dataspace.md) | `dataspaces`, `put_dataspaces`, `delete_dataspaces` |
| SupportedTypes | 25 | [SupportedTypes](supported-types.md) | `supported_types` |

## Not bridged yet

No example, because there is no Python call. Each of these waits for the Rust
library first (the bridge carries no functionality that Rust lacks: see
[Python bridge](../python.md)).

| Protocol | Id | What is missing |
|---|---|---|
| ChannelStreaming | 1 | all of it |
| ChannelDataFrame | 2 | all of it |
| GrowingObjectNotification | 7 | all of it |
| DataArray, writing | 9 | `PutDataArrays`, `PutDataSubarrays`, `PutUninitializedDataArrays` have no call of their own (`push_epc` does send the arrays of an EPC package, planned by the Rust library) |
| DiscoveryQuery | 13 | all of it (`FindResources`) |
| StoreQuery | 14 | all of it (`FindDataObjects`) |
| GrowingObjectQuery | 16 | all of it |
| ChannelSubscribe, subscribing | 21 | `SubscribeChannels` and the messages that follow it (`ChannelData`, `ChannelsTruncated`, `RangeReplaced`, `UnsubscribeChannels`, `SubscriptionsStopped`), `CancelGetRanges`, `GetChangeAnnotations` |
| ChannelDataLoad | 22 | all of it |

Protocols 13 and 14 (the two query protocols, with the OData `$filter` option of
ETP v1.2 section 3.10) are **not** bridged.

## Conventions of every page

- **Objects are dictionaries** in the EnergyML JSON encoding, every node carrying
  its `$type` (`"resqml20.obj_GeneticBoundaryFeature"`). **Arrays are flat numpy
  arrays.** Timestamps are integers in the unit the server sent them in
  (microseconds since the epoch for ETP v1.2), never a `datetime`.
- **A plural call answers for each item.** `get_objects`, `delete_objects`,
  `put_dataspaces`, `channel_metadata`... return what went through and an
  `errors` dictionary for what did not, so that nothing is silently missing.
  `errors[key]` is `{"kind", "code", "name", "description", "message"}`, `kind` being
  the **name of the exception class** the same failure raises from a singular call;
  `name` and `description` are the ETP specification's name and wording of `code`
  (`"ENOT_FOUND"` for `11`), `None` when the store sent no code or one the
  specification does not define.
- **A singular call raises.** Every exception derives from `retp.RetpError`
  (a wrong argument is a `ValueError`); the table is in
  [Failures](../python.md#failures). A call never returns an empty result to
  mean "not supported" or "not found".
- **A server that lacks a protocol** is refused by name before anything is sent
  (`retp.NotSent`), or answers with an error (`retp.ServerError`, with `.code`, `.name`
  and `.description`).
- **Error codes** are those of ETP v1.2 section 24.3 (pages 482 to 485), for
  example `11` is `ENOT_FOUND` and `5` is `EINVALID_ARGUMENT`.

## The specification

Page numbers on these pages are those of the *Energistics Transfer Protocol (ETP)
Specification*, v1.2, document v1.1 (27 September 2021). Each page lists, for each
message, its section and page; the message sequences of a protocol are in its
"Required Behavior" section, and the general rules for plural messages and
multipart answers are in sections 3.5.3 (page 54) and 3.7.3 (page 67).
