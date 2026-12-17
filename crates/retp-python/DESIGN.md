# Design note: the Python bridge of retp

Status: built and published (`retp` 0.2.0 on PyPI since 2026-10-15; the
workspace is at 0.5.0). TODO(verify): the latest version on PyPI. A statement
about an API that no test or build exercised still carries a `TODO(verify)`.
Decisions that belong to the maintainers are marked **Decision**.

## 1. What this is for

Python users of ETP (reservoir engineers, data engineers feeding or reading an
RDDMS or any ETP v1.2 server) get a client that is the Rust one: the same wire
rules, the same tolerance, the same refusals, instead of a second protocol
implementation in Python. The earlier pure-Python projects on PyPI (`etpclient`,
`etpproto`, `etptypes`) stay what they are.

The rule that commands the rest: **the bridge carries no feature that Rust does
not have**. It is only a bridge. Each operation is one call into the Rust
library; the bridge converts arguments and results. Where Python needs something
Rust lacks, it is listed in section 9 and added in Rust first.

## 2. Scope

Bound, function by function (Python name, then the Rust item it calls):

| Python | Rust |
|---|---|
| `retp.connect(url, token, partition=, insecure=, writing=, types=, keepalive=, at_once=)` | `retp_client::live::LiveSession::connect` over `reading_client` / `writing_client` and `native::fit_to_server`; `ExtraHeaders` (the partition); `plain_text_warning`, `CertificateCheck::warning` |
| `retp.connect(..., user=, password=, token_url=, azure_tenant=, cognito_region=, client_id=, client_secret=, oauth_scope=)` | `retp_client::login::Choice::login` (given no environment), then `Login::obtain`; a token alone is `Login::Bearer`, so `Credentials::bearer` |
| `retp.connect(..., rest=True)` | `native::rest_client`, `RestClient::with_at_once`; `Remote::Rest` |
| `Session.dataspaces()` | `retp_client::list_dataspaces`; each `customData` value through `retp_client::custom_data_json` |
| `Session.resources(dataspace, depth=, scope=, types=, edges=, count=)` | `retp_client::list_resources` with a `ResourceQuery`; `dataspace_uri` |
| `Session.get_object(uri)`, `get_objects(uris)` | `retp_client::get_data_objects` (format `xml`), then `energyml_etp_store::read_object`, then `energyml_core::json::write_string` |
| `Session.put_objects(dataspace, objects, objects_per_island=, bytes_per_island=, only=, well_known=, one_by_one=, format=, skip_present=, journal=, split=, split_limit=, reconnect=, reconnect_pause=, resume_session=)` | `energyml_core::json::read_string`, `EpcStore::put` (in memory), then `energyml_etp_store::push::push` (see gap G1), as `push_epc` |
| `Session.push_epc(path, dataspace, objects_per_island=, bytes_per_island=, only=, well_known=, one_by_one=, format=, skip_present=, journal=, split=, split_limit=, reconnect=, reconnect_pause=, resume_session=)` | `energyml_storage::EpcStore::open`, then `energyml_etp_store::push::push` with the `Options` the command line's `push` builds (`PushChoices::options`, `retp-cli`'s `push_options`); `push::chosen` for `only`; with `reconnect`, `push::push_resumable` over `native::Resuming` (`PushChoices::resuming`), whose sessions are opened as `connect` opened this one, and `push::reconnecting` for the `Retry`; with `resume_session`, `Resuming::ask`, so that each new connection is `LiveSession::connect_resuming` (OSDU's `ResumeSession`, an extension, off by default); the report's `refusals`, `skipped`, `splits`, `reconnections`, `reopened` are `push::Report`'s; `stop` is `push::Report::diagnosis` (its `cause` `push::Cause`, whose `named` and `more` are the references a server that names them lists, `push::NamedReference`; its `code` is the store's, for a transaction it would not open too); the push rolls back its own transaction after a refused commit, the bridge's `commit` never does, each refusal's `cause` `push::Refusal::cause`; the island rows' `units` and `cycles` are `push::Island::units` and `Island::cycles` |
| `retp.plan_push(path, dataspace, objects_per_island=, bytes_per_island=, only=, well_known=, format=, skip_present=, journal=)` | no session: `energyml_storage::EpcStore::open`, then `energyml_etp_store::push::dry_run` with the `Options` `push_epc` builds (`PushChoices::options`); `push::chosen` for `only`; `skip_present` refused by `dry_run` (`NoPlan::NeedsDestination`, a `ValueError`); the island rows' `destinations` are `push::Plan::destinations_of` |
| `Session.reauthorize(token)` | `Credentials::bearer`, then `native::Remote::reauthorize`; accepted, the credentials a push that reconnects opens its sessions with |
| `retp.uri(dataspace, qualified_type, uuid, version=)` | `EtpUri::object_versioned`, read back by `EtpUri::parse` |
| `Session.array_metadata(uri, paths)` | `retp_client::arrays::array_metadata` |
| `Session.read_array(uri, path, start=, count=)` | `retp_client::arrays::read_arrays`, or `read_regions` with a `Block`; `ArrayValues::decode` |
| `Session.ping()`, `close()` | `Remote::ping`, `Remote::close` |
| `Session.subscribe(uri, ...)` | `retp_client::live::LiveSession::subscribe_to`, `unsubscribe_from`; `live::as_json` |
| `Session.supported_types(dataspace, scope=, count=, empty=)` | `retp_client::list_supported_types`; `dataspace_uri` |
| `Session.delete_objects(uris, prune_contained=)` | `retp_client::delete_data_objects` |
| `Session.put_dataspaces(dataspaces, custom_data=)` | `retp_client::put_dataspaces`; `dataspace_uri`, `EtpUri::parse` for the path, `custom_data_value` for a string, `custom_data_strings` for a list |
| `Session.delete_dataspaces(dataspaces)` | `retp_client::delete_dataspaces`; `dataspace_uri` |
| `Session.start_transaction(dataspaces, read_only=, message=)`, `commit_transaction(t)`, `rollback_transaction(t)` | `retp_client::start_transaction`, `commit_transaction`, `rollback_transaction`; `retp.Transaction` holds the library's `Transaction` |
| `Session.channel_metadata(uris)` | `retp_client::channels::channel_metadata`; `retp_avro::Avro::to_json` |
| `Session.get_ranges(ranges)` | `retp_client::channels::get_ranges`; `Avro::from_json_str`, `to_json`; `native::random_uuid` |
| `Session.download_epc(dataspace, types=, uris=, arrays=, references=, path=)` | `energyml_etp_store::pack::pack`; with `path`, `pack::save_with` over `energyml_storage::hdf5::Hdf5Backend` (the `hdf5` feature; without it `pack::save` refusing each array by name), the library's refusal of a file name that leaves the archive's folder kept as a `LocalError`; returns `pack::Saved` and the package's `left_out` and `taken` |
| `Session.download(dataspace, directory, types=, format=, batch_size=, overwrite=, reconnect=)` | `retp_client::download::download_resumable` over `native::Reopen` (the sessions are opened as `connect` opened this one); the run's `Setback`s told in words, `DownloadReport` flattened (`DownloadReport::complete` read, not decided; a report that is not complete raises `Incomplete`); `reconnect` is `push::reconnecting`'s count of new sessions, 0 never; a `Stopped` run raised: `RunError::GaveUp` is a `ConnectionLost`, `RunError::Refused` and `DownloadError::Client` the library's `ClientError` kind, `DownloadError::Io` a `LocalError` |
| `Session.put_arrays(uri, arrays, one_by_one=)` | `energyml_etp_store::convert::arrays::array_to_wire` (or `booleans_to_wire`, for flags), the one door from typed values to the wire `Array`, then `retp_client::arrays::write_arrays_with` (`PutDataArrays`, `Grouping::Together` or `OneByOne`); each array answers for itself, keyed by path |
| `Session.declare_array(uri, path, dimensions, dtype, preferred=)` | `retp_client::arrays::declare_arrays` (`PutUninitializedDataArrays`); the logical and transport types of `dtype` are the ones `array_to_wire` gives an array of no value of that element type, not a table of the bridge |
| `Session.put_subarray(uri, path, start, values, declared=)` | `array_to_wire` for the block, then `retp_client::arrays::write_subarrays` (`PutDataSubarrays`); `declared` is `SubarrayWrite::declared`, the library's check that the block lies inside |
| `Session.subscribe_channels(channels, to=)` | `retp_avro::Avro::from_json_str` for each `ChannelSubscribeInfo`, then `retp_client::live::LiveSession::subscribe_channels_to` (`ChannelsSubscribed`); `unsubscribe_channels_from` ends it, by the accepted channels' ids |
| `Session.start_streaming(to=)` | `LiveSession::start_streaming_to`; `stop_streaming_from` ends it |
| `Session.subscribe_parts(uri, with_data=, format=, to=)` | `retp_client::growing::notification::PartSubscription`, `LiveSession::subscribe_parts_to`; `unsubscribe_parts_from` ends it |

Each operation added after the first scope is a free function of `session.rs`
over any `retp_client::Blocking` client (`delete_objects`, `create_dataspaces`,
`open_transaction`...), which the `Session` method of the same purpose calls on
its remote, and which `tests/operations.rs` runs on a client whose other end is
a server connection in memory (`retp_client::memory`).

Not bound, though Rust has them: catch-up (`changes_since`). Not bound because Rust lacks a piece
first: string arrays (G9), the producer side of ChannelDataLoad; section 9.

### GrowingObject (6)

Bound, function by function. The rules are plain Rust in `src/growing.rs` (run by
`tests/growing.rs` against a store double in memory); `src/growing_py.rs` only turns Python
arguments into those types and the answers into dictionaries.

| Python | Rust |
|---|---|
| `Session.parts_metadata(uris)` | `retp_client::growing::parts_metadata`; each `PartsMetadataInfo` through `Avro::to_json` |
| `Session.growing_headers(uris, format=)` | `get_growing_headers`; the object's `Resource` through `Avro::to_json`, its bytes as `bytes` |
| `Session.put_growing_headers(headers)` | `put_growing_headers` (`PutGrowingDataObjectsHeader`); needs `writing` |
| `Session.get_parts(uri, uids, format=)` | `get_parts` |
| `Session.get_parts_by_range(uri, interval, overlapping=, format=)` | `get_parts_by_range`; the `Listed`'s `ended_by` is an error that ends the answer early: the call raises `Incomplete` with the parts that came in its report, never returns them as a whole range; `interval` read by `IndexInterval::from_json_str` |
| `Session.put_parts(uri, parts, format=)` | `put_parts`; needs `writing` |
| `Session.delete_parts(uri, uids)` | `delete_parts`; needs `writing` |
| `Session.replace_parts_by_range(uri, interval, parts=, overlapping=, format=)` | `replace_parts_by_range`; its one error is raised (the operation is all or nothing); needs `writing` |
| `Session.parts_changes(uris, since, latest_only=)` | `change_annotations`; `since` is the store's UTC microseconds |
| `Session.write_parts(uri, parts, ...)` | `growing::writer::GrowingWriter::run` over a source that asks the Python iterable for each item; options are `WriterOptions`, `journal` is `Journal::create` (or `append` with `resume`, leaving out `acknowledged_uids`); the report is `WriteReport`, `complete` is `WriteReport::is_complete`, and a report that is not complete raises `Incomplete`; needs `writing` |
| `Session.write_rows(uri, lines, ...)` | the same, over `ParsedLines` and a `RowParser` (`PartsFrom`, `RowFormat`, `StationUnits`) |
| `retp.md_interval(min, max, uom, depth_datum=)` | `growing::md_interval`, `Avro::to_json` |

Decisions:

- **No `GrowingWriter` class, and no context manager.** The Rust writer has no explicit end:
  `run` takes a source and returns when it is exhausted or a bound is reached, so there is nothing
  for `__exit__` to close, and a `with` block would pretend to a state the library does not have.
  The Python form is `write_parts` over an iterable (the library's `PartSource` behind it).
  `None` from the iterable is "nothing yet" (`Polled::Nothing`: the writer listens, so the session
  stays alive). The GIL is released while the writer sends and waits, and taken for each item.
- **A write that stops short raises `Incomplete`, which carries the report.** The parts sent before
  a stop are real: the report says how many (`sent`, `acknowledged`, `refused`, `skipped`), why it
  stopped (`stopped`, `detail`, `refusal`) and `complete`; it is returned when the write is
  complete and is `Incomplete.report` otherwise, so the count is never lost and a result that is not
  whole is never returned as if it were (the one rule for every call, section 4). A source that
  raises an `Exception` ends the write as a `failed` stop with its words; one that raises something
  that is not an `Exception` (`KeyboardInterrupt`) stops the writer the same way and is raised again
  after. Only what prevents the start (a journal that does not open, a bad option, a read-only
  session) raises something else.
- **Plain data crosses as Python data**: a part is a uid and `bytes` (or `str`, UTF-8), parts are
  `{uid: data}`; headers and annotations are what the library's `Avro::to_json` writes.
- Keyed answers come back **in the order asked**, `(found_or_written, errors)` as for
  `delete_objects`; a uid or URI given twice is refused (`ValueError`) before anything is sent.
- `Remote::Rest` has no GrowingObject: the library's refusal is kept as it is.
- Concurrency (issue #33) is untouched: one request at a time per session; `write_parts` holds
  the session for its whole run, so another thread gets `SessionBusy`.
- TODO(verify): `write_parts` and `write_rows` against a live store and under an interpreter
  (the suite runs the plain-Rust layer only).

### Live subscriptions

`Session.subscribe`, `subscribe_channels`, `start_streaming` and `subscribe_parts` return the one
class `Subscription` (`kind`: `notifications`, `channels`, `streaming`, `parts`). What lies between
the library and Python is `src/streams.rs`, plain Rust: the channels read from their Avro JSON
(`channels_from_json`), what the store's per-channel answer comes to (`channels_opened`: a store that
accepts none raises, the refused of a partial acceptance stay in `Subscription.refused`), and how each
kind ends (`Ending`, `end`), which `lifecycle::end_once` keeps whole until the ending was attempted.
`src/notifications.rs` only builds the destination (a queue, a JSON Lines file, a callable) and hands it
to the library; **events are delivered on the live session's dispatcher thread, so the session is not
held while Python waits for them**. The route of protocol 21 hears every channel event of the session
(the store names channels by id, not by a subscription): the library's own rule, said in the docs.

### Moving objects between `energyml.rust` and a dataspace

The two wheels are two separate native modules; a Rust object cannot cross from
one to the other (no stable Rust ABI, and no shared type). What crosses is what
both already speak:

- **An EPC file to a dataspace** (works with what exists today):
  `epc.save_as("model.epc")` in `energyml.rust`, then
  `session.push_epc("model.epc", "demo")`. Rust reads the file and sends objects
  and arrays, planned in islands of transactions by `push`.
- **Objects, one at a time** (works with what exists today):
  `session.put_objects("demo", [epc.get(uri) for uri in uris])`. The dictionaries
  are the same convention on both sides. Arrays do not follow by themselves
  (`session.put_arrays(uri, {path: ndarray})` writes them, once the object is there), and dependencies between the objects are the
  caller's business unless they go in the same call.
- **A dataspace to an `Epc`**: `session.get_object(uri)` gives `(object, notes)`, `object` a
  dictionary that `Epc.put` accepts; arrays do not follow until `read_array` is paired with
  `Epc.write_array`, which is the caller's loop (nothing is lost, but nothing is
  planned either). The proper path is `session.download_epc(dataspace)`
  (`energyml_etp_store::pack`): the package's bytes and its arrays, in memory;
  the arrays are written by the caller, or by `download_epc(path=...)`, which writes the package and its HDF5 files (G12).
- **In memory, with no file in between**: `energyml.rust` has no
  `Epc.to_bytes()` (gap G3 on that side).

TODO(verify): that a dictionary from `Epc.get` is accepted by `put_objects`
as is (both claim the EnergyML JSON encoding of `energyml_core::json`).

## 3. Blocking, not async

`retp-client` has two faces over one `engine`: a blocking `Client` that waits on
its transport, and an `AsyncClient` fed by whoever holds the socket (the form a
browser needs). Every operation is written once as an `async fn` over `Caller`
and `retp_client::blocking` runs it on the blocking client.

The bridge binds the blocking form:

- Python calls are synchronous; there is no event loop to feed an
  `AsyncClient` from, and writing one in Python would put protocol logic in the
  bridge.
- The bridge needs no async runtime, no thread and no `tokio`: the blocking
  client needs nothing the standard library does not give. That keeps the wheel
  small and its build the same on 8 targets.
- The GIL is released around every call (`Python::detach`), so a Python program
  with threads is not frozen by a slow server. One session serves one request at
  a time; a second thread calling the same session while a request is out gets
  `SessionBusy` (a `NotSent`) from the session's `try_lock`, at once and by
  name, not corrupted state and not a wait holding the GIL. The getters (`url`,
  `writing`, `warnings`) read copies kept outside the lock. The lock is taken in one
  place (`lifecycle::lock_session`): a call that panicked while holding it leaves the
  session **refused by name** (`ConnectionLost`: open a new one), not used as if its state
  could be trusted; `close()` and `with` still end it.
- A session dropped without `close()` is closed with the GIL released
  (`Drop for PySession`): the live session joins its threads when it goes, and the
  thread that delivers a subscription callback may be waiting for the GIL. TODO(verify):
  reproduced under an interpreter, and the case of interpreter shutdown.
- Leaving a `with` block on an exception never replaces that exception by a failed close
  (a busy session, say): the original wins and the session stays as it is.
- Concurrency (issue #33: `Remote` takes `&mut self`, so one request at a time per
  session) is a design of its own, not settled here.
- For `asyncio` programs: `await asyncio.to_thread(session.dataspaces)`.

What it costs: no concurrent requests on one session from the caller's side
(inside one operation the library already keeps `at_once` requests in flight,
default 4), and no push of unsolicited messages (notifications, channel data)
until an events binding exists. If an `AsyncSession` is ever wanted, it must be
a Rust-side `AsyncClient` fed by a Rust-side socket task, so that the protocol
stays in Rust; that is a project, not a binding.

TODO(verify): that `Session` (so `Remote`, so the client's boxed handlers) is
`Send`. `EtpStore` implements `EnergymlStorage` for `T: Send, C: Send` over a
`Mutex<Client>`, which suggests it is. If not, `#[pyclass(unsendable)]` and no
`detach`.

## 4. Error mapping

`ClientError` (the library's) is classified once, in `session::Failure::from`,
then each `Kind` becomes an exception class in `bindings.rs`:

| Rust | Kind | Python | What the caller does |
|---|---|---|---|
| bad argument (bridge) | `BadArgument` | `ValueError` (a `TypeError` for a `values` array of a type that does not cross, and for a `to=` that is neither a path nor a callable) | fix the call |
| `Invalid`, `Send` | `NotSent` | `NotSent` | fix the request; the session is untouched |
| the session's lock held by another thread (bridge) | `Busy` | `SessionBusy` (a `NotSent`) | one session per thread, or wait |
| `Offer`, `Refused`, `HandshakeRefused` | `SessionRefused` | `SessionRefused` | change the offer or server |
| `AuthorizationNeeded` | `AuthorizationNeeded` | `AuthorizationNeeded` | log in again |
| `Transport`, `Closed` | `ConnectionLost` | `ConnectionLost` | open a new session |
| `Interrupted` | `OutcomeUnknown` | `OutcomeUnknown` (a `ConnectionLost`) | check before retrying a write |
| `TimedOut` | `TimedOut` | `TimedOut` | retry or give up |
| `AnswerRefused` | `AnswerRefused` | `AnswerRefused` | report |
| server `ErrorInfo` (per object or array) | `Server` | `ServerError` with `.code`, or an entry of the `errors` dict | depends on the code |
| unsupported case | `Unsupported` | `Unsupported` | use another route |
| object does not read/write, package does not open | `Local` | `LocalError` | fix the data |
| push not in full | (report) | `PushIncomplete` (an `Incomplete`) with `.report` | read the report |
| download, write, list or range not whole | (report, or `ended_by`) | `Incomplete` with `.report` | read the report |
| `LoginError::Invalid` | `BadArgument` | `ValueError` | fix the login |
| `LoginError::Http` | `SessionRefused` | `SessionRefused` | reach the authorization server |
| `LoginError::Refused` | `AuthorizationNeeded` | `AuthorizationNeeded` | log in again |
| `LoginError::Challenge` | `Unsupported` | `Unsupported` | settle it in another client |
| `Opened::Refused`, `Ended::Refused` | `Server` (no code) | `ServerError` | read the store's reason |
| `Opened::Unsupported` | `Unsupported` | `Unsupported` | write without a transaction |

Rules kept:

- The library's own message is kept as is.
- A plural read (`array_metadata`, `channel_metadata`) returns
  `(found, errors)`; `get_objects` returns `(objects, errors, notes)`, `notes` what the
  tolerant reading assumed (`session::Fetched::notes`), per URI, only for the URIs that
  had any, and `get_object` returns `(object, notes)`: a reading that kept quiet
  about its assumptions could not be checked. A plural write that is not a push
  (`delete_objects`, `put_dataspaces`, `delete_dataspaces`) returns
  `(done, errors)`: a URI that failed is
  in `errors`, never silently missing. The singular (`get_object`,
  `read_array`) raises. The same URI twice in one keyed request is refused
  (`ValueError`): the answer is keyed by it, and one of the two would read as
  unanswered.
- **One rule for a result that is not whole: raise `Incomplete`**, a `RetpError` that carries the
  full report in `.report` (`PushIncomplete` is a subclass of it, kept because it was published). A
  listing a server cut short with an error (`dataspaces`, `resources`, `supported_types`), a range
  cut short (`get_parts_by_range`), a download or a write whose report says `complete=False` raise
  it; what arrived is in the report (gap G5 is lifted: the partial list is no longer lost). The
  complete case returns the value, never a flag to check.
- `OutcomeUnknown` keeps the library's statement that the outcome is unknown:
  neither a success (data may be lost) nor a failure (a retry may write twice).
- A server error code is `.code` on the exception. The name and description of a code
  exist in Rust now (`EtpError::from_code`, `retp-proto`, so gap G8 is lifted there);
  binding them (`.name`, `.description`) is still to do.
- `errors[uri]["kind"]` is the name of the exception class the same failure raises
  (`"ServerError"`, `"SessionBusy"`, `"Unsupported"`, `"ValueError"`...), written by a
  table (`Kind::exception_name`), never by `Debug`: renaming a Rust variant must not
  rename what Python sees.

## 5. Naming (Decision)

**Decided: distribution `retp`, import `retp`.** The reasoning and the alternatives
that were weighed follow.

Reasons: the stack is called `retp` (crates `retp-*`, command `retp`, and the
name is reserved for it); the ETP stack is not specific to EnergyML objects (the
Python user may only list dataspaces); a short, one-word import is what a client
library wants; and it reads as the successor of the earlier `etpclient` family.

Alternatives:

- **`energyml-etp`, import `energyml.etp`**: a namespace sibling of
  `energyml.rust`, consistent for users of the `energyml.*` family and for the
  wheel that carries the objects. Costs: the namespace is shared with
  several distributions that overwrite each other's `energyml/__init__.py`
  (`energyml-rust` avoids it by shipping none; this one would do the same);
  it ties the name of an ETP client to EnergyML; a longer import.
- **`retp-client`, import `retp_client`**: free of any clash with the Rust crate
  names on PyPI, but it repeats `client` and differs from the command name.
- **Two names**: distribution `retp`, with `energyml.etp` as a thin alias
  package. Two ways to import the same thing is a maintenance cost; not
  recommended.

Whatever is chosen, one place to change it in this draft: `name` in
`pyproject.toml`, `module-name` there, the directory `python/retp/`, and the
docstrings. TODO(verify): availability of `retp` on PyPI and TestPyPI before the
first upload (the public documentation says the name is reserved; check again).

The Rust library is named `retp_python` whatever the Python name, to avoid the
Windows `.pdb` clash with `retp-cli` (see `ARCHITECTURE.md`).

## 6. Building and publishing

It follows `energyml-rust`'s wheel pipeline (`.github/workflows/python.yml`, and
`docs/releasing.md`):

- maturin wheels, abi3 (`abi3-py39`: one wheel per platform), 8 targets:
  Linux x86_64 and aarch64 on manylinux_2_28, the same two on musllinux_1_2,
  macOS aarch64 and x86_64, Windows x64 and aarch64; the cross builds are built
  and not smoke-tested; plus an sdist;
- the `dist` profile (thin LTO) for the distributed binaries, as in the workspace
  manifest;
- pull request touching the crates: one Linux wheel, installed and smoke-tested;
- push to `main` or `dev`: the full matrix at a development version
  `X.Y.(Z+1).devN`, published to TestPyPI (environment `testpypi`, trusted
  publishing, gated by a repository variable);
- a published GitHub release, or a `python-vX.Y.Z` tag: the matrix at the crate's
  own version, published to PyPI (environment `pypi`, trusted publishing, gated
  by a repository variable). Nothing is published by creating the repository;
- the version is the workspace's (`dynamic = ["version"]`, read from
  `Cargo.toml`); a development version replaces that line at build time.

What retp's CI will need that it does not have:

1. `crates/retp-python` in the workspace members; its path dependencies on
   `energyml-schemas` and `energyml-storage` must resolve to their crates.io
   versions in the public repository (the other `retp` crates already take
   `energyml-*` from crates.io, 0.1.x). TODO(verify): that the published
   `energyml-storage` has `extract::empty_package`, `EpcStore::from_reader` and
   the `hdf5-static` feature used here.
2. A `python.yml` workflow derived from `energyml-rust`'s, with `MANIFEST` and
   `PYPROJECT` pointing at `crates/retp-python`. The feature list is given in
   full on the command line (`python,pyo3/extension-module`, plus
   `hdf5-static` if kept): a `--features` on the command line replaces
   pyproject's list instead of adding to it, and without `python` maturin builds
   an empty module.
3. A smoke script for the wheel that needs **no server**: import `retp`, check
   the exception tree, check that `retp.connect("https://...")` raises
   `retp.Unsupported`, and that `retp.connect("wss://127.0.0.1:1/")` raises
   `retp.ConnectionLost` (TODO(verify): which exception a refused TCP connection
   gives). A live check against a real server belongs to the existing
   interoperability workflow, not to the wheel smoke test.
4. The Rust tests (`cargo test --workspace --test python`, no server, no
   interpreter) in the ordinary CI; `live-server` never in CI without a server.
5. Python-side tests of the wheel (pytest) once the first build exists: the
   draft has none, because nothing was run. TODO(verify).
6. LICENSE and NOTICE in the crate directory (copied here), because maturin
   writes `License-File` entries for them and the index refuses an archive that
   lacks the files.

**Decision: HDF5 in the wheel or not.** `push_epc` sends the arrays an EPC
references, which the storage layer reads from `.h5` files, so a useful
`push_epc` needs the `hdf5` feature, and the published wheel `hdf5-static`
(HDF5 built from sources and linked in; cmake and a C compiler at build time, as
`energyml-rust`'s wheels do). Without it the wheel is lighter and simpler to
build, but `push_epc` of a package with arrays refuses by name. The draft
mirrors `energyml-rust` (HDF5 on). Risk to check: two wheels with their own
statically linked HDF5 loaded in one process (`energyml.rust` and `retp`).
TODO(verify): that this works on Linux, macOS and Windows.

## 7. Security

- The token is a function argument, consumed into `Credentials` (whose `Debug`
  hides the secret), and kept nowhere in the bridge but in those
  `Credentials`, which the session holds to open itself again for a push
  that reconnects: not in `repr`, not in `url`, not in any message. No
  password nor client secret of a login is kept. Tokens belong in an
  environment variable or a secret store, not on a command line; the examples
  read `RETP_TOKEN`.
- `resume_session=True` asks the server for a lost session (OSDU's
  `ResumeSession`, an OSDU extension, off by default). Nothing on the client
  side tells which rights the server applies to a resumed session (OSDU issue
  #232): the new connection always carries the session's own credentials, and
  the bridge relies on nothing of the lost session's authorization. A server
  that does not support it opens a new session, and the report's `reopened`
  says why.
- `insecure=True` (no certificate check) is allowed, and said in
  `session.warnings`, as the command line says it. Clear text to a host other
  than this machine is allowed by the specification, and said in the same list.
- Nothing is logged by the bridge. The library logs through the `log` facade; no
  logger is installed here. TODO(verify): whether the bridge should forward `log`
  to Python's `logging` (a Rust-side `log` to `logging` bridge would be a
  dependency, `pyo3-log`; undecided).

## 8. Tests in this draft

- `tests/errors.rs`: each `ClientError` variant gets its kind; the bridge agrees
  with the library's `is_connection_lost`.
- `tests/connect.rs`: URL, token, scope and `at_once` refusals, the warnings,
  that a refused token is never echoed, the REST checks (an HTTP URL needs
  `rest=True`, `keepalive` and `types` mean nothing over REST, a REST session
  opens with no network), and the logins (HTTP Basic, a token first, a login
  lacking a part refused before any request).
- `tests/operations.rs`: deleting objects and dataspaces, creating dataspaces,
  transactions, supported types, channel metadata and ranges, and packing a
  dataspace, on a client whose other end is a server connection in memory.
- `tests/stage.rs`: refusals of staging objects for a push (no object, not JSON,
  no `$type`, unknown type). TODO(verify): the positive test, with an object built
  by the library.
- `tests/push.rs`: the push keywords' conversions (`split`,
  `reconnect_pause`, `journal`, `resume_session` and the connector's `ask`,
  the library's `Options` and their defaults) and the report's `skipped`,
  `splits`, `reconnections`, `reopened`, a
  push that gave up, the sorted `stop` beside the sentence; a plan's rows
  (destinations, units, cycles) and `plan_push`'s refusals (`skip_present`,
  a package that is not there). What a push and a plan do is tested in
  `energyml-etp-store`.
- `tests/arrays_put.rs`: writing arrays on a client whose other end is a server connection in
  memory: what leaves for each element type (the transport the one door gives), each array
  answering for itself, a shape that does not fill its dimensions never sent, a declaration and a
  block (with `declared`) and their refusals.
- `tests/packages.rs`: a package written beside its arrays through a recording backend, a file name
  that leaves the folder refused before anything is written, a directory download's report and its
  stop.
- `tests/streams.rs`: the channels read from their JSON, the store's per-channel answer (partial
  acceptance, none accepted, a wrong count), the ending of channels, and that a subscription's
  ending keeps its ids until it was attempted.
- `tests/lifecycle.rs`: the lock of a session (busy, poisoned), ending a
  subscription once and only when the ending was attempted, what `__exit__` raises,
  the refusal on a session that is not live.
- `scripts/wheel-smoke.py` (repository root): beside the connection checks, it reads
  `python/retp/*.pyi` and compares them with the installed module (names both ways,
  keywords, keyword-only), after showing the checker fail on stubs made wrong.
- `tests/scope.rs`: the dependency allow-list.
- `tests/live.rs`: three read-only checks against a real server, behind the
  `live-server` feature and `#[ignore]`.

## 9. Gaps: what Rust must grow first

None of these is worked around in the bridge, except G1, which is composed from
existing Rust and flagged where it is.

- **G1. Put objects without a source package.** `push` takes an
  `EnergymlStorage` as its source; there is no function that takes objects and
  a dataspace. `Session::put_objects` stages the objects in an in-memory
  `EpcStore` and pushes that. A direct `energyml_etp_store::put_objects(client,
  dataspace, objects, options)` would remove the staging, give the CLI and the
  front end the same entry, and say what an object put alone should do with its
  dangling references.
- **G2. Writing an array from numbers, from a session.** *Lifted:*
  `energyml_etp_store::convert::arrays::array_to_wire` (and `booleans_to_wire`) is the one public
  door from typed values to the wire `Array`, shape checked there, and `push` and the writer go
  through it. `Session.put_arrays`, `declare_array` and `put_subarray` call it and then
  `retp_client::arrays::write_arrays_with`, `declare_arrays` and `write_subarrays` on the
  session's own `Remote`; the bridge keeps no table of how an element type travels (a
  declaration asks the door for an array of no value of the type). What stays open: strings
  (G9) and the HDF5-less dtypes numpy has (`float16`, complex).
- **G3. Bytes of an EPC.** `energyml.rust.Epc` has no save-to-bytes, and
  `push` only reads an `EnergymlStorage` that lives in the same module, so the
  hand-off between the two wheels goes through a file.
- **G4. Selecting what to push.** *Lifted:* `energyml_etp_store::push::chosen`
  matches a uuid or checks that a URI exists in the source, and `only` uses it.
- **G5. Partial listings.** *Lifted by the bridge:* `Listed` has `ended_by`; a list that was cut
  short raises `Incomplete`, whose report holds what arrived and the error. A typed result that
  carries both would let the Rust caller choose too.
- **G6. JSON for protocol data.** `Dataspace.custom_data`,
  `Resource.custom_data`, `active_status`, `DataArrayMetadata.custom_data` are
  not exposed. Every generated ETP type has the Avro JSON encoding
  (`retp_avro::Avro::to_json`, ETP section 3.8.1, which the specification keeps
  for testing and debugging), and the channel bindings use it; whether it is
  also the form custom data takes for a Python caller is still to decide, in
  Rust, for both bridges. The active-status filter of `ResourceQuery` is
  likewise not exposed.
- **G7. Objects sent as JSON.** `read_object` reads XML only; a server that
  answers `format = "json"` is refused by name. A JSON reader beside it (the
  EnergyML JSON is `energyml_core::json`) would lift that.
- **G8. Names for server error codes.** *Lifted in Rust:* `EtpError::from_code` and
  `name()` (`retp-proto`) give the name and description of a code. What remains is the
  binding (`.name` on `ServerError` and in the error dictionaries).
- **G9. Strings and booleans.** `Decoded::Strings` does not become numpy in
  this draft (refused by name). Whether string arrays cross as a list or as a
  numpy `U` array is a convention to fix in `energyml-rust` as well, so both
  bridges agree.
- **G10. A Rust-side check for what "complete" means for a push.** *Lifted:*
  `push::Report::is_complete` is the one definition (the CLI's exit code and the bridge); the
  flattened `PushReport` reads it once (`complete`), it does not repeat the rule.
- **G11. Subscribing to channels.** *Lifted:* `LiveSession::subscribe_channels_to`,
  `unsubscribe_channels_from`, `start_streaming_to`, `stop_streaming_from` (and, for the parts of a
  growing object, `subscribe_parts_to`, `unsubscribe_parts_from`) set the route before the request
  and remove it on a refusal, as `subscribe_to` does. The bridge binds them (`subscribe_channels`,
  `start_streaming`, `subscribe_parts`); the ordering is the library's.
- **G12. A packed dataspace to disk.** *Lifted:* `energyml_etp_store::pack::save` and
  `save_with` write the archive and each array beside it, refusing a file name that leaves the
  archive's folder before writing anything. `download_epc(path=...)` calls `save_with` over the
  HDF5 backend, with the command line's own fallback without the `hdf5` feature. The resumable
  directory download (`retp_client::download::download_resumable`) is bound as `Session.download`.

Typing: the stubs are written by hand (`python/retp/*.pyi`, `py.typed`), not generated,
while pyo3's generation of stubs stays experimental (TODO(verify): the state of
`experimental-inspect` in pyo3 0.29); the smoke script is what keeps them true.

Not gaps, but worth recording: the REST transport is bound (`rest=True`,
`Remote::Rest`), and what REST has no counterpart for is refused by the Rust
REST client by name. Subscriptions are bound (`Session.subscribe`): the session
is a live one (`retp_client::live`), whose task receives what arrives and hands
it to a destination - nobody polls.

## 10. Open questions

- The PyPI name (section 5).
- HDF5 in the wheel (section 6).
- Whether `retp` and `energyml.rust` should be one wheel one day. They are two
  now so that the ETP stack does not weigh on the people who only read EPC files,
  and the other way round; the dependency allow-list test keeps it that way.
- The subscriptions of the parts of a growing object and the growing object's own requests are
  bound (section 2, GrowingObject (6)); a subscription that does not occupy the session, for a
  writer that also listens, waits for the live route of protocol 7 (P8).

## 11. Wave 3: the session, tokens, servers by name

What was added, and where each piece lives. Every one of them is a call of a Rust function that
existed; no Rust was added.

- **`describe.rs`** (plain Rust): the names of an error code (`EtpError::from_code`), `NegotiatedInfo`
  (`Remote::negotiated`), `ServerInfo` and `probe` (`native::fetch_server_capabilities`). A value of
  `customData` or of a capability that plain JSON cannot carry is *named* in `notes`, not dropped.
- **`session.rs`, "Wave 3" section**: `headers=` (`ExtraHeaders::with` after the partition split,
  so the library's own partition handling is kept), `expected=`/`overwrite=` (`push::Options`) and
  the `conflicts` of the report, `PushEvent`/`ArrayEvent` (the libraries' `Progress` and
  `ArrayProgress`, plus the setbacks of `push_resumable`), `changes_since`, `prefetch`, `negotiated`,
  `renew`, `Resource`'s `alternate_uris`/`active_status`/`custom_data` and the `active_status` filter.
- **`tokens.rs`**: `FnSource`, a `CredentialSource` over a closure. The Python callable is the closure
  that `bindings.rs` builds (it attaches to the interpreter for the call). A token is checked by
  `Credentials::bearer`, and its text is never in a message.
- **`named.rs`**: `retp.connect(server=...)`: `open_default`, `Catalog::find`, `Entry::resolve`,
  `Resolved::obtain_endpoint`, `confirm_write`. The `confirm=` keyword is the typed server name
  (the command line's terminal confirmation), and an offer file is refused. `retp-catalog` is the one
  new dependency (an internal crate; the allow-list test names it).
- **`streams.rs`**: `Ending::Session` (`Filter::Session` route, removed on close); `kind == "session"`.
- **Progress callbacks** run with the GIL attached for the call only; one that raises is printed
  and not called again, and the operation goes on. Reading and writing arrays, and a push, tell.

Left out, and why:

- **Logging** (`log`/`tracing` to Python's `logging`, row 21 of the inventory): it needs a direct
  dependency (`pyo3-log`, `log` or `tracing`), taken only 30 days after its release and with the
  maintainers' word.
- **A callback that receives the library's progress for `download`/`get_objects`**: Rust exposes
  none for them.
- **Concurrency on one session** (issue #33): `Remote` is `&mut self`; unchanged.
- **`renew()` after a resumed session**: a session reopened with `ResumeSession` is opened with
  the credentials the source gave then, and `renew()` on it asks the same source; the library's
  `connect_with_source` renewal timer is not used (the caller decides when).
- `NegotiatedInfo::of` is not tested on a fabricated `Negotiated` (it has no constructor short of a
  handshake); `ServerInfo::of` and `data_values` are.
