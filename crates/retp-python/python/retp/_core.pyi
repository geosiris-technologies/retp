"""Type stubs of the compiled core of `retp`, written by hand.

`scripts/wheel-smoke.py` reads this file and checks it against the installed
module: every public name of `retp._core` must be declared here, every name
declared here (a `TypedDict` apart: those describe what crosses, they are not
objects of the module) must exist there, and the keywords of each function must
be the ones the module accepts, keyword-only where it says so. A stub that drifts
fails that check.

Conventions that no annotation can say:

- Timestamps (`store_last_write`, `store_created`, `last_changed`) are integers,
  in the unit the server sent them in (microseconds since the epoch, ETP v1.2
  section 3.1): no time zone is invented, and no `datetime` is made.
- Objects cross as dictionaries in the EnergyML JSON encoding, every node
  carrying its `$type`; arrays cross as flat, row-major numpy arrays.
- `errors[...]["kind"]` is the name of an exception class of `retp.errors`, or
  `"ValueError"`.
"""

import os
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Sequence, Tuple, TypedDict, Union

import numpy as np

# ---------------------------------------------------------------------------
# What crosses (shapes only: not objects of the module)
# ---------------------------------------------------------------------------

class Dataspace(TypedDict):
    uri: str
    path: str
    store_last_write: int
    store_created: int
    custom_data: Dict[str, Any]
    notes: List[str]

class Resource(TypedDict):
    uri: str
    name: str
    source_count: Optional[int]
    target_count: Optional[int]
    last_changed: int
    store_last_write: int
    store_created: int
    alternate_uris: List[str]
    active_status: str  # "active" or "inactive"
    custom_data: Dict[str, Any]
    notes: List[str]

class Edge(TypedDict):
    source_uri: str
    target_uri: str
    relationship_kind: str

class Resources(TypedDict):
    resources: List[Resource]
    edges: List[Edge]

class Failure(TypedDict):
    """An entry of an `errors` dictionary. `kind` is an exception class name."""

    kind: str
    code: Optional[int]
    name: Optional[str]  # the ETP specification's name of `code`, None when it defines none
    description: Optional[str]
    message: str

class ArrayMetadata(TypedDict):
    path: str
    dimensions: List[int]
    logical: str
    transport: str
    preferred_subarray_dimensions: List[int]

class SupportedType(TypedDict):
    data_object_type: str
    object_count: Optional[int]
    relationship_kind: str

class Island(TypedDict, total=False):
    state: str
    uris: List[str]
    objects: int
    arrays: int
    bytes: int
    units: List[int]
    cycles: List[List[str]]
    destinations: List[str]

class Refusal(TypedDict):
    uri: str
    array: Optional[str]
    code: Optional[int]
    message: str
    cause: Dict[str, Any]

class Stop(TypedDict):
    island: int
    kind: str
    message: str
    code: Optional[int]
    cause: Optional[Dict[str, Any]]
    candidates: List[Any]

class PushReport(TypedDict):
    islands: List[Island]
    sent: int
    complete: bool
    left_out: List[str]
    dangling: List[Tuple[str, str]]
    without_transactions: bool
    stopped: Optional[str]
    stop: Optional[Stop]
    refusals: List[Refusal]
    skipped: List[Dict[str, str]]
    splits: List[Dict[str, Any]]
    reconnections: int
    reopened: List[Dict[str, Any]]
    warnings: List[Dict[str, str]]
    conflicts: List["Conflict"]

class PushPlan(TypedDict):
    dataspace: str
    islands: List[Island]
    left_out: List[str]
    dangling: List[Tuple[str, str]]
    skipped: List[Dict[str, str]]

class PackedArray(TypedDict):
    file: str
    path: str
    dimensions: List[int]
    values: "np.ndarray[Any, Any]"

class Packed(TypedDict):
    epc: bytes
    objects: int
    arrays: List[PackedArray]
    left_out: List[str]
    taken: Dict[str, int]

class SavedPackage(TypedDict):
    """What `Session.download_epc(path=...)` wrote: the archive, the HDF5 file of each array
    (in the order of the package's arrays), and what the package lacks."""

    epc: str
    arrays: List[str]
    objects: int
    left_out: List[str]
    taken: Dict[str, int]

class DownloadReport(TypedDict):
    """What `Session.download` did. A download that is not complete raises `Incomplete` with this
    report; the one returned is complete (`complete` is True)."""

    listed: int
    written: int
    already_there: int
    failed: Dict[str, Failure]
    unnamed: List[str]
    listing_cut_short: Optional[Failure]
    setbacks: List[str]
    complete: bool

class Conflict(TypedDict):
    """An object a push found changed on the store since the time the caller knew it
    (`expected=`): `store` is `None` when the store deleted it."""

    uri: str
    taken: int
    store: Optional[int]

class ProtocolInfo(TypedDict):
    protocol: int
    name: Optional[str]
    role: str
    version: Tuple[int, int, int, int]
    capabilities: Dict[str, Any]

class Negotiated(TypedDict):
    """What `Session.negotiated` says the session agreed. `session_id` is None over REST."""

    session_id: Optional[str]
    server_application: str
    server_version: str
    protocols: List[ProtocolInfo]
    data_objects: List[str]
    formats: List[str]
    compression: Optional[str]
    max_message: Optional[int]
    header_extensions: bool
    capabilities: Dict[str, Any]
    ignored: List[str]
    deviations: List[str]
    server_time: int
    earliest_retained_change: int

class ServerInfo(TypedDict):
    """What `probe` read: the server's capabilities document."""

    url: str
    application_name: str
    application_version: str
    contact: List[str]
    encodings: List[str]
    formats: List[str]
    compression: List[str]
    protocols: List[ProtocolInfo]
    data_objects: List[str]
    capabilities: Dict[str, Any]
    warnings: List[str]
    """What `connect` would warn of for the same arguments: plain text (`ws://`), a certificate
    that was not checked (`insecure=True`)."""

class DeletedResource(TypedDict):
    uri: str
    deleted_time: int
    custom_data: Dict[str, Any]
    notes: List[str]

class Changes(TypedDict):
    written: List[Resource]
    deleted: List[DeletedResource]

class Prefetch(TypedDict):
    objects: Dict[str, Dict[str, Any]]
    arrays: Dict[str, List[ArrayMetadata]]
    without_json: Dict[str, str]
    missing: List[str]

# ---------------------------------------------------------------------------
# Exceptions (the tree is drawn in `retp.errors`)
# ---------------------------------------------------------------------------

class RetpError(Exception): ...
class Unsupported(RetpError): ...
class SessionRefused(RetpError): ...
class AuthorizationNeeded(RetpError): ...
class ConnectionLost(RetpError): ...
class OutcomeUnknown(ConnectionLost): ...
class NotSent(RetpError): ...
class SessionBusy(NotSent): ...

class ServerError(RetpError):
    code: Optional[int]
    name: Optional[str]
    description: Optional[str]

class TimedOut(RetpError): ...
class AnswerRefused(RetpError): ...
class LocalError(RetpError): ...

class Incomplete(RetpError):
    """A call did not go through in full. What it did is real; all of it is in `report`, the
    dictionary the call returns when it is complete (a download's or a write's report), or what
    arrived of a list (`{"dataspaces" | "resources" and "edges" | "types" | "parts": ...,
    "ended_by": Failure}`)."""

    report: Dict[str, Any]

class PushIncomplete(Incomplete):
    report: PushReport

# ---------------------------------------------------------------------------
# The module
# ---------------------------------------------------------------------------

class Transaction:
    """A transaction a store opened. End it with `Session.commit_transaction` or
    `Session.rollback_transaction`: nothing else ends it."""

    @property
    def uuid(self) -> str: ...
    @property
    def dataspaces(self) -> List[str]: ...
    @property
    def read_only(self) -> bool: ...

class Subscription:
    """A subscription on a live session: to notifications (`Session.subscribe`), to channels
    (`Session.subscribe_channels`), to a producer's streaming (`Session.start_streaming`) or to the
    parts of a growing object (`Session.subscribe_parts`)."""

    @property
    def id(self) -> Optional[str]: ...
    @property
    def uri(self) -> Optional[str]: ...
    @property
    def kind(self) -> str: ...
    @property
    def channels(self) -> List[int]: ...
    @property
    def refused(self) -> Dict[int, Failure]: ...
    @property
    def closed(self) -> bool: ...
    @property
    def lost(self) -> int: ...
    def close(self) -> None:
        """End it. On a closed session it raises `ConnectionLost` and marks the subscription
        closed (it ended with the session); one made on an earlier connection is ended without a
        request."""
    def get(self, timeout: Optional[float] = None) -> Optional[Dict[str, Any]]: ...
    def __iter__(self) -> "Subscription": ...
    def __next__(self) -> Dict[str, Any]: ...
    def __enter__(self) -> "Subscription": ...
    def __exit__(self, *args: Any) -> bool: ...

class GrowingHeader(TypedDict):
    uri: str
    format: str
    data: bytes
    resource: Dict[str, Any]

class GrowingWriteReport(TypedDict):
    """What `Session.write_parts` and `write_rows` did. `stopped` is one of `source_ended`,
    `idle_timeout`, `max_parts`, `max_duration`, `refused`, `failed`, `unknown`. A write that
    did not stop cleanly, or had a part refused, raises `Incomplete` with this report; the one
    returned is complete (`complete` is True)."""

    sent: int
    acknowledged: int
    refused: int
    skipped: int
    batches: int
    stopped: str
    detail: Optional[str]
    refusal: Optional[Dict[str, Any]]
    complete: bool

class Session:
    """An open session with an ETP server. Use it as a context manager."""

    @property
    def url(self) -> str: ...
    @property
    def writing(self) -> bool: ...
    @property
    def warnings(self) -> List[str]: ...
    def ping(self) -> float: ...
    @property
    def negotiated(self) -> "Negotiated": ...
    def renew(self) -> Optional[float]: ...
    def events(
        self,
        *,
        to: Union[None, str, "os.PathLike[str]", Callable[[Dict[str, Any]], Any]] = None,
    ) -> Subscription:
        """The session's own events (`authorization_expiring`, `reauthorized`,
        `authorization_refused`, `timed_out`, `fault`, `closed`...); the subscription's `kind`
        is `"session"`."""
    def changes_since(
        self, dataspace: str, since: int, *, types: Optional[List[str]] = None
    ) -> Changes: ...
    def prefetch(self, uris: List[str], *, arrays: bool = True) -> Prefetch:
        """Objects, what they reference and their arrays' metadata in one request; REST only."""
    def subscribe(
        self,
        uri: str,
        *,
        depth: int = 1,
        scope: str = "targetsOrSelf",
        types: Optional[List[str]] = None,
        with_data: bool = False,
        to: Union[None, str, "os.PathLike[str]", Callable[[Dict[str, Any]], Any]] = None,
    ) -> Subscription: ...
    def subscribe_channels(
        self,
        channels: Sequence[Union[Dict[str, Any], str]],
        *,
        to: Union[None, str, "os.PathLike[str]", Callable[[Dict[str, Any]], Any]] = None,
    ) -> Subscription: ...
    def start_streaming(
        self,
        *,
        to: Union[None, str, "os.PathLike[str]", Callable[[Dict[str, Any]], Any]] = None,
    ) -> Subscription: ...
    def subscribe_parts(
        self,
        uri: str,
        *,
        with_data: bool = False,
        format: str = "xml",
        to: Union[None, str, "os.PathLike[str]", Callable[[Dict[str, Any]], Any]] = None,
    ) -> Subscription: ...
    def close(self) -> None: ...
    def __enter__(self) -> "Session": ...
    def __exit__(self, *args: Any) -> bool: ...
    def dataspaces(self) -> List[Dataspace]:
        """Raises `Incomplete` (`report["dataspaces"]`, `report["ended_by"]`) for a list the server
        cut short."""
    def resources(
        self,
        dataspace: str = "",
        *,
        depth: int = 1,
        scope: str = "targets",
        types: Optional[List[str]] = None,
        edges: bool = False,
        count: bool = False,
        active_status: Optional[str] = None,
    ) -> Resources:
        """Raises `Incomplete` (`report["resources"]`, `report["edges"]`, `report["ended_by"]`) for
        a list the server cut short."""
    def get_object(self, uri: str) -> Tuple[Dict[str, Any], List[str]]:
        """`(object, notes)`: `notes` what the tolerant reading assumed, empty when nothing."""
    def get_objects(
        self, uris: List[str]
    ) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, Failure], Dict[str, List[str]]]:
        """`(objects, errors, notes)`: `notes` only for the URIs that had any."""
    def put_objects(
        self,
        dataspace: str,
        objects: Sequence[Union[Dict[str, Any], str]],
        *,
        objects_per_island: Optional[int] = None,
        bytes_per_island: Optional[int] = None,
        only: Optional[List[str]] = None,
        well_known: bool = False,
        one_by_one: bool = False,
        format: Optional[str] = None,
        json: Optional[bool] = None,
        skip_present: bool = False,
        journal: Union[None, str, "os.PathLike[str]"] = None,
        split: Optional[str] = None,
        split_limit: Optional[int] = None,
        reconnect: int = 0,
        reconnect_pause: Optional[float] = None,
        resume_session: bool = False,
        strip_obj_prefix_fallback: bool = False,
        expected: Optional[Dict[str, int]] = None,
        overwrite: bool = False,
        progress: Optional[Callable[[Dict[str, Any]], Any]] = None,
    ) -> PushReport: ...
    def push_epc(
        self,
        path: Union[str, "os.PathLike[str]"],
        dataspace: str,
        *,
        objects_per_island: Optional[int] = None,
        bytes_per_island: Optional[int] = None,
        only: Optional[List[str]] = None,
        well_known: bool = False,
        one_by_one: bool = False,
        format: Optional[str] = None,
        json: Optional[bool] = None,
        skip_present: bool = False,
        journal: Union[None, str, "os.PathLike[str]"] = None,
        split: Optional[str] = None,
        split_limit: Optional[int] = None,
        reconnect: int = 0,
        reconnect_pause: Optional[float] = None,
        resume_session: bool = False,
        strip_obj_prefix_fallback: bool = False,
        expected: Optional[Dict[str, int]] = None,
        overwrite: bool = False,
        progress: Optional[Callable[[Dict[str, Any]], Any]] = None,
    ) -> PushReport: ...
    def reauthorize(self, token: str) -> None: ...
    def array_metadata(
        self, uri: str, paths: List[str]
    ) -> Tuple[List[ArrayMetadata], Dict[str, Failure]]: ...
    def read_array(
        self,
        uri: str,
        path: str,
        *,
        start: Optional[List[int]] = None,
        count: Optional[List[int]] = None,
        progress: Optional[Callable[[Dict[str, Any]], Any]] = None,
    ) -> Tuple["np.ndarray[Any, Any]", List[int]]: ...
    def put_arrays(
        self,
        uri: str,
        arrays: Dict[str, "np.ndarray[Any, Any]"],
        *,
        one_by_one: bool = False,
        progress: Optional[Callable[[Dict[str, Any]], Any]] = None,
    ) -> Tuple[List[str], Dict[str, Failure]]:
        """`(done, errors)`, keyed by the array's path in the resource."""
    def declare_array(
        self,
        uri: str,
        path: str,
        dimensions: List[int],
        dtype: Any,
        *,
        preferred: Optional[List[int]] = None,
    ) -> None: ...
    def put_subarray(
        self,
        uri: str,
        path: str,
        start: List[int],
        values: "np.ndarray[Any, Any]",
        *,
        declared: Optional[List[int]] = None,
    ) -> None: ...
    def delete_objects(
        self, uris: List[str], *, prune_contained: bool = False
    ) -> Tuple[Dict[str, List[str]], Dict[str, Failure]]: ...
    def put_dataspaces(
        self,
        dataspaces: List[str],
        *,
        custom_data: Optional[Dict[str, Union[str, List[str]]]] = None,
    ) -> Tuple[List[str], Dict[str, Failure]]: ...
    def delete_dataspaces(self, dataspaces: List[str]) -> Tuple[List[str], Dict[str, Failure]]: ...
    def start_transaction(
        self,
        dataspaces: Optional[List[str]] = None,
        *,
        read_only: bool = False,
        message: str = "",
    ) -> Transaction: ...
    def commit_transaction(self, transaction: Transaction) -> None: ...
    def rollback_transaction(self, transaction: Transaction) -> None: ...
    def supported_types(
        self,
        dataspace: str = "",
        *,
        scope: str = "targets",
        count: bool = False,
        empty: bool = False,
    ) -> List[SupportedType]:
        """Raises `Incomplete` (`report["types"]`, `report["ended_by"]`) for a list the server cut
        short."""
    def channel_metadata(
        self, uris: List[str]
    ) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, Failure]]: ...
    def get_ranges(self, ranges: Sequence[Union[Dict[str, Any], str]]) -> List[Dict[str, Any]]: ...
    def download_epc(
        self,
        dataspace: str = "",
        *,
        types: Optional[List[str]] = None,
        uris: Optional[List[str]] = None,
        arrays: bool = True,
        references: bool = False,
        path: Union[None, str, "os.PathLike[str]"] = None,
    ) -> Union[Packed, SavedPackage]:
        """The package in memory, or with `path` written to disk (a `SavedPackage`)."""
    def download(
        self,
        dataspace: str,
        directory: Union[str, "os.PathLike[str]"],
        *,
        types: Optional[List[str]] = None,
        format: str = "xml",
        batch_size: int = 50,
        overwrite: bool = False,
        reconnect: int = 3,
    ) -> DownloadReport:
        """The report of a complete download. One that is not (a failed object, a listing cut
        short, a listed URI that names no object) raises `Incomplete`, with the report in
        `.report`. `reconnect`: new sessions at most that many in a row, 0 never."""
    def parts_metadata(
        self, uris: List[str]
    ) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, Failure]]: ...
    def growing_headers(
        self, uris: List[str], *, format: str = "xml"
    ) -> Tuple[Dict[str, GrowingHeader], Dict[str, Failure]]: ...
    def put_growing_headers(
        self, headers: List[Dict[str, Any]]
    ) -> Tuple[List[str], Dict[str, Failure]]: ...
    def get_parts(
        self, uri: str, uids: List[str], *, format: str = "xml"
    ) -> Tuple[Dict[str, bytes], Dict[str, Failure]]: ...
    def get_parts_by_range(
        self,
        uri: str,
        interval: Union[Dict[str, Any], str],
        *,
        overlapping: bool = False,
        format: str = "xml",
    ) -> Dict[str, bytes]:
        """The parts, `{uid: bytes}`. An answer the server cut short raises `Incomplete`
        (`report["parts"]` what came, `report["ended_by"]` why): the range is not whole."""
    def put_parts(
        self, uri: str, parts: Dict[str, Union[bytes, str]], *, format: str = "xml"
    ) -> Tuple[List[str], Dict[str, Failure]]: ...
    def delete_parts(self, uri: str, uids: List[str]) -> Tuple[List[str], Dict[str, Failure]]: ...
    def replace_parts_by_range(
        self,
        uri: str,
        interval: Union[Dict[str, Any], str],
        parts: Optional[Dict[str, Union[bytes, str]]] = None,
        *,
        overlapping: bool = False,
        format: str = "xml",
    ) -> None: ...
    def parts_changes(
        self, uris: List[str], since: int, *, latest_only: bool = False
    ) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, Failure]]:
        """`since` is UTC microseconds."""
    def write_parts(
        self,
        uri: str,
        parts: Iterable[Union[None, Tuple[str, Union[bytes, str]], Dict[str, Any]]],
        *,
        format: str = "xml",
        batch_size: int = 1,
        batch_wait: float = 0.0,
        period: float = 0.0,
        idle_timeout: Optional[float] = None,
        max_parts: Optional[int] = None,
        max_duration: Optional[float] = None,
        poll: float = 0.2,
        keep_going: bool = False,
        journal: Union[None, str, "os.PathLike[str]"] = None,
        resume: bool = False,
    ) -> GrowingWriteReport:
        """The report of a complete write; a write that is not complete (a refused part, a failed
        source) raises `Incomplete` with that report in `.report`. A source that raises something
        that is not an `Exception` (`KeyboardInterrupt`) is re-raised."""
    def write_rows(
        self,
        uri: str,
        lines: Iterable[Optional[str]],
        *,
        row_format: str = "jsonl",
        part_format: str = "xml",
        md_uom: str = "m",
        angle_uom: str = "dega",
        station_type: str = "MD INCL and AZI",
        end_line: Optional[str] = None,
        created_at: Optional[int] = None,
        format: str = "xml",
        batch_size: int = 1,
        batch_wait: float = 0.0,
        period: float = 0.0,
        idle_timeout: Optional[float] = None,
        max_parts: Optional[int] = None,
        max_duration: Optional[float] = None,
        poll: float = 0.2,
        keep_going: bool = False,
        journal: Union[None, str, "os.PathLike[str]"] = None,
        resume: bool = False,
    ) -> GrowingWriteReport: ...

def connect(
    url: Optional[str] = None,
    token: Optional[str] = None,
    *,
    partition: Optional[str] = None,
    insecure: bool = False,
    writing: bool = False,
    types: Optional[List[str]] = None,
    keepalive: Optional[int] = None,
    at_once: Optional[int] = None,
    rest: Optional[bool] = None,
    user: Optional[str] = None,
    password: Optional[str] = None,
    token_url: Optional[str] = None,
    azure_tenant: Optional[str] = None,
    cognito_region: Optional[str] = None,
    client_id: Optional[str] = None,
    client_secret: Optional[str] = None,
    oauth_scope: Optional[str] = None,
    headers: Optional[Dict[str, str]] = None,
    token_source: Optional[Callable[[Optional[str]], Union[str, Tuple[str, Optional[float]]]]] = None,
    server: Optional[str] = None,
    confirm: Optional[str] = None,
) -> Session: ...
def probe(
    url: str,
    token: Optional[str] = None,
    *,
    partition: Optional[str] = None,
    insecure: bool = False,
    user: Optional[str] = None,
    password: Optional[str] = None,
    token_url: Optional[str] = None,
    azure_tenant: Optional[str] = None,
    cognito_region: Optional[str] = None,
    client_id: Optional[str] = None,
    client_secret: Optional[str] = None,
    oauth_scope: Optional[str] = None,
    headers: Optional[Dict[str, str]] = None,
) -> ServerInfo: ...
def uri(dataspace: str, qualified_type: str, uuid: str, *, version: Optional[str] = None) -> str: ...
def plan_push(
    path: Union[str, "os.PathLike[str]"],
    dataspace: str,
    *,
    objects_per_island: Optional[int] = None,
    bytes_per_island: Optional[int] = None,
    only: Optional[List[str]] = None,
    well_known: bool = False,
    format: Optional[str] = None,
    json: Optional[bool] = None,
    skip_present: bool = False,
    journal: Union[None, str, "os.PathLike[str]"] = None,
) -> PushPlan: ...
def md_interval(min: float, max: float, uom: str, depth_datum: str = "") -> Dict[str, Any]: ...
