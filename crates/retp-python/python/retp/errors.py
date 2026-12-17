"""The exceptions of retp, from the most general down.

    RetpError
    +-- Unsupported          the case is not supported; the message names it
    +-- SessionRefused       the session could not be opened (offer, server)
    +-- AuthorizationNeeded  the server wants credentials
    +-- ConnectionLost       the connection is gone: open a new session
    |   +-- OutcomeUnknown   it fell while a request was out: whether it was
    |                        applied is unknown (a retried write may write twice)
    +-- NotSent              the request was not sent; the session is untouched
    |   +-- SessionBusy      another thread is using the session: one request
    |                        at a time per session
    +-- ServerError          the server answered with an error (`.code`, `.name`, `.description`)
    +-- TimedOut             no answer in time
    +-- AnswerRefused        the answer arrived and could not be taken
    +-- LocalError           an object or a package could not be read or written
    +-- Incomplete           a call did not go through in full (`.report` holds all of it)
        +-- PushIncomplete   a push did not go through in full (`.report`)

`Incomplete` is the one rule for a result that is not whole: a download with a failed object, a
write that stopped at a refused part, a list the server cut short, a range cut short. What the
call did is real and is in `.report`; the call never returns it as if it were complete.

A wrong argument is a plain `ValueError`, with two exceptions that are a `TypeError`: a `values`
array whose element type does not cross (`put_arrays`, `put_subarray`), and a `to=` that is
neither a path nor a callable (the subscriptions).

The classes live in the compiled extension, because that is where the failure
is classified, from the Rust client's own `ClientError`.
"""

from ._core import (
    AnswerRefused,
    AuthorizationNeeded,
    ConnectionLost,
    Incomplete,
    LocalError,
    NotSent,
    OutcomeUnknown,
    PushIncomplete,
    RetpError,
    ServerError,
    SessionBusy,
    SessionRefused,
    TimedOut,
    Unsupported,
)

__all__ = [
    "AnswerRefused",
    "AuthorizationNeeded",
    "ConnectionLost",
    "Incomplete",
    "LocalError",
    "NotSent",
    "OutcomeUnknown",
    "PushIncomplete",
    "RetpError",
    "ServerError",
    "SessionBusy",
    "SessionRefused",
    "TimedOut",
    "Unsupported",
]
