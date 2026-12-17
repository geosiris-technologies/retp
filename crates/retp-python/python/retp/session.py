"""A session with an ETP server: its dataspaces, objects and arrays.

    import retp

    with retp.connect("wss://etp.example.org/", token=token) as session:
        space = session.dataspaces()[0]
        listed = session.resources(space["path"])
        objects, errors, notes = session.get_objects([r["uri"] for r in listed["resources"]])
        values, dimensions = session.read_array(uri, "/RESQML/.../points")

`retp.connect` opens it, over an ETP WebSocket or, with `rest=True`, over the
Reservoir DDMS REST API. The token you pass (or the login: a user and a
password, an OAuth 2.0 token endpoint, Azure AD, AWS Cognito) is handed to the
Rust client and kept nowhere else: it is not in `repr(session)`, not in
`session.url`, not in an exception message. A URL that carries credentials
(`wss://user:pass@host`) is refused by name: it would be shown in all of those. A session is read-only by default
and refuses to write by name; open it with `writing=True` to put or delete
objects, create or delete dataspaces, or open a transaction.

Methods, and the Rust function each one calls:

    dataspaces            retp_client::list_dataspaces
    resources             retp_client::list_resources
    supported_types       retp_client::list_supported_types
    get_object(s)         retp_client::get_data_objects, then the registry
                          (`get_object` gives `(object, notes)`, `get_objects`
                          `(objects, errors, notes)`)
    put_objects           energyml_etp_store::push::push (see DESIGN.md, section 9);
                          push::push_resumable with reconnect=
    push_epc              the same, from an EPC file
    delete_objects        retp_client::delete_data_objects
    put_dataspaces        retp_client::put_dataspaces
    delete_dataspaces     retp_client::delete_dataspaces
    start_transaction     retp_client::start_transaction (a `Transaction`)
    commit_transaction    retp_client::commit_transaction
    rollback_transaction  retp_client::rollback_transaction
    array_metadata        retp_client::arrays::array_metadata
    read_array            retp_client::arrays::read_arrays / read_regions
    channel_metadata      retp_client::channels::channel_metadata
    get_ranges            retp_client::channels::get_ranges
    download_epc          energyml_etp_store::pack::pack
    subscribe             retp_client::live::LiveSession::subscribe_to (a `Subscription`)
    reauthorize           Remote::reauthorize
    ping, close           Remote::ping, Remote::close
    put_arrays, declare_array, put_subarray
                          retp_client::arrays::write_arrays_with, declare_arrays,
                          write_subarrays
    subscribe_channels, start_streaming, subscribe_parts
                          retp_client::live::LiveSession::subscribe_channels_to,
                          start_streaming_to, subscribe_parts_to
    download              retp_client::download::download_resumable
    parts_metadata, growing_headers, put_growing_headers, get_parts, get_parts_by_range,
    put_parts, delete_parts, replace_parts_by_range, parts_changes
                          retp_client::growing (GrowingObject, protocol 6)
    write_parts, write_rows
                          retp_client::growing::writer::GrowingWriter
    negotiated, renew, events, changes_since, prefetch
                          what the session agreed, the credential source, the session's own
                          events, the catch-up, the REST API's prefetch

`retp.plan_push(path, dataspace)` is energyml_etp_store::push::dry_run: what
`push_epc` would send, with no session. A push's report says why it stopped in
`report["stop"]` (push::Report::diagnosis), beside the sentence of
`report["stopped"]`.

`retp.uri(dataspace, qualified_type, uuid)` builds an object's canonical URI
(energyml_core::identifiers::EtpUri::object_versioned).

A failure is an exception of `retp.errors`; an unsupported case raises
`retp.Unsupported` and names it. A call never returns an empty result to mean
"not supported" or "not found", and never returns a result that is not whole as if
it were: a download, a write or a list that did not go through in full raises
`retp.Incomplete`, with all of it in `.report`.
"""

from ._core import Session, Subscription, Transaction

__all__ = ["Session", "Subscription", "Transaction"]
