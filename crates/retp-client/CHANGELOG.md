# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.6.0](https://github.com/geosiris-technologies/retp/compare/retp-client-v0.5.0...retp-client-v0.6.0) - 2026-12-17

### Added

- *(client)* WriteReport::is_complete, one place for what a complete write is
- *(client)* live subscriptions to the parts of growing data objects (GrowingObjectNotification 7)
- *(client)* live subscriptions to channels (ChannelSubscribe 21, ChannelStreaming 1)
- *(client)* growing data objects, protocols 6 and 7, continuous writing and watching

### Fixed

- *(client)* a route belongs to the live session that made it
- *(client)* a replacement sent in several messages is given as one event
- *(client)* each object of a put keeps its own answer from the tenth on

### Other

- *(python)* format the review fixes, and expect_err
- format the live subscriptions, the array door and the bridge lifecycle
- *(client)* mark the new growing types non_exhaustive before their first release
- *(client)* a link the label already resolves

### Added

- *(client)* live channel subscriptions: `LiveSession::subscribe_channels_to`, `unsubscribe_channels_from`, `start_streaming_to` and `stop_streaming_from` route ChannelSubscribe (21) and ChannelStreaming (1) to a destination, the route set before the request leaves
- *(client)* live subscriptions to the parts of growing data objects (protocol 7): `LiveSession::subscribe_parts_to` and `unsubscribe_parts_from`, routed by the subscription's uuid with the new `Filter::PartSubscription`; the JSON of a protocol 7 arrival names its subscription

## [0.4.0](https://github.com/geosiris-technologies/retp/compare/retp-client-v0.3.0...retp-client-v0.4.0) - 2026-11-19

### Added

- *(client)* read_regions_with takes the metadata the caller already holds
- *(client)* re-export retp-types, retp-proto and retp-avro
- *(catalog)* [**breaking**] add otherRelevantDataCountries to the write defaults
- *(client)* [**breaking**] ask the server for the lost session, opt-in (native::Resuming)
- *(client)* customData as plain JSON both ways, and a renewal for every transport
- *(client)* [**breaking**] the data partition is a header and nothing else
- *(client)* [**breaking**] the headers a server wants in addition, given once with the endpoint
- *(client)* [**breaking**] Event and ClientError are non-exhaustive
- *(client)* renew the authorization of an open session, credentials from a source, and a typed handshake refusal
- *(proto)* OSDU's ResumeSession, a lost session asked back on a new connection

### Fixed

- *(client)* bound the HTTP body and the WebSocket message a server can send
- *(push)* [**breaking**] roll back a refused commit, keep the code of a refused start, name the missing references
- *(client)* a quote in a dataspace path is written twice in its URI
- *(client)* an extra header cannot say its value in an error, a Debug or to another host

### Other

- *(client)* do not link a private item from public documentation
- *(deps)* bump tokio-tungstenite from 0.27.0 to 0.30.0
- *(deps)* [**breaking**] move to energyml 0.4.0
- *(client)* a request that carries a secret header follows no redirection
- *(client)* what a credential source promises is said on the trait
- *(client)* renewing at the server's warning with a source of your own, and an example

## [0.3.0](https://github.com/geosiris-technologies/retp/compare/retp-client-v0.2.0...retp-client-v0.3.0) - 2026-10-16

### Added

- *(proto,client,cli)* emit tracing events rather than log records
- *(cli,python)* subscribe to notifications that arrive as they come
- *(client)* a live session that pushes what arrives unasked, without polling

### Other

- *(deps)* energyml 0.3.0

## [0.2.0](https://github.com/geosiris-technologies/retp/compare/5248f7e...retp-client-v0.2.0) - 2026-10-15

### Added

- *(cli)* retp mcp, one dataspace of an ETP server as MCP tools
- *(etp-store)* blocks, declarations, JSON objects, custom data, and the storage contract
- *(etp-store)* [**breaking**] the storage interface of energyml 0.2 on an ETP dataspace
- *(python)* the retp Python bridge, and the release flow of energyml-rust

### Other

- *(deps)* energyml 0.2.0
