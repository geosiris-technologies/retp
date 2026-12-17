# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.6.0](https://github.com/geosiris-technologies/retp/compare/retp-proto-v0.5.0...retp-proto-v0.6.0) - 2026-12-17

### Added

- *(client)* growing data objects, protocols 6 and 7, continuous writing and watching

### Fixed

- *(conformance)* its own defects, and what the client tolerates is reported

## [0.4.0](https://github.com/geosiris-technologies/retp/compare/retp-proto-v0.3.0...retp-proto-v0.4.0) - 2026-11-19

### Added

- *(client)* [**breaking**] Event and ClientError are non-exhaustive
- *(client)* renew the authorization of an open session, credentials from a source, and a typed handshake refusal
- *(proto)* OSDU's ResumeSession, a lost session asked back on a new connection

### Fixed

- *(proto)* the Debug of a handshake shows no header that may carry a secret

## [0.3.0](https://github.com/geosiris-technologies/retp/compare/retp-proto-v0.2.0...retp-proto-v0.3.0) - 2026-10-16

### Added

- *(proto,client,cli)* emit tracing events rather than log records
- *(proto)* an offer as the ServerCapabilities a server publishes
- *(client)* a live session that pushes what arrives unasked, without polling

## [0.2.0](https://github.com/geosiris-technologies/retp/compare/5248f7e...retp-proto-v0.2.0) - 2026-10-15

### Other

- released with the rest of the workspace at 0.2.0
