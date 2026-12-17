# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.6.0](https://github.com/geosiris-technologies/retp/compare/retp-conformance-v0.5.0...retp-conformance-v0.6.0) - 2026-12-17

### Added

- *(conformance)* the writes of Store (4) the certification suite checks
- *(conformance)* the three checks of a failed authentication
- *(conformance)* the read checks the certification suite makes mandatory
- *(conformance)* growing checks, and channels.ranges that can fail

### Fixed

- *(conformance)* even message ids in the authorize checks, and a protocol the client really did not request
- *(conformance)* its own defects, and what the client tolerates is reported

### Other

- *(conformance)* answer clippy
- *(conformance)* format the certification checks
- Merge branch 'conformance/certification-reads' into conformance/certification-writes

## [0.5.0](https://github.com/geosiris-technologies/retp/compare/retp-conformance-v0.4.0...retp-conformance-v0.5.0) - 2026-12-03

### Other

- update Cargo.lock dependencies

## [0.4.0](https://github.com/geosiris-technologies/retp/compare/retp-conformance-v0.3.0...retp-conformance-v0.4.0) - 2026-11-19

### Added

- *(catalog)* [**breaking**] add otherRelevantDataCountries to the write defaults
- *(client)* [**breaking**] ask the server for the lost session, opt-in (native::Resuming)
- *(client)* [**breaking**] the data partition is a header and nothing else
- *(client)* [**breaking**] the headers a server wants in addition, given once with the endpoint

### Fixed

- *(push)* [**breaking**] roll back a refused commit, keep the code of a refused start, name the missing references
- *(client)* an extra header cannot say its value in an error, a Debug or to another host

### Other

- *(deps)* [**breaking**] move to energyml 0.4.0

## [0.3.0](https://github.com/geosiris-technologies/retp/compare/retp-conformance-v0.2.0...retp-conformance-v0.3.0) - 2026-10-16

### Added

- *(cli)* a catalogue of servers, named, their secrets by reference

### Other

- *(deps)* energyml 0.3.0

## [0.2.0](https://github.com/geosiris-technologies/retp/compare/5248f7e...retp-conformance-v0.2.0) - 2026-10-15

### Added

- *(cli)* retp mcp, one dataspace of an ETP server as MCP tools
- *(etp-store)* [**breaking**] the storage interface of energyml 0.2 on an ETP dataspace
- *(python)* the retp Python bridge, and the release flow of energyml-rust

### Other

- *(deps)* energyml 0.2.0
