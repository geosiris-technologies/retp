# Conformance checker

`retp-conformance` judges an ETP v1.2 server against what the specification
makes **mandatory**, and writes the report a provider can act on. It is a
separate crate from the client, and nothing else in the workspace depends on
it: what a server is judged on must never leak into what the client tolerates.

```sh
retp-conformance wss://etp.example.com/etp --out report.md --json report.json
```

## One check, one cited rule, one verdict

Every check yields a finding: an id, the section of the specification, **the
rule in its own words**, the protocol, a verdict, and *what was observed*. A
provider reading the failures table has the rule to read and the observation to
fix.

Five verdicts, and the difference between them is the report:

| Verdict | Meaning |
|---|---|
| `Pass` | the rule was observed to hold |
| `Fail` | the rule was observed to be broken |
| `Tolerated` | the fault was taken as meant by the client (a deviation the negotiation accepts) |
| `NotApplicable` | the server does not announce the protocol; the specification only makes a protocol mandatory when announced |
| `NotChecked` | no check exists, or there was nothing to observe |

A check that could not observe answers `NotChecked`, **never** `Pass`: a green
report on an unreachable server would be the worst possible result.

## Order and scope

The order is a client's: session, dataspaces, the content of a dataspace, an
object; each step passes what it found to the next, and the next says
`NotChecked` when there is nothing. Wire rules (odd, increasing message ids,
correlation, final-message flag) are verified on everything the run received,
not on a request chosen to pass.

**Writes only happen with `--write`**, in a dataspace named for the suite,
created and then deleted whatever happens in between. A dataspace the server
already lists is never written into.

## The errors and filters of the reads

What a server answers to a bad read is checked by key, with the code the
specification names. They are all reads, run without `--write`, and the code is
in `certification_reads.rs`.

| Check | The rule | Fails when |
|---|---|---|
| `store.get.invalid-uri` | a malformed URI in a map is EINVALID_URI (9) under its key, the other keys are still returned (§9.2.1.1) | another code, a lost key, one error for the whole request |
| `store.get.unsupported-type` | a data object type the session did not negotiate is EDATAOBJECTTYPE_NOTSUPPORTED (16) (§5.2.2) | ENOT_FOUND, an object, no key |
| `discovery.object-not-found` | GetResources on an absent object is ENOT_FOUND (11) (§8.2.1) | an empty listing, another code |
| `discovery.type-filter.unsupported` | a `dataObjectTypes` filter on a type not negotiated is 16 (§8.2.2) | an empty listing, another code |
| `discovery.type-filter` | traverse, then filter: every resource is of a type asked for and was in the unfiltered listing (§8.2.1.1) | a resource of another type, or one the unfiltered listing lacks |
| `discovery.empty` | a request that finds nothing is one message, FIN, empty (§8.2.1) | an error, no FIN, resources |
| `discovery.dataspace-scope` | scope and depth are ignored on a dataspace URI (§8.2.2) | two different listings |
| `discovery.deleted.future` | a `deleteTimeFilter` in the future gives an empty answer with FIN (§8.2.1.2) | resources, an error, no FIN |
| `discovery.deleted.retention` | a filter older than `ChangeRetentionPeriod` is ERETENTION_PERIOD_EXCEEDED (5001) (§8.2.1.2) | an answer, another code |
| `timestamps.micros` | `storeCreated`, `storeLastWrite` and `currentDateTime` are microseconds from the Unix epoch (§3.12.5.1) | a stamp that reads as milliseconds or seconds, or a date in the future |
| `wire.exception-shape` | a ProtocolException fills `error` or `errors`, never both (§3.7.2.1) | an exception that fills both |
| `core.open-session.session-id.distinct` | two sessions never share an id (§5.2.2) | the same id twice |

The two checks on a type the session did not negotiate need a type no
negotiated wildcard covers: when every release is negotiated they say `not
checked`, and why.

## Options worth knowing

| Option | Effect |
|---|---|
| `--server <NAME>`, `-s`, or `@NAME` first | a server of the [catalogue](cli.md#server-catalogue) instead of the URL and the login options |
| `--rest` | check an OSDU Reservoir DDMS REST API; wire-only rules answer `NotApplicable` |
| `--insecure` | do not verify the certificate |
| `--header <NAME=VALUE>` (`-H`, repeatable) | the [headers the server wants](cli.md#headers-a-server-wants), sent with every request of the pass |
| `--tls-fallback` | verify it; if it fails, report `tls.chain` as failed and run the rest unverified |
| `--write`, `--write-dataspace`, `--dataspace-custom KEY=VALUE`, `--write-fallback-dataspace` | the checks that write, and what a store needs to create a dataspace |
| `--dataspace`, `--type` | where to read, and which types to ask for |
| `--out`, `--json` | Markdown report (or JSON by extension), and a JSON copy beside it |

Logins and secrets are the CLI's (`ETP_TOKEN`, ...): see [Command line](cli.md).

## The checker is checked against a fake

The tests run the checks against an in-memory store with a **button per rule**
a store can break without the session refusing. Each test turns one button and
reads the verdict that must turn red. Adding a check means adding the button
that makes it fail; otherwise it may be looking at nothing.
