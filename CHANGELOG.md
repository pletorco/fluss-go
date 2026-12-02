# Changelog

All notable user-visible changes to fluss-go are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Until v1, exported APIs remain experimental and prereleases may contain
breaking changes.

## [Unreleased]

### Changed

- Updated the pinned Trivy scanner for CI and daily security monitoring to
  v0.77.0. The scan and notification policies are unchanged.

## [v0.2.0-beta.5] - 2026-11-27

### Added

- Exposed the server's optional per-bucket next log offset in row and typed
  KV current-state scans for snapshot-to-CDC handoff.

### Fixed

- Returned ready log rows without incurring a long server wait on an empty
  peer bucket.
- Refreshed and retried a stateless log batch scan once after leader failover,
  without crossing table or partition identities or replaying KV sessions.
- Clarified Fluss 1.0 limits on snapshot lease renewal and FIRST column
  placement without changing the server requests.

- Retained undelivered typed log, current-state, and snapshot scan pages when
  an application codec fails. Retrying the poll neither skips rows nor replays
  the underlying read, and completion waits for successful typed delivery.
- Invalidated revoked filesystem credentials before notifying receivers
  rather than retaining them if a receiver failed.
- Kept jittered filesystem token renewal before the usable deadline and
  capped the final retry delay.
- Encoded Fluss 1.0 physical keys for partitioned KV writes and lookups,
  excluding partition columns from stored keys and default bucket routing.
  See [KV key compatibility](docs/data-operations.md#kv-key-compatibility)
  before upgrading a table written by an older fluss-go client.
- Rejected keyed KV reads and writes on lake-bound tables before using an
  incompatible physical key, including Paimon tables with tiering disabled.
- Encoded wide DECIMAL values in Java's minimal signed form at negative
  byte-width boundaries, fixing interoperability for affected primary and
  bucket keys. Existing row values still decode; review the
  [key cutover guidance](docs/data-operations.md#kv-key-compatibility).
- Rejected sub-millisecond `TIME` values in compacted and indexed rows and
  keys rather than silently truncating them. Native Arrow retains its
  precision-specific time representation.
- Waited for a canceled snapshot read to return before closing its provider
  resources, preventing cleanup from racing with an active read.
- Preserved failures reported with the final bytes of remote log and snapshot
  reads, and rejected overlong or stalled streams without a confirmed EOF.
- Retained in-flight KV scan requests across caller cancellation or deadlines,
  so the next poll resumes without replaying a sequence or reopening a session.
- Removed the implicit total-row cap on KV current-state scans. The default
  1,024-row limit and `WithBatchLimit` now bound each poll, not the entire scan.
- Corrected the KV snapshot offset documentation: resume log reads directly
  at the returned offset; adding one skips the first post-snapshot change.
- Refreshed a stale leader route when a single-bucket `ListOffsets` reply
  reports a routing error in its response body.
- Closed connections that finish after their shared setup was abandoned
  instead of letting them replace a live cached connection.
- Applied the connection timeout through TLS, API negotiation, and
  authentication, so a silent coordinator seed cannot starve later seeds.
- Preserved completed RPC responses when a peer disconnects immediately after
  replying, so a known acknowledgment is not mistaken for a connection failure.
- Canceled schema waits during point and prefix lookup decoding when the
  lookuper closes, without interrupting other readers of the shared schema.
- Kept partition metadata tied to its parent table ID, rejecting stale table
  handles after drop and recreation instead of combining old and new IDs.
- Opened append writers using the target partition's actual bucket count, so
  partitions created before and after a change to the table default remain writable.
- Treated an omitted log format as Fluss 1.0's ARROW default. Row appends
  require tables explicitly configured for COMPACTED or INDEXED.
- Validated every Arrow row against the selected log partition before
  accepting the batch, preventing writes to the wrong partition.
- Rejected automatic row routing on lake-bound log tables with a bucket key,
  preventing Go and Java from placing the same key in different buckets.
- Rejected non-append changes before queuing an Arrow log write and encoded
  accepted batches as append-only, preventing changelog events in log tables.
- Rejected insert-if-missing lookups on partitioned tables up front because
  Fluss 1.0 cannot insert using the canonical physical lookup key.
- Left write offsets unknown when a successful Append or Upsert reply omits
  its offset, rather than deriving offsets from protobuf's default zero.
- Included the resolved routing bucket count in log-table batch scans, so
  `LIMIT_SCAN` works for both existing and new partitions after rescaling.
- Continued waiting for Fluss rebalance operations through the active move
  state, returning only a defined terminal status.
- Routed primary-key reads and writes by the table or partition's actual
  bucket count, even when a bucket temporarily has no leader.
- Reported the Fluss 1.0 limitation on partial upserts of a `NOT NULL`
  auto-increment column before dispatch, instead of an unrelated row error.
- Kept throttled KV buckets out of the active RPC slots so healthy buckets
  can continue writing.
- Returned an explicit error when a scan cannot resolve all bucket leaders,
  and refreshed cached leaderless routes so they can recover after election.
- Reloaded schemas for recreated tables even when the path and schema ID
  match the dropped table.
- Kept required zero precision and scale fields in Fluss schema JSON so DDL
  accepts types such as `TIME(0)`, `TIMESTAMP(0)`, and `DECIMAL(20,0)`.
- Rejected conflicting column and logical-type nullability before row or
  Arrow encoding and DDL. Set both flags consistently on typed columns.
- Assigned missing field IDs without mutating nested caller schemas, allowing
  the same descriptor to be serialized or used for multiple DDL calls.
- Prevented canceled table and partition refreshes from overwriting newer
  routing metadata after their last waiter left.
- Honored caller deadlines while log and batch polls wait for an active poll
  to finish.
- Kept caller-supplied reader schemas from replacing shared server metadata
  used by subsequent table lookups and record decoding.
- Detached active reader and upsert metadata from caller-owned tables, and
  made log scanner schema results safe to mutate without affecting the scan.
- Rejected null values in historical Arrow columns mapped to a required
  target, matching row schema evolution.
- Preserved the server's filtered progress when a bounded log scan delivers
  every eligible record, so it can finish at its stopping offset.
- Corrected Fluss 1.0 log-batch framing for magic 1 (optional statistics)
  and magic 2 (statistics and leader epoch) in the row and Arrow codecs.
- Accepted narrower projections returned by snapshot providers and reported
  inconsistent row widths as validation errors.
- Rejected nil snapshot readers during open, rather than panicking on the
  first poll when a provider or decoder returns no reader and no error.
- Required an explicit producer offset registration result and documented
  that a live registration is left unchanged.

### Changed

- Reduced metadata refresh and invalidation work by updating only the affected
  cache entry, without copying unrelated tables and partitions.
- Released completed batch references from Append and Upsert queues so their
  encoded data can be reclaimed.
- Reused schema mappings across decoded rows in log batches and KV pages,
  reducing allocation and repeated column compatibility checks.
- Aligned the root requirements and install commands for all four adapters
  with `v0.2.0-beta.5`. Updated Arrow Go to `v18.9.0` and the optional S3
  module's AWS SDK service package to `v1.116.0`.

## [v0.2.0-beta.4] - 2026-11-17

### Fixed

- Rejected typed-nil decimal pointers with `ErrInvalidRow` instead of panicking
  in row encoders and writers, including nested values and decimal keys.
  Untyped `nil` remains SQL NULL and non-nil decimal zero remains a value.
- Isolated `GetTable` schema metadata from the client schema cache and other
  returned tables, including nested logical types and key definitions. Cache
  insertion snapshots inputs while internal record decoding still shares
  immutable cached schemas without per-record metadata copies.
- Made append and upsert writer command admission cancelable, including
  mutation submission, `Flush`, and `Close` under command-queue contention.
  Canceled waiters release their buffer slots without interrupting accepted
  writes or changing the retained shutdown result.
- Preserved undelivered KV scan pages when decoding or historical-schema
  lookup fails or is canceled. Retrying `Poll` now decodes the retained page
  before requesting another, including after a terminal server response.
- Made transport frame-write admission cancelable, so a queued request can
  return at its own deadline or on connection close without waiting for a
  blocked earlier write or changing that write's socket deadline. Outgoing
  frame allocation now happens only after write admission.
- Preserved background batch failures in log and upsert writer `Flush` and
  `Close`, including failures completed before the barrier. Repeated flushes
  retain original causes, and poisoned-bucket errors now preserve those causes
  for `errors.Is` and `errors.As`.
- Snapshotted append rows and bucket keys before returning from `Append`, so
  caller reuse of byte slices, nested containers, and decimals cannot change
  queued payloads or routing. Indexed batching now counts the encoded indexed
  row bytes instead of compacted row sizes.
- Prevented canceled or interrupted multi-bucket log polls from skipping records
  that were fetched but never returned. Offsets and row-limit accounting now
  commit with the successful result while preserving subscription changes.

### Changed

- Replaced the unavailable public MinIO test image with official RustFS 1.0.6
  pinned by digest. S3 adapter service assertions are unchanged; RustFS is
  test infrastructure requiring no cloud credentials, not a runtime dependency.
- Aligned all optional adapter root requirements and installation examples with
  `v0.2.0-beta.4`; root and adapter modules should be upgraded together.
- Reduced append admission allocations by snapshotting schema metadata once
  per writer, validating row values without rebuilding schema lookups, and
  reusing precomputed bucket-key positions. Standalone codecs still validate
  caller schemas on every call; writer input ownership and batch limits remain
  unchanged.
- Updated the pinned Trivy release used by the repository security and
  dependency-license gates to v0.76.2.
- Changed the scheduled CVE scan from weekly to daily. A failed scheduled scan
  now opens or updates a deduplicated GitHub issue, and a later successful scan
  closes the recovered alert.
- Added a daily latest-stable Trivy release gate. Version drift fails the
  workflow and includes the pinned version, latest version, release link, and
  security-scan result in the alert issue so the tool update can be actioned.

## [v0.2.0-beta.3] - 2026-11-14

### Changed

- Raised the module, workspace, recommended toolchain, and compatibility-test
  baseline to Go 1.26.11. Go 1.25 is no longer supported.
- Updated Goldmark to 1.8.7, the Alibaba Cloud OSS SDK to 1.6.1,
  OpenTelemetry APIs to 1.47.0, the AWS SDK core to 1.48.0, and the AWS S3
  client to 1.114.10.
- Updated all optional adapter modules to require and install with the beta.3
  release.
- Consolidated Dependabot updates at the Go workspace root and grouped related
  AWS SDK and OpenTelemetry modules to avoid duplicate adapter update pull
  requests.

### Security

- Updated `github.com/klauspost/compress` to 1.20.2 in the root and all adapter
  modules to fix `CVE-2026-116591` (`GO-2026-6865`).
- Required patched Go standard libraries for `CVE-2026-111943`
  (`GO-2026-6809`) and `CVE-2026-97031` (`GO-2026-6607`).

## [v0.2.0-beta.2] - 2026-09-29

### Added

- Added server-side predicate pushdown for log scanners: `fgo.Col`,
  `fgo.And`, `fgo.Or`, and `fgo.WithScanFilter` build a Fluss 1.0 predicate
  that skips non-matching Arrow log batches. Results are a superset of the
  matching rows, so callers must still apply the predicate.

### Changed

- Closing an upsert writer no longer waits for a pending KV backpressure
  delay of up to one minute before sending its final batches.
- Connection setup failures now also report a failure to close the partially
  established connection, joined to the original error.
- Writer retry execution returns an error instead of panicking when it is
  called with an unvalidated retry policy.
- Updated the AWS S3 client to 1.113.2 and all optional adapter modules to
  require and install with the beta.2 release.
- Updated the pinned Trivy release used by the security gates to v0.74.0. CI now
  runs the full verification suite on Go 1.26 and build, unit, and race
  compatibility checks on Go 1.25.

## [v0.2.0-beta.1] - 2026-09-22

### Added

- Added the Apache Fluss 1.0 protocol baseline with 67 API keys through 1066,
  76 error codes through 74, regenerated protobuf messages, and the upstream
  1.0 provenance record.
- Added server-side KV scan sessions with bounded response bytes, ordered call
  sequences, terminal and empty-bucket handling, cancellation, and explicit
  close for unfinished scanners.
- Added database alteration, cluster health, remote-log manifest listing,
  active KV snapshot listing, and table bucket-count alteration APIs.
- Added replica, ISR, leader epoch, bucket-count epoch, remote-data directory,
  and per-partition bucket-count metadata.
- Added Fluss 1.0 KV storage-pressure results and bounded cooperative
  backpressure for upsert writers.

### Changed

- Dropped Apache Fluss 0.9.1 compatibility. Fluss 0.9.1 applications must stay
  on fluss-go `v0.1.0-beta.11`; Fluss 1.0 applications use
  `v0.2.0-beta.1`.
- Updated routing requests to carry the authoritative table or partition
  bucket count, including after rescaling, and made dynamic partition creation
  wait for an assigned tablet leader.
- Negotiated the Fluss 1.0 versions of existing log, KV, lookup, prefix lookup,
  snapshot metadata, and table alteration operations. Log scans now honor
  `filtered_end_offset`.
- Updated the root and HDFS, OSS, OpenTelemetry, and S3 adapter release
  requirements to `v0.2.0-beta.1`.
- Updated Arrow-Go to 18.8.0, Goldmark to 1.8.6, the AWS SDK core to 1.47.0,
  and the AWS S3 client to 1.113.1, with their resolved compression and SDK
  support modules.

### Compatibility

- Verified plaintext, SASL PLAIN, externally terminated TLS, catalog, data,
  schema evolution, scan-session, administration, leader failover,
  coordinator recovery, and reliability workflows against the digest-pinned
  Apache Fluss 1.0.0 image.
- Arrow predicate pushdown and historical lake partition routing remain
  explicitly unsupported. The release remains pure Go and does not wrap the
  Fluss Rust core.

## [v0.1.0-beta.11] - 2026-09-07

### Changed

- Raised the recommended Go toolchain to 1.26.6 and the supported patched Go
  minimums to 1.25.13 and 1.26.6.
- Updated the root protobuf runtime to 1.36.12, the optional OpenTelemetry API
  adapter to 1.46.0, the optional Alibaba Cloud OSS SDK adapter to 1.6.0, and
  the optional AWS SDK adapter to core 1.45.1 and S3 1.110.0. These maintenance
  updates do not change the exported fluss-go API or Fluss wire behavior.
- Updated the GitHub Actions Task installer to 2.2.0.

### Security

- Required Go releases containing the standard-library fixes for
  `GO-2026-5972` and `GO-2026-6090`.

## [v0.1.0-beta.10] - 2026-08-04

### Added

- Added a complete mapping of the 39 Apache Fluss 0.9.1 client configuration
  keys to direct Go equivalents, intentional Go-specific controls, and
  unsupported Java-only settings.

### Changed

- Renamed the experimental `fgo` and `fadm` APIs to use Apache Fluss
  terminology before RC. Append and upsert writers, lookupers, bootstrap
  servers, server nodes and types, metadata descriptors and info objects, and
  admin `Get*` operations now follow the pinned Fluss 0.9.1 client vocabulary.
  Public configuration uses Fluss terms including connect timeout, writer batch
  timeout, no-key assigner, log fetch limits, lookup batch limits, and
  filesystem-token renewal settings. Java-only memory, JAAS, JMX, and Netty
  controls are documented rather than copied into the Go API.
  This is an intentional breaking change without deprecated aliases; the
  complete migration table is in `docs/public-api-stability.md`.
- Kept generated `pkg/fmsg` names unchanged because they follow the pinned
  `FlussApi.proto` wire contract rather than the hand-written client API.
- Updated all optional adapter modules to require and install with the beta.10
  root client because their source uses the renamed public API.

## [v0.1.0-beta.9] - 2026-08-01

### Fixed

- Kept the long-lived `fgo.Client` open when a failed managed Coordinator
  connection is replaced, so `OpenTable`, `fadm.DescribeTable`, schema reads,
  metadata routing, and child resource construction continue through the new
  transport. Explicitly closed clients now reject every request and resource
  constructor, including snapshot providers, with `ErrClosed`.
- Accepted byte-limited log fetch responses that end with an incomplete trailing
  record batch, preserving every complete row or Arrow batch and resuming the
  next fetch at the last complete offset instead of reporting a malformed batch.

## [v0.1.0-beta.8] - 2026-08-01

### Added

- Added public-beta security, support, contribution, conduct, and structured
  issue-reporting guidance for external users and contributors.
- Added a live Apache Fluss 0.9.1 regression that starts a log scan inside a
  server-returned record batch and rejects every record before the requested
  inclusive offset.

### Changed

- Updated every optional adapter module to require the beta.8 root client so
  adapter-only installations also select the corrected scanner behavior.

### Fixed

- Prevented explicit and timestamp-based log scans from exposing row or Arrow
  records before the resolved inclusive start offset. Trimming now applies to
  local and remote-log payloads before row limits and stopping offsets, keeps
  Arrow base offsets and change vectors aligned, and prevents fetch offsets
  from moving backwards.
- Enforced `LIMIT_SCAN` bounds across oversized KV, row, Arrow, and mixed-format
  responses, and applied configured projections to Arrow batch results.
- Recomputed stopping-offset completion after bucket subscription changes so
  resubscribing can resume a completed bounded scan and unsubscribed buckets
  cannot prevent the remaining scan from completing.
- Corrected the pinned checkout revision in the scheduled reliability workflow
  so mixed, soak, and fault profiles can run against the reviewed source.

## [v0.1.0-beta.7] - 2026-08-01

### Added

- Added separately reviewed `fgo`, `fadm`, and generated `fmsg` API baselines
  with a required `apidiff` compatibility gate.
- Added a pinned, fail-closed Trivy dependency-license allowlist with a denied
  license canary across the root and optional adapter modules.
- Added live post-failure append, scan, upsert, lookup, coordinator recovery,
  and cancellation-isolation checks against the three-tablet Fluss cluster.
- Added live evidence for typed data wrappers, partial upserts, merge modes,
  snapshots and leases, producer offsets, server tags, and table statistics.
- Added required live coverage for TLS-terminated Fluss 0.9.1 coordinator and
  tablet routes, TLS with SASL PLAIN, certificate failures, protocol
  mismatches, and canceled handshakes using ephemeral PKI material.
- Added repeatable log, KV, lookup, scan, mixed, soak, and fault-injection
  profiles with deterministic bounds, final data and resource leak gates,
  scheduled runs, and credential-free retained reports.
- Added scheduled, credential-free S3 and HDFS adapter integration against
  digest-pinned MinIO and Apache Hadoop services, plus an explicit read-only
  managed OSS workflow.

### Changed

- Split S3, OSS, HDFS, and OpenTelemetry adapters into separately versioned Go
  modules so core-only consumers no longer inherit their optional SDK graphs.
- Recorded the Fluss 0.9.1 native lake-format contract and an explicit
  no-implementation decision for Iceberg, Lance, and Paimon until a maintained
  Go engine passes dependency, license, and lake-enabled integration gates.

## [v0.1.0-beta.6] - 2026-07-31

### Added

- Added an optional Alibaba Cloud OSS remote-file adapter based on the official
  OSS SDK for Go v2.
- Added an HDFS remote-file adapter boundary for application-owned clients with
  exact range validation, cancellation cleanup, and filesystem-token cloning.

### Fixed

- Preserved the reader-side connection failure when a peer closes immediately
  after receiving a request by avoiding a redundant write-deadline reset.
- Prevented point and prefix lookup calls racing with `LookupClient.Close` from
  being stranded after scheduler shutdown.

## [v0.1.0-beta.5] - 2026-07-31

### Added

- Added bounded, opt-in idempotent retries for log and KV writers. Retries
  preserve writer IDs, batch sequences, and encoded bytes, recognize an
  already-committed duplicate sequence as success, and stop on ambiguous or
  out-of-order sequence failures.
- Added bounded cross-call point and prefix lookup batching with configurable
  queue capacity, batch delay, request size, concurrency, timeout, and
  read-only retry policy.
- Added streaming range reads and ordered prefetch for remote logs and
  snapshots. Concurrent object and byte limits bound active downloads while
  retaining the complete-object reader as a compatibility path.
- Added an optional Amazon S3 remote-file adapter based on the official AWS SDK
  for Go v2.
- Added an optional OpenTelemetry metrics adapter based on the stable official
  OpenTelemetry Go metrics API.
- Added `RenewKVSnapshotLease` for extending an existing Fluss KV snapshot
  lease without reacquiring its snapshots.

### Changed

- Made the Fluss 0.9.1 live integration workflow a required pull-request gate
  and added cancellation-isolation coverage to the live suite.
- Rejected relative local paths and validated exact remote ranges, advertised
  sizes, aggregate limits, and active-stream budgets before unbounded
  allocation.
- Replaced scheduler-dependent test sleeps with deterministic synchronization
  and reduced cognitive complexity without changing public behavior.
- Expanded the build-versus-buy register and package manuals for writer and
  lookup scheduling, remote storage, optional adapters, and observability.

### Fixed

- Prevented an already-canceled request from poisoning an established managed
  connection.
- Discarded and transparently replaced a connection when cancellation
  interrupts a partially written frame, while preserving the request-local
  cancellation error for the original caller.

## [v0.1.0-beta.4] - 2026-07-31

### Added

- Added compatible historical-schema decoding for point and prefix lookups,
  current-state batches, and row and Arrow log batches. Stable field IDs now
  preserve renamed columns, ignore dropped columns, and fill newly nullable
  columns with `nil`.
- Added configurable per-writer request concurrency across distinct buckets
  through `WithLogConcurrency` and `WithKVConcurrency`, while preserving
  strict request order within each bucket.
- Added aggregate byte and file-count limits to remote log and snapshot reads
  through `RemoteFileReadConfig.MaxTotalBytes` and `MaxFiles`.

### Changed

- Made bounded fuzz smoke tests deterministic across supported Go versions by
  using fixed iteration budgets instead of wall-clock deadlines.
- Made socket writes context-aware and completed canceled, failed, or closed
  transport requests exactly once.
- Made log and KV request timeouts bound both the server operation and the
  client-side network call. Writer buffer limits now include queued, batched,
  and in-flight records.
- Coalesced connection, metadata, dynamic-partition, and schema requests with
  independent waiter cancellation and last-waiter operation cancellation.
- Restricted remote-read retries to explicitly temporary, timeout, or
  truncated-read failures and validated aggregate limits before downloading.
- Allowed filesystem-token receivers to close the client without deadlocking
  shutdown.
- Grouped Go Task output in GitHub Actions so successful coverage results are
  no longer rendered as error log lines.

### Fixed

- Preserved a snapshot reader's final non-empty batch when it returns rows and
  `io.EOF` together.
- Preserved the terminal flush error across concurrent and repeated log and KV
  writer `Close` calls, including callers that previously stopped waiting.

## [v0.1.0-beta.3] - 2026-07-31

### Changed

- Added production TLS and SASL PLAIN configuration and authentication-error
  guidance with compile-checked examples.
- Added error classification, safe-retry, ambiguous-writer recovery, and
  partial-result guidance with deterministic examples.
- Added advanced administration guidance for cluster settings, server tags,
  rebalances, producer offsets, snapshot leases, filesystem credentials, lake
  snapshots, and per-bucket statistics with compile-checked lifecycle examples.
- Added deterministic Markdown link and anchor validation plus source-backed,
  compile-checked Go fences to the documentation CI gate.
- Expanded pkg.go.dev contracts for typed APIs, extension interfaces,
  configuration, result ownership, partial failures, and pre-v1 stability.
- Added a CI documentation audit for public packages, declarations, methods,
  and interface contracts in hand-written Go source.
- Expanded pkg.go.dev examples for KV writes, lookups, bounded scans, table
  creation, partial failures, and deterministic codecs.
- Documented row, binary array and map, and record-batch wire layouts against
  the pinned Apache Fluss 0.9.1 compatibility fixtures.

## [v0.1.0-beta.2] - 2026-07-31

### Added

- Added named ACL resource, operation, permission, and principal types with
  Apache Fluss 0.9.1 constants and wildcard helpers.
- Added examples and live SASL authorization coverage for creating, listing,
  enforcing, and dropping ACLs.

### Changed

- Changed `fadm.ACL` and `fadm.ACLFilter` fields from raw `int32` and `string`
  values to the new typed ACL contracts.
- ACL input and server responses now reject unsupported enum values, malformed
  principals, incomplete filters, and invalid wildcard combinations.

## [v0.1.0-beta.1] - 2026-07-31

### Added

- Added dynamic partition creation and routing for partitioned writers.
- Added KV merge modes and atomic insert-if-not-exists lookups.
- Added bounded log scans with row limits, stopping offsets, and explicit
  wakeup support.
- Added current-state and immutable snapshot batch scanners.
- Added row and Arrow log format selection, including indexed and compacted
  formats.
- Added typed generic wrappers for log and KV writers, lookups, log scans, and
  batch scans.
- Added pluggable remote log and snapshot readers with local filesystem
  support.
- Added filesystem security-token acquisition, refresh, publication, and
  revocation hooks.
- Added bounded-cardinality client metrics hooks and admin server discovery.
- Added package manuals, runnable examples, installation guidance, and
  operational documentation.

### Changed

- Required patched Go releases: Go 1.25.12 or newer in the 1.25 series, or Go
  1.26.5 or newer in the 1.26 series.
- Expanded live Apache Fluss 0.9.1 compatibility coverage for the newly added
  data and administration workflows.

### Security

- Pinned a patched Go toolchain and strengthened CI checks for known
  standard-library vulnerabilities.

## [v0.1.0-alpha.1] - 2026-07-30

### Added

- Added reproducible Apache Fluss 0.9.1 protobuf messages, API keys, API
  versions, and protocol error metadata in `fmsg`.
- Added framed transport, request correlation, bootstrap, TLS, SASL PLAIN,
  managed connections, metadata routing, and bounded safe-read retries.
- Added Fluss schemas, logical types, rows, Arrow records, keys, and KV and log
  record-batch codecs with Java-compatible golden fixtures.
- Added log writers and scanners, primary-key writers, point lookups, and
  prefix lookups in `fgo`.
- Added database, table, schema, partition, offset, ACL, configuration,
  rebalance, snapshot, token, lake, and table-statistics administration in
  `fadm`.
- Added live plaintext, SASL PLAIN, catalog, data, and leader-failover
  compatibility tests against the pinned Apache Fluss 0.9.1 image.
- Added Task-based formatting, generation, testing, coverage, Sonar, CVE, and
  repository security gates.
- Added Apache License 2.0 licensing and third-party attribution.

[Unreleased]: https://github.com/pletorco/fluss-go/compare/v0.2.0-beta.5...HEAD
[v0.2.0-beta.5]: https://github.com/pletorco/fluss-go/compare/v0.2.0-beta.4...v0.2.0-beta.5
[v0.2.0-beta.4]: https://github.com/pletorco/fluss-go/compare/v0.2.0-beta.3...v0.2.0-beta.4
[v0.2.0-beta.3]: https://github.com/pletorco/fluss-go/compare/v0.2.0-beta.2...v0.2.0-beta.3
[v0.2.0-beta.2]: https://github.com/pletorco/fluss-go/compare/v0.2.0-beta.1...v0.2.0-beta.2
[v0.2.0-beta.1]: https://github.com/pletorco/fluss-go/compare/v0.1.0-beta.11...v0.2.0-beta.1
[v0.1.0-beta.11]: https://github.com/pletorco/fluss-go/compare/v0.1.0-beta.10...v0.1.0-beta.11
[v0.1.0-beta.10]: https://github.com/pletorco/fluss-go/compare/v0.1.0-beta.9...v0.1.0-beta.10
[v0.1.0-beta.9]: https://github.com/pletorco/fluss-go/compare/v0.1.0-beta.8...v0.1.0-beta.9
[v0.1.0-beta.8]: https://github.com/pletorco/fluss-go/compare/v0.1.0-beta.7...v0.1.0-beta.8
[v0.1.0-beta.7]: https://github.com/pletorco/fluss-go/compare/v0.1.0-beta.6...v0.1.0-beta.7
[v0.1.0-beta.6]: https://github.com/pletorco/fluss-go/compare/v0.1.0-beta.5...v0.1.0-beta.6
[v0.1.0-beta.5]: https://github.com/pletorco/fluss-go/compare/v0.1.0-beta.4...v0.1.0-beta.5
[v0.1.0-beta.4]: https://github.com/pletorco/fluss-go/compare/v0.1.0-beta.3...v0.1.0-beta.4
[v0.1.0-beta.3]: https://github.com/pletorco/fluss-go/compare/v0.1.0-beta.2...v0.1.0-beta.3
[v0.1.0-beta.2]: https://github.com/pletorco/fluss-go/compare/v0.1.0-beta.1...v0.1.0-beta.2
[v0.1.0-beta.1]: https://github.com/pletorco/fluss-go/compare/v0.1.0-alpha.1...v0.1.0-beta.1
[v0.1.0-alpha.1]: https://github.com/pletorco/fluss-go/releases/tag/v0.1.0-alpha.1
