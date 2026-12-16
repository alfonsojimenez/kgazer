# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.4.0] - 2026-12-16

### Added

- MCP server at `/mcp` (Streamable HTTP) so AI agents such as OpenCode, Claude Code and Cursor can query KGazer. Read-only tools: `list_clusters`, `list_topics`, `get_topic`, `search_keys`, `count_keys`, `get_key`, `get_key_history`, `compare_keys` and `get_consumer_groups`. Responses are paginated and large values truncated; searches and counts give up after 20 seconds
- Value range filters (`value_ranges`, comparing numbers, timestamps or text), counting with an optional `group_by` breakdown (array fields counted per element) and field selection (`fields`) in the MCP tools
- "Not found" errors from the MCP tools suggest the closest cluster, topic or key names, including keys that differ only in case or have invisible prefix bytes
- `kgazer.mcp.enabled` (default `true`) and `kgazer.mcp.token` / `KGAZER_MCP_TOKEN` to disable the endpoint or require a bearer token

### Fixed

- The backend could crash (librdkafka assertion `eonce->refcnt > 0`) when the topic and watermark syncs created and closed a Kafka client every cycle while brokers dropped connections. Each cluster now keeps one long-lived admin client and one watermark consumer
- Consumer-group lookups run at most 4 at a time instead of 16, and each consumer-group request to Kafka has a 10-second timeout, making the same librdkafka crash much less likely when many requests fail at once (upstream issue confluentinc/librdkafka#4605)
- The Docker Compose backend service now restarts automatically (`restart: unless-stopped`), so a crash causes a few seconds of downtime instead of a 502 until restarted by hand

## [1.3.0] - 2026-11-24

### Added

- Point-in-time view: a date/time picker on the key browser shows every key as it was at that instant (latest version at or before it, keys tombstoned by then hidden unless the Deleted filter is selected), backed by a new `as_of` parameter on `GET /api/topics/{topic}/keys`
- Key comparison page (`/compare`) that diffs the latest value of two keys across topics or clusters, reachable from the sidebar and from "Compare with…" on the history page; the selection lives in the URL so comparisons can be shared
- Kafka record headers are now stored (new nullable `messages.headers` JSONB column, migration 007) and shown in a collapsible section on each version in the message history; history responses include a `headers` array. Messages consumed before this change show no headers until the topic is re-consumed
- Deletion tracking: keys now record `deleted_at` when their latest version is a tombstone (migration 008, backfilled from existing data, cleared when the key is re-created). The key browser gains an All / Live / Deleted filter, a "Deleted N ago" badge on tombstoned keys and a Deleted Keys count on the topic card; the API adds `status` and `sort_by=deleted_at` to the keys endpoint and `deleted_keys` to topic detail
- Export: download the key browser's current result set (all pages, honouring every filter including `as_of` and status) or a key's full history (with headers) as JSON or CSV, via an Export menu on both pages. New streaming endpoints `GET /api/topics/{topic}/keys/export` and `GET /api/topics/{topic}/history/export` write rows straight from PostgreSQL without buffering and are exempt from the 30s write timeout

### Fixed

- Topic key counts were inflated because every key in a consumer batch was added to `topics.key_count`, including keys already seen. Only newly inserted keys are counted now, and migration 009 recomputes existing counts
- Point-in-time snapshots no longer scan every stored version of the topic: keys unchanged since `as_of` are read from the keys table and only keys changed afterwards are resolved from history, one index lookup per key, with ordering and paging pushed into both halves (a 493k-message topic went from ~16s to ~20ms warm)
- The live-keys count is now derived as total keys minus deleted keys instead of counting the table, so `status=live` returns an exact total immediately
- Consumer startup reads each partition's resume offset with one primary-key probe instead of aggregating every key of the topic (up to 16s per topic on large topics)
- The bundled PostgreSQL container gets a 1 GB `/dev/shm`; the Docker default of 64 MB made parallel queries and vacuums fail with "could not resize shared memory segment"
- The `keys` table now autovacuums and auto-analyzes at 2% changed rows instead of 20%, keeping index-only scans (counts, filtered listings) fast on large topics. The syncer no longer runs `ANALYZE keys` on every cluster's 60-second sync, which re-sampled the whole table up to once per cluster per minute

## [1.2.0] - 2026-09-29

### Added

- Nested key filtering with field picker UI for searching message values at any JSON nesting depth
- KGazer screenshot in README

### Changed

- Optimized filtered search performance for nested value queries
- Upgraded Go toolchain from 1.25 to 1.26 and Dockerfile base image to `golang:1.26-alpine`
- Updated backend Go dependencies (golang.org/x/sync v0.23.0, golang.org/x/text v0.42.0)
- Updated frontend dependencies (@testing-library/jest-dom 7, vitest 5, and minor/patch updates across all packages)
- Replaced `__dirname` with `import.meta.dirname` in Vite and Vitest configs for Vitest 5 compatibility

## [1.1.0] - 2026-09-23

### Added

- Protobuf message decoding via Schema Registry, alongside the existing Avro support — Confluent wire-format messages (magic byte + schema ID + message-index array) are compiled from the schema's in-memory `.proto` source using `bufbuild/protocompile` and decoded to JSON via `dynamicpb`/`protojson`
- `protobuf` message format badge (amber) in the topics list and key browser, alongside the existing `json`/`avro` badges
- Loading indicator for the "N consumer groups reading this topic" link on the key browser page while the consumer-groups query is in flight

### Changed

- `message_format` enum in the OpenAPI spec now includes `protobuf`
- Consumer-group endpoints (`GET /api/topics/{topic}/consumer-groups`, `.../consumer-groups/{group}`, offset reset) now reuse one long-lived Kafka `AdminClient` per cluster created at startup, instead of creating and tearing down a new admin client on every request
- Per-consumer-group offset lookups in the topic consumer-groups endpoint now run concurrently (bounded to 16 in flight) instead of sequentially, significantly reducing response time on clusters with many consumer groups
- Updated backend Go dependencies (confluent-kafka-go v2.15.1, go-chi v5.3.2, golang-migrate v4.20.1, pgx v5.11.0, protobuf v1.36.12)
- Updated frontend dependencies (Radix UI, TanStack Query, React, React Router, Vite, ESLint, and related dev dependencies) within existing semver ranges

## [0.4.0] - 2026-04-30

### Added

- Key diff timeline visualisation on the history page showing change frequency and body size over time
- `GET /api/topics/{topic}/timeline` endpoint returning lightweight version metadata
- SVG timeline with colour-coded bars (blue→violet→amber by body size), hover tooltips and click-to-navigate
- Automatic time bucketing for keys with 200+ versions

### Changed

- Dropped redundant `idx_messages_topic_id_key` index (2 GB freed)
- Replaced messages `BIGSERIAL` primary key with composite `(topic_id, partition, offset_id)` (1.1 GB freed)
- `GetMaxOffsets` now reads from the keys table instead of scanning the messages table
- `GetKeyHistory` collapsed from 3 round trips to a single CTE query
- `ListKeys` uses `COUNT(*) OVER()` window function to eliminate separate count query when filters are active
- `ANALYZE` runs automatically after bulk deletes in `PurgeTopicData`

## [0.3.0] - 2026-04-30

### Added

- Key value search: search message values using `field:value` syntax in the key browser
- Field autocomplete dropdown suggesting known JSON fields per topic
- Filter chips for active value filters with one-click removal
- `GET /api/topics/{topic}/fields` endpoint returning top-level JSON field names
- `value_filter` query parameter on the keys endpoint for JSONB containment queries
- GIN index (`jsonb_path_ops`) on the keys table body column for fast value search
- Latest message body stored in the keys table and updated on each consumer flush

### Fixed

- Avro union unwrapping for `array`, `map`, `enum` and `fixed` types (previously rendered as `{"array": [...]}` instead of `[...]`)

### Changed

- Updated Go dependencies (confluent-kafka-go v2.14.1, pgx v5.9.2)
- Updated frontend dependencies (ESLint 10, diff 9, React 19.2.5, Vitest 4.1.5)
- Migrated Vitest config to separate `vitest.config.ts` (Vitest 4 compatibility)

## [0.2.0] - 2026-04-30

### Added

- Helm chart for Kubernetes deployment with bundled PostgreSQL (Bitnami subchart)
- Support for external PostgreSQL databases via `externalDatabase` values
- Optional Ingress resource gated by `ingress.enabled`
- Kubernetes deployment instructions in README

## [0.1.1] - 2026-04-30

### Fixed

- Consumer group lag calculation for uncommitted partitions
- Lag label display
- Test failures after ListKeys optimisation

### Changed

- Use index-only scan when counting keys (performance)
- Increase PostgreSQL `max_wal_size` to 4 GB to reduce checkpoint frequency
- Skip `npm install` if `node_modules` already exists
- Improve Docker dev setup reliability
- Clean non-UTF-8 bytes when consuming messages
- Improve structured logging

## [0.1.0] - 2026-04-28

### Added

- Multi-cluster Kafka support with manual partition assignment
- Key browser with search, partition filter and offset filter
- Message history with syntax-highlighted JSON
- Consumer group monitoring with per-partition lag
- Offset management (reset to earliest, latest or specific values)
- Avro deserialisation via Schema Registry (Confluent-compatible)
- Topic lifecycle management (discovery, stale cleanup and recreation detection)
- Re-consume support (wipe and re-consume from the beginning)
- PostgreSQL storage with idempotent writes
- REST API with OpenAPI 3.0 specification
- React 19 frontend with Vite, Tailwind and TanStack Query
- Docker Compose development stack
- CI pipeline (Go tests, TypeScript checks and Vitest)
- Release pipeline (GHCR image publish on tag push)

[1.2.0]: https://github.com/alfonsojimenez/kgazer/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/alfonsojimenez/kgazer/compare/v0.4.0...v1.1.0
[0.4.0]: https://github.com/alfonsojimenez/kgazer/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/alfonsojimenez/kgazer/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/alfonsojimenez/kgazer/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/alfonsojimenez/kgazer/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/alfonsojimenez/kgazer/releases/tag/v0.1.0
