# Changelog

All notable changes to this project will be documented in this file.

## [2.0.0] - 2026-12-08

### BREAKING CHANGES
This release introduces breaking changes to trace attributes, metric instrument names, and public API naming:
- **Metric Names Renamed**:
  - `db.client.connection.in_use` renamed to `db.client.connection.pool.in_use` (replaces `db.client.connection.count` from v1.x).
  - `db.client.connection.available` renamed to `db.client.connection.pool.available`.
  - `db.client.connection.max` renamed to `db.client.connection.pool.max`.
- **Trace Span Attributes Renamed**:
  - `db.client.connection.in_use` renamed to `db.client.connection.pool.in_use` (replaces `db.client.connection.count` from v1.x).
  - `db.client.connection.max` renamed to `db.client.connection.pool.max`.
- **API & Configuration Renames**:
  - Renamed `MongoConnectionTracingExtensions` to `MongoConnectionTelemetryExtensions`.
  - Introduced `MongoConnectionTelemetryOptions` as the primary configuration class. `MongoConnectionTracingOptions` is now marked as `[Obsolete]`.
  - `SubscribeConnectionTracing` extension methods now accept `MongoConnectionTelemetryOptions` and `Action<MongoConnectionTelemetryOptions>`.

### Added
- **New Metrics**:
  - `db.client.connection.pool.available`: Observable gauge measuring the lowest number of warmed-up connections available since the previous collection.
  - `db.client.connection.connecting`: Observable gauge measuring the highest number of connections being established concurrently since the previous collection.
  - `db.client.connection.max_connecting`: Observable gauge reporting the maximum number of connections the pool may establish concurrently (`MaxConnecting`).
  - `db.client.connection.pool.in_use`: Observable gauge tracking peak connections in use since the previous collection.
  - `db.client.connection.pool.max`: Observable gauge reporting the maximum pool size.
- **Trace Attributes**:
  - Added driver local connection identifier (`db.client.connection.id`) to checkout activity spans.
  - Added MongoDB server connection identifier (`db.server.connection.id`) to checkout activity spans when available.
- **Connection Pool Lifecycle & State Tracking**:
  - Added handling for `ConnectionPoolAddingConnectionEvent`, `ConnectionPoolAddedConnectionEvent`, `ConnectionPoolRemovingConnectionEvent`, `ConnectionOpeningFailedEvent`, and `ConnectionPoolClosedEvent`.
  - Proper tracking of background connection additions (e.g. `minPoolSize` warmup) into available connections versus foreground checkouts.
  - Decrementing connecting counts on checkout failures and opening failures.
  - Accurate available connection calculation accounting for maximum pool size limits (`maxPoolSize - connectionsInUse`).
  - Reset of pool state and counters upon pool closure.
- **Histogram Buckets**:
  - Added sub-millisecond histogram bucket boundaries (`0.25d`, `0.5d`, `0.75d`) to default `InstrumentAdvice<double>` and `AddMongoConnectionMetrics` view for `db.client.connection.wait_time`.
- **Tests & Documentation**:
  - Added comprehensive unit test coverage for available connection tracking, connecting limits, connection IDs, pool lifecycle events, and telemetry options.
  - Updated `README.md` documentation and examples.

## [1.0.1] - 2026-12-01

### Added
- Added `db.client.connection.checkout.connection_state` span attribute and metric tag (`initializing` vs `warmed_up`).
- Added `db.client.connection.checkout.failure_reason` tag on checkout spans and wait-time metrics for failed checkouts.
- Added additional histogram bucket boundaries for greater wait time measurement precision.

### Changed
- Reduced allocations and improved performance for idle and connection state tags.
- Sized initial internal operation tracking dictionaries to 30% of pool size capped at 50 to reduce memory allocation.
- Fixed histogram view configuration to avoid overwriting views for other instruments.

## [1.0.0] - 2026-11-20

initial version
