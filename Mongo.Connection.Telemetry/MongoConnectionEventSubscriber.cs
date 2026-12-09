using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Net;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.Logging;
using MongoDB.Driver.Core.Connections;
using MongoDB.Driver.Core.Events;
using MongoDB.Driver.Core.Servers;

namespace Mongo.Connection.Telemetry;

/// <summary>
/// Reports MongoDb connection pool and wait queue metrics, as well as spans for checkouts that had to wait in the
/// queue for a connection to become available from the pool.
///
/// The spans created by the MongoDb driver instrumentation only start once a command is sent, which is after a
/// connection has been checked out of the pool. Time spent waiting in the wait queue for a free connection is therefore
/// invisible in the traces: it shows up as an unexplained gap between the application span and the MongoDb command span.
/// This subscriber closes that gap by emitting a span for every checkout that waited in the queue longer than the configured
/// threshold, and for every checkout that failed (for instance because it timed out waiting in the wait queue for the pool).
/// </summary>
public sealed class MongoConnectionEventSubscriber : IEventSubscriber
{
    /// <summary>
    /// Name of the <see cref="System.Diagnostics.ActivitySource"/> used, it has to be registered on the tracer
    /// provider for the spans to be exported.
    /// </summary>
    public const string ActivitySourceName = "Mongo.Connection.Telemetry";

    /// <summary>
    /// Name of the <see cref="Meter"/> used to publish connection pool and wait queue metrics.
    /// </summary>
    public const string MeterName = "Mongo.Connection.Telemetry";

    internal const string WaitTimeInstrumentName = "db.client.connection.wait_time";

    private const string CheckoutActivityName = "MongoDb connection received from pool";
    private const string IdleTagName = "db.client.connection.pool.idle";
    private const string ConnectionStateTagName = "db.client.connection.checkout.connection_state";
    private const string ClientConnectionIdTagName = "db.client.connection.id";
    private const string ServerConnectionIdTagName = "db.server.connection.id";
    private const string InitializingConnectionState = "initializing";
    private const string WarmedUpConnectionState = "warmed_up";

    private static readonly ActivitySource ActivitySource = new(ActivitySourceName);
    private static readonly Meter Meter = new(MeterName);

    private readonly ConcurrentDictionary<ServerId, PoolState> _poolStates = new();
    private readonly ILogger _logger;
    private readonly string _connectionInstanceName;
    private readonly TimeSpan _slowCheckoutThreshold;
    private readonly TimeSpan _idleAfterNoRequests;
    private readonly Histogram<double> _connectionWaitTime;

    private readonly Action<ConnectionPoolOpenedEvent> _openedHandler;
    private readonly Action<ConnectionPoolCheckingOutConnectionEvent> _checkingOutHandler;
    private readonly Action<ConnectionPoolAddingConnectionEvent> _addingConnectionHandler;
    private readonly Action<ConnectionPoolAddedConnectionEvent> _addedConnectionHandler;
    private readonly Action<ConnectionPoolCheckedOutConnectionEvent> _checkedOutHandler;
    private readonly Action<ConnectionPoolCheckedInConnectionEvent> _checkedInHandler;
    private readonly Action<ConnectionPoolRemovingConnectionEvent> _removingConnectionHandler;
    private readonly Action<ConnectionPoolCheckingOutConnectionFailedEvent> _checkingOutFailedHandler;
    private readonly Action<ConnectionOpeningFailedEvent> _openingFailedHandler;
    private readonly Action<ConnectionPoolClosedEvent> _closedHandler;

    /// <summary>
    /// Creates the subscriber for a single MongoDb client.
    /// </summary>
    /// <param name="connectionInstanceName">Unique name identifying the client belongs to, used in the log messages and metric tags to identify the source of the metric.</param>
    /// <param name="options">Settings for the tracing and metrics.</param>
    /// <param name="logger">Logger used to report failed checkouts.</param>
    public MongoConnectionEventSubscriber(string connectionInstanceName, MongoConnectionTelemetryOptions options, ILogger logger)
    {
        _connectionInstanceName = connectionInstanceName;
        _logger = logger;
        _slowCheckoutThreshold = TimeSpan.FromMilliseconds(options.SlowCheckoutThresholdInMilliseconds);
        _idleAfterNoRequests = TimeSpan.FromSeconds(options.IdleAfterNoRequestsInSeconds);
        _openedHandler = Handle;
        _checkingOutHandler = Handle;
        _addingConnectionHandler = Handle;
        _addedConnectionHandler = Handle;
        _checkedOutHandler = Handle;
        _checkedInHandler = Handle;
        _removingConnectionHandler = Handle;
        _checkingOutFailedHandler = Handle;
        _openingFailedHandler = Handle;
        _closedHandler = Handle;

        // Recording the number of connections in use on every checkout would only export the value of the moment the
        // metrics are collected, peaks that are over before the next collection would be invisible. The number of
        // connections in use is therefore tracked as a high watermark that is published by an observable instrument:
        // every collection reports the highest number of connections that were in use since the previous collection,
        // so a peak that only lasted a millisecond is still exported.
        //
        // A client talks to every server of the cluster through a pool of its own, and the meter is shared by all
        // clients of the process. Every measurement therefore carries the name of the pool and the address of the
        // server it belongs to, which keeps the series of the separate pools apart: the instruments are shared, the
        // measurements are not. Instrument level tags are not used for this, the OpenTelemetry SDK drops them
        // because the specification does not support them yet.
        _ = Meter.CreateObservableGauge(
            "db.client.connection.pool.in_use",
            ObserveConnectionsInUse,
            "{connection}",
            "Highest number of connections in use since the previous collection.");
        _ = Meter.CreateObservableGauge(
            "db.client.connection.pool.available",
            ObserveAvailableConnections,
            "{connection}",
            "Lowest number of warmed-up connections available since the previous collection.");
        _ = Meter.CreateObservableGauge(
            "db.client.connection.connecting",
            ObserveConnectingConnections,
            "{connection}",
            "Highest number of connections being established concurrently since the previous collection.");
        _ = Meter.CreateObservableGauge(
            "db.client.connection.wait_queue",
            ObservePendingRequests,
            "{request}",
            "Highest number of requests waiting for a connection since the previous collection.");
        _ = Meter.CreateObservableGauge(
            "db.client.connection.pool.max",
            ObserveMaxConnections,
            "{connection}",
            "Maximum number of connections in the pool.");
        _ = Meter.CreateObservableGauge(
            "db.client.connection.max_connecting",
            ObserveMaxConnecting,
            "{connection}",
            "Maximum number of connections the pool may establish concurrently.");
        _connectionWaitTime = Meter.CreateHistogram<double>(
            WaitTimeInstrumentName,
            "ms",
            "Time spent waiting to obtain a connection from the pool.",
            advice: new InstrumentAdvice<double>
            {
                HistogramBucketBoundaries = [0, 0.25d, 0.5d, 0.75d, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 15, 20, 50, 100, 250, 500, 1000, 5000, 10_000]
            });
    }

    /// <inheritdoc />
    public bool TryGetEventHandler<TEvent>(out Action<TEvent> handler)
    {
        if (typeof(TEvent) == typeof(ConnectionPoolOpenedEvent))
        {
            handler = Unsafe.As<Action<TEvent>>(_openedHandler);
            return true;
        }

        if (typeof(TEvent) == typeof(ConnectionPoolCheckingOutConnectionEvent))
        {
            handler = Unsafe.As<Action<TEvent>>(_checkingOutHandler);
            return true;
        }

        if (typeof(TEvent) == typeof(ConnectionPoolAddingConnectionEvent))
        {
            handler = Unsafe.As<Action<TEvent>>(_addingConnectionHandler);
            return true;
        }

        if (typeof(TEvent) == typeof(ConnectionPoolAddedConnectionEvent))
        {
            handler = Unsafe.As<Action<TEvent>>(_addedConnectionHandler);
            return true;
        }

        if (typeof(TEvent) == typeof(ConnectionPoolCheckedOutConnectionEvent))
        {
            handler = Unsafe.As<Action<TEvent>>(_checkedOutHandler);
            return true;
        }

        if (typeof(TEvent) == typeof(ConnectionPoolCheckedInConnectionEvent))
        {
            handler = Unsafe.As<Action<TEvent>>(_checkedInHandler);
            return true;
        }

        if (typeof(TEvent) == typeof(ConnectionPoolRemovingConnectionEvent))
        {
            handler = Unsafe.As<Action<TEvent>>(_removingConnectionHandler);
            return true;
        }

        if (typeof(TEvent) == typeof(ConnectionPoolCheckingOutConnectionFailedEvent))
        {
            handler = Unsafe.As<Action<TEvent>>(_checkingOutFailedHandler);
            return true;
        }

        if (typeof(TEvent) == typeof(ConnectionOpeningFailedEvent))
        {
            handler = Unsafe.As<Action<TEvent>>(_openingFailedHandler);
            return true;
        }

        if (typeof(TEvent) == typeof(ConnectionPoolClosedEvent))
        {
            handler = Unsafe.As<Action<TEvent>>(_closedHandler);
            return true;
        }

        handler = null!;
        return false;
    }

    // The maximum pool size and maxConnecting are settings of the client, they never change after the pool has been
    // opened, so they are only stored the first time the pool reports them. They are published by observable
    // instruments because the values have to be reported on every collection interval for alerting to keep seeing them.
    private void Handle(ConnectionPoolOpenedEvent @event)
    {
        var poolState = GetPoolState(@event.ServerId, @event.ConnectionPoolSettings.MaxConnections);
        poolState.TrySetMaxPoolSize(@event.ConnectionPoolSettings.MaxConnections);
        poolState.TrySetMaxConnecting(@event.ConnectionPoolSettings.MaxConnecting);
    }

    private void Handle(ConnectionPoolCheckingOutConnectionEvent @event)
    {
        var poolState = GetPoolState(@event.ServerId);
        poolState.RecordRequest();
        poolState.BeginCheckout();
        poolState.TrackPeakPendingRequests();
    }

    // Background pool maintenance (e.g. warming up minPoolSize) emits ConnectionPoolAddingConnectionEvent without an
    // OperationId and never checks out a connection, so only events tied to an OperationId are tracked as initializing
    // a checkout, while all connection creations (foreground and background) count toward concurrent connecting.
    private void Handle(ConnectionPoolAddingConnectionEvent @event) =>
        GetPoolState(@event.ServerId).BeginAddingConnection(@event.OperationId);

    private void Handle(ConnectionPoolAddedConnectionEvent @event) =>
        GetPoolState(@event.ServerId).EndAddingConnection(@event.OperationId);

    private void Handle(ConnectionPoolCheckedOutConnectionEvent @event)
    {
        var poolState = GetPoolState(@event.ConnectionId.ServerId);
        poolState.RecordRequest();
        var connectionsInUse = poolState.Acquire();
        poolState.TryEndCheckout();
        var isInitializing = @event.OperationId is { } operationId && poolState.TryConsumeInitializingConnection(operationId);

        if (!isInitializing)
        {
            poolState.TryAcquireAvailableConnection();
        }

        var maxPoolSize = poolState.MaxPoolSize;

        poolState.TrackPeakConnectionsInUse();
        poolState.TrackLeastAvailableConnections();
        RecordWaitTime(poolState, @event.Duration, isInitializing, failureReason: null);

        if (@event.Duration < _slowCheckoutThreshold)
        {
            return;
        }

        Report(@event.Duration, connectionsInUse, maxPoolSize, isInitializing, failureReason: null, @event.ConnectionId);
    }

    private void Handle(ConnectionPoolCheckedInConnectionEvent @event)
    {
        var poolState = GetPoolState(@event.ConnectionId.ServerId);
        poolState.TryRelease();
        poolState.ReleaseAvailableConnection();
    }

    private void Handle(ConnectionPoolRemovingConnectionEvent @event) =>
        GetPoolState(@event.ServerId).TryRemoveAvailableConnection();

    private void Handle(ConnectionPoolCheckingOutConnectionFailedEvent @event)
    {
        var poolState = GetPoolState(@event.ServerId);
        poolState.RecordRequest();
        poolState.TryEndCheckout();
        poolState.EndConnectingOnCheckoutFailed(@event.OperationId);
        var isInitializing = @event.OperationId is { } operationId && poolState.TryConsumeInitializingConnection(operationId);
        var failureReason = @event.Reason.ToString();
        var connectionsInUse = poolState.ConnectionsInUse;
        var maxPoolSize = poolState.MaxPoolSize;

        RecordWaitTime(poolState, @event.Duration, isInitializing, failureReason);
        Report(@event.Duration, connectionsInUse, maxPoolSize, isInitializing, failureReason, connectionId: null);
    }

    private void Handle(ConnectionOpeningFailedEvent @event) =>
        GetPoolState(@event.ServerId).FailOpeningConnection(@event.OperationId);

    private void Handle(ConnectionPoolClosedEvent @event) =>
        GetPoolState(@event.ServerId).Close();

    private PoolState GetPoolState(ServerId serverId, int initialMaxPoolSize = 0) =>
        _poolStates.GetOrAdd(
            serverId,
            static (id, state) => new PoolState(id, state.Name, state.IdleAfterNoRequests, state.InitialMaxPoolSize),
            (Name: _connectionInstanceName, IdleAfterNoRequests: _idleAfterNoRequests, InitialMaxPoolSize: initialMaxPoolSize));

    // Every server of the client keeps its own counters and its own high water mark, each of them is reported as a
    // measurement of its own that is tagged with the server it belongs to. The high water mark is reset to the number
    // of connections that is in use right now, the next collection reports the peak of its own interval.
    private IEnumerable<Measurement<int>> ObserveConnectionsInUse() =>
        _poolStates.Values.Select(poolState =>
            new Measurement<int>(poolState.ExchangePeakConnectionsInUse(), in poolState.GetTags()));

    private IEnumerable<Measurement<int>> ObserveAvailableConnections() =>
        _poolStates.Values.Select(poolState =>
            new Measurement<int>(poolState.ExchangeLeastAvailableConnections(), in poolState.GetTags()));

    private IEnumerable<Measurement<int>> ObserveConnectingConnections() =>
        _poolStates.Values.Select(poolState =>
            new Measurement<int>(poolState.ExchangePeakConnecting(), in poolState.GetTags()));

    private IEnumerable<Measurement<int>> ObservePendingRequests() =>
        _poolStates.Values.Select(poolState =>
            new Measurement<int>(poolState.ExchangePeakPendingRequests(), in poolState.GetTags()));

    private IEnumerable<Measurement<int>> ObserveMaxConnections() =>
        _poolStates.Values
            .Where(poolState => poolState.MaxPoolSize > 0)
            .Select(poolState => new Measurement<int>(poolState.MaxPoolSize, in poolState.GetTags()));

    private IEnumerable<Measurement<int>> ObserveMaxConnecting() =>
        _poolStates.Values
            .Where(poolState => poolState.MaxConnecting > 0)
            .Select(poolState => new Measurement<int>(poolState.MaxConnecting, in poolState.GetTags()));

    private void RecordWaitTime(PoolState poolState, TimeSpan waited, bool isInitializing, string? failureReason)
    {
        if (failureReason is null)
        {
            _connectionWaitTime.Record(waited.TotalMilliseconds, in poolState.GetWaitTimeTags(isInitializing));
            return;
        }

        var tags = poolState.GetWaitTimeTags(isInitializing);
        tags.Add("db.client.connection.checkout.failure_reason", failureReason);
        _connectionWaitTime.Record(waited.TotalMilliseconds, in tags);
    }

    private void Report(TimeSpan waited, int connectionsInUse, int maxPoolSize, bool isInitializing, string? failureReason, ConnectionId? connectionId)
    {
        var exhausted = maxPoolSize > 0 && connectionsInUse >= maxPoolSize;

        AddSpan(waited, connectionsInUse, maxPoolSize, isInitializing, failureReason, connectionId);

        if (failureReason is not null)
        {
            _logger.CheckoutFailed(_connectionInstanceName, waited.TotalMilliseconds, failureReason, connectionsInUse, maxPoolSize);
        }
        else if (exhausted)
        {
            _logger.CheckoutWaitedForExhaustedPool(_connectionInstanceName, waited.TotalMilliseconds, maxPoolSize);
        }
    }

    private static void AddSpan(TimeSpan waited, int connectionsInUse, int maxPoolSize, bool isInitializing, string? failureReason, ConnectionId? connectionId)
    {
        var endTime = DateTimeOffset.UtcNow;

        // The span is created after the fact, its start time is calculated back from the duration reported by the driver.
        using var activity = ActivitySource.StartActivity(
            CheckoutActivityName,
            ActivityKind.Client,
            Activity.Current?.Context ?? default,
            startTime: endTime - waited);

        if (activity is null)
        {
            return;
        }

        activity.SetTag("db.client.connection.wait_time_ms", waited.TotalMilliseconds);
        activity.SetTag("db.client.connection.pool.in_use", connectionsInUse);
        activity.SetTag("db.client.connection.pool.max", maxPoolSize);
        activity.SetTag(ConnectionStateTagName, isInitializing ? InitializingConnectionState : WarmedUpConnectionState);

        if (connectionId is not null)
        {
            activity.SetTag(ClientConnectionIdTagName, connectionId.LongLocalValue);

            if (connectionId.LongServerValue is { } serverValue)
            {
                activity.SetTag(ServerConnectionIdTagName, serverValue);
            }
        }

        if (failureReason is not null)
        {
            activity.SetTag("db.client.connection.checkout.failure_reason", failureReason);
            activity.SetStatus(ActivityStatusCode.Error, $"Checking out a MongoDb connection failed: {failureReason}.");
        }

        activity.SetEndTime(endTime.UtcDateTime);
    }

    /// <summary>
    /// State of the pool and wait queue of a single server of the client. The counters and the high water marks of a server are
    /// kept apart from those of the other servers, and the measurements of the server are tagged with the server endpoint
    /// so they form a series of their own.
    /// </summary>
    private sealed class PoolState
    {
        private readonly TimeSpan _idleAfterNoRequests;
        private readonly TagList _idleTags;
        private readonly TagList _busyTags;
        private readonly TagList _idleWarmedUpTags;
        private readonly TagList _idleInitializingTags;
        private readonly TagList _busyWarmedUpTags;
        private readonly TagList _busyInitializingTags;
        private readonly ConcurrentDictionary<long, byte> _initializingOperations;
        private readonly ConcurrentDictionary<long, byte> _connectingOperations = new();

        private int _initializingCount;
        private int _connectingCount;
        private int _backgroundConnectingCount;
        private int _connectionsInUse;
        private int _availableConnections;
        private int _pendingRequests;
        private int _maxPoolSize;
        private int _maxConnecting;
        private int _peakConnectionsInUse;
        private int _leastAvailableConnections = int.MaxValue;
        private int _peakConnecting;
        private int _peakPendingRequests;
        private long _lastRequestTimestamp;

        public PoolState(ServerId serverId, string connectionName, TimeSpan idleAfterNoRequests, int initialMaxPoolSize)
        {
            _idleAfterNoRequests = idleAfterNoRequests;
            _initializingOperations = initialMaxPoolSize > 0
                ? new ConcurrentDictionary<long, byte>(
                    Environment.ProcessorCount,
                    (int)Math.Clamp(initialMaxPoolSize * 3L / 10L, 1L, 50L))
                : new ConcurrentDictionary<long, byte>();

            // The server id itself is not used as a tag: it contains the cluster id, a counter that starts over on
            // every start of the process, which would create a new series on every restart. The endpoint of the
            // server is the stable part of it.
            var tags = new TagList { { "db.client.connection.name", connectionName } };

            switch (serverId.EndPoint)
            {
                case DnsEndPoint dnsEndPoint:
                    tags.Add("db.server.connection.address", dnsEndPoint.Host);
                    tags.Add("db.server.connection.port", dnsEndPoint.Port);
                    break;
                case IPEndPoint ipEndPoint:
                    tags.Add("db.server.connection.address", ipEndPoint.Address.ToString());
                    tags.Add("db.server.connection.port", ipEndPoint.Port);
                    break;
                default:
                    tags.Add("db.server.connection.address", serverId.EndPoint.ToString());
                    break;
            }

            // The idle state and checkout connection state only have fixed combinations of values. All variants are
            // built once here so reporting a measurement can pass a readonly ref without copying or mutating a TagList.
            var idleTags = tags;
            idleTags.Add(IdleTagName, true);
            _idleTags = idleTags;

            var busyTags = tags;
            busyTags.Add(IdleTagName, false);
            _busyTags = busyTags;

            _idleWarmedUpTags = AppendConnectionState(idleTags, WarmedUpConnectionState);
            _idleInitializingTags = AppendConnectionState(idleTags, InitializingConnectionState);
            _busyWarmedUpTags = AppendConnectionState(busyTags, WarmedUpConnectionState);
            _busyInitializingTags = AppendConnectionState(busyTags, InitializingConnectionState);
        }

        /// <summary>
        /// Whether the pool is idle: no connection is in use, no request is waiting in the wait queue and no
        /// checkout request has been received within the configured inactivity window.
        /// </summary>
        public bool IsIdle => ConnectionsInUse == 0 && PendingRequests == 0 && HasNotSeenRequestsRecently();

        /// <summary>
        /// Pool-level tags identifying the server and its current idle state.
        /// </summary>
        public ref readonly TagList GetTags()
        {
            if (IsIdle)
            {
                return ref _idleTags;
            }

            return ref _busyTags;
        }

        /// <summary>
        /// Wait-time tags identifying the server, its current idle state, and whether the checkout initialized a connection.
        /// </summary>
        public ref readonly TagList GetWaitTimeTags(bool isInitializing)
        {
            if (IsIdle)
            {
                if (isInitializing)
                {
                    return ref _idleInitializingTags;
                }

                return ref _idleWarmedUpTags;
            }

            if (isInitializing)
            {
                return ref _busyInitializingTags;
            }

            return ref _busyWarmedUpTags;
        }

        public int MaxPoolSize => Volatile.Read(ref _maxPoolSize);

        public int MaxConnecting => Volatile.Read(ref _maxConnecting);

        public int ConnectionsInUse => Volatile.Read(ref _connectionsInUse);

        public int AvailableConnections => CapAvailableConnections(Volatile.Read(ref _availableConnections));

        public int Connecting => Volatile.Read(ref _connectingCount);

        public int PendingRequests => Volatile.Read(ref _pendingRequests);

        /// <summary>
        /// Stores the maximum pool size the first time it is reported, later reports are ignored.
        /// </summary>
        /// <returns><c>true</c> when the maximum pool size was set by this call.</returns>
        public bool TrySetMaxPoolSize(int value) => Interlocked.CompareExchange(ref _maxPoolSize, value, 0) == 0;

        /// <summary>
        /// Stores the maximum concurrent connecting limit the first time it is reported, later reports are ignored.
        /// </summary>
        /// <returns><c>true</c> when the maxConnecting limit was set by this call.</returns>
        public bool TrySetMaxConnecting(int value) => Interlocked.CompareExchange(ref _maxConnecting, value, 0) == 0;

        /// <summary>
        /// Remembers the moment a checkout request was received, the pool is not reported as idle until the
        /// configured inactivity window has passed since then.
        /// </summary>
        public void RecordRequest() => Volatile.Write(ref _lastRequestTimestamp, Stopwatch.GetTimestamp());

        public void BeginAddingConnection(long? operationId)
        {
            if (operationId is { } id)
            {
                if (_initializingOperations.TryAdd(id, 0))
                {
                    Interlocked.Increment(ref _initializingCount);
                }

                if (_connectingOperations.TryAdd(id, 0))
                {
                    var connecting = Interlocked.Increment(ref _connectingCount);
                    TrackPeak(ref _peakConnecting, connecting);
                }

                return;
            }

            Interlocked.Increment(ref _backgroundConnectingCount);
            var backgroundConnecting = Interlocked.Increment(ref _connectingCount);
            TrackPeak(ref _peakConnecting, backgroundConnecting);
        }

        public void EndAddingConnection(long? operationId)
        {
            if (operationId is { } id)
            {
                if (_connectingOperations.TryRemove(id, out _))
                {
                    TryDecrement(ref _connectingCount);

                    // This connection was created for an in-flight checkout and will immediately emit
                    // ConnectionPoolCheckedOutConnectionEvent rather than entering the available pool.
                    return;
                }
            }
            else if (TryDecrement(ref _backgroundConnectingCount))
            {
                TryDecrement(ref _connectingCount);
            }

            // Background warmup (e.g. minPoolSize) or an untracked add places the connection into the available pool.
            Interlocked.Increment(ref _availableConnections);
        }

        public void FailOpeningConnection(long? operationId)
        {
            if (operationId is { } id)
            {
                if (_connectingOperations.TryRemove(id, out _))
                {
                    TryDecrement(ref _connectingCount);
                }

                return;
            }

            if (TryDecrement(ref _backgroundConnectingCount))
            {
                TryDecrement(ref _connectingCount);
            }
        }

        public void EndConnectingOnCheckoutFailed(long? operationId)
        {
            if (operationId is { } id && _connectingOperations.TryRemove(id, out _))
            {
                TryDecrement(ref _connectingCount);
            }
        }

        public bool TryConsumeInitializingConnection(long operationId)
        {
            if (Volatile.Read(ref _initializingCount) == 0)
            {
                return false;
            }

            if (_initializingOperations.TryRemove(operationId, out _))
            {
                Interlocked.Decrement(ref _initializingCount);
                return true;
            }

            return false;
        }

        public int Acquire() => Interlocked.Increment(ref _connectionsInUse);

        public bool TryAcquireAvailableConnection()
        {
            if (TryDecrement(ref _availableConnections, out var remaining))
            {
                TrackLeast(ref _leastAvailableConnections, CapAvailableConnections(remaining));
                return true;
            }

            TrackLeast(ref _leastAvailableConnections, 0);
            return false;
        }

        public void ReleaseAvailableConnection() => Interlocked.Increment(ref _availableConnections);

        public bool TryRemoveAvailableConnection()
        {
            if (TryDecrement(ref _availableConnections, out var remaining))
            {
                TrackLeast(ref _leastAvailableConnections, CapAvailableConnections(remaining));
                return true;
            }

            TrackLeast(ref _leastAvailableConnections, 0);
            return false;
        }

        public void BeginCheckout() => Interlocked.Increment(ref _pendingRequests);

        public bool TryEndCheckout() => TryDecrement(ref _pendingRequests);

        /// <summary>
        /// Lowers the number of connections in use. Check-ins of connections whose checkout was not seen, for
        /// instance connections that were already in use before this subscriber started following the pool, are
        /// ignored so the number of connections in use can never become negative.
        /// </summary>
        /// <returns><c>true</c> when the number of connections in use was lowered by this call.</returns>
        public bool TryRelease() => TryDecrement(ref _connectionsInUse);

        public void TrackPeakConnectionsInUse() => TrackPeak(ref _peakConnectionsInUse, ConnectionsInUse);

        public void TrackLeastAvailableConnections() => TrackLeast(ref _leastAvailableConnections, AvailableConnections);

        public void TrackPeakPendingRequests() => TrackPeak(ref _peakPendingRequests, PendingRequests);

        /// <summary>
        /// Reads the highest number of connections that were in use since the previous collection and starts the
        /// next interval at the number of connections that is in use right now.
        /// </summary>
        public int ExchangePeakConnectionsInUse() => Interlocked.Exchange(ref _peakConnectionsInUse, ConnectionsInUse);

        /// <summary>
        /// Reads the lowest number of warmed-up connections available since the previous collection and starts the
        /// next interval at the number of available connections right now.
        /// </summary>
        public int ExchangeLeastAvailableConnections()
        {
            var current = AvailableConnections;
            // Set the least available connections to the current value, is important as this will be the baseline for the next collect.
            var least = Interlocked.Exchange(ref _leastAvailableConnections, current);
            // As least returns the previous value, we need to compare whether it was previously lower than current OR that current is now lower.
            return Math.Min(least, current);
        }

        /// <summary>
        /// Reads the highest number of connections that were being established concurrently since the previous
        /// collection and starts the next interval at the number of connections being established right now.
        /// </summary>
        public int ExchangePeakConnecting() => Interlocked.Exchange(ref _peakConnecting, Connecting);

        /// <summary>
        /// Reads the highest number of requests that were waiting for a connection since the previous collection and
        /// starts the next interval at the number of requests that is waiting right now.
        /// </summary>
        public int ExchangePeakPendingRequests() => Interlocked.Exchange(ref _peakPendingRequests, PendingRequests);

        public void Close()
        {
            Volatile.Write(ref _connectionsInUse, 0);
            Volatile.Write(ref _availableConnections, 0);
            Volatile.Write(ref _leastAvailableConnections, 0);
            Volatile.Write(ref _connectingCount, 0);
            Volatile.Write(ref _backgroundConnectingCount, 0);
            Volatile.Write(ref _pendingRequests, 0);
            Volatile.Write(ref _initializingCount, 0);
            _initializingOperations.Clear();
            _connectingOperations.Clear();
        }

        private int CapAvailableConnections(int available) =>
            _maxPoolSize > 0
                ? Math.Min(available, Math.Max(0, _maxPoolSize - ConnectionsInUse))
                : available;

        private static TagList AppendConnectionState(TagList baseTags, string connectionState)
        {
            baseTags.Add(ConnectionStateTagName, connectionState);
            return baseTags;
        }

        private bool HasNotSeenRequestsRecently()
        {
            var lastRequestTimestamp = Volatile.Read(ref _lastRequestTimestamp);

            // No request has ever been received, a pool that was never used is idle from the moment it is opened.
            if (lastRequestTimestamp == 0)
            {
                return true;
            }

            return Stopwatch.GetElapsedTime(lastRequestTimestamp) >= _idleAfterNoRequests;
        }

        private static void TrackPeak(ref int peak, int value)
        {
            var currentPeak = Volatile.Read(ref peak);

            while (value > currentPeak)
            {
                var current = Interlocked.CompareExchange(ref peak, value, currentPeak);

                if (current == currentPeak)
                {
                    return;
                }

                currentPeak = current;
            }
        }

        private static void TrackLeast(ref int least, int value)
        {
            var currentLeast = Volatile.Read(ref least);

            while (value < currentLeast)
            {
                var current = Interlocked.CompareExchange(ref least, value, currentLeast);

                if (current == currentLeast)
                {
                    return;
                }

                currentLeast = current;
            }
        }

        private static bool TryDecrement(ref int value) => TryDecrement(ref value, out _);

        private static bool TryDecrement(ref int value, out int newValue)
        {
            while (true)
            {
                var currentValue = Volatile.Read(ref value);
                if (currentValue == 0)
                {
                    newValue = 0;
                    return false;
                }

                if (Interlocked.CompareExchange(ref value, currentValue - 1, currentValue) == currentValue)
                {
                    newValue = currentValue - 1;
                    return true;
                }
            }
        }
    }
}
