using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using MongoDB.Driver.Core.Configuration;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

namespace Mongo.Connection.Telemetry;

/// <summary>
/// Startup extensions for configuring MongoDb connection pool telemetry, including tracing and metrics.
/// </summary>
public static class MongoConnectionTelemetryExtensions
{
    /// <summary>
    /// Subscribes connection pool telemetry (tracing and metrics) on a MongoDb client that is being built, using explicit options and an optional logger factory.
    /// </summary>
    /// <param name="clusterBuilder">The cluster builder to configure.</param>
    /// <param name="name">Unique name identifying the client instance, used in log messages and metric tags.</param>
    /// <param name="options">Settings for the connection pool tracing and metrics.</param>
    /// <param name="loggerFactory">Optional logger factory used to create subscriber loggers. Defaults to <see cref="NullLoggerFactory.Instance"/> if not provided.</param>
    /// <returns>The cluster builder for chaining.</returns>
    public static ClusterBuilder SubscribeConnectionTracing(
        this ClusterBuilder clusterBuilder,
        string name,
        MongoConnectionTelemetryOptions options,
        ILoggerFactory? loggerFactory = null)
    {
        ArgumentNullException.ThrowIfNull(clusterBuilder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        loggerFactory ??= NullLoggerFactory.Instance;
        var subscriber = CreateSubscriber(name, options, loggerFactory);

        if (subscriber is not null)
        {
            clusterBuilder.Subscribe(subscriber);
        }

        return clusterBuilder;
    }

    /// <summary>
    /// Subscribes connection pool telemetry (tracing and metrics) on a MongoDb client that is being built, using an optional configuration delegate and an optional logger factory.
    /// </summary>
    /// <param name="clusterBuilder">The cluster builder to configure.</param>
    /// <param name="name">Unique name identifying the client instance, used in log messages and metric tags.</param>
    /// <param name="configureOptions">An optional delegate to configure the telemetry options.</param>
    /// <param name="loggerFactory">Optional logger factory used to create subscriber loggers. Defaults to <see cref="NullLoggerFactory.Instance"/> if not provided.</param>
    /// <returns>The cluster builder for chaining.</returns>
    public static ClusterBuilder SubscribeConnectionTracing(
        this ClusterBuilder clusterBuilder,
        string name,
        Action<MongoConnectionTelemetryOptions>? configureOptions = null,
        ILoggerFactory? loggerFactory = null)
    {
        var options = new MongoConnectionTelemetryOptions();
        configureOptions?.Invoke(options);
        return clusterBuilder.SubscribeConnectionTracing(name, options, loggerFactory);
    }

    /// <summary>
    /// Creates the subscriber, or <see langword="null"/> when the telemetry (tracing and metrics) is disabled.
    /// </summary>
    /// <param name="name">Unique name identifying the client instance.</param>
    /// <param name="options">Settings for the telemetry.</param>
    /// <param name="loggerFactory">Logger factory used to create subscriber loggers.</param>
    /// <returns>A new <see cref="MongoConnectionEventSubscriber"/> instance, or <see langword="null"/> if disabled.</returns>
    private static MongoConnectionEventSubscriber? CreateSubscriber(
        string name,
        MongoConnectionTelemetryOptions options,
        ILoggerFactory loggerFactory)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(loggerFactory);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        return options.Enabled
            ? new MongoConnectionEventSubscriber(name, options, loggerFactory.CreateLogger<MongoConnectionEventSubscriber>())
            : null;
    }

    /// <summary>
    /// Adds the MongoDb connection pool tracing activity source (<see cref="MongoConnectionEventSubscriber.ActivitySourceName"/>) to the OpenTelemetry tracer provider builder.
    /// </summary>
    /// <param name="tracerProviderBuilder">The tracer provider builder to configure.</param>
    /// <returns>The tracer provider builder for chaining.</returns>
    public static TracerProviderBuilder AddMongoConnectionTracing(this TracerProviderBuilder tracerProviderBuilder)
    {
        ArgumentNullException.ThrowIfNull(tracerProviderBuilder);
        return tracerProviderBuilder.AddSource(MongoConnectionEventSubscriber.ActivitySourceName);
    }

    /// <summary>
    /// Adds the MongoDb connection pool metrics meter (<see cref="MongoConnectionEventSubscriber.MeterName"/>) to the OpenTelemetry meter provider builder.
    /// </summary>
    /// <param name="metricProviderBuilder">The meter provider builder to configure.</param>
    /// <param name="bucketHistogramConfiguration">Optional explicit bucket histogram configuration for the connection wait time histogram view. Defaults to explicit boundaries: [0, 0.25d, 0.5d, 0.75d, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 15, 20, 50, 100, 250, 500, 1000, 5000, 10_000] if not provided.</param>
    /// <returns>The meter provider builder for chaining.</returns>
    public static MeterProviderBuilder AddMongoConnectionMetrics(this MeterProviderBuilder metricProviderBuilder, ExplicitBucketHistogramConfiguration? bucketHistogramConfiguration = null)
    {
        ArgumentNullException.ThrowIfNull(metricProviderBuilder);
        bucketHistogramConfiguration ??= new ExplicitBucketHistogramConfiguration
        {
            Boundaries = [0, 0.25d, 0.5d, 0.75d, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 15, 20, 50, 100, 250, 500, 1000, 5000, 10_000]
        };

        return metricProviderBuilder.AddMeter(MongoConnectionEventSubscriber.MeterName)
            .AddView(MongoConnectionEventSubscriber.WaitTimeInstrumentName, bucketHistogramConfiguration);
    }
}
