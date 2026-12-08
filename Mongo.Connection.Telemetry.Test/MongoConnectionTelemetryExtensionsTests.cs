using System.Net;
using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using MongoDB.Driver.Core.Clusters;
using MongoDB.Driver.Core.Configuration;
using MongoDB.Driver.Core.Connections;
using MongoDB.Driver.Core.Events;
using MongoDB.Driver.Core.Servers;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;
using Xunit;

namespace Mongo.Connection.Telemetry.Test;

[Collection("MongoConnectionTelemetry")]
public class MongoConnectionTelemetryExtensionsTests
{
    private const string PoolName = "test-pool";

    [Fact]
    public void SubscribeConnectionTracing_WithExplicitOptionsAndLoggerFactory_SubscribesWhenEnabled()
    {
        var clusterBuilder = new ClusterBuilder();
        var options = new MongoConnectionTelemetryOptions { Enabled = true };
        var loggerFactory = NullLoggerFactory.Instance;

        var result = clusterBuilder.SubscribeConnectionTracing(PoolName, options, loggerFactory);

        result.Should().BeSameAs(clusterBuilder);
    }

    [Fact]
    public void SubscribeConnectionTracing_WithExplicitOptionsAndLoggerFactory_DoesNotSubscribeWhenDisabled()
    {
        var clusterBuilder = new ClusterBuilder();
        var options = new MongoConnectionTelemetryOptions { Enabled = false };
        var loggerFactory = NullLoggerFactory.Instance;

        var result = clusterBuilder.SubscribeConnectionTracing(PoolName, options, loggerFactory);

        result.Should().BeSameAs(clusterBuilder);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void SubscribeConnectionTracing_WithExplicitOptionsAndLoggerFactory_ThrowsOnInvalidName(string? invalidName)
    {
        var clusterBuilder = new ClusterBuilder();
        var options = new MongoConnectionTelemetryOptions();

        var act = () => clusterBuilder.SubscribeConnectionTracing(invalidName!, options, NullLoggerFactory.Instance);

        act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void SubscribeConnectionTracing_WithExplicitOptionsAndLoggerFactory_ThrowsOnNullArguments()
    {
        var clusterBuilder = new ClusterBuilder();
        var options = new MongoConnectionTelemetryOptions();

        var actNullBuilder = () => MongoConnectionTelemetryExtensions.SubscribeConnectionTracing(null!, PoolName, options, NullLoggerFactory.Instance);
        actNullBuilder.Should().Throw<ArgumentNullException>();

        var actNullOptions = () => clusterBuilder.SubscribeConnectionTracing(PoolName, (MongoConnectionTelemetryOptions)null!, NullLoggerFactory.Instance);
        actNullOptions.Should().Throw<ArgumentNullException>();
    }

    [Fact]
    public void SubscribeConnectionTracing_WithExplicitOptions_DefaultsLoggerFactoryWhenNull()
    {
        var clusterBuilder = new ClusterBuilder();
        var options = new MongoConnectionTelemetryOptions { Enabled = true };

        var result = clusterBuilder.SubscribeConnectionTracing(PoolName, options, null);

        result.Should().BeSameAs(clusterBuilder);
    }

    [Fact]
    public void SubscribeConnectionTracing_WithLegacyTracingOptions_SubscribesSuccessfully()
    {
#pragma warning disable CS0618 // Type or member is obsolete
        var clusterBuilder = new ClusterBuilder();
        var legacyOptions = new MongoConnectionTracingOptions { Enabled = true };

        var result = clusterBuilder.SubscribeConnectionTracing(PoolName, legacyOptions, NullLoggerFactory.Instance);

        result.Should().BeSameAs(clusterBuilder);

        var actNullOptions = () => clusterBuilder.SubscribeConnectionTracing(PoolName, (MongoConnectionTracingOptions)null!, NullLoggerFactory.Instance);
        actNullOptions.Should().Throw<ArgumentNullException>();
#pragma warning restore CS0618
    }

    [Fact]
    public void SubscribeConnectionTracing_WithOptionsActionAndLoggerFactory_UsesDefaultsWhenNull()
    {
        var clusterBuilder = new ClusterBuilder();

        var result = clusterBuilder.SubscribeConnectionTracing(PoolName);

        result.Should().BeSameAs(clusterBuilder);
    }

    [Fact]
    public void SubscribeConnectionTracing_WithOptionsActionAndLoggerFactory_AppliesConfigureAction()
    {
        var clusterBuilder = new ClusterBuilder();
        var actionInvoked = false;

        var result = clusterBuilder.SubscribeConnectionTracing(
            PoolName,
            options =>
            {
                options.SlowCheckoutThresholdInMilliseconds = 100;
                actionInvoked = true;
            },
            NullLoggerFactory.Instance);

        result.Should().BeSameAs(clusterBuilder);
        actionInvoked.Should().BeTrue();
    }

    [Fact]
    public void SubscribeConnectionTracing_WithOptionsActionAndLoggerFactory_DoesNotSubscribeWhenDisabled()
    {
        var clusterBuilder = new ClusterBuilder();

        var result = clusterBuilder.SubscribeConnectionTracing(
            PoolName,
            options => options.Enabled = false,
            NullLoggerFactory.Instance);

        result.Should().BeSameAs(clusterBuilder);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void SubscribeConnectionTracing_WithOptionsActionAndLoggerFactory_ThrowsOnInvalidName(string? invalidName)
    {
        var clusterBuilder = new ClusterBuilder();

        var act = () => clusterBuilder.SubscribeConnectionTracing(invalidName!, _ => { });

        act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void SubscribeConnectionTracing_WithOptionsActionAndLoggerFactory_ThrowsOnNullBuilder()
    {
        var act = () => MongoConnectionTelemetryExtensions.SubscribeConnectionTracing(null!, PoolName);

        act.Should().Throw<ArgumentNullException>();
    }

    [Fact]
    public void AddMongoConnectionTracing_RegistersActivitySource()
    {
        var builder = Sdk.CreateTracerProviderBuilder();
        var result = builder.AddMongoConnectionTracing();

        result.Should().BeSameAs(builder);

        using var tracerProvider = builder.Build();
        tracerProvider.Should().NotBeNull();
    }

    [Fact]
    public void AddMongoConnectionTracing_ThrowsOnNullBuilder()
    {
        var act = () => MongoConnectionTelemetryExtensions.AddMongoConnectionTracing(null!);
        act.Should().Throw<ArgumentNullException>();
    }

    [Fact]
    public void AddMongoConnectionMetrics_RegistersMeter_WithDefaultConfiguration()
    {
        var builder = Sdk.CreateMeterProviderBuilder();
        var result = builder.AddMongoConnectionMetrics();

        result.Should().BeSameAs(builder);

        using var meterProvider = builder.Build();
        meterProvider.Should().NotBeNull();
    }

    [Fact]
    public void AddMongoConnectionMetrics_RegistersMeter_WithCustomHistogramConfiguration()
    {
        var builder = Sdk.CreateMeterProviderBuilder();
        var customConfiguration = new ExplicitBucketHistogramConfiguration
        {
            Boundaries = [5, 10, 25, 50, 100]
        };

        var result = builder.AddMongoConnectionMetrics(customConfiguration);

        result.Should().BeSameAs(builder);

        using var meterProvider = builder.Build();
        meterProvider.Should().NotBeNull();
    }

    [Fact]
    public void AddMongoConnectionMetrics_ThrowsOnNullBuilder()
    {
        var act = () => MongoConnectionTelemetryExtensions.AddMongoConnectionMetrics(null!);
        act.Should().Throw<ArgumentNullException>();
    }

    [Fact]
    public void AddMongoConnectionMetrics_AppliesCustomHistogramBoundariesToWaitTimeMetric()
    {
        var capturedBounds = new List<double>();
        var customConfiguration = new ExplicitBucketHistogramConfiguration
        {
            Boundaries = [5, 10, 25, 50, 100]
        };

        using var meterProvider = Sdk.CreateMeterProviderBuilder()
            .AddMongoConnectionMetrics(customConfiguration)
            .AddReader(new BaseExportingMetricReader(new WaitTimeBucketExporter(capturedBounds)))
            .Build();

        var subscriber = new MongoConnectionEventSubscriber(
            "custom-boundaries-test",
            new MongoConnectionTelemetryOptions(),
            NullLogger.Instance);
        var serverId = new ServerId(new ClusterId(), new DnsEndPoint("custom-boundaries-host", 27017));
        var connectionId = new ConnectionId(serverId, 1);

        subscriber.TryGetEventHandler<ConnectionPoolOpenedEvent>(out var openedHandler).Should().BeTrue();
        openedHandler(new ConnectionPoolOpenedEvent(serverId, new ConnectionPoolSettings(maxConnections: 2)));

        subscriber.TryGetEventHandler<ConnectionPoolCheckedOutConnectionEvent>(out var checkedOutHandler).Should().BeTrue();
        checkedOutHandler(new ConnectionPoolCheckedOutConnectionEvent(connectionId, TimeSpan.FromMilliseconds(12), 1));

        meterProvider.ForceFlush().Should().BeTrue();

        capturedBounds.Should().Equal(5, 10, 25, 50, 100, double.PositiveInfinity);
    }

    private sealed class WaitTimeBucketExporter(List<double> capturedBounds) : BaseExporter<Metric>
    {
        public override ExportResult Export(in Batch<Metric> batch)
        {
            foreach (var metric in batch)
            {
                if (metric.Name != "db.client.connection.wait_time")
                {
                    continue;
                }

                foreach (ref readonly var metricPoint in metric.GetMetricPoints())
                {
                    if (capturedBounds.Count == 0)
                    {
                        foreach (var bucket in metricPoint.GetHistogramBuckets())
                        {
                            capturedBounds.Add(bucket.ExplicitBound);
                        }
                    }

                    break;
                }
            }

            return ExportResult.Success;
        }
    }
}
