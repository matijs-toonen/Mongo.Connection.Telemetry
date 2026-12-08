using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Net;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using MongoDB.Driver.Core.Clusters;
using MongoDB.Driver.Core.Configuration;
using MongoDB.Driver.Core.Connections;
using MongoDB.Driver.Core.Events;
using MongoDB.Driver.Core.Servers;
using Xunit;

namespace Mongo.Connection.Telemetry.Test;

[Collection("MongoConnectionTelemetry")]
public class MongoConnectionEventSubscriberTests : IDisposable
{
    private const int SlowCheckoutThresholdInMilliseconds = 10;
    private const int IdleAfterNoRequestsInSeconds = 60;
    private const int MaxSize = 2;
    private const string Name = "test";

    private static readonly ClusterId ClusterId = new();
    private static readonly ServerId ServerId = new(ClusterId, new DnsEndPoint("localhost", 27017));
    private static readonly ServerId OtherServerId = new(ClusterId, new DnsEndPoint("other-host", 27018));
    private static readonly ConnectionId ConnectionId = new ConnectionId(ServerId, 1).WithServerValue(42);
    private static readonly ConnectionId OtherConnectionId = new(OtherServerId, 2);

    private readonly List<Activity> _recordedActivities = [];
    private readonly ActivityListener _activityListener;

    public MongoConnectionEventSubscriberTests()
    {
        _activityListener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == MongoConnectionEventSubscriber.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = _recordedActivities.Add
        };

        ActivitySource.AddActivityListener(_activityListener);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        _activityListener.Dispose();
        GC.SuppressFinalize(this);
    }

    [Fact]
    public void Checkout_WithoutWaiting_IsNotReported()
    {
        var subscriber = CreateSubscriber();

        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.Zero, 1));

        _recordedActivities.Should().BeEmpty();
    }

    [Fact]
    public void Checkout_ThatWaited_IsReportedWithTheConnectionInformation()
    {
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: MaxSize)));

        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(500), 1));

        var activity = _recordedActivities.Should().ContainSingle().Subject;
        activity.Duration.Should().Be(TimeSpan.FromMilliseconds(500));
        activity.Status.Should().Be(ActivityStatusCode.Unset);
        activity.GetTagItem("db.client.connection.id").Should().Be(ConnectionId.LongLocalValue);
        activity.GetTagItem("db.server.connection.id").Should().Be(ConnectionId.LongServerValue);
        activity.GetTagItem("db.client.connection.wait_time_ms").Should().Be(500d);
        activity.GetTagItem("db.client.connection.pool.in_use").Should().Be(1);
        activity.GetTagItem("db.client.connection.pool.max").Should().Be(MaxSize);
        activity.GetTagItem("db.client.connection.checkout.connection_state").Should().Be("warmed_up");
        activity.TagObjects.Select(tag => tag.Key).Should().BeEquivalentTo(
            "db.client.connection.id",
            "db.server.connection.id",
            "db.client.connection.wait_time_ms",
            "db.client.connection.pool.in_use",
            "db.client.connection.pool.max",
            "db.client.connection.checkout.connection_state");
    }

    [Fact]
    public void Checkout_ThatWaited_ReportsConnectionIdOfTheCheckedOutConnection()
    {
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(OtherServerId, new ConnectionPoolSettings(maxConnections: MaxSize)));

        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(OtherConnectionId, TimeSpan.FromMilliseconds(500), 1));

        var activity = _recordedActivities.Should().ContainSingle().Subject;
        activity.GetTagItem("db.client.connection.id").Should().Be(OtherConnectionId.LongLocalValue);
        activity.GetTagItem("db.server.connection.id").Should().BeNull();
    }

    [Fact]
    public void Checkout_FromAnExhausted_IsReportedAsExhausted()
    {
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: MaxSize)));

        for (var checkout = 0; checkout < MaxSize; checkout++)
        {
            Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(500), 1));
        }

        var activity = _recordedActivities.Should().HaveCount(MaxSize).And.Subject.Last();
        activity.GetTagItem("db.client.connection.pool.in_use").Should().Be(MaxSize);
    }

    [Fact]
    public void Checkout_OfAConnectionThatIsCheckedInAgain_DoesNotExhaustThe()
    {
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: MaxSize)));

        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(500), 1));
        Publish(subscriber, new ConnectionPoolCheckedInConnectionEvent(ConnectionId, TimeSpan.Zero, 1));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(500), 2));

        _recordedActivities.Should().AllSatisfy(activity =>
            activity.GetTagItem("db.client.connection.pool.in_use").Should().Be(1));
    }

    [Fact]
    public void Checkout_ThatFailed_IsReportedAsAnError()
    {
        var subscriber = CreateSubscriber();

        Publish(subscriber, new ConnectionPoolCheckingOutConnectionFailedEvent(
            ServerId,
            new TimeoutException(),
            operationId: 1,
            TimeSpan.FromSeconds(2),
            ConnectionCheckOutFailedReason.Timeout));

        var activity = _recordedActivities.Should().ContainSingle().Subject;
        activity.Status.Should().Be(ActivityStatusCode.Error);
        activity.GetTagItem("db.client.connection.checkout.connection_state").Should().Be("warmed_up");
        activity.GetTagItem("db.client.connection.checkout.failure_reason").Should().Be(nameof(ConnectionCheckOutFailedReason.Timeout));
        activity.TagObjects.Select(tag => tag.Key).Should().BeEquivalentTo(
            "db.client.connection.wait_time_ms",
            "db.client.connection.pool.in_use",
            "db.client.connection.pool.max",
            "db.client.connection.checkout.connection_state",
            "db.client.connection.checkout.failure_reason");
    }

    [Fact]
    public void Checkout_ThatFailed_IsReportedEvenWhenItWasFasterThanTheThreshold()
    {
        var subscriber = CreateSubscriber();

        Publish(subscriber, new ConnectionPoolCheckingOutConnectionFailedEvent(
            ServerId,
            new TimeoutException(),
            operationId: 1,
            TimeSpan.Zero,
            ConnectionCheckOutFailedReason.ConnectionError));

        _recordedActivities.Should().ContainSingle();
    }

    [Fact]
    public void CheckoutWaitIsRecordedAsMetricEvenWhenNoSpanIsCreated()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: MaxSize)));

        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(5), 1));
        listener.RecordObservableInstruments();

        _recordedActivities.Should().BeEmpty();
        var waitTime = WaitTimeMeasurements(measurements).Should().ContainSingle().Subject;
        ((double)waitTime.Measurement).Should().BeApproximately(5d, 0.000001d);
        waitTime.Tags.Should().BeEquivalentTo(WaitTimeTags());
    }

    [Fact]
    public void FailedCheckoutWaitMetricIncludesTheFailureReason()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 1)));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.Zero, 1));

        Publish(subscriber, new ConnectionPoolCheckingOutConnectionFailedEvent(
            ServerId,
            new TimeoutException(),
            operationId: 1,
            TimeSpan.FromMilliseconds(25),
            ConnectionCheckOutFailedReason.Timeout));

        var waitTime = WaitTimeMeasurements(measurements).Should().ContainSingle(measurement =>
            measurement.Tags.ContainsKey("db.client.connection.checkout.failure_reason")).Subject;
        waitTime.Tags["db.client.connection.checkout.failure_reason"].Should().Be(nameof(ConnectionCheckOutFailedReason.Timeout));
        waitTime.Tags.Should().Contain(WaitTimeTags());
    }

    [Fact]
    public void Checkout_WhenInitializingANewConnection_ReportsInitializingStateOnMetricAndSpan()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: MaxSize)));
        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: 1));

        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(50), operationId: 1));

        var waitTime = WaitTimeMeasurements(measurements).Should().ContainSingle().Subject;
        waitTime.Tags.Should().BeEquivalentTo(WaitTimeTags(connectionState: "initializing"));

        var activity = _recordedActivities.Should().ContainSingle().Subject;
        activity.GetTagItem("db.client.connection.checkout.connection_state").Should().Be("initializing");
    }

    [Fact]
    public void Checkout_WhenReusingAWarmedUpConnection_ReportsWarmedUpStateOnMetricAndSpan()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: MaxSize)));
        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(ServerId, operationId: 1));

        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(20), operationId: 1));

        var waitTime = WaitTimeMeasurements(measurements).Should().ContainSingle().Subject;
        waitTime.Tags.Should().BeEquivalentTo(WaitTimeTags(connectionState: "warmed_up"));

        var activity = _recordedActivities.Should().ContainSingle().Subject;
        activity.GetTagItem("db.client.connection.checkout.connection_state").Should().Be("warmed_up");
    }

    [Fact]
    public void Checkout_ThatFailedWhileInitializingANewConnection_ReportsInitializingStateOnMetricAndSpan()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: MaxSize)));
        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: 1));

        Publish(subscriber, new ConnectionPoolCheckingOutConnectionFailedEvent(
            ServerId,
            new TimeoutException(),
            operationId: 1,
            TimeSpan.FromMilliseconds(25),
            ConnectionCheckOutFailedReason.ConnectionError));

        var waitTime = WaitTimeMeasurements(measurements).Should().ContainSingle().Subject;
        waitTime.Tags["db.client.connection.checkout.connection_state"].Should().Be("initializing");
        waitTime.Tags["db.client.connection.checkout.failure_reason"].Should().Be(nameof(ConnectionCheckOutFailedReason.ConnectionError));

        var activity = _recordedActivities.Should().ContainSingle().Subject;
        activity.GetTagItem("db.client.connection.checkout.connection_state").Should().Be("initializing");
        activity.GetTagItem("db.client.connection.checkout.failure_reason").Should().Be(nameof(ConnectionCheckOutFailedReason.ConnectionError));
    }

    [Fact]
    public void SubsequentCheckoutWithSameOperationId_AfterInitializing_ReportsWarmedUpState()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: MaxSize)));

        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(50), operationId: 1));
        Publish(subscriber, new ConnectionPoolCheckedInConnectionEvent(ConnectionId, TimeSpan.Zero, operationId: 1));

        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(5), operationId: 1));

        WaitTimeMeasurements(measurements)
            .Select(measurement => measurement.Tags["db.client.connection.checkout.connection_state"])
            .Should().Equal("initializing", "warmed_up");
    }

    [Fact]
    public void BackgroundConnectionInitializationWithoutOperationId_DoesNotAffectCheckoutState()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: MaxSize)));

        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: null));

        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(2), operationId: 1));
        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(ServerId, operationId: null));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(3), operationId: null));

        WaitTimeMeasurements(measurements)
            .Select(measurement => measurement.Tags["db.client.connection.checkout.connection_state"])
            .Should().Equal("warmed_up", "warmed_up");
    }

    [Fact]
    public void ConnectionInitializingState_IsTrackedPerServer()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();

        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(OtherServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(20), operationId: 1));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(OtherConnectionId, TimeSpan.FromMilliseconds(25), operationId: 1));

        WaitTimeMeasurements(measurements)
            .Select(measurement => (
                measurement.Tags["db.server.connection.address"],
                measurement.Tags["db.client.connection.checkout.connection_state"]))
            .Should().Equal(("localhost", "warmed_up"), ("other-host", "initializing"));
    }

    [Fact]
    public void ConnectionCountMetricReportsTheNumberOfConnectionsInUse()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 3)));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.Zero, 1));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.Zero, 2));

        listener.RecordObservableInstruments();

        var inUse = ConnectionCountMeasurements(measurements).Should().ContainSingle().Subject;
        ((int)inUse.Measurement).Should().Be(2);
        inUse.Tags.Should().BeEquivalentTo(Tags());
    }

    [Fact]
    public void ConnectionCountMetricIsReportedPerServer()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.Zero, 1));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(OtherConnectionId, TimeSpan.Zero, 2));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(OtherConnectionId, TimeSpan.Zero, 3));

        listener.RecordObservableInstruments();

        ConnectionCountMeasurements(measurements)
            .Select(measurement => ((int)measurement.Measurement, measurement.Tags["db.server.connection.address"]))
            .Should().BeEquivalentTo([(1, "localhost"), (2, "other-host")]);
    }

    [Fact]
    public void MeasurementsOfDifferentNamesAreKeptApart()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        var otherSubscriber = CreateSubscriber("other-");
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.Zero, 1));
        Publish(otherSubscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.Zero, 2));

        listener.RecordObservableInstruments();

        ConnectionCountMeasurements(measurements)
            .Select(measurement => measurement.Tags["db.client.connection.name"])
            .Should().BeEquivalentTo([Name, "other-"]);
    }

    [Fact]
    public void ConnectionCountMetricReportsAPeakThatIsAlreadyOverWhenTheMetricsAreCollected()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 3)));

        for (var checkout = 1; checkout <= 3; checkout++)
        {
            Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.Zero, checkout));
        }

        for (var checkIn = 1; checkIn <= 3; checkIn++)
        {
            Publish(subscriber, new ConnectionPoolCheckedInConnectionEvent(ConnectionId, TimeSpan.Zero, checkIn));
        }

        listener.RecordObservableInstruments();

        ConnectionCountMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(3);
    }

    [Fact]
    public void ConnectionCountMetricOnlyReportsThePeakOfTheIntervalItBelongsTo()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 3)));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.Zero, 1));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.Zero, 2));
        Publish(subscriber, new ConnectionPoolCheckedInConnectionEvent(ConnectionId, TimeSpan.Zero, 1));

        listener.RecordObservableInstruments();
        listener.RecordObservableInstruments();

        ConnectionCountMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(2, 1);
    }

    [Fact]
    public void CheckInOfAConnectionThatWasNotCheckedOutDoesNotChangeConnectionCountMetric()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();

        Publish(subscriber, new ConnectionPoolCheckedInConnectionEvent(ConnectionId, TimeSpan.Zero, 1));
        listener.RecordObservableInstruments();

        ConnectionCountMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(0);
    }

    [Fact]
    public void ConnectionCountNeverBecomesNegative()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: MaxSize)));

        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.Zero, 1));
        Publish(subscriber, new ConnectionPoolCheckedInConnectionEvent(ConnectionId, TimeSpan.Zero, 1));
        Publish(subscriber, new ConnectionPoolCheckedInConnectionEvent(ConnectionId, TimeSpan.Zero, 2));
        listener.RecordObservableInstruments();
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(500), 2));
        listener.RecordObservableInstruments();

        ConnectionCountMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(1, 1);
        _recordedActivities.Should().AllSatisfy(activity =>
            activity.GetTagItem("db.client.connection.pool.in_use").Should().Be(1));
    }

    [Fact]
    public void MaxConnectionCountMetricIsReportedWhenTheIsOpened()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();

        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 11)));
        listener.RecordObservableInstruments();

        var max = MaxConnectionCountMeasurements(measurements).Should().ContainSingle().Subject;
        ((int)max.Measurement).Should().Be(11);
        max.Tags.Should().BeEquivalentTo(Tags(idle: true));
    }

    [Fact]
    public void MetricsReportThePoolAsIdleWhenNoConnectionIsInUseAndNoRequestIsWaiting()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber(idleAfterNoRequestsInSeconds: 0);
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: MaxSize)));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.Zero, 1));
        Publish(subscriber, new ConnectionPoolCheckedInConnectionEvent(ConnectionId, TimeSpan.Zero, 1));

        listener.RecordObservableInstruments();

        measurements
            .Where(measurement =>
                measurement.OfTheSubscriberOfTheTest &&
                measurement.InstrumentName != "db.client.connection.wait_time")
            .Should().AllSatisfy(measurement =>
                measurement.Tags["db.client.connection.pool.idle"].Should().Be(true));
    }

    [Fact]
    public void MetricsReportThePoolAsNotIdleWhileAConnectionIsInUse()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: MaxSize)));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.Zero, 1));

        listener.RecordObservableInstruments();

        measurements
            .Where(measurement => measurement.OfTheSubscriberOfTheTest)
            .Should().AllSatisfy(measurement =>
                measurement.Tags["db.client.connection.pool.idle"].Should().Be(false));
    }

    [Fact]
    public void MetricsReportThePoolAsNotIdleWithinTheInactivityWindowAfterTheLastRequest()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: MaxSize)));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.Zero, 1));
        Publish(subscriber, new ConnectionPoolCheckedInConnectionEvent(ConnectionId, TimeSpan.Zero, 1));

        listener.RecordObservableInstruments();

        measurements
            .Where(measurement => measurement.OfTheSubscriberOfTheTest)
            .Should().AllSatisfy(measurement =>
                measurement.Tags["db.client.connection.pool.idle"].Should().Be(false));
    }

    [Fact]
    public void IdleTagIsReplacedInsteadOfAddedAgainOnEveryCollection()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber(idleAfterNoRequestsInSeconds: 0);
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: MaxSize)));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.Zero, 1));

        listener.RecordObservableInstruments();

        Publish(subscriber, new ConnectionPoolCheckedInConnectionEvent(ConnectionId, TimeSpan.Zero, 1));

        listener.RecordObservableInstruments();

        MaxConnectionCountMeasurements(measurements)
            .Select(measurement => measurement.Tags)
            .Should().BeEquivalentTo([Tags(idle: false), Tags(idle: true)], options => options.WithStrictOrdering());
    }

    [Fact]
    public void MaxConnectionCountMetricIsReportedOnEveryCollection()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 12)));

        listener.RecordObservableInstruments();
        listener.RecordObservableInstruments();

        MaxConnectionCountMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(12, 12);
    }

    [Fact]
    public void MaxConnectionCountMetricKeepsTheValueOfTheFirstReport()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();

        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 13)));
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 14)));
        listener.RecordObservableInstruments();

        MaxConnectionCountMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(13);
    }

    [Fact]
    public void FailedCheckoutDoesNotChangeConnectionCountMetric()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();

        Publish(subscriber, new ConnectionPoolCheckingOutConnectionFailedEvent(
            ServerId,
            new TimeoutException(),
            operationId: 1,
            TimeSpan.FromMilliseconds(25),
            ConnectionCheckOutFailedReason.Timeout));
        listener.RecordObservableInstruments();

        ConnectionCountMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(0);
    }

    [Fact]
    public void PendingRequestMetricReportsCheckoutsWaitingForAConnection()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();

        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(ServerId, operationId: 1));
        listener.RecordObservableInstruments();

        var pendingRequests = PendingRequestMeasurements(measurements).Should().ContainSingle().Subject;
        ((int)pendingRequests.Measurement).Should().Be(1);
        pendingRequests.Tags.Should().BeEquivalentTo(Tags());
    }

    [Fact]
    public void PendingRequestMetricIsReportedPerServer()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();

        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(OtherServerId, operationId: 2));
        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(OtherServerId, operationId: 3));
        listener.RecordObservableInstruments();

        PendingRequestMeasurements(measurements)
            .Select(measurement => ((int)measurement.Measurement, measurement.Tags["db.server.connection.address"]))
            .Should().BeEquivalentTo([(1, "localhost"), (2, "other-host")]);
    }

    [Fact]
    public void PendingRequestMetricReportsAPeakThatIsAlreadyOverWhenTheMetricsAreCollected()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();

        for (var operation = 1; operation <= 3; operation++)
        {
            Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(ServerId, operation));
        }

        for (var operation = 1; operation <= 3; operation++)
        {
            Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(
                ConnectionId, TimeSpan.Zero, operation));
        }

        listener.RecordObservableInstruments();
        listener.RecordObservableInstruments();

        PendingRequestMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(3, 0);
    }

    [Fact]
    public void FailedCheckoutLeavesThePendingRequestQueue()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(ServerId, operationId: 1));

        Publish(subscriber, new ConnectionPoolCheckingOutConnectionFailedEvent(
            ServerId,
            new TimeoutException(),
            operationId: 1,
            TimeSpan.FromMilliseconds(25),
            ConnectionCheckOutFailedReason.Timeout));
        listener.RecordObservableInstruments();
        listener.RecordObservableInstruments();

        PendingRequestMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(1, 0);
    }

    [Fact]
    public void CheckedOutConnectionWithoutACheckoutStartDoesNotMakePendingRequestCountNegative()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();

        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.Zero, operationId: 1));
        listener.RecordObservableInstruments();

        PendingRequestMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(0);
    }

    [Fact]
    public void AvailableConnectionMetricReportsWarmedUpConnectionsFromBackgroundMaintenance()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber(idleAfterNoRequestsInSeconds: 0);
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 5, minConnections: 2)));

        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: null));
        Publish(subscriber, new ConnectionPoolAddedConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(10), operationId: null));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: null));
        Publish(subscriber, new ConnectionPoolAddedConnectionEvent(new ConnectionId(ServerId, 2), TimeSpan.FromMilliseconds(10), operationId: null));

        listener.RecordObservableInstruments();

        var available = AvailableConnectionMeasurements(measurements).Should().ContainSingle().Subject;
        ((int)available.Measurement).Should().Be(2);
        available.Tags.Should().BeEquivalentTo(Tags(idle: true));
    }

    [Fact]
    public void AvailableConnectionMetricTracksWarmedUpCheckoutsAndCheckIns()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        var secondConnectionId = new ConnectionId(ServerId, 2);
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 5)));

        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: null));
        Publish(subscriber, new ConnectionPoolAddedConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(5), operationId: null));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: null));
        Publish(subscriber, new ConnectionPoolAddedConnectionEvent(secondConnectionId, TimeSpan.FromMilliseconds(5), operationId: null));

        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.Zero, operationId: 1));
        listener.RecordObservableInstruments();

        Publish(subscriber, new ConnectionPoolCheckedInConnectionEvent(ConnectionId, TimeSpan.Zero, operationId: 1));
        listener.RecordObservableInstruments();
        listener.RecordObservableInstruments();

        AvailableConnectionMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(1, 1, 2);
    }

    [Fact]
    public void AvailableConnectionMetricDoesNotSpikeWhenCheckoutCreatesANewConnection()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 5)));

        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolAddedConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(10), operationId: 1));
        listener.RecordObservableInstruments();

        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(10), operationId: 1));
        listener.RecordObservableInstruments();

        AvailableConnectionMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(0, 0);
    }

    [Fact]
    public void AvailableConnectionMetricDecreasesWhenConnectionsAreRemovedFromPool()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        var secondConnectionId = new ConnectionId(ServerId, 2);
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 5)));

        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: null));
        Publish(subscriber, new ConnectionPoolAddedConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(5), operationId: null));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: null));
        Publish(subscriber, new ConnectionPoolAddedConnectionEvent(secondConnectionId, TimeSpan.FromMilliseconds(5), operationId: null));
        listener.RecordObservableInstruments();

        Publish(subscriber, new ConnectionPoolRemovingConnectionEvent(ConnectionId, operationId: null));
        listener.RecordObservableInstruments();

        Publish(subscriber, new ConnectionPoolRemovingConnectionEvent(secondConnectionId, operationId: null));
        Publish(subscriber, new ConnectionPoolRemovingConnectionEvent(secondConnectionId, operationId: null));
        listener.RecordObservableInstruments();

        AvailableConnectionMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(2, 1, 0);
    }

    [Fact]
    public void AvailableConnectionMetricDoesNotKeepExpiredCheckedInConnection()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 5)));

        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolAddedConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(5), operationId: 1));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(5), operationId: 1));

        Publish(subscriber, new ConnectionPoolCheckedInConnectionEvent(ConnectionId, TimeSpan.Zero, operationId: 1));
        Publish(subscriber, new ConnectionPoolRemovingConnectionEvent(ConnectionId, operationId: 1));
        listener.RecordObservableInstruments();

        AvailableConnectionMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(0);
    }

    [Fact]
    public void AvailableConnectionMetricIsReportedPerServer()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();

        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: null));
        Publish(subscriber, new ConnectionPoolAddedConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(5), operationId: null));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(OtherServerId, operationId: null));
        Publish(subscriber, new ConnectionPoolAddedConnectionEvent(OtherConnectionId, TimeSpan.FromMilliseconds(5), operationId: null));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(OtherServerId, operationId: null));
        Publish(subscriber, new ConnectionPoolAddedConnectionEvent(new ConnectionId(OtherServerId, 3), TimeSpan.FromMilliseconds(5), operationId: null));
        listener.RecordObservableInstruments();

        AvailableConnectionMeasurements(measurements)
            .Select(measurement => ((int)measurement.Measurement, measurement.Tags["db.server.connection.address"]))
            .Should().BeEquivalentTo([(1, "localhost"), (2, "other-host")]);
    }

    [Fact]
    public void AvailableConnectionMetricResetsToZeroWhenPoolIsClosed()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 5)));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: null));
        Publish(subscriber, new ConnectionPoolAddedConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(5), operationId: null));

        Publish(subscriber, new ConnectionPoolClosedEvent(ServerId));
        listener.RecordObservableInstruments();

        AvailableConnectionMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(0);
    }

    [Fact]
    public void AvailableConnectionMetricReportsALeastThatIsAlreadyOverWhenTheMetricsAreCollected()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 3)));

        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: null));
        Publish(subscriber, new ConnectionPoolAddedConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(5), operationId: null));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: null));
        Publish(subscriber, new ConnectionPoolAddedConnectionEvent(new ConnectionId(ServerId, 2), TimeSpan.FromMilliseconds(5), operationId: null));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: null));
        Publish(subscriber, new ConnectionPoolAddedConnectionEvent(new ConnectionId(ServerId, 3), TimeSpan.FromMilliseconds(5), operationId: null));

        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(ConnectionId, TimeSpan.Zero, 1));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(new ConnectionId(ServerId, 2), TimeSpan.Zero, 2));
        Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(new ConnectionId(ServerId, 3), TimeSpan.Zero, 3));

        Publish(subscriber, new ConnectionPoolCheckedInConnectionEvent(ConnectionId, TimeSpan.Zero, 1));
        Publish(subscriber, new ConnectionPoolCheckedInConnectionEvent(new ConnectionId(ServerId, 2), TimeSpan.Zero, 2));

        listener.RecordObservableInstruments();

        AvailableConnectionMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(0);

        ConnectionCountMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(3);
    }

    [Fact]
    public void AvailableConnectionMetricDoesNotCountConnectionsCurrentlyInUse()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 30)));

        for (var i = 1; i <= 30; i++)
        {
            var connId = new ConnectionId(ServerId, i);
            Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: null));
            Publish(subscriber, new ConnectionPoolAddedConnectionEvent(connId, TimeSpan.FromMilliseconds(1), operationId: null));
            Publish(subscriber, new ConnectionPoolCheckedOutConnectionEvent(connId, TimeSpan.Zero, i));
        }

        listener.RecordObservableInstruments();

        var available = AvailableConnectionMeasurements(measurements).Should().ContainSingle().Subject;
        ((int)available.Measurement).Should().Be(0);

        var inUse = ConnectionCountMeasurements(measurements).Should().ContainSingle().Subject;
        ((int)inUse.Measurement).Should().Be(30);
    }

    [Fact]
    public void ConnectingMetricReportsConcurrentConnectionEstablishments()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 5, maxConnecting: 2)));

        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: null));
        listener.RecordObservableInstruments();

        var connecting = ConnectingMeasurements(measurements).Should().ContainSingle().Subject;
        ((int)connecting.Measurement).Should().Be(2);
        connecting.Tags.Should().BeEquivalentTo(Tags());
    }

    [Fact]
    public void ConnectingMetricReportsAPeakThatIsAlreadyOverWhenTheMetricsAreCollected()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 5, maxConnecting: 2)));

        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: 2));
        Publish(subscriber, new ConnectionPoolAddedConnectionEvent(ConnectionId, TimeSpan.FromMilliseconds(5), operationId: 1));
        Publish(subscriber, new ConnectionPoolAddedConnectionEvent(new ConnectionId(ServerId, 2), TimeSpan.FromMilliseconds(5), operationId: 2));

        listener.RecordObservableInstruments();
        listener.RecordObservableInstruments();

        ConnectingMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(2, 0);
    }

    [Fact]
    public void ConnectingMetricDecrementsWhenOpeningFailsAndDoesNotDoubleDecrementOnCheckoutFailure()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        var connectionSettings = new ConnectionSettings();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 5, maxConnecting: 2)));

        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(ServerId, operationId: 2));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: 2));

        Publish(subscriber, new ConnectionOpeningFailedEvent(ConnectionId, connectionSettings, new IOException(), operationId: 1));
        Publish(subscriber, new ConnectionPoolCheckingOutConnectionFailedEvent(
            ServerId,
            new IOException(),
            operationId: 1,
            TimeSpan.FromMilliseconds(15),
            ConnectionCheckOutFailedReason.ConnectionError));
        listener.RecordObservableInstruments();
        listener.RecordObservableInstruments();

        ConnectingMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(2, 1);
    }

    [Fact]
    public void ConnectingMetricDecrementsWhenBackgroundWarmupOpeningFails()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        var connectionSettings = new ConnectionSettings();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 5, maxConnecting: 2)));

        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: null));
        Publish(subscriber, new ConnectionOpeningFailedEvent(ConnectionId, connectionSettings, new IOException(), operationId: null));
        listener.RecordObservableInstruments();
        listener.RecordObservableInstruments();

        ConnectingMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(1, 0);
    }

    [Fact]
    public void ConnectingMetricDecrementsWhenCheckoutFailsAfterAddingWithoutOpeningFailedEvent()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 5, maxConnecting: 2)));

        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolCheckingOutConnectionFailedEvent(
            ServerId,
            new OperationCanceledException(),
            operationId: 1,
            TimeSpan.FromMilliseconds(5),
            ConnectionCheckOutFailedReason.ConnectionError));
        listener.RecordObservableInstruments();
        listener.RecordObservableInstruments();

        ConnectingMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(1, 0);
    }

    [Fact]
    public void CheckoutFailureBeforeAddingDoesNotChangeConnectingMetric()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 5, maxConnecting: 2)));

        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(ServerId, operationId: 1));
        Publish(subscriber, new ConnectionPoolCheckingOutConnectionEvent(ServerId, operationId: 2));
        Publish(subscriber, new ConnectionPoolCheckingOutConnectionFailedEvent(
            ServerId,
            new TimeoutException(),
            operationId: 2,
            TimeSpan.FromMilliseconds(25),
            ConnectionCheckOutFailedReason.Timeout));
        listener.RecordObservableInstruments();

        ConnectingMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(1);
    }

    [Fact]
    public void ConnectingMetricNeverBecomesNegativeAndIsReportedPerServer()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();
        var connectionSettings = new ConnectionSettings();

        Publish(subscriber, new ConnectionPoolAddedConnectionEvent(ConnectionId, TimeSpan.Zero, operationId: 1));
        Publish(subscriber, new ConnectionOpeningFailedEvent(ConnectionId, connectionSettings, new IOException(), operationId: null));
        Publish(subscriber, new ConnectionPoolAddingConnectionEvent(OtherServerId, operationId: 2));
        listener.RecordObservableInstruments();

        ConnectingMeasurements(measurements)
            .Select(measurement => ((int)measurement.Measurement, measurement.Tags["db.server.connection.address"]))
            .Should().BeEquivalentTo([(0, "localhost"), (1, "other-host")]);
    }

    [Fact]
    public void MaxConnectingMetricIsReportedOnEveryCollectionAndKeepsFirstReport()
    {
        var measurements = new List<RecordedMeasurement>();
        using var listener = CreateMeterListener(measurements);
        var subscriber = CreateSubscriber();

        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 10, maxConnecting: 4)));
        Publish(subscriber, new ConnectionPoolOpenedEvent(ServerId, new ConnectionPoolSettings(maxConnections: 12, maxConnecting: 6)));
        listener.RecordObservableInstruments();
        listener.RecordObservableInstruments();

        MaxConnectingMeasurements(measurements)
            .Select(measurement => (int)measurement.Measurement)
            .Should().Equal(4, 4);
    }

    private static List<RecordedMeasurement> WaitTimeMeasurements(List<RecordedMeasurement> measurements) =>
        measurements
            .Where(measurement => measurement.InstrumentName == "db.client.connection.wait_time")
            .ToList();

    private static List<RecordedMeasurement> ConnectionCountMeasurements(List<RecordedMeasurement> measurements) =>
        measurements
            .Where(measurement =>
                measurement.OfTheSubscriberOfTheTest && measurement.InstrumentName == "db.client.connection.pool.in_use")
            .ToList();

    private static List<RecordedMeasurement> AvailableConnectionMeasurements(List<RecordedMeasurement> measurements) =>
        measurements
            .Where(measurement =>
                measurement.OfTheSubscriberOfTheTest && measurement.InstrumentName == "db.client.connection.pool.available")
            .ToList();

    private static List<RecordedMeasurement> ConnectingMeasurements(List<RecordedMeasurement> measurements) =>
        measurements
            .Where(measurement =>
                measurement.OfTheSubscriberOfTheTest && measurement.InstrumentName == "db.client.connection.connecting")
            .ToList();

    private static List<RecordedMeasurement> PendingRequestMeasurements(List<RecordedMeasurement> measurements) =>
        measurements
            .Where(measurement =>
                measurement.OfTheSubscriberOfTheTest && measurement.InstrumentName == "db.client.connection.wait_queue")
            .ToList();

    private static List<RecordedMeasurement> MaxConnectionCountMeasurements(List<RecordedMeasurement> measurements) =>
        measurements
            .Where(measurement =>
                measurement.OfTheSubscriberOfTheTest && measurement.InstrumentName == "db.client.connection.pool.max")
            .ToList();

    private static List<RecordedMeasurement> MaxConnectingMeasurements(List<RecordedMeasurement> measurements) =>
        measurements
            .Where(measurement =>
                measurement.OfTheSubscriberOfTheTest && measurement.InstrumentName == "db.client.connection.max_connecting")
            .ToList();

    private static Dictionary<string, object?> Tags(string name = Name, bool idle = false) =>
        new()
        {
            ["db.client.connection.name"] = name,
            ["db.server.connection.address"] = "localhost",
            ["db.server.connection.port"] = 27017,
            ["db.client.connection.pool.idle"] = idle
        };

    private static Dictionary<string, object?> WaitTimeTags(
        string name = Name,
        bool idle = false,
        string connectionState = "warmed_up") =>
        new()
        {
            ["db.client.connection.name"] = name,
            ["db.server.connection.address"] = "localhost",
            ["db.server.connection.port"] = 27017,
            ["db.client.connection.pool.idle"] = idle,
            ["db.client.connection.checkout.connection_state"] = connectionState
        };

    private static MongoConnectionEventSubscriber CreateSubscriber(
        string name = Name,
        int idleAfterNoRequestsInSeconds = IdleAfterNoRequestsInSeconds) =>
        new(
            name,
            new MongoConnectionTelemetryOptions
            {
                SlowCheckoutThresholdInMilliseconds = SlowCheckoutThresholdInMilliseconds,
                IdleAfterNoRequestsInSeconds = idleAfterNoRequestsInSeconds
            },
            NullLogger.Instance);

    // The meter is static, the instruments of the subscribers created by the other tests stay published on it and
    // keep reporting. The instruments that are published after the listener has started belong to the subscriber of
    // the test itself, which therefore has to be created after the listener, their measurements are marked as such.
    private static MeterListener CreateMeterListener(List<RecordedMeasurement> measurements)
    {
        var started = false;
        var instrumentsOfTheTest = new HashSet<Instrument>();
        var listener = new MeterListener
        {
            InstrumentPublished = (instrument, meterListener) =>
            {
                if (instrument.Meter.Name != MongoConnectionEventSubscriber.MeterName)
                {
                    return;
                }

                if (started)
                {
                    instrumentsOfTheTest.Add(instrument);
                }

                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<int>((instrument, measurement, tags, _) =>
            measurements.Add(new RecordedMeasurement(
                instrument.Name, measurement, GetTags(tags), instrumentsOfTheTest.Contains(instrument))));
        listener.SetMeasurementEventCallback<double>((instrument, measurement, tags, _) =>
            measurements.Add(new RecordedMeasurement(
                instrument.Name, measurement, GetTags(tags), instrumentsOfTheTest.Contains(instrument))));
        listener.Start();
        started = true;
        return listener;
    }

    private static Dictionary<string, object?> GetTags(ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        var result = new Dictionary<string, object?>();

        foreach (var tag in tags)
        {
            result.Add(tag.Key, tag.Value);
        }

        return result;
    }

    private static void Publish<TEvent>(IEventSubscriber subscriber, TEvent @event)
    {
        subscriber.TryGetEventHandler<TEvent>(out var handler).Should().BeTrue();

        handler(@event);
    }

    private sealed record RecordedMeasurement(
        string InstrumentName,
        object Measurement,
        Dictionary<string, object?> Tags,
        bool OfTheSubscriberOfTheTest);
}
