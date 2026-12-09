namespace Mongo.Connection.Telemetry;

/// <summary>
/// Legacy settings for the MongoDb connection tracing and metrics.
/// </summary>
/// <remarks>
/// This class is obsolete and retained for backward compatibility. Use <see cref="MongoConnectionTelemetryOptions"/> instead.
/// </remarks>
[Obsolete("MongoConnectionTracingOptions is obsolete. Use MongoConnectionTelemetryOptions instead.")]
public class MongoConnectionTracingOptions : MongoConnectionTelemetryOptions;

/// <summary>
/// Configuration options for MongoDb connection pool telemetry, including checkout wait time tracing and pool metrics.
/// </summary>
public class MongoConnectionTelemetryOptions
{
    /// <summary>
    /// Gets or sets whether connection checkout telemetry (traces and metrics) is enabled.
    /// </summary>
    public bool Enabled { get; set; } = true;

    /// <summary>
    /// Gets or sets the threshold in milliseconds above which a connection checkout is considered slow and recorded as a span in the trace.
    /// <para>
    /// Checking out a connection that has a connection available takes close to no time, so a low
    /// threshold is enough to only report the checkouts that actually waited for a connection to become available.
    /// </para>
    /// </summary>
    public int SlowCheckoutThresholdInMilliseconds { get; set; } = 15;

    /// <summary>
    /// Gets or sets the inactivity window in seconds after which an unused pool is reported as idle, provided no connection is in use and no request is waiting in the wait queue.
    /// <para>
    /// A pool that is only used now and then would otherwise flip between idle and busy between two collections;
    /// the window keeps it marked as busy until it has really been without traffic for a while. A value of zero
    /// reports the pool as idle as soon as nothing is in use and nothing is waiting.
    /// </para>
    /// </summary>
    public int IdleAfterNoRequestsInSeconds { get; set; } = 60;
}
