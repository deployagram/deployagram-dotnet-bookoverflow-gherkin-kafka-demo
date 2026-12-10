using Xunit;

namespace BookOverflow.Tests;

/// <summary>Holds the Kafka and Schema Registry containers for the test run. The collection fixture starts them once and stops them at the end.</summary>
public sealed class TestRun : IAsyncLifetime
{
    public KafkaFixture Kafka { get; } = new KafkaFixture();

    public Task InitializeAsync() => Kafka.InitializeAsync();

    public Task DisposeAsync() => Kafka.DisposeAsync();
}
