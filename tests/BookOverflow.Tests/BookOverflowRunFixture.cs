using Deployagram.XUnit2;

namespace BookOverflow.Tests;

/// <summary>The test run's Deployagram environment and Kafka stack.</summary>
public sealed class BookOverflowRunFixture : KafkaRunFixture<KafkaFixture>
{
    public BookOverflowRunFixture() : base(() => new KafkaFixture()) { }
}
