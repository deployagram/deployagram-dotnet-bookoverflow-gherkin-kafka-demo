using Xunit;

namespace BookOverflow.Tests;

/// <summary>Shares one run, and so one set of Kafka containers, between the features of the test project.</summary>
[CollectionDefinition(BookOverflowRunCollection.Name)]
public sealed class BookOverflowRunCollection : ICollectionFixture<BookOverflowRunFixture>
{
    public const string Name = "BookOverflow run";
}
