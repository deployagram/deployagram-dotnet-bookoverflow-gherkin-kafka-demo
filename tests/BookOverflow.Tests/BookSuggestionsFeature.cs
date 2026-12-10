using System.Net;
using System.Text.Json;
using Avro.Generic;
using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using Deployagram.Core;
using Deployagram.WireMock;
using Deployagram.XUnit2;
using WireMock.RequestBuilders;
using WireMock.ResponseBuilders;
using WireMock.Server;
using Xunit;
using Xunit.Gherkin.Quick;

namespace BookOverflow.Tests;

[FeatureFile("./Features/BookSuggestions.feature")]
[Collection(BookOverflowRunCollection.Name)]
public sealed class BookSuggestionsFeature : Feature, IDisposable
{
    private static readonly string BookJson = """{"name":"Refactoring","edition":"1st","format":"paperback","authors":["Fowler Martin","Beck Kent"]}""";

    private readonly BookOverflowRunFixture run;
    private WireMockServer? classicBooks;
    private (int Status, string Body) response;

    public BookSuggestionsFeature(BookOverflowRunFixture run)
    {
        this.run = run;
    }

    // xUnit v2 creates a new feature instance for each scenario, and disposes it when the scenario has run.
    public void Dispose()
    {
        classicBooks?.Stop();
        DeployagramTestMarks.MarkEndAsync("BookSuggestionsFeature.A reader is given a book, and the suggestion is published").GetAwaiter().GetResult();
    }

    // Given: ClassicBooks has a book. The application's call to it must ask for JSON.
    [Given(@"ClassicBooks has the book ""Refactoring""")]
    public void GivenClassicBooksHasTheBook()
    {
        classicBooks = WireMockServer.Start();
        new WireMockRecorder(run.Logger!, "BookOverflow", "ClassicBooks").Attach(classicBooks);
        classicBooks
            .Given(Request.Create().WithPath("/ClassicBooks/random").WithHeader("Accept", "application/json").UsingGet())
            .RespondWith(Response.Create().WithStatusCode(200).WithHeader("Content-Type", "application/json").WithBody(BookJson));
    }

    // When: a reader asks BookOverflow over HTTP for a suggestion for their email.
    [When(@"a reader asks BookOverflow for a suggestion")]
    public void WhenAReaderAsksBookOverflowForASuggestion()
    {
        var app = BookOverflowTestServer.StartAsync(new Uri(classicBooks!.Url!), run).GetAwaiter().GetResult();
        try
        {
            var url = new Uri($"{app.Url}BookOverflow/suggestion?email={Uri.EscapeDataString(BookOverflowEnvironment.Email)}");
            using var http = new HttpClient();
            var result = Inbound.GetAsync(run.Logger!, http, BookOverflowEnvironment.Caller, BookOverflowEnvironment.CalleeName, url).GetAwaiter().GetResult();
            response = (result.Status, result.Body);
        }
        finally
        {
            app.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }
    }

    // Then: the reader gets the book back, as JSON.
    [Then(@"the reader is given the book ""Refactoring"" as JSON")]
    public void ThenTheReaderIsGivenTheBookAsJson()
    {
        Assert.Equal((int)HttpStatusCode.OK, response.Status);
        Assert.Equal(JsonDocument.Parse(BookJson).RootElement.ToString(), JsonDocument.Parse(response.Body).RootElement.ToString());
    }

    // Then: the suggestion for the reader is on the topic, as an Avro message.
    [And(@"the suggestion is published to SuppliedSuggestionsTopic")]
    public void AndTheSuggestionIsPublishedToSuppliedSuggestionsTopic()
    {
        var kafka = run.Kafka;
        using var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = kafka.SchemaRegistryUrl });
        using var consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
            {
                BootstrapServers = kafka.BootstrapServers,
                GroupId = "bookoverflow-test-" + Guid.NewGuid(),
                AutoOffsetReset = AutoOffsetReset.Earliest,
            })
            .Build();
        consumer.Subscribe(BookOverflowEnvironment.Topic);
        var result = consumer.Consume(TimeSpan.FromSeconds(20));
        Assert.NotNull(result);

        var deserializer = new AvroDeserializer<GenericRecord>(registry);
        var value = deserializer.DeserializeAsync(result!.Message.Value, false, new SerializationContext(MessageComponentType.Value, BookOverflowEnvironment.Topic)).GetAwaiter().GetResult();
        Assert.Equal(BookOverflowEnvironment.Email, value["email"]);
        var suggestion = (GenericRecord)value["suggestion"];
        Assert.Equal("Refactoring", suggestion["name"]);
        Assert.Equal("1st", suggestion["edition"]);
        Assert.Equal("paperback", suggestion["format"]);
    }
}
