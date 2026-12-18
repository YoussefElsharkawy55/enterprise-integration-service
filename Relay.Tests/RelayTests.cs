using System.Net;
using System.Net.Http.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using RabbitMQ.Client;
using Xunit;

public sealed class BrokerFactAttribute : FactAttribute
{
    public BrokerFactAttribute()
    {
        if (string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("TEST_RABBIT_URL")))
            Skip = "Set TEST_RABBIT_URL to test against a live RabbitMQ instance.";
    }
}

public class RelayTests : IDisposable
{
    const string Key = "synthetic-test-key-123456789";
    const string PathA = "/orders/shop/A12";
    readonly string file = Path.Combine(Path.GetTempPath(), $"{Guid.NewGuid()}.db");
    readonly WebApplicationFactory<Program> app;
    readonly HttpClient client;
    readonly OrderInput input = new(1250, "EGP");

    public RelayTests()
    {
        app = new WebApplicationFactory<Program>().WithWebHostBuilder(builder => {
            builder.UseSetting("ConnectionStrings:Store", $"Data Source={file};Pooling=False");
            builder.UseSetting("RELAY_KEY", Key);
            builder.UseSetting("PAUSE_DELIVERY", "true");
        });
        client = app.CreateClient();
        client.DefaultRequestHeaders.Add("X-Relay-Key", Key);
    }

    [Fact]
    public async Task RejectsMissingKeyInvalidAmountAndUnknownCurrency()
    {
        using var anonymous = app.CreateClient();
        Assert.Equal(HttpStatusCode.Unauthorized, (await anonymous.PutAsJsonAsync(PathA, input)).StatusCode);
        foreach (var invalid in new[] { new OrderInput(0, "EGP"), new OrderInput(1, "XXX") })
            Assert.Equal(HttpStatusCode.BadRequest, (await client.PutAsJsonAsync(PathA, invalid)).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync(PathA)).StatusCode);
    }

    [Fact]
    public async Task ReplaysHaveOneEventAndSeparateSourcesHaveIndependentIds()
    {
        var responses = await Task.WhenAll(Enumerable.Range(0, 5)
            .Select(_ => client.PutAsJsonAsync(PathA, input)));
        Assert.Single(responses, r => r.StatusCode == HttpStatusCode.Created);
        Assert.Equal(4, responses.Count(r => r.StatusCode == HttpStatusCode.OK));
        Assert.Equal(HttpStatusCode.Conflict,
            (await client.PutAsJsonAsync(PathA, input with { AmountCents = 1251 })).StatusCode);
        Assert.Equal(HttpStatusCode.Created, (await client.PutAsJsonAsync("/orders/pos/A12", input)).StatusCode);
        using var scope = app.Services.CreateScope();
        var store = scope.ServiceProvider.GetRequiredService<Store>();
        Assert.Equal(2, await store.Outbox.CountAsync());
        Assert.Equal(2, await store.Orders.CountAsync());
    }

    sealed class RecoveringSink : IEventSink
    {
        public List<Guid> Attempts { get; } = [];
        public Task Publish(Envelope entry, CancellationToken ct)
        {
            Attempts.Add(entry.Id);
            if (Attempts.Count == 1) throw new IOException("Simulated outage");
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task RetrySurvivesNewScopeAndReusesTheMessageId()
    {
        (await client.PutAsJsonAsync(PathA, input)).EnsureSuccessStatusCode();
        var sink = new RecoveringSink();
        using (var first = app.Services.CreateScope())
        {
            var db = first.ServiceProvider.GetRequiredService<Store>();
            await new Dispatcher(db, sink, NullLogger<Dispatcher>.Instance).DeliverNext(default);
        }
        using var next = app.Services.CreateScope();
        var store = next.ServiceProvider.GetRequiredService<Store>();
        var row = await store.Outbox.SingleAsync();
        Assert.Equal(1, row.Failures);
        Assert.Null(row.PublishedUtc);
        Assert.True(row.DueAt > 0);
        row.DueAt = 0;
        await store.SaveChangesAsync();
        var dispatcher = new Dispatcher(store, sink, NullLogger<Dispatcher>.Instance);
        Assert.True(await dispatcher.DeliverNext(default));
        Assert.False(await dispatcher.DeliverNext(default));
        Assert.NotNull(row.PublishedUtc);
        Assert.Equal(new[] { row.Id, row.Id }, sink.Attempts);
    }

    [BrokerFact]
    [Trait("Category", "Broker")]
    public async Task BrokerReceivesPersistentEventWithStableId()
    {
        var url = Environment.GetEnvironmentVariable("TEST_RABBIT_URL");
        Assert.False(string.IsNullOrEmpty(url), "Set TEST_RABBIT_URL or exclude Category=Broker");
        var queue = $"test-{Guid.NewGuid():N}";
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string,string?> {
            ["RABBIT_URL"] = url, ["RABBIT_QUEUE"] = queue
        }).Build();
        (await client.PutAsJsonAsync(PathA, input)).EnsureSuccessStatusCode();
        using var scope = app.Services.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<Store>();
        var dispatcher = new Dispatcher(db, new RabbitSink(config), NullLogger<Dispatcher>.Instance);
        Assert.True(await dispatcher.DeliverNext(default));
        var item = await db.Outbox.SingleAsync();
        Assert.NotNull(item.PublishedUtc);
        await using var connection = await new ConnectionFactory { Uri = new Uri(url!) }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        try
        {
            var msg = await channel.BasicGetAsync(queue, true);
            Assert.NotNull(msg);
            Assert.Equal(item.Id.ToString(), msg.BasicProperties.MessageId);
            Assert.True(msg.BasicProperties.Persistent);
            Assert.Equal(item.Payload, System.Text.Encoding.UTF8.GetString(msg.Body.Span));
        }
        finally { await channel.QueueDeleteAsync(queue); }
    }

    public void Dispose()
    {
        client.Dispose();
        app.Dispose();
        File.Delete(file);
    }
}
