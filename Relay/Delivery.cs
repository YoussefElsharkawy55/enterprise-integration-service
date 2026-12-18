using System.Text;
using Microsoft.EntityFrameworkCore;
using RabbitMQ.Client;

public interface IEventSink
{
    Task Publish(Envelope entry, CancellationToken ct);
}

public class RabbitSink(IConfiguration config) : IEventSink
{
    public async Task Publish(Envelope entry, CancellationToken ct)
    {
        var factory = new ConnectionFactory {
            Uri = new Uri(config["RABBIT_URL"] ?? throw new InvalidOperationException("Set RABBIT_URL")),
            AutomaticRecoveryEnabled = false
        };
        await using var connection = await factory.CreateConnectionAsync(ct);
        await using var channel = await connection.CreateChannelAsync(
            new CreateChannelOptions(true, true), ct);
        var queue = config["RABBIT_QUEUE"] ?? "orders.accepted";
        await channel.QueueDeclareAsync(queue, durable: true, exclusive: false, autoDelete: false,
            cancellationToken: ct);
        var properties = new BasicProperties {
            MessageId = entry.Id.ToString(), ContentType = "application/json", Persistent = true
        };
        // With publisher confirmation tracking, the await fails on a nack or a mandatory return.
        await channel.BasicPublishAsync("", queue, true, properties, Encoding.UTF8.GetBytes(entry.Payload), ct);
    }
}

public class Dispatcher(Store store, IEventSink sink, ILogger<Dispatcher> log)
{
    public async Task<bool> DeliverNext(CancellationToken ct)
    {
        var now = DateTimeOffset.UtcNow.ToUnixTimeSeconds();
        var item = await store.Outbox.Where(x => x.PublishedUtc == null && x.DueAt <= now)
            .OrderBy(x => x.DueAt).ThenBy(x => x.Id).FirstOrDefaultAsync(ct);
        if (item == null) return false;
        try
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeout.CancelAfter(TimeSpan.FromSeconds(20));
            await sink.Publish(item, timeout.Token);
            item.PublishedUtc = DateTime.UtcNow;
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            item.Failures++;
            var delay = Math.Min(300, 1 << Math.Min(9, item.Failures));
            item.DueAt = DateTimeOffset.UtcNow.ToUnixTimeSeconds() + delay;
            log.LogWarning("Event {Id} failed ({Error}). Retrying in {Seconds}s",
                item.Id, ex.GetType().Name, delay);
        }
        await store.SaveChangesAsync(ct);
        return true;
    }
}

public class DeliveryWorker(IServiceScopeFactory scopes, IConfiguration config,
    ILogger<DeliveryWorker> log) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        if (config.GetValue<bool>("PAUSE_DELIVERY")) return;
        if (string.IsNullOrWhiteSpace(config["RABBIT_URL"]))
            throw new InvalidOperationException("Set RABBIT_URL or PAUSE_DELIVERY=true.");
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await using var scope = scopes.CreateAsyncScope();
                var dispatcher = scope.ServiceProvider.GetRequiredService<Dispatcher>();
                if (await dispatcher.DeliverNext(ct)) continue;
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                log.LogError("Outbox unavailable ({Error})", ex.GetType().Name);
            }
            await Task.Delay(1000, ct);
        }
    }
}
