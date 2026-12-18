using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddDbContext<Store>(options => options.UseSqlite(
    builder.Configuration.GetConnectionString("Store") ?? "Data Source=relay.db"));
builder.Services.AddSingleton<IEventSink, RabbitSink>();
builder.Services.AddScoped<Dispatcher>();
builder.Services.AddHostedService<DeliveryWorker>();
var app = builder.Build();
var key = app.Configuration["RELAY_KEY"];
if (string.IsNullOrWhiteSpace(key) || key.Length < 24)
    throw new InvalidOperationException("Set RELAY_KEY to a random value of at least 24 characters.");

using (var scope = app.Services.CreateScope())
    await scope.ServiceProvider.GetRequiredService<Store>().Database.EnsureCreatedAsync();

app.Use(async (context, next) =>
{
    var provided = context.Request.Headers["X-Relay-Key"].ToString();
    if (!CryptographicOperations.FixedTimeEquals(Encoding.UTF8.GetBytes(key), Encoding.UTF8.GetBytes(provided)))
    {
        context.Response.StatusCode = 401;
        return;
    }
    await next();
});

app.MapPut("/orders/{source}/{externalId}", Orders.Accept);
app.MapGet("/orders/{source}/{externalId}", Orders.Status);
app.Run();

public partial class Program { }

public record OrderInput(long AmountCents, string? Currency);
public record Order(Guid Id, string Source, string ExternalId, long AmountCents, string Currency);
public record Accepted(Guid EventId, string Type, Order Order);

public class Envelope
{
    public Guid Id { get; set; }
    public required string Payload { get; set; }
    public long DueAt { get; set; }
    public int Failures { get; set; }
    public DateTime? PublishedUtc { get; set; }
}

public class Store(DbContextOptions<Store> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();
    public DbSet<Envelope> Outbox => Set<Envelope>();

    protected override void OnModelCreating(ModelBuilder model)
    {
        model.Entity<Order>().HasIndex(x => new { x.Source, x.ExternalId }).IsUnique();
        model.Entity<Envelope>().HasIndex(x => new { x.PublishedUtc, x.DueAt });
        model.Entity<Envelope>().HasOne<Order>().WithOne().HasForeignKey<Envelope>(x => x.Id);
    }
}

static class Orders
{
    static bool ValidId(string value) => Regex.IsMatch(value, @"\A[A-Za-z0-9_-]{1,64}\z");

    public static async Task<IResult> Accept(string source, string externalId, OrderInput input,
        Store store, CancellationToken ct)
    {
        if (!ValidId(source) || !ValidId(externalId) || input.AmountCents is < 1 or > 999999999999 ||
            input.Currency is not ("EGP" or "USD" or "EUR"))
            return Results.BadRequest(new { error = "invalid_order" });

        var order = new Order(Guid.NewGuid(), source, externalId, input.AmountCents, input.Currency);
        store.Orders.Add(order);
        // Each immutable order emits exactly one logical event with the same stable ID.
        store.Outbox.Add(new Envelope {
            Id = order.Id,
            Payload = JsonSerializer.Serialize(new Accepted(order.Id, "order.accepted.v1", order), JsonSerializerOptions.Web)
        });
        try
        {
            await store.SaveChangesAsync(ct);
            return Results.Created($"/orders/{source}/{externalId}", order);
        }
        catch (DbUpdateException e) when (e.InnerException is SqliteException { SqliteExtendedErrorCode: 2067 })
        {
            // Let the unique index arbitrate even when two requests arrive together.
            store.ChangeTracker.Clear();
            var saved = await store.Orders.SingleAsync(x => x.Source == source && x.ExternalId == externalId, ct);
            return saved.AmountCents == input.AmountCents && saved.Currency == input.Currency
                ? Results.Ok(saved) : Results.Conflict(new { error = "order_mismatch" });
        }
    }

    public static async Task<IResult> Status(string source, string externalId, Store store, CancellationToken ct)
    {
        var row = await (from order in store.Orders
                         join entry in store.Outbox on order.Id equals entry.Id
                         where order.Source == source && order.ExternalId == externalId
                         select new { order, entry.Failures, entry.PublishedUtc }).SingleOrDefaultAsync(ct);
        return row is null ? Results.NotFound() : Results.Ok(row);
    }
}
