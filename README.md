# Enterprise Integration Service

[![RabbitMQ tests](https://github.com/YoussefElsharkawy55/enterprise-integration-service/actions/workflows/test.yml/badge.svg)](https://github.com/YoussefElsharkawy55/enterprise-integration-service/actions/workflows/test.yml)

**ASP.NET Core 10 · EF Core · SQLite · RabbitMQ · xUnit**

A shop submits an order and loses the response. The shop retries while the message broker is offline. This service keeps one order, records one outgoing event, and retries delivery when the broker returns.

```mermaid
flowchart LR
    Shop -->|PUT| API
    API -->|one transaction| DB[(Orders + Outbox)]
    DB -->|due events| Worker
    Worker -->|persistent message| RabbitMQ
    RabbitMQ -->|publisher confirmation| Worker
    Worker -->|mark published| DB
```

## Try a failure and recovery

Run these commands from the repository root in PowerShell with Docker Compose. The API listens only on localhost. Keep the generated broker password for later starts with the same volume.

```powershell
$env:BROKER_PASSWORD = [guid]::NewGuid().ToString('N')
$env:RELAY_KEY = [guid]::NewGuid().ToString('N')
docker compose up -d --build
docker compose logs -f relay
```

After the server starts, press Ctrl+C to leave the log viewer. Stop only the broker and submit a synthetic order twice.

```powershell
docker compose stop broker
$url = 'http://localhost:8081/orders/shop/A12'
$headers = @{'X-Relay-Key'=$env:RELAY_KEY}
$body = '{"amountCents":1250,"currency":"EGP"}'
1..2 | ForEach-Object {
    Invoke-RestMethod $url -Method Put -Headers $headers -ContentType application/json -Body $body
}
Invoke-RestMethod $url -Headers $headers
docker compose start broker
```

Repeat the GET until **publishedUtc** has a timestamp. Both PUT responses should contain the same order ID. Publication means the broker confirmed the message. Consumption is a separate step. Inspect queue depth with `docker compose exec broker rabbitmqctl list_queues name messages`. Stop with `docker compose down`.

## Contract

| PUT /orders/{source}/{externalId} | Status |
| --- | --- |
| First valid order | 201 with Location |
| Same source, ID, amount and currency | 200 with original order |
| Existing key with changed amount or currency | 409 |
| Invalid body or identifier | 400 |
| Missing or incorrect X-Relay-Key | 401 |

IDs are case-sensitive and accept 1–64 ASCII letters, digits, hyphens or underscores. Use integer cents from 1 to 999999999999 and EGP, EUR or USD. GET on the same path returns the order, failed attempts and publication time, or 404. The durable queue `orders.accepted` receives JSON with eventId, type `order.accepted.v1` and order.

## Why this works

- [Intake](Relay/Program.cs) writes both rows in one EF Core SaveChanges transaction. A unique source and external ID pair arbitrates concurrent retries.
- [Delivery](Relay/Delivery.cs) waits for confirmation and backs off from 2 seconds to 5 minutes after failures. A crash between confirmation and the database update can cause redelivery. Consumers must deduplicate by eventId.
- [Tests](Relay.Tests/RelayTests.cs) exercise the HTTP API against temporary SQLite databases, race five requests and simulate an outage across database scopes. Run `dotnet test` with the .NET 10 SDK. Set TEST_RABBIT_URL to a disposable broker URI for the live queue test. GitHub Actions also exercises the built container.

## Scope

Single worker, one shared API key, one connection per delivery and a local database. The sample retains orders and messages indefinitely. Higher throughput would require connection reuse, worker leases, per-source authorization, database migrations and a retention policy. Use synthetic orders only.
