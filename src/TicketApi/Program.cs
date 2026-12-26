using System.Text;
using System.Text.Json;
using RabbitMQ.Client;

var builder = WebApplication.CreateBuilder(args);

var rmqHost = builder.Configuration["RabbitMQ:Host"] ?? "localhost";
var rmqQueue = builder.Configuration["RabbitMQ:Queue"] ?? "booking.requested";

builder.Services.AddSingleton<IConnectionFactory>(_ => new ConnectionFactory
{
    HostName = rmqHost
});

var app = builder.Build();

var events = new[]
{
    new { Id = Guid.Parse("11111111-1111-1111-1111-111111111111"), Name = "Tech Conference 2026", Capacity = 200 },
    new { Id = Guid.Parse("22222222-2222-2222-2222-222222222222"), Name = "Cloud Workshop", Capacity = 50 }
};

app.MapGet("/", () => "TicketApi is running");
app.MapGet("/events", () => Results.Ok(events));

app.MapPost("/bookings", async (BookingRequest req, IConnectionFactory factory, CancellationToken ct) =>
{
    if (req.Quantity <= 0)
        return Results.BadRequest(new { error = "Quantity must be greater than 0." });

    var bookingId = Guid.NewGuid();
    var payload = new
    {
        BookingId = bookingId,
        req.EventId,
        req.UserId,
        req.Quantity,
        RequestedAt = DateTimeOffset.UtcNow
    };

    await using var conn = await factory.CreateConnectionAsync(ct);
    await using var ch = await conn.CreateChannelAsync(cancellationToken: ct);
    await ch.QueueDeclareAsync(queue: rmqQueue, durable: true, exclusive: false, autoDelete: false, cancellationToken: ct);

    var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(payload));
    var props = new BasicProperties { Persistent = true };

    await ch.BasicPublishAsync(exchange: string.Empty, routingKey: rmqQueue, mandatory: false, basicProperties: props, body: body, cancellationToken: ct);

    return Results.Accepted($"/bookings/{bookingId}", new { bookingId, status = "Queued" });
});

app.Run();

record BookingRequest(Guid EventId, Guid UserId, int Quantity);
