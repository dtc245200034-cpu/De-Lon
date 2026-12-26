using System.Text;
using System.Text.Json;
using Npgsql;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace BookingWorker;

public sealed class Worker(ILogger<Worker> logger, IConfiguration config) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var rmqHost = config["RabbitMQ:Host"] ?? "localhost";
        var queueName = config["RabbitMQ:Queue"] ?? "booking.requested";
        var connString = config.GetConnectionString("Postgres")
            ?? "Host=localhost;Port=5432;Database=ticketdb;Username=app;Password=app_password";

        await EnsureTableAsync(connString, stoppingToken);

        var factory = new ConnectionFactory { HostName = rmqHost };
        await using var conn = await factory.CreateConnectionAsync(stoppingToken);
        await using var ch = await conn.CreateChannelAsync(cancellationToken: stoppingToken);

        await ch.QueueDeclareAsync(queueName, durable: true, exclusive: false, autoDelete: false, cancellationToken: stoppingToken);
        await ch.BasicQosAsync(prefetchSize: 0, prefetchCount: 10, global: false, cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(ch);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            try
            {
                var json = Encoding.UTF8.GetString(ea.Body.Span);
                var msg = JsonSerializer.Deserialize<BookingRequestedMessage>(json);
                if (msg is null)
                {
                    await ch.BasicAckAsync(ea.DeliveryTag, false, stoppingToken);
                    return;
                }

                await SaveBookingAsync(connString, msg, stoppingToken);
                await ch.BasicAckAsync(ea.DeliveryTag, false, stoppingToken);
                logger.LogInformation("Processed booking {BookingId} (qty={Quantity})", msg.BookingId, msg.Quantity);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Failed to process booking message");
                await ch.BasicNackAsync(ea.DeliveryTag, false, requeue: true, stoppingToken);
            }
        };

        await ch.BasicConsumeAsync(queueName, autoAck: false, consumer: consumer, cancellationToken: stoppingToken);
        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    private static async Task EnsureTableAsync(string connString, CancellationToken ct)
    {
        await using var conn = new NpgsqlConnection(connString);
        await conn.OpenAsync(ct);

        const string sql = """
            CREATE TABLE IF NOT EXISTS bookings (
                booking_id uuid PRIMARY KEY,
                event_id uuid NOT NULL,
                user_id uuid NOT NULL,
                quantity int NOT NULL,
                status text NOT NULL,
                requested_at timestamptz NOT NULL,
                processed_at timestamptz NOT NULL DEFAULT now()
            );
            """;

        await using var cmd = new NpgsqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task SaveBookingAsync(string connString, BookingRequestedMessage msg, CancellationToken ct)
    {
        await using var conn = new NpgsqlConnection(connString);
        await conn.OpenAsync(ct);

        const string sql = """
            INSERT INTO bookings (booking_id, event_id, user_id, quantity, status, requested_at)
            VALUES (@booking_id, @event_id, @user_id, @quantity, 'Confirmed', @requested_at)
            ON CONFLICT (booking_id) DO NOTHING;
            """;

        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("booking_id", msg.BookingId);
        cmd.Parameters.AddWithValue("event_id", msg.EventId);
        cmd.Parameters.AddWithValue("user_id", msg.UserId);
        cmd.Parameters.AddWithValue("quantity", msg.Quantity);
        cmd.Parameters.AddWithValue("requested_at", msg.RequestedAt);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private sealed record BookingRequestedMessage(
        Guid BookingId,
        Guid EventId,
        Guid UserId,
        int Quantity,
        DateTimeOffset RequestedAt);
}
