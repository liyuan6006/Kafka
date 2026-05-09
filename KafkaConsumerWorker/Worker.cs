using Confluent.Kafka;

namespace KafkaConsumerWorker;

public class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;

    public Worker(
        ILogger<Worker> logger)
    {
        _logger = logger;
    }

    protected override Task ExecuteAsync(
        CancellationToken stoppingToken)
    {
        return Task.Run(() =>
        {
            var config = new ConsumerConfig
            {
                BootstrapServers = "localhost:9092",
                GroupId = "order-group",
                AutoOffsetReset =
                    AutoOffsetReset.Earliest
            };

            using var consumer =
                new ConsumerBuilder<Ignore, string>(config)
                .Build();

            consumer.Subscribe("orders");

            while (!stoppingToken.IsCancellationRequested)
            {
                var result = consumer.Consume();

                _logger.LogInformation(
                    $"Received: {result.Message.Value}");
            }

        }, stoppingToken);
    }
}