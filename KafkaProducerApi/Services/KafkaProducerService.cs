using Confluent.Kafka;

namespace KafkaProducerApi.Services;

public class KafkaProducerService
{
    public async Task SendMessage(string topic, string message)
    {
        var config = new ProducerConfig
        {
            BootstrapServers = "localhost:9092"
        };

        using var producer =
            new ProducerBuilder<Null, string>(config)
            .Build();

        await producer.ProduceAsync(
            topic,
            new Message<Null, string>
            {
                Value = message
            });
    }
}