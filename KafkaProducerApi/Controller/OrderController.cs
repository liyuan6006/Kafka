using KafkaProducerApi.Services;
using Microsoft.AspNetCore.Mvc;

namespace KafkaProducerApi.Controllers;

[ApiController]
[Route("api/[controller]")]
public class OrderController : ControllerBase
{
    private readonly KafkaProducerService _producer;

    public OrderController(
        KafkaProducerService producer)
    {
        _producer = producer;
    }

    [HttpPost]
    public async Task<IActionResult> CreateOrder()
    {
        string message =
            $"Order Created at {DateTime.Now}";

        await _producer.SendMessage(
            "orders",
            message);

        return Ok(message);
    }
}
