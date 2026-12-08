using consumer;
using MassTransit;
using MassTransit.Testing;
using Microsoft.Extensions.DependencyInjection;
using Models;
using producer;

namespace Tests;

public class MassTransitTests
{
    [Fact]
    public async Task Publisher_sends_message_to_queue()
    {
        await using var provider = new ServiceCollection()
            .AddMassTransitTestHarness(cfg =>
            {
                cfg.AddScoped<MyPublisher>();
            })
            .BuildServiceProvider(true);

        var harness = provider.GetRequiredService<ITestHarness>();
        await harness.Start();

        using (var scope = provider.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<MyPublisher>();
            await publisher.Publish("hello");
        }

        Assert.True(await harness.Sent.Any<MyMessage>());
    }

    [Fact]
    public async Task Consumer_consumes_published_message()
    {
        await using var provider = new ServiceCollection()
            .AddMassTransitTestHarness(cfg =>
            {
                cfg.AddConsumer<MyConsumer>();
            })
            .BuildServiceProvider(true);

        var harness = provider.GetRequiredService<ITestHarness>();
        await harness.Start();

        var message = new MyMessage { MessageId = Guid.NewGuid(), Content = "test-content" };
        await harness.Bus.Publish(message);

        Assert.True(await harness.Consumed.Any<MyMessage>());

        var consumed = await harness.Consumed.SelectAsync<MyMessage>().FirstOrDefault();
        Assert.NotNull(consumed);
        Assert.Equal(message.MessageId, consumed!.Context.Message.MessageId);
        Assert.Equal("test-content", consumed.Context.Message.Content);
    }
}
