// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Client/ServiceBusClientLiveTests.cs
//   (ClientCanConnectUsingSharedAccessSignatureConnectionString, ClientCanConnectUsingSharedKeyCredential)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-go at 534275c0903d028c52e654a4208bd4b8eadc3b21
//   sdk/messaging/azservicebus/client_test.go (TestNewClientNewReceiverNotFound)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Messaging;

[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class ClientTests(Route127Session broker)
{
    // Both tests of the SDK create a receiver, which does not connect yet. These also send, which needs a token.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Client/ServiceBusClientLiveTests.cs#L24-L50
    [Test]
    public async Task ClientCanConnectUsingSharedAccessSignatureConnectionString(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        var endpoint = broker.ConnectionString.Split(';')[0];
        var signature = "SharedAccessSignature sr=amqps%3A%2F%2Flocalhost&sig=c2lnbmF0dXJl&se=4102444800&skn=RootManageSharedAccessKey";

        await using var client = new ServiceBusClient($"{endpoint};SharedAccessSignature={signature};UseDevelopmentEmulator=true;");

        await client.CreateSender(scope["queue"]).SendMessageAsync(new ServiceBusMessage(), ct);
    }

    // The original passes the key as a credential. A client can only turn off TLS with a connection string.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Client/ServiceBusClientLiveTests.cs#L92-L118
    [Test]
    public async Task ClientCanConnectUsingSharedKeyCredential(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = new ServiceBusClient(broker.ConnectionString, new ServiceBusClientOptions());

        await client.CreateSender(scope["queue"]).SendMessageAsync(new ServiceBusMessage(), ct);
    }

    // Also sends. The original peeks the subscription, whose management link then has to be refused.
    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/client_test.go#L168-L196
    [Test]
    [Timeout(HangingTest.Limit)]
    public async Task NewReceiverNotFound(CancellationToken ct)
    {
        // A client that waits for an answer, or tries again, takes longer than the test may.
        var options = HangingTest.CreatePatientOptions();
        options.RetryOptions.Mode = ServiceBusRetryMode.Fixed;
        options.RetryOptions.Delay = options.RetryOptions.MaxDelay = TimeSpan.FromMinutes(5);
        await using var client = broker.CreateClient(options);

        await AssertNotFoundAsync(
            client, "non-existent-queue", client.CreateReceiver("non-existent-queue").ReceiveMessageAsync(cancellationToken: ct));
        await AssertNotFoundAsync(
            client, "non-existent-topic/Subscriptions/non-existent-subscription",
            client.CreateReceiver("non-existent-topic", "non-existent-subscription").PeekMessageAsync(cancellationToken: ct));
        await AssertNotFoundAsync(
            client, "non-existent-queue", client.CreateSender("non-existent-queue").SendMessageAsync(new ServiceBusMessage(), ct));
    }

    // Java and JavaScript try again for a long time when the text is different.
    // https://github.com/Azure/azure-sdk-for-java/blob/42eb155efac0f9c8d36eedc7357862382b5fb71d/sdk/core/azure-core-amqp/src/main/java/com/azure/core/amqp/implementation/ExceptionUtil.java#L19-L20
    private static async Task AssertNotFoundAsync(ServiceBusClient client, string path, Task operation)
    {
        var exception = await Assert.That(async () => await operation).Throws<ServiceBusException>();
        await Assert.That(exception!.Reason).IsEqualTo(ServiceBusFailureReason.MessagingEntityNotFound);
        await Assert.That(exception.Message).Contains($"The messaging entity 'sb://{client.FullyQualifiedNamespace}/{path}' could not be found. TrackingId:");
    }
}
