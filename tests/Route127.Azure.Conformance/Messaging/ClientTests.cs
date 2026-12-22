// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Client/ServiceBusClientLiveTests.cs
//   (ClientCanConnectUsingSharedAccessSignatureConnectionString, ClientCanConnectUsingSharedKeyCredential)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-go at 534275c0903d028c52e654a4208bd4b8eadc3b21
//   sdk/messaging/azservicebus/client_test.go (TestNewClientNewReceiverNotFound)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Diagnostics;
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

    // The original peeks the subscription, which needs https://github.com/thomhurst/Route127/issues/18.
    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/client_test.go#L168-L196
    [Test]
    public async Task NewReceiverNotFound(CancellationToken ct)
    {
        await using var client = broker.CreateClient();
        var watch = Stopwatch.StartNew();

        await AssertNotFoundAsync(client.CreateReceiver("non-existent-queue").ReceiveMessageAsync(cancellationToken: ct));
        await AssertNotFoundAsync(client.CreateReceiver("non-existent-topic", "non-existent-subscription").ReceiveMessageAsync(cancellationToken: ct));
        await AssertNotFoundAsync(client.CreateSender("non-existent-queue").SendMessageAsync(new ServiceBusMessage(), ct));

        // Shorter than one try timeout, so the client neither waited nor tried again.
        await Assert.That(watch.Elapsed).IsLessThan(TimeSpan.FromSeconds(15));
    }

    private static async Task AssertNotFoundAsync(Task operation)
    {
        var exception = await Assert.That(async () => await operation).Throws<ServiceBusException>();
        await Assert.That(exception!.Reason).IsEqualTo(ServiceBusFailureReason.MessagingEntityNotFound);
    }
}
