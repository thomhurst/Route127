// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Client/ServiceBusClientLiveTests.cs
//   (GetMessageSessions_Queue_ReturnsActiveSessions, GetMessageSessions_Queue_EmptyReturnsEmpty,
//   GetMessageSessions_Subscription_ReturnsActiveSessions, GetMessageSessions_WithSessionStateUpdatedAfter)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Runtime.CompilerServices;
using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Conformance.Messaging;

/// <summary>
/// Listing the ids of sessions. The .NET tests only check that the expected ids are in the list. The tests here check the whole list,
/// which Route127 returns in ordinal order.
/// </summary>
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class SessionListingTests(Route127Session broker)
{
    // The number of ids for which the .NET SDK asks at a time.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Client/ServiceBusClient.cs#L32
    private const int PageSize = 100;

    // Our own limits for one reply, and the longest session id that Azure allows.
    private const int LargestPage = 10_000;
    private const int MaxIdLength = 128;

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Client/ServiceBusClientLiveTests.cs#L346-L378
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Client/ServiceBusClientLiveTests.cs#L400-L433
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task GetMessageSessions_ReturnsActiveSessions(bool isSubscription, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(isSubscription ? Topologies.SessionTopic : Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        await using var sender = client.CreateSender(scope[isSubscription ? "topic" : "queue"]);
        await SendAsync(sender, ["list-test-2", "list-test-1", "list-test-3", "list-test-1"], ct);

        var sessions = isSubscription
            ? client.GetMessageSessionsAsync(scope["topic"], "first", ct)
            : client.GetMessageSessionsAsync(scope["queue"], ct);

        await Assert.That(await ReadAsync(sessions)).IsEquivalentTo(["list-test-1", "list-test-2", "list-test-3"], CollectionOrdering.Matching);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Client/ServiceBusClientLiveTests.cs#L380-L398
    [Test]
    public async Task GetMessageSessions_Queue_EmptyReturnsEmpty(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();

        await Assert.That(await ReadAsync(client.GetMessageSessionsAsync(scope["queue"], ct))).IsEmpty();
    }

    // The original has no session without messages, and none without state.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Client/ServiceBusClientLiveTests.cs#L435-L488
    [Test]
    public async Task GetMessageSessions_WithSessionStateUpdatedAfter(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        await using var sender = client.CreateSender(scope["queue"]);
        await SendAsync(sender, ["both", "messages"], ct);
        foreach (var id in (string[])["both", "state"])
        {
            await using var receiver = await client.AcceptSessionAsync(scope["queue"], id, cancellationToken: ct);
            await receiver.SetSessionStateAsync(new BinaryData("updated-state"), ct);
        }

        // An hour is more than the clocks of the client and the server can differ.
        var now = DateTimeOffset.UtcNow;
        var all = await ReadAsync(client.GetMessageSessionsAsync(scope["queue"], ct));
        var updated = await ReadAsync(client.GetMessageSessionsAsync(scope["queue"], now.AddHours(-1), ct));
        var updatedLater = await ReadAsync(client.GetMessageSessionsAsync(scope["queue"], now.AddHours(1), ct));

        await Assert.That(all).IsEquivalentTo(["both", "messages", "state"], CollectionOrdering.Matching);
        await Assert.That(updated).IsEquivalentTo(["both", "state"], CollectionOrdering.Matching);
        await Assert.That(updatedLater).IsEmpty();
    }

    // A full last page makes the SDK ask once more, and the answer has no ids.
    [Test]
    [Arguments(2 * PageSize)]
    [Arguments((2 * PageSize) + 1)]
    public async Task Every_session_is_listed_once_over_several_pages(int count, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        await using var sender = client.CreateSender(scope["queue"]);
        string[] ids = [.. Enumerable.Range(0, count).Select(i => $"{i:D4}")];
        await SendAsync(sender, ids, ct);

        await Assert.That((await ReadAsync(client.GetMessageSessionsAsync(scope["queue"], ct))).SequenceEqual(ids)).IsTrue();
    }

    // The characters need three bytes each, the most that one UTF-16 character can need. The reply has almost 4 MB, which is many
    // frames, and more than one message to an entity can have.
    [Test]
    public async Task Largest_page_with_the_longest_ids_reaches_the_client(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        await using var sender = client.CreateSender(scope["queue"]);
        string[] ids = [.. Enumerable.Range(0, LargestPage).Select(i => $"{i:D5}".PadRight(MaxIdLength, '\u20ac'))];
        foreach (var group in ids.Chunk(200))
        {
            await SendAsync(sender, group, ct);
        }

        await using var receiver = client.CreateReceiver(scope["queue"]);
        var page = await receiver.GetSessionPageAsync(skip: 0, LargestPage, ct);

        await Assert.That(page.SequenceEqual(ids)).IsTrue();
    }

    private static async Task SendAsync(ServiceBusSender sender, IEnumerable<string> sessionIds, CancellationToken ct) =>
        await sender.SendMessagesAsync(sessionIds.Select(id => new ServiceBusMessage { SessionId = id }), ct);

    private static async Task<List<string>> ReadAsync(IAsyncEnumerable<string> sessions)
    {
        var ids = new List<string>();
        await foreach (var id in sessions)
        {
            ids.Add(id);
        }

        return ids;
    }
}

/// <summary>The method of the .NET SDK that lists one page of sessions. The public ones always ask for 100 ids.</summary>
internal static class SessionListingExtensions
{
    private const string TransportReceiver = "Azure.Messaging.ServiceBus.Core.TransportReceiver, Azure.Messaging.ServiceBus";

    /// <summary>Lists sessions with messages or state.</summary>
    public static Task<IReadOnlyList<string>> GetSessionPageAsync(
        this ServiceBusReceiver receiver, int skip, int top, CancellationToken cancellationToken) =>
        GetMessageSessionsAsync(GetInnerReceiver(receiver), DateTimeOffset.MaxValue, skip, top, cancellationToken);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_InnerReceiver")]
    [return: UnsafeAccessorType(TransportReceiver)]
    private static extern object GetInnerReceiver(ServiceBusReceiver receiver);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "GetMessageSessionsAsync")]
    private static extern Task<IReadOnlyList<string>> GetMessageSessionsAsync(
        [UnsafeAccessorType(TransportReceiver)] object receiver, DateTimeOffset lastUpdatedTime, int skip, int top,
        CancellationToken cancellationToken);
}
