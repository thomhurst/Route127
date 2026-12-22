using Route127.Azure.Broker;
using Route127.Testing;
using static Route127.Azure.Protocol.Tests.ManagementFixture;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

/// <summary>Tests the operations that renew the lock of a session and read and write its state.</summary>
public class SessionOperationTests
{
    private const string Renew = "com.microsoft:renew-session-lock";
    private const string GetState = "com.microsoft:get-session-state";
    private const string SetState = "com.microsoft:set-session-state";
    private const string ArgumentError = "com.microsoft:argument-error";
    private const string LockLost = "com.microsoft:session-lock-lost";
    private const string LockLostText = "The session lock has expired.";

    // Binary with the bytes 09 08, and what a session has before a request.
    private const string NewState = "a0 02 09 08";
    private static readonly byte[] OldState = [1, 2, 3];

    private readonly FakeSessionManager _sessions = new() { LockedUntil = DateTimeOffset.FromUnixTimeMilliseconds(0x0102) };
    private readonly ManagementFixture _fixture;

    public SessionOperationTests() =>
        _fixture = new ManagementFixture(new FakeBroker(), new FakeMessageEntity("orders", sessions: _sessions));

    public static IEnumerable<string> Operations() => [Renew, GetState, SetState];

    [Test]
    public async Task Renewal_returns_the_new_end_as_a_timestamp()
    {
        var sessionLock = await Accept("s");
        _sessions.LockedUntil = DateTimeOffset.FromUnixTimeMilliseconds(0x0304);

        var response = _fixture.Send(Renew, ("session-id", Text("s")));

        await Assert.That(response).IsEqualTo(
            new TestResponse(null, "53 01", Ok, "00 53 77 " + Map(("expiration", "83 00 00 00 00 00 00 03 04"))));
        await Assert.That(_sessions.Renewals).IsEquivalentTo(["s"]);
        await Assert.That(sessionLock.LockedUntil).IsEqualTo(_sessions.LockedUntil);
    }

    [Test]
    [Arguments("40")]
    [Arguments("a0 00")]
    [Arguments("a0 02 22 22")]
    [Arguments("a0 04 00 ff 80 0a")]
    public async Task State_is_returned_as_it_was_set(string state)
    {
        await AcceptWithState("s");

        var set = _fixture.Send(SetState, ("session-id", Text("s")), ("session-state", state));
        var get = _fixture.Send(GetState, ("session-id", Text("s")));

        await Assert.That(set).IsEqualTo(new TestResponse(null, "53 01", Ok, EmptyMap));
        await Assert.That(get).IsEqualTo(new TestResponse(null, "53 01", Ok, "00 53 77 " + Map(("session-state", state))));
    }

    [Test]
    public async Task Large_state_is_returned_as_it_was_set()
    {
        await Accept("s");
        var state = "b0 00 01 00 00" + string.Concat(Enumerable.Repeat(" a5", 0x10000));

        _fixture.Send(SetState, ("session-id", Text("s")), ("session-state", state));

        await Assert.That(_fixture.Send(GetState, ("session-id", Text("s"))).Body)
            .IsEqualTo("00 53 77 " + Map(("session-state", state)));
    }

    [Test]
    public async Task Session_without_state_returns_the_key_with_null()
    {
        await Accept("s");

        var response = _fixture.Send(GetState, ("session-id", Text("s")));

        await Assert.That(response.Body).IsEqualTo("00 53 77 " + Map(("session-state", "40")));
    }

    [Test]
    [MethodDataSource(nameof(Operations))]
    public async Task Session_that_nobody_has_locked_is_refused(string operation)
    {
        (await AcceptWithState("s")).Release();

        await AssertFailure(Send(operation, "s"), 410, LockLost, LockLostText);
        await AssertUnchanged("s");
    }

    [Test]
    [MethodDataSource(nameof(Operations))]
    public async Task Link_with_the_current_lock_is_accepted(string operation)
    {
        AddLink("link", await Accept("s"));

        await Assert.That(Send(operation, "s", Text("link")).Properties).IsEqualTo(Ok);
    }

    [Test]
    [MethodDataSource(nameof(Operations))]
    public async Task Link_that_lost_its_session_to_another_receiver_is_refused(string operation)
    {
        var lost = await AcceptWithState("s");
        AddLink("link", lost);
        lost.Release();
        var current = await Accept("s");
        var lockedUntil = current.LockedUntil;
        _sessions.LockedUntil += TimeSpan.FromMinutes(1);

        await AssertFailure(Send(operation, "s", Text("link")), 410, LockLost, LockLostText);
        await Assert.That(current.LockedUntil).IsEqualTo(lockedUntil);
        await AssertUnchanged("s");
    }

    [Test]
    [MethodDataSource(nameof(Operations))]
    public async Task Name_without_an_open_session_link_is_refused(string operation)
    {
        // The session is locked, so the same request without a name would succeed.
        var sessionLock = await AcceptWithState("s");
        var connection = _fixture.Client.Connection;
        _fixture.SessionLinks.Add(connection with { ConnectionId = "another" }, "orders", "other-connection", sessionLock);
        _fixture.SessionLinks.Add(connection, "another", "other-entity", sessionLock);

        foreach (var name in (string[])["unknown", "", "other-connection", "other-entity"])
        {
            await AssertFailure(Send(operation, "s", Text(name)), 410, LockLost, LockLostText);
        }

        await AssertUnchanged("s");
    }

    [Test]
    [MethodDataSource(nameof(Operations))]
    public async Task Link_of_another_session_is_refused(string operation)
    {
        // Session ids are case-sensitive.
        await AcceptWithState("s");
        AddLink("link", await Accept("S"));

        await AssertFailure(Send(operation, "s", Text("link")), 400, ArgumentError, "belongs to another session");
        await AssertUnchanged("s");
    }

    [Test]
    [MethodDataSource(nameof(Operations))]
    public async Task Null_link_name_counts_as_absent(string operation)
    {
        await Accept("s");

        await Assert.That(Send(operation, "s", "40").Properties).IsEqualTo(Ok);
    }

    [Test]
    [MethodDataSource(nameof(Operations))]
    public async Task Empty_session_id_is_valid(string operation)
    {
        AddLink("link", await Accept(""));

        await Assert.That(Send(operation, "").Properties).IsEqualTo(Ok);
        await Assert.That(Send(operation, "", Text("link")).Properties).IsEqualTo(Ok);
    }

    [Test]
    [MethodDataSource(nameof(Operations))]
    public async Task Missing_or_wrong_session_id_is_refused(string operation)
    {
        await AcceptWithState("");

        await AssertFailure(_fixture.Send(operation, ("session-state", NewState)), 400, ArgumentError, "The key 'session-id' is missing.");
        await AssertFailure(
            _fixture.Send(operation, ("session-id", "40"), ("session-state", NewState)), 400, ArgumentError, "The key 'session-id' is missing.");
        await AssertFailure(
            _fixture.Send(operation, ("session-id", "a0 00"), ("session-state", NewState)), 400, ArgumentError, "'session-id' is not a string");
        await AssertUnchanged("");
    }

    [Test]
    [Arguments(null, "The key 'session-state' is missing.")]
    [Arguments("a1 01 61", "The value of 'session-state' is not binary or null.")]
    [Arguments("45", "The value of 'session-state' is not binary or null.")]
    public async Task Missing_or_wrong_state_is_refused(string? state, string text)
    {
        await AcceptWithState("s");
        (string, string)[] value = state is null ? [] : [("session-state", state)];

        await AssertFailure(_fixture.Send(SetState, [("session-id", Text("s")), .. value]), 400, ArgumentError, text);
        await AssertUnchanged("s");
    }

    [Test]
    [MethodDataSource(nameof(Operations))]
    public async Task Entity_without_sessions_is_refused(string operation)
    {
        _fixture.Broker.Add(new FakeMessageEntity("orders"));

        await AssertFailure(Send(operation, "s"), 400, "amqp:not-allowed", "does not require sessions");
    }

    [Test]
    public async Task Truncated_and_random_requests_never_cause_an_exception()
    {
        AddLink("link", await Accept("s"));
        var requests = Operations().Select(operation => CreateRequest(
            [("operation", Text(operation)), ("associated-link-name", Text("link"))],
            Map(("session-id", Text("s")), ("session-state", NewState))));

        await AssertNeverThrows(_fixture, [.. requests], seed: 140);
    }

    private TestResponse Send(string operation, string sessionId, string? linkName = null)
    {
        (string, string)[] name = linkName is null ? [] : [("associated-link-name", linkName)];
        return _fixture.SendRaw(
            [("operation", Text(operation)), .. name], Map(("session-id", Text(sessionId)), ("session-state", NewState)));
    }

    private void AddLink(string name, ISessionLock sessionLock) =>
        _fixture.SessionLinks.Add(_fixture.Client.Connection, "orders", name, sessionLock);

    private async Task<ISessionLock> Accept(string sessionId) =>
        (await _sessions.AcceptAsync(sessionId, TimeSpan.Zero, CancellationToken.None)).Value!;

    private async Task<ISessionLock> AcceptWithState(string sessionId)
    {
        var sessionLock = await Accept(sessionId);
        _sessions.SetState(sessionId, OldState);
        return sessionLock;
    }

    /// <summary>Checks that no lock was renewed, and that the session still has its old state.</summary>
    private async Task AssertUnchanged(string sessionId)
    {
        await Assert.That(_sessions.Renewals).IsEmpty();

        // The state can be read only while the session is locked.
        await _sessions.AcceptAsync(sessionId, TimeSpan.Zero, CancellationToken.None);
        await Assert.That(_sessions.GetState(sessionId).State!.Value.ToArray()).IsEquivalentTo(OldState);
    }
}
