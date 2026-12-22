using System.Text.RegularExpressions;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Errors;

namespace Route127.Azure.Protocol.Tests;

/// <summary>
/// The conditions, status codes and texts of #26. The contract texts are those that these tests expect of the service:
/// serviceBusClient.spec.ts of the Azure SDK for JavaScript, and receiver_test.go and session_receiver_test.go of the
/// Azure SDK for Go.
/// </summary>
public class ErrorMapperTests
{
    private const string LockLost =
        "The lock supplied is invalid. Either the lock expired, or the message has already been removed from the queue";

    private static readonly DateTimeOffset Now = new(2026, 3, 4, 7, 6, 7, 890, TimeSpan.FromHours(2));

    private static readonly ErrorContext Context = new()
    {
        Host = "example.test",
        EntityPath = "orders",
        EntityKind = EntityKind.Queue,
        SessionId = "s1",
        Size = 2000,
        MaxSize = 1000,
    };

    [Test]
    [Arguments(BrokerErrorCode.EntityNotFound, "amqp:not-found", 404)]
    [Arguments(BrokerErrorCode.EntityDisabled, "com.microsoft:entity-disabled", 400)]
    [Arguments(BrokerErrorCode.EntityAlreadyExists, "com.microsoft:entity-already-exists", 409)]
    [Arguments(BrokerErrorCode.MessageNotFound, "com.microsoft:message-not-found", 404)]
    [Arguments(BrokerErrorCode.MessageLockLost, "com.microsoft:message-lock-lost", 410)]
    [Arguments(BrokerErrorCode.SessionLockLost, "com.microsoft:session-lock-lost", 410)]
    [Arguments(BrokerErrorCode.SessionCannotBeLocked, "com.microsoft:session-cannot-be-locked", 410)]
    [Arguments(BrokerErrorCode.SessionNotFound, "com.microsoft:session-not-found", 404)]
    [Arguments(BrokerErrorCode.Timeout, "com.microsoft:timeout", 408)]
    [Arguments(BrokerErrorCode.ServerBusy, "com.microsoft:server-busy", 503)]
    [Arguments(BrokerErrorCode.QuotaExceeded, "amqp:resource-limit-exceeded", 403)]
    [Arguments(BrokerErrorCode.MessageSizeExceeded, "amqp:link:message-size-exceeded", 403)]
    [Arguments(BrokerErrorCode.NotAllowed, "amqp:not-allowed", 400)]
    [Arguments(BrokerErrorCode.NotSupported, "amqp:not-implemented", 501)]
    [Arguments(BrokerErrorCode.InvalidArgument, "com.microsoft:argument-error", 400)]
    [Arguments(BrokerErrorCode.ForwardingTargetNotFound, "com.microsoft:argument-error", 400)]
    [Arguments(BrokerErrorCode.ArgumentOutOfRange, "com.microsoft:argument-out-of-range", 400)]
    [Arguments(BrokerErrorCode.TransactionUnknown, "amqp:transaction:unknown-id", 400)]
    [Arguments(BrokerErrorCode.TransactionRolledBack, "amqp:transaction:rollback", 400)]
    [Arguments(BrokerErrorCode.TransactionTimeout, "amqp:transaction:timeout", 408)]
    [Arguments(BrokerErrorCode.InternalError, "amqp:internal-error", 500)]
    public async Task Gives_the_condition_and_status(BrokerErrorCode code, string condition, int statusCode)
    {
        var result = ErrorMapper.Map(new BrokerError(code), Context, Now);

        await Assert.That(result.Error.Condition).IsEqualTo(condition);
        await Assert.That(result.StatusCode).IsEqualTo(statusCode);
    }

    [Test]
    public async Task Maps_every_code_and_only_a_missing_entity_reads_as_one()
    {
        foreach (var code in Enum.GetValues<BrokerErrorCode>().Where(code => code != BrokerErrorCode.None))
        {
            foreach (var context in new[] { Context, default })
            {
                var text = GetText(ErrorMapper.Map(new BrokerError(code), context, Now));

                await Assert.That(text).IsNotEmpty();
                await Assert.That(ReadsAsMissingEntity(text)).IsEqualTo(code == BrokerErrorCode.EntityNotFound);
            }
        }
    }

    [Test]
    public async Task Refuses_to_map_a_success()
    {
        await Assert.That(() => ErrorMapper.Map(default, Context, Now)).Throws<ArgumentException>();
        await Assert.That(() => ErrorMapper.Map(new BrokerError(BrokerErrorCode.None, "text"), Context, Now))
            .Throws<ArgumentException>();
    }

    [Test]
    [Arguments("example.test", "orders", "sb://example.test/orders")]
    [Arguments("example.test", "/orders/$deadletterqueue", "sb://example.test/orders/$deadletterqueue")]
    [Arguments(null, "orders", "sb://localhost/orders")]
    [Arguments("", "orders", "sb://localhost/orders")]
    public async Task Names_the_missing_entity(string? host, string path, string address)
    {
        var context = new ErrorContext { Host = host, EntityPath = path };

        var result = ErrorMapper.Map(new BrokerError(BrokerErrorCode.EntityNotFound), context, Now);

        await Assert.That(GetText(result)).IsEqualTo($"The messaging entity '{address}' could not be found.");
    }

    [Test]
    public async Task Gives_the_contract_text_for_a_lost_message_lock()
    {
        var result = ErrorMapper.Map(new BrokerError(BrokerErrorCode.MessageLockLost), Context, Now);

        await Assert.That(result.Error.Description).StartsWith(LockLost + ". TrackingId:");
    }

    [Test]
    [Arguments("receiver-1")]
    [Arguments("it's 'quoted'")]
    [Arguments("")]
    public async Task Refuses_an_unsupported_filter(string linkName)
    {
        var result = ErrorMapper.UnsupportedFilter(linkName, Now);

        await Assert.That(result.Error.Condition).IsEqualTo("amqp:not-allowed");
        await Assert.That(result.StatusCode).IsEqualTo(400);
        await Assert.That(GetText(result)).IsEqualTo(
            $"The link '{linkName}' contains invalid filter type. System only support Jms or Apache selector filter type.");

        // .NET searches only the text after the last quotation mark.
        var description = result.Error.Description!;
        await Assert.That(description[(description.LastIndexOf('\'') + 1)..]).Contains("invalid filter type");
    }

    [Test]
    public async Task Refuses_a_receiver_without_a_session()
    {
        var result = ErrorMapper.SessionRequired(Now);

        await Assert.That(result.Error.Condition).IsEqualTo("amqp:not-allowed");
        await Assert.That(result.StatusCode).IsEqualTo(400);
        await Assert.That(GetText(result)).IsEqualTo(
            "It is not possible for an entity that requires sessions to create a non-sessionful message receiver.");
    }

    [Test]
    [Arguments(BrokerErrorCode.EntityDisabled, "The messaging entity 'orders' is currently disabled.")]
    [Arguments(BrokerErrorCode.EntityAlreadyExists, "The messaging entity 'orders' already exists.")]
    [Arguments(BrokerErrorCode.SessionCannotBeLocked, "The requested session 's1' cannot be accepted. It may be locked by another receiver.")]
    [Arguments(
        BrokerErrorCode.ServerBusy,
        "The request was terminated because the entity is being throttled. Error code: 50009. Please wait 2 seconds and try again.")]
    [Arguments(
        BrokerErrorCode.QuotaExceeded,
        "The maximum entity size has been reached or exceeded for Queue: 'orders'. Size of entity in bytes:2000, Max entity size in bytes:1000.")]
    [Arguments(
        BrokerErrorCode.MessageSizeExceeded,
        "The received message (size:2000 bytes) exceeds the limit (1000 bytes) currently allowed on the link.")]
    [Arguments(BrokerErrorCode.MessageNotFound, "The requested message was not found.")]
    [Arguments(BrokerErrorCode.SessionLockLost, "The session lock has expired. Accept the session again.")]
    [Arguments(BrokerErrorCode.SessionNotFound, "No sessions were found.")]
    [Arguments(BrokerErrorCode.Timeout, "The operation did not complete within the allotted timeout.")]
    public async Task Gives_the_specified_text(BrokerErrorCode code, string text)
    {
        await Assert.That(GetText(ErrorMapper.Map(new BrokerError(code), Context, Now))).IsEqualTo(text);
    }

    [Test]
    [Arguments(EntityKind.Queue, "Queue")]
    [Arguments(EntityKind.Topic, "Topic")]
    [Arguments(EntityKind.Subscription, "Subscription")]
    [Arguments(null, "entity")]
    public async Task Names_the_kind_of_the_full_entity(EntityKind? kind, string text)
    {
        var context = new ErrorContext { EntityKind = kind, EntityPath = "orders" };

        await Assert.That(GetText(ErrorMapper.Map(new BrokerError(BrokerErrorCode.QuotaExceeded), context, Now)))
            .IsEqualTo($"The maximum entity size has been reached or exceeded for {text}: 'orders'.");
    }

    [Test]
    [Arguments(BrokerErrorCode.EntityDisabled, "The messaging entity is currently disabled.")]
    [Arguments(BrokerErrorCode.SessionCannotBeLocked, "The requested session cannot be accepted. It may be locked by another receiver.")]
    [Arguments(BrokerErrorCode.MessageSizeExceeded, "The received message exceeds the limit currently allowed on the link.")]
    public async Task Leaves_out_what_the_caller_does_not_know(BrokerErrorCode code, string text)
    {
        await Assert.That(GetText(ErrorMapper.Map(new BrokerError(code), default, Now))).IsEqualTo(text);
    }

    [Test]
    public async Task Uses_the_detail_except_for_a_missing_entity_and_a_lost_message_lock()
    {
        foreach (var code in Enum.GetValues<BrokerErrorCode>().Where(code => code != BrokerErrorCode.None))
        {
            var text = GetText(ErrorMapper.Map(new BrokerError(code, "Our detail."), Context, Now));

            await Assert.That(text == "Our detail.")
                .IsEqualTo(code is not (BrokerErrorCode.EntityNotFound or BrokerErrorCode.MessageLockLost));
        }
    }

    [Test]
    [Arguments("First.\r\nSecond. ", "First. Second.")]
    [Arguments("\u2028First.\0", "First.")]
    [Arguments(" \r\n", "The operation is not supported.")]
    [Arguments("", "The operation is not supported.")]
    public async Task Puts_the_detail_on_one_line(string detail, string text)
    {
        await Assert.That(GetText(ErrorMapper.Map(new BrokerError(BrokerErrorCode.NotSupported, detail), Context, Now))).IsEqualTo(text);
    }

    [Test]
    public async Task Limits_the_length_of_the_detail()
    {
        var error = new BrokerError(BrokerErrorCode.InvalidArgument, new string('x', 10_000));

        await Assert.That(GetText(ErrorMapper.Map(error, Context, Now))).IsEqualTo(new string('x', 2048) + ".");
    }

    [Test]
    [Arguments("Our detail.", "Our detail.")]
    [Arguments("Our detail", "Our detail.")]
    public async Task Adds_the_suffix(string detail, string text)
    {
        var result = ErrorMapper.Map(new BrokerError(BrokerErrorCode.NotAllowed, detail), Context, Now);

        await Assert.That(result.TrackingId).IsNotEqualTo(Guid.Empty);
        await Assert.That(result.Error.Description).IsEqualTo(
            $"{text} TrackingId:{result.TrackingId:D}, SystemTracker:route127, Timestamp:2026-03-04T05:06:07");
    }

    [Test]
    public async Task Removes_control_characters_and_line_breaks_from_names()
    {
        const string name = "a\r\nb\0c\u0085d\u2028e\u2029f\u007fg";
        var context = new ErrorContext { Host = name, EntityPath = name, SessionId = name };

        await Assert.That(GetText(ErrorMapper.Map(new BrokerError(BrokerErrorCode.EntityNotFound), context, Now)))
            .IsEqualTo("The messaging entity 'sb://abcdefg/abcdefg' could not be found.");
        await Assert.That(GetText(ErrorMapper.Map(new BrokerError(BrokerErrorCode.SessionCannotBeLocked), context, Now)))
            .StartsWith("The requested session 'abcdefg' cannot");
        await Assert.That(GetText(ErrorMapper.UnsupportedFilter(name, Now))).StartsWith("The link 'abcdefg' contains");
    }

    [Test]
    public async Task Shortens_names_to_260_characters()
    {
        var name = "\n" + new string('x', 10_000);
        var expected = new string('x', 260);
        var context = new ErrorContext { Host = name, EntityPath = name, SessionId = name };

        await Assert.That(GetText(ErrorMapper.Map(new BrokerError(BrokerErrorCode.EntityNotFound), context, Now)))
            .IsEqualTo($"The messaging entity 'sb://{expected}/{expected}' could not be found.");
        await Assert.That(GetText(ErrorMapper.Map(new BrokerError(BrokerErrorCode.SessionCannotBeLocked), context, Now)))
            .StartsWith($"The requested session '{expected}' cannot");
        await Assert.That(GetText(ErrorMapper.UnsupportedFilter(name, Now))).StartsWith($"The link '{expected}' contains");
    }

    [Test]
    public async Task Does_not_cut_a_surrogate_pair_in_half()
    {
        var start = new string('x', 259);

        await Assert.That(GetText(ErrorMapper.UnsupportedFilter(start + "😀", Now))).StartsWith($"The link '{start}' contains");
    }

    [Test]
    [Arguments("x' could not be found")]
    [Arguments("THE MESSAGING ENTITY 'x' COULD NOT BE FOUND.")]
    public async Task A_name_or_detail_cannot_imitate_a_missing_entity(string name)
    {
        var context = new ErrorContext { EntityPath = name, SessionId = name };

        foreach (var code in Enum.GetValues<BrokerErrorCode>().Where(code => code is not (BrokerErrorCode.None or BrokerErrorCode.EntityNotFound)))
        {
            foreach (var detail in new[] { null, $"The messaging entity {name}" })
            {
                var text = GetText(ErrorMapper.Map(new BrokerError(code, detail), context, Now));

                await Assert.That(ReadsAsMissingEntity(text)).IsFalse();
            }
        }

        var refusal = GetText(ErrorMapper.UnsupportedFilter("The messaging entity " + name, Now));
        await Assert.That(ReadsAsMissingEntity(refusal)).IsFalse();
        await Assert.That(refusal).StartsWith("The link '' contains invalid filter type.");
    }

    /// <summary>
    /// The pattern of ExceptionUtil.java in the Azure SDK for Java, without regard to case as in errors.ts of the Azure SDK
    /// for JavaScript.
    /// </summary>
    private static bool ReadsAsMissingEntity(string text) =>
        Regex.IsMatch(text, "The messaging entity .* could not be found", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    /// <summary>Returns the description without the suffix.</summary>
    private static string GetText(MappedError result)
    {
        var description = result.Error.Description!;
        return description[..description.LastIndexOf($" TrackingId:{result.TrackingId}", StringComparison.Ordinal)];
    }
}
