namespace Route127.Azure.Broker.Tests;

/// <summary>
/// The limits are those of the .NET SDK and Learn, and the texts marked as recorded come from recorded service responses.
/// Issue #14 lists the sources.
/// </summary>
public class EntityValidationTests
{
    private const string NotAllowedCharacters =
        " contains characters that aren't allowed by Service Bus. Entity segments can contain only letters, numbers, periods(.), hyphens(-), and underscores(_). ";

    private static readonly QueueDescription Queue = new("q");
    private static readonly TopicDescription Topic = new("t");
    private static readonly SubscriptionDescription Subscription = new("t", "s");

    [Test]
    public async Task Nothing_supplied_is_valid()
    {
        await Assert.That(EntityValidation.Validate(Queue)).IsEmpty();
        await Assert.That(EntityValidation.Validate(Topic)).IsEmpty();
        await Assert.That(EntityValidation.Validate(Subscription)).IsEmpty();
        await Assert.That(EntityValidation.ValidateUpdate(Queue, Queue)).IsEmpty();
        await Assert.That(EntityValidation.ValidateUpdate(Topic, Topic)).IsEmpty();
        await Assert.That(EntityValidation.ValidateUpdate(Subscription, Subscription)).IsEmpty();
    }

    [Test]
    [Arguments("00:00:05", true)]
    [Arguments("00:00:04.9999999", false)]
    [Arguments("00:05:00", true)]
    [Arguments("00:05:00.0000001", false)]
    public async Task Lock_duration_has_limits(string value, bool isValid)
    {
        var duration = Time(value);

        await AssertAll(isValid, "LockDuration", BrokerErrorCode.ArgumentOutOfRange,
            Queue with { LockDuration = duration }, null, Subscription with { LockDuration = duration });
    }

    [Test]
    [Arguments("00:00:01", true)]
    [Arguments("00:00:00.9999999", false)]
    [Arguments("10675199.02:48:05.4775807", true)]
    public async Task Time_to_live_has_a_minimum(string value, bool isValid)
    {
        var timeToLive = Time(value);

        await AssertAll(isValid, "DefaultMessageTimeToLive", BrokerErrorCode.ArgumentOutOfRange,
            Queue with { DefaultMessageTimeToLive = timeToLive }, Topic with { DefaultMessageTimeToLive = timeToLive },
            Subscription with { DefaultMessageTimeToLive = timeToLive });
    }

    [Test]
    [Arguments("00:05:00", true)]
    [Arguments("00:04:59.9999999", false)]
    [Arguments("10675199.02:48:05.4775807", true)]
    public async Task Auto_delete_has_a_minimum(string value, bool isValid)
    {
        var idle = Time(value);

        await AssertAll(isValid, "AutoDeleteOnIdle", BrokerErrorCode.ArgumentOutOfRange,
            Queue with { AutoDeleteOnIdle = idle }, Topic with { AutoDeleteOnIdle = idle },
            Subscription with { AutoDeleteOnIdle = idle });
    }

    [Test]
    [Arguments("00:00:20", EntityOrigin.Management, true)]
    [Arguments("00:00:19.9999999", EntityOrigin.Management, false)]
    [Arguments("7.00:00:00", EntityOrigin.Management, true)]
    [Arguments("7.00:00:00.0000001", EntityOrigin.Management, false)]
    [Arguments("00:00:05", EntityOrigin.Configuration, true)]
    [Arguments("00:00:04.9999999", EntityOrigin.Configuration, false)]
    [Arguments("7.00:00:00", EntityOrigin.Configuration, true)]
    [Arguments("7.00:00:00.0000001", EntityOrigin.Configuration, false)]
    public async Task Duplicate_detection_window_has_limits_that_depend_on_the_origin(string value, EntityOrigin origin, bool isValid)
    {
        var window = Time(value);

        await AssertAll(isValid, "DuplicateDetectionHistoryTimeWindow", BrokerErrorCode.ArgumentOutOfRange,
            Queue with { Origin = origin, DuplicateDetectionHistoryTimeWindow = window },
            Topic with { Origin = origin, DuplicateDetectionHistoryTimeWindow = window }, null);
    }

    [Test]
    [Arguments(1, true)]
    [Arguments(0, false)]
    [Arguments(-1, false)]
    [Arguments(int.MaxValue, true)]
    public async Task Delivery_count_has_a_minimum(int count, bool isValid)
    {
        await AssertAll(isValid, "MaxDeliveryCount", BrokerErrorCode.ArgumentOutOfRange,
            Queue with { MaxDeliveryCount = count }, null, Subscription with { MaxDeliveryCount = count });
    }

    [Test]
    [Arguments(1024, true)]
    [Arguments(2048, true)]
    [Arguments(3072, true)]
    [Arguments(4096, true)]
    [Arguments(5120, true)]
    [Arguments(0, false)]
    [Arguments(1023, false)]
    [Arguments(1025, false)]
    [Arguments(6144, false)]
    public async Task Size_is_one_of_five_values(long size, bool isValid)
    {
        await AssertAll(isValid, "MaxSizeInMegabytes", BrokerErrorCode.InvalidArgument,
            Queue with { MaxSizeInMegabytes = size }, Topic with { MaxSizeInMegabytes = size }, null);
    }

    [Test]
    [Arguments(1, null)]
    [Arguments(1024, null)]
    [Arguments(0, BrokerErrorCode.ArgumentOutOfRange)]
    [Arguments(1025, BrokerErrorCode.NotSupported)]
    public async Task Message_size_has_limits(long size, BrokerErrorCode? code)
    {
        await AssertAll(code is null, "MaxMessageSizeInKilobytes", code ?? default,
            Queue with { MaxMessageSizeInKilobytes = size }, Topic with { MaxMessageSizeInKilobytes = size }, null);
    }

    [Test]
    [Arguments(1024 + 1, true)]
    [Arguments(100 * 1024, true)]
    [Arguments(100 * 1024 + 1, false)]
    [Arguments(0, false)]
    public async Task Premium_has_a_higher_limit_for_messages(long size, bool isValid)
    {
        var queue = Queue with { MaxMessageSizeInKilobytes = size };
        var topic = Topic with { MaxMessageSizeInKilobytes = size };
        foreach (var errors in (IReadOnlyList<EntityPropertyError>[])
                 [
                     EntityValidation.Validate(queue, NamespaceTier.Premium), EntityValidation.ValidateUpdate(queue, Queue, NamespaceTier.Premium),
                     EntityValidation.Validate(topic, NamespaceTier.Premium), EntityValidation.ValidateUpdate(topic, Topic, NamespaceTier.Premium),
                 ])
        {
            await Assert.That(errors.Count).IsEqualTo(isValid ? 0 : 1);
            if (!isValid)
            {
                await Assert.That(errors[0].Error.Code).IsEqualTo(BrokerErrorCode.ArgumentOutOfRange);
                await Assert.That(errors[0].Range).IsEqualTo(new EntityValueRange(size, 1L, 102_400L));
            }
        }
    }

    // https://github.com/thomhurst/Route127/issues/57 has the reasons.
    [Test]
    public async Task Premium_does_not_support_partitioning()
    {
        await AssertError(
            EntityValidation.Validate(Queue with { EnablePartitioning = true }, NamespaceTier.Premium), "EnablePartitioning", BrokerErrorCode.NotSupported);
        await AssertError(
            EntityValidation.Validate(Topic with { EnablePartitioning = true }, NamespaceTier.Premium), "EnablePartitioning", BrokerErrorCode.NotSupported);
    }

    [Test]
    [Arguments(false, true)]
    [Arguments(true, false)]
    public async Task Partitioning_is_not_supported(bool value, bool isValid)
    {
        await AssertAll(isValid, "EnablePartitioning", BrokerErrorCode.NotSupported,
            Queue with { EnablePartitioning = value }, Topic with { EnablePartitioning = value }, null);
        if (!isValid)
        {
            await Assert.That(Single(EntityValidation.Validate(Queue with { EnablePartitioning = true })).Error.Detail)
                .IsEqualTo("Partitioned entities are not supported by Route127.");
        }
    }

    [Test]
    [Arguments(0, true)]
    [Arguments(1024, true)]
    [Arguments(1025, false)]
    public async Task User_metadata_has_a_maximum_length(int length, bool isValid)
    {
        var text = new string('x', length);

        await AssertAll(isValid, "UserMetadata", BrokerErrorCode.ArgumentOutOfRange,
            Queue with { UserMetadata = text }, Topic with { UserMetadata = text }, Subscription with { UserMetadata = text });
    }

    [Test]
    [Arguments("Active", true)]
    [Arguments("Disabled", true)]
    [Arguments("SendDisabled", true)]
    [Arguments("ReceiveDisabled", true)]
    [Arguments("", false)]
    [Arguments("active", false)]
    [Arguments("Creating", false)]
    public async Task Status_is_one_of_four_values(string status, bool isValid)
    {
        await AssertAll(isValid, "Status", BrokerErrorCode.InvalidArgument,
            Queue with { Status = status }, Topic with { Status = status }, Subscription with { Status = status });
    }

    [Test]
    [Arguments("", true)]
    [Arguments("other", true)]
    [Arguments("a/b~c", true)]
    [Arguments("sb://any.host/other", true)]
    [Arguments("http://any.host:5300/a/b", true)]
    [Arguments("/other", false)]
    [Arguments("t/Subscriptions/s", false)]
    [Arguments("other/$DeadLetterQueue", false)]
    [Arguments("sb://any.host", false)]
    [Arguments("sb://any.host/other?a", false)]
    [Arguments("sb://any.host//other", false)]
    [Arguments("a//b", false)]
    [Arguments("sb://any.host/a//b", false)]
    [Arguments("a\nb", false)]
    [Arguments("sb://any.host/a%0Ab", false)]
    [Arguments("://other", false)]
    public async Task Forwarding_target_is_a_name_or_a_URI(string target, bool isValid)
    {
        await AssertAll(isValid, "ForwardTo", BrokerErrorCode.InvalidArgument,
            Queue with { ForwardTo = target }, null, Subscription with { ForwardTo = target });
        await AssertAll(isValid, "ForwardDeadLetteredMessagesTo", BrokerErrorCode.InvalidArgument,
            Queue with { ForwardDeadLetteredMessagesTo = target }, null,
            Subscription with { ForwardDeadLetteredMessagesTo = target });
    }

    [Test]
    [Arguments("Manage", true)]
    [Arguments("Send", true)]
    [Arguments("Listen", true)]
    [Arguments("send", false)]
    [Arguments("", false)]
    public async Task Rights_are_one_of_three_values(string right, bool isValid)
    {
        AuthorizationRule[] rules = [new("first", "1", "2", ["Send"]), new("second", "1", "2", ["Listen", right])];

        await AssertAll(isValid, "AuthorizationRules[1].Rights", BrokerErrorCode.InvalidArgument,
            Queue with { AuthorizationRules = rules }, Topic with { AuthorizationRules = rules }, null);
    }

    [Test]
    public async Task Rights_can_be_empty()
    {
        AuthorizationRule[] rules = [new("key", "1", "2", [])];

        await AssertAll(true, "AuthorizationRules[0].Rights", default,
            Queue with { AuthorizationRules = rules }, Topic with { AuthorizationRules = rules }, null);
    }

    /// <summary>The limit is on https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas.</summary>
    [Test]
    [Arguments(12, true)]
    [Arguments(13, false)]
    public async Task Authorization_rules_have_a_maximum_count(int count, bool isValid)
    {
        // The rules are invalid when there are too many, to show that these are not checked one by one.
        var rules = Enumerable.Repeat(new AuthorizationRule(isValid ? "key" : "", "1", "2", ["Send"]), count).ToArray();

        await AssertAll(isValid, "AuthorizationRules", BrokerErrorCode.ArgumentOutOfRange,
            Queue with { AuthorizationRules = rules }, Topic with { AuthorizationRules = rules }, null);
    }

    [Test]
    [Arguments(3, true)]
    [Arguments(4, false)]
    public async Task Rights_have_a_maximum_count(int count, bool isValid)
    {
        string[] rights = ["Manage", "Send", "Listen", "Other"];
        AuthorizationRule[] rules = [new("key", "1", "2", rights[..count])];

        await AssertAll(isValid, "AuthorizationRules[0].Rights", BrokerErrorCode.ArgumentOutOfRange,
            Queue with { AuthorizationRules = rules }, Topic with { AuthorizationRules = rules }, null);
    }

    [Test]
    [Arguments(0, true)]
    [Arguments(256, true)]
    [Arguments(257, false)]
    public async Task Keys_have_a_maximum_length(int length, bool isValid)
    {
        var key = new string('k', length);
        AuthorizationRule[] primary = [new("key", key, "2", ["Send"])];
        AuthorizationRule[] secondary = [new("key", "1", key, ["Send"])];

        await AssertAll(isValid, "AuthorizationRules[0].PrimaryKey", BrokerErrorCode.ArgumentOutOfRange,
            Queue with { AuthorizationRules = primary }, Topic with { AuthorizationRules = primary }, null);
        await AssertAll(isValid, "AuthorizationRules[0].SecondaryKey", BrokerErrorCode.ArgumentOutOfRange,
            Queue with { AuthorizationRules = secondary }, Topic with { AuthorizationRules = secondary }, null);
    }

    [Test]
    [Arguments(1, null)]
    [Arguments(256, null)]
    [Arguments(0, BrokerErrorCode.InvalidArgument)]
    [Arguments(257, BrokerErrorCode.ArgumentOutOfRange)]
    public async Task Key_name_has_limits(int length, BrokerErrorCode? code)
    {
        AuthorizationRule[] rules = [new(new string('k', length), "", "", ["Send"])];

        await AssertAll(code is null, "AuthorizationRules[0].KeyName", code ?? default,
            Queue with { AuthorizationRules = rules }, Topic with { AuthorizationRules = rules }, null);
    }

    [Test]
    public async Task Subscription_cannot_have_authorization_rules()
    {
        await Assert.That(EntityValidation.Validate(Subscription with { AuthorizationRules = [] })).IsEmpty();
        await AssertAll(false, "AuthorizationRules", BrokerErrorCode.InvalidArgument, null, null,
            Subscription with { AuthorizationRules = [new("key", "1", "2", ["Send"])] });
    }

    [Test]
    [Arguments("a", null, null)]
    [Arguments("1", null, null)]
    [Arguments("é", null, null)]
    [Arguments("a~b.c-d_e", null, null)]
    [Arguments("a.", null, null)]
    [Arguments("Subscriptions", null, null)]
    [Arguments("a/b", null, BrokerErrorCode.InvalidArgument)]
    [Arguments("", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments("/a", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments("a/", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments("a//b", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments("a///b", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments("~a", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments(".a", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments("-a", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments("_a", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments(" a", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments("a@", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments("a?", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments("a#", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments("a*", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments("a\\b", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments("a\nb", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments("a\u0085b", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments("$Default", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments("a/$DeadLetterQueue", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments("a/$management/b", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments("a/subscriptions", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    [Arguments("a/Subscriptions/b", BrokerErrorCode.InvalidArgument, BrokerErrorCode.InvalidArgument)]
    public async Task Names_follow_the_rules(string name, BrokerErrorCode? entityError, BrokerErrorCode? subscriptionError)
    {
        await AssertName(EntityValidation.Validate(new QueueDescription(name)), entityError);
        await AssertName(EntityValidation.Validate(new TopicDescription(name)), entityError);
        await AssertName(EntityValidation.Validate(new SubscriptionDescription("t", name)), subscriptionError);
        if (name != "$Default")
        {
            await AssertName(EntityValidation.Validate(new RuleDescription(name, new TrueFilter())), subscriptionError);
        }
    }

    [Test]
    public async Task Names_have_a_maximum_length()
    {
        await AssertName(EntityValidation.Validate(new QueueDescription(new string('a', 260))), null);
        await AssertName(EntityValidation.Validate(new QueueDescription(new string('a', 261))), BrokerErrorCode.ArgumentOutOfRange);
        await AssertName(EntityValidation.Validate(new TopicDescription(new string('a', 260))), null);
        await AssertName(EntityValidation.Validate(new TopicDescription(new string('a', 261))), BrokerErrorCode.ArgumentOutOfRange);
        await AssertName(EntityValidation.Validate(new SubscriptionDescription("t", new string('a', 50))), null);
        await AssertName(
            EntityValidation.Validate(new SubscriptionDescription("t", new string('a', 51))), BrokerErrorCode.ArgumentOutOfRange);
        await AssertName(EntityValidation.Validate(new RuleDescription(new string('a', 50), new TrueFilter())), null);
        await AssertName(
            EntityValidation.Validate(new RuleDescription(new string('a', 51), new TrueFilter())), BrokerErrorCode.ArgumentOutOfRange);
    }

    [Test]
    [Arguments("a/b")]
    [Arguments("a//b")]
    [Arguments("a/")]
    [Arguments("Subscriptions/b")]
    [Arguments("a/b/$DeadLetterQueue")]
    [Arguments("a/Subscriptions/b")]
    [Arguments("a/Subscriptions2")]
    public async Task Valid_name_is_one_that_its_path_leads_back_to(string name)
    {
        var isFound = EntityPath.TryParse(name, out var path) && path.Kind is null && path.Name.SequenceEqual(name);

        await Assert.That(EntityValidation.Validate(new QueueDescription(name)).Count == 0).IsEqualTo(isFound);
    }

    [Test]
    [Arguments("$Default")]
    [Arguments("$default")]
    public async Task Default_rule_can_start_with_a_dollar_sign(string name)
    {
        await Assert.That(EntityValidation.Validate(new RuleDescription(name, new TrueFilter()))).IsEmpty();
    }

    [Test]
    public async Task Other_rules_cannot_start_with_a_dollar_sign()
    {
        await AssertName(
            EntityValidation.Validate(new RuleDescription("$Default2", new TrueFilter())), BrokerErrorCode.InvalidArgument);
    }

    [Test]
    public async Task Expressions_have_a_maximum_length()
    {
        var longest = new string('x', 1024);
        var tooLong = longest + "x";

        await Assert.That(EntityValidation.Validate(new RuleDescription("r", new SqlFilter(longest), new RuleAction(longest))))
            .IsEmpty();
        var errors = EntityValidation.Validate(new RuleDescription("r", new SqlFilter(tooLong), new RuleAction(tooLong)));
        await Assert.That(errors.Select(error => error.Property)).IsEquivalentTo(["Filter", "Action"]);
        await Assert.That(errors.All(error => error.Error.Code == BrokerErrorCode.ArgumentOutOfRange)).IsTrue();
    }

    // The documented limits for the properties of a message: 32 KB for each and 64 KB together.
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas
    [Test]
    public async Task Values_of_a_rule_have_a_maximum_size()
    {
        const int Largest = 32 * 1024;
        var text = PropertyValue.FromString(new string('x', Largest));
        var bytes = PropertyValue.FromBinary(new byte[Largest]);

        // Names of one character count too, so two of the largest values with names are over the total.
        await AssertValues(null, Values(text));
        await AssertValues(null, Values(bytes));
        await AssertValues(null, Values(text, PropertyValue.FromBinary(new byte[Largest - 2])));
        await AssertValues(BrokerErrorCode.ArgumentOutOfRange, Values(text, bytes));
        await AssertValues(BrokerErrorCode.ArgumentOutOfRange, Values(PropertyValue.FromString(new string('x', Largest + 1))));
        await AssertValues(BrokerErrorCode.ArgumentOutOfRange, Values(PropertyValue.FromString(new string('é', (Largest / 2) + 1))));
        await AssertValues(BrokerErrorCode.ArgumentOutOfRange, Values(PropertyValue.FromBinary(new byte[Largest + 1])));
        await AssertValues(BrokerErrorCode.ArgumentOutOfRange, new() { [new string('n', (2 * Largest) + 1)] = default });
        await AssertValues(
            BrokerErrorCode.ArgumentOutOfRange, Enumerable.Range(0, 8_000).ToDictionary(i => $"{i}", _ => PropertyValue.FromBoolean(true)));

        static Dictionary<string, PropertyValue> Values(params PropertyValue[] values) =>
            values.Select((value, i) => (Name: $"{i}", value)).ToDictionary(item => item.Name, item => item.value);

        static async Task AssertValues(BrokerErrorCode? expected, Dictionary<string, PropertyValue> values)
        {
            RuleDescription[] filters =
            [
                new("r", new SqlFilter("1 = 1", values)),
                new("r", new CorrelationFilter { Properties = values }),
            ];
            foreach (var rule in filters)
            {
                await AssertRule(rule, nameof(rule.Filter), expected);
            }

            await AssertRule(new RuleDescription("r", new TrueFilter(), new RuleAction("SET a = @a", values)), "Action", expected);
        }
    }

    [Test]
    public async Task System_values_of_a_correlation_filter_have_a_maximum_size()
    {
        var largest = new string('x', 32 * 1024);
        Func<string, CorrelationFilter>[] filters =
        [
            value => new() { CorrelationId = value },
            value => new() { MessageId = value },
            value => new() { To = value },
            value => new() { ReplyTo = value },
            value => new() { Label = value },
            value => new() { SessionId = value },
            value => new() { ReplyToSessionId = value },
            value => new() { ContentType = value },
        ];
        foreach (var create in filters)
        {
            await AssertRule(new RuleDescription("r", create(largest)), "Filter", null);
            await AssertRule(new RuleDescription("r", create(largest + "x")), "Filter", BrokerErrorCode.ArgumentOutOfRange);
        }

        var full = new CorrelationFilter { To = largest, Label = largest };
        await AssertRule(new RuleDescription("r", full), "Filter", null);
        await AssertRule(new RuleDescription("r", full with { SessionId = "x" }), "Filter", BrokerErrorCode.ArgumentOutOfRange);
    }

    [Test]
    public async Task Fixed_queue_properties_cannot_change()
    {
        foreach (var current in new[] { false, true })
        {
            var queue = Queue with { RequiresSession = current, RequiresDuplicateDetection = current };

            await Assert.That(EntityValidation.ValidateUpdate(queue, queue)).IsEmpty();
            await Assert.That(EntityValidation.ValidateUpdate(Queue, queue)).IsEmpty();
            await AssertError(
                EntityValidation.ValidateUpdate(queue with { RequiresSession = !current }, queue),
                "RequiresSession", BrokerErrorCode.InvalidArgument);
            await AssertError(
                EntityValidation.ValidateUpdate(queue with { RequiresDuplicateDetection = !current }, queue),
                "RequiresDuplicateDetection", BrokerErrorCode.InvalidArgument);
        }
    }

    [Test]
    public async Task Fixed_topic_properties_cannot_change()
    {
        foreach (var current in new[] { false, true })
        {
            var topic = Topic with { RequiresDuplicateDetection = current };

            await Assert.That(EntityValidation.ValidateUpdate(topic, topic)).IsEmpty();
            await Assert.That(EntityValidation.ValidateUpdate(Topic, topic)).IsEmpty();
            await AssertError(
                EntityValidation.ValidateUpdate(topic with { RequiresDuplicateDetection = !current }, topic),
                "RequiresDuplicateDetection", BrokerErrorCode.InvalidArgument);
        }
    }

    [Test]
    public async Task Fixed_subscription_property_cannot_change()
    {
        foreach (var current in new[] { false, true })
        {
            var subscription = Subscription with { RequiresSession = current };

            await Assert.That(EntityValidation.ValidateUpdate(subscription, subscription)).IsEmpty();
            await Assert.That(EntityValidation.ValidateUpdate(Subscription, subscription)).IsEmpty();
            await AssertError(
                EntityValidation.ValidateUpdate(subscription with { RequiresSession = !current }, subscription),
                "RequiresSession", BrokerErrorCode.InvalidArgument);
        }
    }

    [Test]
    public async Task Partitioning_cannot_change()
    {
        var off = Queue with { EnablePartitioning = false };
        var on = Queue with { EnablePartitioning = true };
        var topicOff = Topic with { EnablePartitioning = false };
        var topicOn = Topic with { EnablePartitioning = true };

        await Assert.That(EntityValidation.ValidateUpdate(off, off)).IsEmpty();
        await Assert.That(EntityValidation.ValidateUpdate(topicOff, topicOff)).IsEmpty();
        await AssertError(EntityValidation.ValidateUpdate(on, off), "EnablePartitioning", BrokerErrorCode.NotSupported);
        await AssertError(EntityValidation.ValidateUpdate(topicOn, topicOff), "EnablePartitioning", BrokerErrorCode.NotSupported);

        // No partitioned entity can exist, so this only shows that the check does not depend on that.
        await AssertError(EntityValidation.ValidateUpdate(off, on), "EnablePartitioning", BrokerErrorCode.InvalidArgument);
        await AssertError(EntityValidation.ValidateUpdate(topicOff, topicOn), "EnablePartitioning", BrokerErrorCode.InvalidArgument);
    }

    /// <summary>
    /// Recorded in test_mgmt_queue_update_invalid and its topic and subscription versions, in the tag
    /// python/servicebus/azure-servicebus_54b26ba299 of Azure/azure-sdk-assets.
    /// </summary>
    [Test]
    public async Task Recorded_texts_are_exact()
    {
        var tooLong = TimeSpan.FromDays(25);

        await AssertDetail(
            EntityValidation.ValidateUpdate(Queue with { LockDuration = tooLong }, Queue),
            "The supplied lock time exceeds the allowed maximum of '5' minutes. To know more visit https://aka.ms/sbResourceMgrExceptions. \r\nParameter name: LockDuration\r\nActual value was 25.00:00:00.");
        await AssertDetail(
            EntityValidation.ValidateUpdate(Topic with { DuplicateDetectionHistoryTimeWindow = tooLong }, Topic),
            "The value supplied must be between 00:00:20 and 7.00:00:00.\r\nParameter name: DuplicateDetectionHistoryTimeWindow\r\nActual value was 25.00:00:00.");
        await AssertDetail(
            EntityValidation.ValidateUpdate(Queue with { RequiresSession = true }, Queue with { RequiresSession = false }),
            "The value for the RequiresSession property of an existing Queue cannot be changed. To know more visit https://aka.ms/sbResourceMgrExceptions. . ");
    }

    /// <summary>
    /// From https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-resource-manager-exceptions.
    /// </summary>
    [Test]
    public async Task Documented_texts_are_exact()
    {
        await AssertDetail(
            EntityValidation.ValidateUpdate(Topic with { RequiresDuplicateDetection = true }, Topic),
            "The value for the 'requiresDuplicateDetection' property of an existing Queue(or Topic) can't be changed. ");
        await AssertDetail(
            EntityValidation.Validate(Queue with { MaxSizeInMegabytes = 16384 }),
            "The specified value 16384 is invalid. The property `MaxSizeInMegabytes` must be one of the following values: 1024;2048;3072;4096;5120. ");
        await AssertDetail(EntityValidation.Validate(new QueueDescription("a?b")), "'a?b'" + NotAllowedCharacters);
        await AssertDetail(EntityValidation.Validate(new SubscriptionDescription("t", "a/b")), "'a/b'" + NotAllowedCharacters);
        await AssertDetail(
            EntityValidation.ValidateUpdate(Queue with { EnablePartitioning = false }, Queue with { EnablePartitioning = true }),
            "Partitioning can't be changed for Queue/Topic.");
    }

    [Test]
    public async Task Other_texts_name_the_property_the_value_and_the_range()
    {
        await AssertDetail(
            EntityValidation.Validate(Queue with { MaxDeliveryCount = 0 }),
            "The value supplied must be between 1 and 2147483647.\r\nParameter name: MaxDeliveryCount\r\nActual value was 0.");
        await AssertDetail(
            EntityValidation.Validate(Queue with { Status = "On" }),
            "The value supplied must be one of the following values: Active;Disabled;SendDisabled;ReceiveDisabled.\r\nParameter name: Status\r\nActual value was On.");
        await AssertDetail(
            EntityValidation.Validate(Queue with { UserMetadata = new string('x', 1025) }),
            "The value supplied must have at most 1024 characters.\r\nParameter name: UserMetadata\r\nActual length was 1025.");
        await AssertDetail(
            EntityValidation.Validate(Queue with
            {
                Origin = EntityOrigin.Configuration, DuplicateDetectionHistoryTimeWindow = TimeSpan.FromSeconds(1),
            }),
            "The value supplied must be between 00:00:05 and 7.00:00:00.\r\nParameter name: DuplicateDetectionHistoryTimeWindow\r\nActual value was 00:00:01.");
    }

    [Test]
    public async Task All_errors_are_returned_with_the_name_first()
    {
        var errors = EntityValidation.Validate(new QueueDescription("a?")
        {
            LockDuration = TimeSpan.Zero,
            MaxDeliveryCount = 0,
            MaxSizeInMegabytes = 1,
            Status = "On",
        });

        await Assert.That(errors[0].Property).IsEqualTo("Name");
        await Assert.That(errors.Select(error => error.Property))
            .IsEquivalentTo(["Name", "LockDuration", "MaxDeliveryCount", "MaxSizeInMegabytes", "Status"]);
    }

    /// <summary>Checks each given description as a new entity and as a change.</summary>
    private static async Task AssertAll(
        bool isValid, string property, BrokerErrorCode code, QueueDescription? queue, TopicDescription? topic,
        SubscriptionDescription? subscription)
    {
        List<IReadOnlyList<EntityPropertyError>> results = [];
        if (queue is not null)
        {
            results.AddRange([EntityValidation.Validate(queue), EntityValidation.ValidateUpdate(queue, Queue)]);
        }

        if (topic is not null)
        {
            results.AddRange([EntityValidation.Validate(topic), EntityValidation.ValidateUpdate(topic, Topic)]);
        }

        if (subscription is not null)
        {
            results.AddRange(
                [EntityValidation.Validate(subscription), EntityValidation.ValidateUpdate(subscription, Subscription)]);
        }

        foreach (var errors in results)
        {
            if (isValid)
            {
                await Assert.That(errors).IsEmpty();
            }
            else
            {
                await AssertError(errors, property, code);
            }
        }
    }

    private static async Task AssertRule(RuleDescription rule, string property, BrokerErrorCode? expected)
    {
        var errors = EntityValidation.Validate(rule).Select(error => (error.Property, error.Error.Code));
        (string, BrokerErrorCode)[] all = expected is { } code ? [(property, code)] : [];
        await Assert.That(errors).IsEquivalentTo(all);
    }

    private static async Task AssertName(IReadOnlyList<EntityPropertyError> errors, BrokerErrorCode? code)
    {
        if (code is { } expected)
        {
            await AssertError(errors, "Name", expected);
        }
        else
        {
            await Assert.That(errors).IsEmpty();
        }
    }

    private static async Task AssertError(IReadOnlyList<EntityPropertyError> errors, string property, BrokerErrorCode code)
    {
        var error = Single(errors);

        await Assert.That(error.Property).IsEqualTo(property);
        await Assert.That(error.Error.Code).IsEqualTo(code);
        await Assert.That(error.Error.Detail).IsNotNullOrEmpty();
    }

    private static async Task AssertDetail(IReadOnlyList<EntityPropertyError> errors, string detail) =>
        await Assert.That(Single(errors).Error.Detail).IsEqualTo(detail);

    private static EntityPropertyError Single(IReadOnlyList<EntityPropertyError> errors) => errors.Single();

    private static TimeSpan Time(string value) => TimeSpan.Parse(value, System.Globalization.CultureInfo.InvariantCulture);
}
