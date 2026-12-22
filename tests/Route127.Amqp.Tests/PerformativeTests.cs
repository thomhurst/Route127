using System.Text;

namespace Route127.Amqp.Tests;

public class PerformativeTests
{
    private static byte[] Symbols => Bytes("e0 07 01 b3 00 00 00 01 61");

    private static byte[] Map => Bytes("c1 07 02 a3 01 6b a1 01 76");

    private static byte[] Error => Bytes("00 53 1d c0 12 03 a3 03 61 3a 62 a1 01 64 c1 07 02 a3 01 6b a1 01 76");

    public delegate void RecodeAction(byte[] encoded, ref AmqpWriter writer);

    /// <summary>
    /// Every composite type with a value in every field. The descriptors and field counts are those of the specification,
    /// and the bytes were put together by hand from its definitions.
    /// </summary>
    public static IEnumerable<Func<CompositeCase>> Cases()
    {
        yield return () => new(
            "amqp:open:list", 0x10, 10,
            "00 53 10 c0 41 0a a1 01 63 a1 01 68 70 00 04 00 00 60 1f ff 70 00 01 d4 c0 e0 07 01 b3 00 00 00 01 61 e0 07 01 b3 00 00 00 01 61 e0 07 01 b3 00 00 00 01 61 e0 07 01 b3 00 00 00 01 61 c1 07 02 a3 01 6b a1 01 76",
            static (ref w) => new AmqpOpen
            {
                ContainerId = "c"u8,
                Hostname = "h"u8,
                MaxFrameSize = 262144,
                ChannelMax = 8191,
                IdleTimeOut = 120000,
                OutgoingLocales = Symbols,
                IncomingLocales = Symbols,
                OfferedCapabilities = Symbols,
                DesiredCapabilities = Symbols,
                Properties = Map,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpOpen.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:begin:list", 0x11, 8,
            "00 53 11 c0 2d 08 60 00 05 52 01 70 00 01 00 00 52 02 70 00 03 ff ff e0 07 01 b3 00 00 00 01 61 e0 07 01 b3 00 00 00 01 61 c1 07 02 a3 01 6b a1 01 76",
            static (ref w) => new AmqpBegin
            {
                RemoteChannel = 5,
                NextOutgoingId = 1,
                IncomingWindow = 65536,
                OutgoingWindow = 2,
                HandleMax = 262143,
                OfferedCapabilities = Symbols,
                DesiredCapabilities = Symbols,
                Properties = Map,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpBegin.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:attach:list", 0x12, 14,
            "00 53 12 c0 42 0e a1 01 6e 52 03 41 50 01 50 01 00 53 28 45 00 53 29 45 c1 07 02 a3 01 6b a1 01 76 41 43 80 00 00 00 00 7f ff ff ff e0 07 01 b3 00 00 00 01 61 e0 07 01 b3 00 00 00 01 61 c1 07 02 a3 01 6b a1 01 76",
            static (ref w) => new AmqpAttach
            {
                Name = "n"u8,
                Handle = 3,
                IsReceiver = true,
                SenderSettleMode = AmqpSenderSettleMode.Settled,
                ReceiverSettleMode = AmqpReceiverSettleMode.Second,
                Source = Bytes("00 53 28 45"),
                Target = Bytes("00 53 29 45"),
                Unsettled = Map,
                IncompleteUnsettled = true,
                InitialDeliveryCount = 0,
                MaxMessageSize = int.MaxValue,
                OfferedCapabilities = Symbols,
                DesiredCapabilities = Symbols,
                Properties = Map,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpAttach.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:flow:list", 0x13, 11,
            "00 53 13 c0 1b 0b 52 01 52 02 52 03 52 04 52 05 43 52 07 52 08 41 42 c1 07 02 a3 01 6b a1 01 76",
            static (ref w) => new AmqpFlow
            {
                NextIncomingId = 1,
                IncomingWindow = 2,
                NextOutgoingId = 3,
                OutgoingWindow = 4,
                Handle = 5,
                DeliveryCount = 0,
                LinkCredit = 7,
                Available = 8,
                Drain = true,
                Echo = false,
                Properties = Map,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpFlow.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:transfer:list", 0x14, 11,
            "00 53 14 c0 14 0b 43 52 01 a0 02 aa bb 43 42 41 50 01 00 53 24 45 42 41 42",
            static (ref w) => new AmqpTransfer
            {
                Handle = 0,
                DeliveryId = 1,
                DeliveryTag = Bytes("aa bb"),
                MessageFormat = 0,
                Settled = false,
                More = true,
                ReceiverSettleMode = AmqpReceiverSettleMode.Second,
                State = AmqpAccepted.Encoded,
                Resume = false,
                Aborted = true,
                Batchable = false,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpTransfer.Decode(b, out _).WriteTo(ref w));
        yield return () => new(
            "amqp:disposition:list", 0x15, 6,
            "00 53 15 c0 0c 06 41 52 01 52 09 41 00 53 26 45 41",
            static (ref w) => new AmqpDisposition
            {
                IsReceiver = true,
                First = 1,
                Last = 9,
                Settled = true,
                State = AmqpReleased.Encoded,
                Batchable = true,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpDisposition.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:detach:list", 0x16, 3,
            "00 53 16 c0 1b 03 52 01 41 00 53 1d c0 12 03 a3 03 61 3a 62 a1 01 64 c1 07 02 a3 01 6b a1 01 76",
            static (ref w) => new AmqpDetach
            {
                Handle = 1,
                Closed = true,
                Error = Error,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpDetach.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:end:list", 0x17, 1,
            "00 53 17 c0 18 01 00 53 1d c0 12 03 a3 03 61 3a 62 a1 01 64 c1 07 02 a3 01 6b a1 01 76",
            static (ref w) => new AmqpEnd
            {
                Error = Error,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpEnd.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:close:list", 0x18, 1,
            "00 53 18 c0 18 01 00 53 1d c0 12 03 a3 03 61 3a 62 a1 01 64 c1 07 02 a3 01 6b a1 01 76",
            static (ref w) => new AmqpClose
            {
                Error = Error,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpClose.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:error:list", 0x1d, 3,
            "00 53 1d c0 12 03 a3 03 61 3a 62 a1 01 64 c1 07 02 a3 01 6b a1 01 76",
            static (ref w) => new AmqpError
            {
                Condition = "a:b"u8,
                Description = "d"u8,
                Info = Map,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpError.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:received:list", 0x23, 2,
            "00 53 23 c0 05 02 52 01 53 02",
            static (ref w) => new AmqpReceived
            {
                SectionNumber = 1,
                SectionOffset = 2,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpReceived.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:rejected:list", 0x25, 1,
            "00 53 25 c0 18 01 00 53 1d c0 12 03 a3 03 61 3a 62 a1 01 64 c1 07 02 a3 01 6b a1 01 76",
            static (ref w) => new AmqpRejected
            {
                Error = Error,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpRejected.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:modified:list", 0x27, 3,
            "00 53 27 c0 0c 03 41 42 c1 07 02 a3 01 6b a1 01 76",
            static (ref w) => new AmqpModified
            {
                DeliveryFailed = true,
                UndeliverableHere = false,
                MessageAnnotations = Map,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpModified.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:source:list", 0x28, 11,
            "00 53 28 c0 3e 0b a1 01 71 52 02 a3 05 6e 65 76 65 72 52 0a 41 c1 07 02 a3 01 6b a1 01 76 a3 04 6d 6f 76 65 c1 07 02 a3 01 6b a1 01 76 00 53 26 45 e0 07 01 b3 00 00 00 01 61 e0 07 01 b3 00 00 00 01 61",
            static (ref w) => new AmqpSource
            {
                Address = "q"u8,
                Durable = 2,
                ExpiryPolicy = "never"u8,
                Timeout = 10,
                Dynamic = true,
                DynamicNodeProperties = Map,
                DistributionMode = "move"u8,
                Filter = Map,
                DefaultOutcome = AmqpReleased.Encoded,
                Outcomes = Symbols,
                Capabilities = Symbols,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpSource.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:target:list", 0x29, 7,
            "00 53 29 c0 22 07 a1 01 71 52 02 a3 05 6e 65 76 65 72 52 0a 41 c1 07 02 a3 01 6b a1 01 76 e0 07 01 b3 00 00 00 01 61",
            static (ref w) => new AmqpTarget
            {
                Address = "q"u8,
                Durable = 2,
                ExpiryPolicy = "never"u8,
                Timeout = 10,
                Dynamic = true,
                DynamicNodeProperties = Map,
                Capabilities = Symbols,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpTarget.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:coordinator:list", 0x30, 1,
            "00 53 30 c0 0a 01 e0 07 01 b3 00 00 00 01 61",
            static (ref w) => new AmqpCoordinator
            {
                Capabilities = Symbols,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpCoordinator.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:declare:list", 0x31, 1,
            "00 53 31 c0 04 01 a0 01 07",
            static (ref w) => new AmqpDeclare
            {
                GlobalId = Bytes("a0 01 07"),
            }.WriteTo(ref w),
            static (b, ref w) => AmqpDeclare.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:discharge:list", 0x32, 2,
            "00 53 32 c0 05 02 a0 01 07 42",
            static (ref w) => new AmqpDischarge
            {
                TransactionId = Bytes("07"),
                Fail = false,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpDischarge.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:declared:list", 0x33, 1,
            "00 53 33 c0 04 01 a0 01 07",
            static (ref w) => new AmqpDeclared
            {
                TransactionId = Bytes("07"),
            }.WriteTo(ref w),
            static (b, ref w) => AmqpDeclared.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:transactional-state:list", 0x34, 2,
            "00 53 34 c0 08 02 a0 01 07 00 53 24 45",
            static (ref w) => new AmqpTransactionalState
            {
                TransactionId = Bytes("07"),
                Outcome = AmqpAccepted.Encoded,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpTransactionalState.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:sasl-mechanisms:list", 0x40, 1,
            "00 53 40 c0 0a 01 e0 07 01 b3 00 00 00 01 61",
            static (ref w) => new SaslMechanisms
            {
                Mechanisms = Symbols,
            }.WriteTo(ref w),
            static (b, ref w) => SaslMechanisms.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:sasl-init:list", 0x41, 3,
            "00 53 41 c0 0f 03 a3 05 50 4c 41 49 4e a0 02 00 61 a1 01 68",
            static (ref w) => new SaslInit
            {
                Mechanism = "PLAIN"u8,
                InitialResponse = "\0a"u8,
                Hostname = "h"u8,
            }.WriteTo(ref w),
            static (b, ref w) => SaslInit.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:sasl-challenge:list", 0x42, 1,
            "00 53 42 c0 04 01 a0 01 07",
            static (ref w) => new SaslChallenge
            {
                Challenge = Bytes("07"),
            }.WriteTo(ref w),
            static (b, ref w) => SaslChallenge.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:sasl-response:list", 0x43, 1,
            "00 53 43 c0 04 01 a0 01 07",
            static (ref w) => new SaslResponse
            {
                Response = Bytes("07"),
            }.WriteTo(ref w),
            static (b, ref w) => SaslResponse.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:sasl-outcome:list", 0x44, 2,
            "00 53 44 c0 06 02 50 01 a0 01 07",
            static (ref w) => new SaslOutcome
            {
                Code = 1,
                AdditionalData = Bytes("07"),
            }.WriteTo(ref w),
            static (b, ref w) => SaslOutcome.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:header:list", 0x70, 5,
            "00 53 70 c0 0c 05 41 50 05 70 00 01 00 00 41 52 03",
            static (ref w) => new AmqpMessageHeader
            {
                Durable = true,
                Priority = 5,
                TimeToLive = 65536,
                FirstAcquirer = true,
                DeliveryCount = 3,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpMessageHeader.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:properties:list", 0x73, 13,
            "00 53 73 c0 32 0d a1 01 6d a0 01 75 a1 01 74 a1 01 73 a1 01 72 53 07 a3 01 63 a3 01 65 83 00 00 01 1d 59 8d 1e a0 83 00 00 00 00 00 00 00 01 a1 01 67 52 09 a1 01 68",
            static (ref w) => new AmqpMessageProperties
            {
                MessageId = Bytes("a1 01 6d"),
                UserId = "u"u8,
                To = "t"u8,
                Subject = "s"u8,
                ReplyTo = "r"u8,
                CorrelationId = Bytes("53 07"),
                ContentType = "c"u8,
                ContentEncoding = "e"u8,
                AbsoluteExpiryTime = 1225568100000,
                CreationTime = 1,
                GroupId = "g"u8,
                GroupSequence = 9,
                ReplyToGroupId = "h"u8,
            }.WriteTo(ref w),
            static (b, ref w) => AmqpMessageProperties.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:accepted:list", 0x24, 0,
            "00 53 24 45",
            static (ref w) => default(AmqpAccepted).WriteTo(ref w),
            static (b, ref w) => AmqpAccepted.Decode(b).WriteTo(ref w));
        yield return () => new(
            "amqp:released:list", 0x26, 0,
            "00 53 26 45",
            static (ref w) => default(AmqpReleased).WriteTo(ref w),
            static (b, ref w) => AmqpReleased.Decode(b).WriteTo(ref w));
    }

    [Test]
    [MethodDataSource(nameof(Cases))]
    public async Task Writes_the_expected_bytes(CompositeCase testCase)
    {
        await Assert.That(Wire.Write(testCase.Write)).IsEqualTo(testCase.Expected);
    }

    [Test]
    [MethodDataSource(nameof(Cases))]
    public async Task Writes_the_short_numeric_descriptor_and_every_field(CompositeCase testCase)
    {
        // Python reads the code at byte 2 and the constructor at byte 3, and older versions need every field.
        var bytes = Wire.Bytes(Wire.Write(testCase.Write));
        await Assert.That(bytes[0]).IsEqualTo((byte)0x00);
        await Assert.That(bytes[1]).IsEqualTo((byte)0x53);
        await Assert.That(bytes[2]).IsEqualTo(testCase.Code);
        if (testCase.FieldCount > 0)
        {
            await Assert.That(bytes[3]).IsEqualTo((byte)0xc0);
            await Assert.That((int)bytes[5]).IsEqualTo(testCase.FieldCount);
        }
    }

    [Test]
    [MethodDataSource(nameof(Cases))]
    public async Task Reads_every_field(CompositeCase testCase)
    {
        await Assert.That(Recode(testCase, Wire.Bytes(testCase.Expected))).IsEqualTo(testCase.Expected);
        await Assert.That(AmqpDescriptor.Peek(Wire.Bytes(testCase.Expected)).Code).IsEqualTo((ulong)testCase.Code);
    }

    [Test]
    [MethodDataSource(nameof(Cases))]
    public async Task Reads_the_symbolic_descriptor(CompositeCase testCase)
    {
        byte[] symbolic =
        [
            0x00, 0xa3, (byte)testCase.Symbol.Length, .. Encoding.ASCII.GetBytes(testCase.Symbol),
            .. Wire.Bytes(testCase.Expected).AsSpan(3),
        ];
        await Assert.That(Recode(testCase, symbolic)).IsEqualTo(testCase.Expected);
    }

    [Test]
    [MethodDataSource(nameof(Cases))]
    public async Task Reads_a_long_descriptor_and_a_long_list(CompositeCase testCase)
    {
        var expected = Wire.Bytes(testCase.Expected);
        var fields = testCase.FieldCount == 0 ? [] : expected.AsSpan(6);
        byte[] wide =
        [
            0x00, 0x80, 0, 0, 0, 0, 0, 0, 0, testCase.Code, .. Wire.Container(0xd0, (uint)testCase.FieldCount, fields),
        ];
        await Assert.That(Recode(testCase, wide)).IsEqualTo(testCase.Expected);
    }

    [Test]
    [MethodDataSource(nameof(Cases))]
    public async Task Refuses_every_truncated_form(CompositeCase testCase)
    {
        var bytes = Wire.Bytes(testCase.Expected);
        for (var length = 0; length < bytes.Length; length++)
        {
            await Assert.That(() => Recode(testCase, bytes[..length])).Throws<AmqpDecodeException>();
        }
    }

    [Test]
    [MethodDataSource(nameof(Cases))]
    public async Task Refuses_more_fields_than_the_type_has(CompositeCase testCase)
    {
        var nulls = Enumerable.Repeat((byte)0x40, testCase.FieldCount + 1).ToArray();
        byte[] bytes = [0x00, 0x53, testCase.Code, .. Wire.Container(0xd0, (uint)nulls.Length, nulls)];
        await Assert.That(() => Recode(testCase, bytes)).Throws<AmqpDecodeException>()
            .WithMessage("A composite type has too many fields.");
    }

    [Test]
    [MethodDataSource(nameof(Cases))]
    public async Task Refuses_another_descriptor(CompositeCase testCase)
    {
        var bytes = Wire.Bytes(testCase.Expected);
        bytes[2] = 0x7f;
        await Assert.That(() => Recode(testCase, bytes)).Throws<AmqpDecodeException>().WithMessage("Unexpected descriptor.");
    }

    // Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
    //   sdk/servicebus/azure-servicebus/tests/unittests/test_pyamqp_decode.py
    //   (test_short_open_materializes_non_null_field_defaults, test_open_with_explicit_null_field_uses_default,
    //   test_short_transfer_pads_fields_and_preserves_payload)
    // Copyright (c) Microsoft Corporation. Licensed under the MIT License.
    [Test]
    [Arguments("00 53 10 c0 04 01 a1 01 78", 65535)]
    [Arguments("00 53 10 c0 08 04 a1 01 78 40 40 52 64", 100)]
    [Arguments("00 53 10 c0 0d 0a a1 01 78 40 40 40 40 40 40 40 40 40", 65535)]
    public async Task A_short_or_null_field_of_open_has_its_default(string hex, int channelMax)
    {
        var open = AmqpOpen.Decode(Wire.Bytes(hex));
        var maxFrameSize = open.MaxFrameSize;
        var actualChannelMax = (int)open.ChannelMax;
        var isNull = !open.Hostname.HasValue && open.IdleTimeOut is null && open.OutgoingLocales.IsEmpty && open.Properties.IsEmpty;

        await Assert.That(maxFrameSize).IsEqualTo(uint.MaxValue);
        await Assert.That(actualChannelMax).IsEqualTo(channelMax);
        await Assert.That(isNull).IsTrue();
    }

    [Test]
    public async Task A_short_transfer_has_its_defaults_and_its_payload()
    {
        var transfer = AmqpTransfer.Decode(Wire.Bytes("00 53 14 c0 03 01 52 00 de ad"), out var payload);
        var actualPayload = Wire.Hex(payload);
        var hasDefaults = transfer is
        {
            Handle: 0, DeliveryId: null, DeliveryTag.HasValue: false, MessageFormat: null, Settled: null, More: false,
            ReceiverSettleMode: null, State.IsEmpty: true, Resume: false, Aborted: false, Batchable: false,
        };

        await Assert.That(actualPayload).IsEqualTo("de ad");
        await Assert.That(hasDefaults).IsTrue();
    }

    [Test]
    public async Task Short_lists_have_the_defaults_of_the_specification()
    {
        await Assert.That(Write(static (ref w) => AmqpAttach.Decode(Bytes("00 53 12 c0 05 03 a1 00 43 42")).WriteTo(ref w)))
            .IsEqualTo("00 53 12 c0 12 0e a1 00 43 42 50 02 50 00 40 40 40 42 40 40 40 40 40");
        await Assert.That(Write(static (ref w) => AmqpBegin.Decode(Bytes("00 53 11 c0 05 04 40 43 43 43")).WriteTo(ref w)))
            .IsEqualTo("00 53 11 c0 0d 08 40 43 43 43 70 ff ff ff ff 40 40 40");
        await Assert.That(Write(static (ref w) => AmqpFlow.Decode(Bytes("00 53 13 c0 05 04 40 43 43 43")).WriteTo(ref w)))
            .IsEqualTo("00 53 13 c0 0c 0b 40 43 43 43 40 40 40 40 42 42 40");
        await Assert.That(Write(static (ref w) => AmqpDisposition.Decode(Bytes("00 53 15 c0 03 02 41 43")).WriteTo(ref w)))
            .IsEqualTo("00 53 15 c0 07 06 41 43 40 42 40 42");
        await Assert.That(Write(static (ref w) => AmqpDetach.Decode(Bytes("00 53 16 c0 02 01 43")).WriteTo(ref w)))
            .IsEqualTo("00 53 16 c0 04 03 43 42 40");
        await Assert.That(Write(static (ref w) => AmqpSource.Decode(Bytes("00 53 28 45")).WriteTo(ref w)))
            .IsEqualTo("00 53 28 c0 18 0b 40 43 a3 0b 73 65 73 73 69 6f 6e 2d 65 6e 64 43 42 40 40 40 40 40 40");
        await Assert.That(Write(static (ref w) => AmqpMessageHeader.Decode(Bytes("00 53 70 45")).WriteTo(ref w)))
            .IsEqualTo("00 53 70 c0 07 05 42 50 04 40 42 43");
    }

    [Test]
    public async Task A_new_instance_has_the_defaults_of_the_specification()
    {
        await Assert.That(Write(static (ref w) => new AmqpMessageHeader().WriteTo(ref w))).IsEqualTo("00 53 70 c0 07 05 42 50 04 40 42 43");
        await Assert.That(new AmqpOpen().MaxFrameSize).IsEqualTo(uint.MaxValue);
        await Assert.That((int)new AmqpAttach().SenderSettleMode).IsEqualTo((int)AmqpSenderSettleMode.Mixed);
    }

    [Test]
    [Arguments("00 53 14 45")]
    [Arguments("00 53 14 c0 02 01 40")]
    public async Task Refuses_a_missing_mandatory_field(string hex)
    {
        await Assert.That(() => { AmqpTransfer.Decode(Wire.Bytes(hex), out _); }).Throws<AmqpDecodeException>()
            .WithMessage("A mandatory field is missing.");
    }

    [Test]
    [Arguments("00 53 40 45")] // left out
    [Arguments("00 53 40 c0 02 01 40")] // null
    [Arguments("00 53 40 c0 04 01 e0 01 00")] // an empty array, without and with a constructor
    [Arguments("00 53 40 c0 05 01 e0 02 00 b3")]
    public async Task Refuses_a_mechanism_list_without_a_mechanism(string hex)
    {
        // "It is invalid for this list to be null or empty" (part 5, section 5.3.3.1).
        await Assert.That(() => { SaslMechanisms.Decode(Wire.Bytes(hex)); }).Throws<AmqpDecodeException>()
            .WithMessage("A mandatory field is missing.");
    }

    [Test]
    public async Task Accepts_any_integer_type_in_a_field()
    {
        // JavaScript sends zero and negative numbers as signed types.
        var flow = AmqpFlow.Decode(Wire.Bytes("00 53 13 c0 1a 07 54 00 71 00 00 08 00 55 01 53 05 60 00 02 50 03 80 00 00 00 00 00 00 00 09"));
        var values = $"{flow.NextIncomingId} {flow.IncomingWindow} {flow.NextOutgoingId} {flow.OutgoingWindow} {flow.Handle} {flow.DeliveryCount} {flow.LinkCredit}";
        await Assert.That(values).IsEqualTo("0 2048 1 5 2 3 9");
    }

    [Test]
    public async Task Tells_an_empty_delivery_tag_from_none()
    {
        await Assert.That(AmqpTransfer.Decode(Wire.Bytes("00 53 14 c0 05 03 43 43 a0 00"), out _).DeliveryTag.HasValue).IsTrue();
        await Assert.That(AmqpTransfer.Decode(Wire.Bytes("00 53 14 c0 04 03 43 43 40"), out _).DeliveryTag.HasValue).IsFalse();
    }

    [Test]
    [Arguments("00 53 12 c0 07 04 a1 00 43 42 50 03")] // an unknown sender settle mode
    [Arguments("00 53 12 c0 08 05 a1 00 43 42 40 50 02")] // an unknown receiver settle mode
    [Arguments("00 53 12 c0 07 06 a1 00 43 42 40 40")] // fewer fields than the count says
    [Arguments("00 53 12 c0 09 06 a1 00 43 42 40 40 54 01")] // a source that is not a described value
    [Arguments("00 53 12 c0 0a 06 a1 00 43 42 40 40 00 40 45")] // a source with a descriptor of another type
    [Arguments("00 53 12 c0 0a 08 a1 00 43 42 40 40 40 40 45")] // an unsettled map that is a list
    public async Task Refuses_a_field_with_an_invalid_value(string hex)
    {
        await Assert.That(() => { AmqpAttach.Decode(Wire.Bytes(hex)); }).Throws<AmqpDecodeException>();
    }

    [Test]
    public async Task Checks_the_fields_that_stay_encoded()
    {
        // The properties hold a string that is not UTF-8, two levels down.
        var hex = "00 53 18 c0 0f 01 00 53 1d c0 09 03 a3 01 61 40 c1 05 02 40 a1 01 ff";
        await Assert.That(() => { AmqpClose.Decode(Wire.Bytes(hex)); }).Throws<AmqpDecodeException>();
        await Assert.That(() => { SaslMechanisms.Decode(Wire.Bytes("00 53 40 c0 06 01 e0 03 01 54 01")); }).Throws<AmqpDecodeException>();
    }

    [Test]
    public async Task Refuses_bytes_after_a_performative_other_than_transfer()
    {
        await Assert.That(() => { AmqpEnd.Decode(Wire.Bytes("00 53 17 45 40")); }).Throws<AmqpDecodeException>()
            .WithMessage("Unexpected bytes after the value.");
    }

    [Test]
    public async Task Reads_one_symbol_where_several_are_allowed_and_writes_an_array()
    {
        // The Python SDK indexes into the mechanism list, so it must be an array.
        await Assert.That(Write(static (ref w) => SaslMechanisms.Decode(Bytes("00 53 40 c0 04 01 a3 01 61")).WriteTo(ref w)))
            .IsEqualTo("00 53 40 c0 0a 01 e0 07 01 b3 00 00 00 01 61");
    }

    [Test]
    public async Task Writes_an_encoded_null_where_several_symbols_are_allowed()
    {
        await Assert.That(Write(static (ref w) => new AmqpOpen { ContainerId = "c"u8, OfferedCapabilities = Bytes("40") }.WriteTo(ref w)))
            .IsEqualTo(Write(static (ref w) => new AmqpOpen { ContainerId = "c"u8 }.WriteTo(ref w)));
    }

    [Test]
    public async Task Writes_an_error_from_text()
    {
        await Assert.That(Write(static (ref w) => AmqpError.Write(ref w, "a:b", "d", Map))).IsEqualTo(Wire.Hex(Error));
        await Assert.That(Write(static (ref w) => AmqpError.Write(ref w, "a:b", null))).IsEqualTo("00 53 1d c0 08 03 a3 03 61 3a 62 40 40");
    }

    [Test]
    public async Task The_encoded_constants_are_valid()
    {
        await Assert.That(Write(static (ref w) => default(AmqpAccepted).WriteTo(ref w))).IsEqualTo(Wire.Hex(AmqpAccepted.Encoded));
        await Assert.That(Write(static (ref w) => default(AmqpReleased).WriteTo(ref w))).IsEqualTo(Wire.Hex(AmqpReleased.Encoded));
        await Assert.That(Write(static (ref w) => AmqpSource.WriteWithFilter(ref w, default, default))).IsEqualTo(Wire.Hex(AmqpSource.EncodedNulls));
        await Assert.That(AmqpTarget.Decode(AmqpTarget.EncodedNulls).Address.HasValue).IsFalse();
        await Assert.That(AmqpSource.Decode(AmqpSource.EncodedNulls).Address.HasValue).IsFalse();
    }

    [Test]
    public async Task Replaces_only_the_filter_of_a_source()
    {
        // A short source in unusual forms, which must be kept: a long string and a uint of four bytes.
        const string source = "00 53 28 c0 0c 02 b1 00 00 00 01 71 70 00 00 00 01";
        await Assert.That(Write(static (ref w) => AmqpSource.WriteWithFilter(ref w, Bytes(source), Map)))
            .IsEqualTo("00 53 28 c0 1d 0b b1 00 00 00 01 71 70 00 00 00 01 40 40 40 40 40 c1 07 02 a3 01 6b a1 01 76 40 40 40");

        var full = Cases().Select(create => create()).Single(c => c.Code == 0x28).Expected;
        await Assert.That(Write((ref w) => AmqpSource.WriteWithFilter(ref w, Bytes(full), Map))).IsEqualTo(full);
        await Assert.That(Write((ref w) => AmqpSource.WriteWithFilter(ref w, Bytes(full), default)))
            .IsEqualTo(Write((ref w) =>
            {
                var original = AmqpSource.Decode(Bytes(full));
                new AmqpSource
                {
                    Address = original.Address,
                    Durable = original.Durable,
                    ExpiryPolicy = original.ExpiryPolicy,
                    Timeout = original.Timeout,
                    Dynamic = original.Dynamic,
                    DynamicNodeProperties = original.DynamicNodeProperties,
                    DistributionMode = original.DistributionMode,
                    DefaultOutcome = original.DefaultOutcome,
                    Outcomes = original.Outcomes,
                    Capabilities = original.Capabilities,
                }.WriteTo(ref w);
            }));
    }

    [Test]
    public async Task Writes_annotation_keys_as_symbols_and_application_property_keys_as_strings()
    {
        await Assert.That(Write(static (ref w) =>
        {
            w.WriteDescriptor(AmqpDescriptor.MessageAnnotations);
            var map = w.BeginMap();
            w.WriteSymbol("x-opt"u8);
            w.WriteInt64(1);
            w.EndMap(map, 1);
        })).IsEqualTo("00 53 72 c1 0a 02 a3 05 78 2d 6f 70 74 55 01");
        await Assert.That(Write(static (ref w) =>
        {
            w.WriteDescriptor(AmqpDescriptor.ApplicationProperties);
            var map = w.BeginMap();
            w.WriteString("k");
            w.WriteInt64(1);
            w.EndMap(map, 1);
        })).IsEqualTo("00 53 74 c1 06 02 a1 01 6b 55 01");
    }

    private static byte[] Bytes(string hex) => Wire.Bytes(hex);

    private static string Write(Wire.WriteAction write) => Wire.Write(write);

    private static string Recode(CompositeCase testCase, byte[] encoded) =>
        Wire.Write((ref w) => testCase.Recode(encoded, ref w));

    public sealed record CompositeCase(
        string Symbol,
        byte Code,
        int FieldCount,
        string Expected,
        Wire.WriteAction Write,
        RecodeAction Recode)
    {
        public override string ToString() => Symbol;
    }
}
