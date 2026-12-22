using Amqp;
using Amqp.Framing;
using Amqp.Types;
using Encoder = Amqp.Types.Encoder;

namespace Route127.Amqp.Tests;

/// <summary>Checks the codec against an independent implementation, in both directions.</summary>
public class AmqpNetLiteTests
{
    private static readonly Guid Id = new("f275ea5e-0c57-4ad7-b11a-b20c563d3b71");

    static AmqpNetLiteTests()
    {
        // The library learns its composite types when the first of them is created. Until then it returns plain values.
        _ = new Open();
    }

    [Test]
    public async Task It_reads_the_primitives_that_we_write()
    {
        var bytes = Wire.Bytes(Wire.Write(static (ref w) =>
        {
            var list = w.BeginList();
            w.WriteNull();
            w.WriteBoolean(true);
            w.WriteUByte(1);
            w.WriteUInt16(2);
            w.WriteUInt32(3);
            w.WriteUInt32(300);
            w.WriteUInt64(4);
            w.WriteUInt64(ulong.MaxValue);
            w.WriteSByte(-5);
            w.WriteInt16(-6);
            w.WriteInt32(-7);
            w.WriteInt32(70000);
            w.WriteInt64(-8);
            w.WriteInt64(long.MinValue);
            w.WriteSingle(1.5f);
            w.WriteDouble(2.5);
            w.WriteChar(new System.Text.Rune('c'));
            w.WriteTimestamp(1225568100000);
            w.WriteGuid(Id);
            w.WriteBinary([1, 2]);
            w.WriteString("é");
            w.WriteSymbol("s");
            w.EndList(list, 22);
        }));

        var values = (List)Encoder.ReadObject(new ByteBuffer(bytes, 0, bytes.Length, bytes.Length));
        object?[] expected =
        [
            null, true, (byte)1, (ushort)2, 3u, 300u, 4ul, ulong.MaxValue, (sbyte)-5, (short)-6, -7, 70000, -8L, long.MinValue, 1.5f,
            2.5, 'c', new DateTime(2008, 11, 1, 19, 35, 0, DateTimeKind.Utc), Id,
        ];
        for (var i = 0; i < expected.Length; i++)
        {
            await Assert.That((object?)values[i]).IsEqualTo(expected[i]);
        }

        await Assert.That(Wire.Hex((byte[])values[19]!)).IsEqualTo("01 02");
        await Assert.That(values[20]).IsEqualTo("é");
        await Assert.That(((Symbol)values[21]!).ToString()).IsEqualTo("s");
    }

    [Test]
    public async Task We_read_the_values_that_it_writes()
    {
        var buffer = new ByteBuffer(1024, true);
        Encoder.WriteObject(buffer, new List
        {
            true, (byte)1, (ushort)2, 0u, 300u, 4ul, (sbyte)-5, (short)-6, -7, 70000, -8L, 1.5f, 2.5, 'c',
            new DateTime(2008, 11, 1, 19, 35, 0, DateTimeKind.Utc), Id, "é", new Symbol("s"),
        });
        Encoder.WriteObject(buffer, new Map { ["k"] = 1, [new Symbol("n")] = new List { "x" } });
        Encoder.WriteObject(buffer, new[] { 1, 2, 3 });
        Encoder.WriteObject(buffer, new[] { "a", new string('b', 300) });
        Encoder.WriteObject(buffer, new[] { Id });

        object?[] list = [];
        object?[] map = [];
        object?[] integers = [];
        object?[] strings = [];
        object?[] ids = [];
        var error = Wire.GetError(ToArray(buffer), (ref reader) =>
        {
            list = (object?[])Wire.ReadObject(ref reader)!;
            map = (object?[])Wire.ReadObject(ref reader)!;
            integers = (object?[])Wire.ReadObject(ref reader)!;
            strings = (object?[])Wire.ReadObject(ref reader)!;
            ids = (object?[])Wire.ReadObject(ref reader)!;
        });

        await Assert.That(error).IsNull();
        object?[] expected =
        [
            true, (byte)1, (ushort)2, 0u, 300u, 4ul, (sbyte)-5, (short)-6, -7, 70000, -8L, 1.5f, 2.5, new System.Text.Rune('c'),
            new DateTime(2008, 11, 1, 19, 35, 0, DateTimeKind.Utc), Id, "é", "s",
        ];
        for (var i = 0; i < expected.Length; i++)
        {
            await Assert.That(list[i]).IsEqualTo(expected[i]);
        }

        await Assert.That(map.Length).IsEqualTo(4);
        await Assert.That(string.Join(',', integers)).IsEqualTo("1,2,3");
        await Assert.That(strings[1]).IsEqualTo(new string('b', 300));
        await Assert.That(ids[0]).IsEqualTo(Id);
    }

    [Test]
    public async Task It_reads_the_arrays_that_we_write()
    {
        await Assert.That(string.Join(',', (int[])ReadTheirs(static (ref w) => w.WriteInt32Array([1, -2])))).IsEqualTo("1,-2");
        await Assert.That(string.Join(',', (long[])ReadTheirs(static (ref w) => w.WriteInt64Array([1, -2])))).IsEqualTo("1,-2");
        await Assert.That(((DateTime[])ReadTheirs(static (ref w) => w.WriteTimestampArray([0])))[0]).IsEqualTo(DateTime.UnixEpoch);
        await Assert.That(((Guid[])ReadTheirs(static (ref w) => w.WriteGuidArray([Id])))[0]).IsEqualTo(Id);
        await Assert.That(string.Join(',', (string[])ReadTheirs(static (ref w) => w.WriteStringArray("a", "é")))).IsEqualTo("a,é");
        await Assert.That(string.Join<Symbol>(',', (Symbol[])ReadTheirs(static (ref w) => w.WriteSymbolArray("a", "b")))).IsEqualTo("a,b");
        await Assert.That(((long[])ReadTheirs(static (ref w) => w.WriteInt64Array([]))).Length).IsEqualTo(0);
    }

    [Test]
    public async Task It_reads_every_composite_type_that_we_write()
    {
        foreach (var testCase in PerformativeTests.Cases().Select(create => create()))
        {
            var bytes = Wire.Bytes(testCase.Expected);
            var decoded = (Described)Encoder.ReadObject(new ByteBuffer(bytes, 0, bytes.Length, bytes.Length));

            // It decodes a type that it does not know as a DescribedValue.
            await Assert.That(decoded).IsNotTypeOf<DescribedValue>();
        }
    }

    [Test]
    public async Task It_reads_the_fields_that_we_write()
    {
        var open = (Open)ReadTheirs(static (ref w) => new AmqpOpen
        {
            ContainerId = "c"u8, Hostname = "h"u8, MaxFrameSize = 262144, ChannelMax = 8191, IdleTimeOut = 120000,
        }.WriteTo(ref w));
        await Assert.That($"{open.ContainerId} {open.HostName} {open.MaxFrameSize} {open.ChannelMax} {open.IdleTimeOut}")
            .IsEqualTo("c h 262144 8191 120000");

        var attach = (Attach)ReadTheirs(static (ref w) => new AmqpAttach
        {
            Name = "n"u8,
            Handle = 3,
            IsReceiver = true,
            SenderSettleMode = AmqpSenderSettleMode.Settled,
            Source = Wire.Bytes("00 53 28 c0 04 01 a1 01 71"),
            Target = AmqpTarget.EncodedNulls,
            InitialDeliveryCount = 0,
            MaxMessageSize = 1000,
        }.WriteTo(ref w));
        await Assert.That($"{attach.LinkName} {attach.Handle} {attach.Role} {attach.SndSettleMode} {attach.RcvSettleMode} {((Source)attach.Source).Address} {attach.InitialDeliveryCount} {attach.MaxMessageSize}")
            .IsEqualTo("n 3 True Settled First q 0 1000");

        var transfer = (Transfer)ReadTheirs(static (ref w) => new AmqpTransfer
        {
            Handle = 1, DeliveryId = 2, DeliveryTag = "t"u8, MessageFormat = 0, Settled = false, More = true, State = AmqpAccepted.Encoded,
        }.WriteTo(ref w));
        await Assert.That($"{transfer.Handle} {transfer.DeliveryId} {transfer.DeliveryTag.Length} {transfer.Settled} {transfer.More} {transfer.State is Accepted} {transfer.Aborted}")
            .IsEqualTo("1 2 1 False True True False");

        var disposition = (Dispose)ReadTheirs(static (ref w) => new AmqpDisposition
        {
            IsReceiver = true, First = 1, Last = 2, Settled = true, State = Wire.Bytes("00 53 25 c0 0b 01 00 53 1d c0 05 01 a3 02 61 62"),
        }.WriteTo(ref w));
        await Assert.That($"{disposition.Role} {disposition.First} {disposition.Last} {disposition.Settled} {((Rejected)disposition.State).Error.Condition}")
            .IsEqualTo("True 1 2 True ab");
    }

    [Test]
    public async Task We_read_the_performatives_that_it_writes()
    {
        var flowBytes = WriteTheirs(new Flow { NextIncomingId = 1, IncomingWindow = 2, NextOutgoingId = 3, OutgoingWindow = 4, Handle = 5, DeliveryCount = 6, LinkCredit = 7, Drain = true });
        var flow = AmqpFlow.Decode(flowBytes);
        var flowText = $"{flow.NextIncomingId} {flow.IncomingWindow} {flow.NextOutgoingId} {flow.OutgoingWindow} {flow.Handle} {flow.DeliveryCount} {flow.LinkCredit} {flow.Drain} {flow.Echo}";
        await Assert.That(flowText).IsEqualTo("1 2 3 4 5 6 7 True False");

        var attachBytes = WriteTheirs(new Attach
        {
            LinkName = "n",
            Handle = 1,
            Role = false,
            Source = new Source { Address = "s", Outcomes = [new Symbol("amqp:accepted:list"), new Symbol("amqp:rejected:list")] },
            Target = new Target { Address = "q" },
            Properties = new Fields { [new Symbol("k")] = 5u },
        });
        var attach = AmqpAttach.Decode(attachBytes);
        var outcomes = 0;
        foreach (var _ in new AmqpSymbolReader(AmqpSource.Decode(attach.Source).Outcomes))
        {
            outcomes++;
        }

        var attachText = System.Text.Encoding.UTF8.GetString(attach.Name) + System.Text.Encoding.UTF8.GetString(AmqpTarget.Decode(attach.Target).Address.Value)
            + (AmqpMapReader.TryFind(attach.Properties, "k"u8, out var property) ? new AmqpReader(property).ReadUInt32() : 0);
        await Assert.That(attachText).IsEqualTo("nq5");
        await Assert.That(outcomes).IsEqualTo(2);

        var dispositionBytes = WriteTheirs(new Dispose { Role = true, First = 4, Settled = true, State = new Modified { DeliveryFailed = true } });
        var modified = AmqpModified.Decode(AmqpDisposition.Decode(dispositionBytes).State);
        var hasFailed = modified.DeliveryFailed == true && modified.UndeliverableHere is not true;
        await Assert.That(hasFailed).IsTrue();
    }

    [Test]
    public async Task We_scan_a_message_that_it_writes()
    {
        using var message = new Message("body")
        {
            Header = new Header { Durable = true, DeliveryCount = 2 },
            MessageAnnotations = new MessageAnnotations { [new Symbol("x-opt-partition-key")] = "p" },
            Properties = new Properties { MessageId = "id", GroupId = "g" },
            ApplicationProperties = new ApplicationProperties { ["a"] = 1 },
        };
        var bytes = ToArray(message.Encode());
        var layout = SectionScanner.Scan(bytes);

        var header = AmqpMessageHeader.Decode(layout.Header.Slice(bytes));
        var deliveryCount = header.DeliveryCount;
        var properties = AmqpMessageProperties.Decode(layout.Properties.Slice(bytes));
        var ids = new AmqpReader(properties.MessageId).ReadString() + System.Text.Encoding.UTF8.GetString(properties.GroupId.Value);

        await Assert.That(layout.IsInOrder).IsTrue();
        await Assert.That(layout.BodyKind).IsEqualTo(AmqpBodyKind.Value);
        await Assert.That(deliveryCount).IsEqualTo(2u);
        await Assert.That(ids).IsEqualTo("idg");
    }

    private static object ReadTheirs(Wire.WriteAction write)
    {
        var bytes = Wire.Bytes(Wire.Write(write));
        return Encoder.ReadObject(new ByteBuffer(bytes, 0, bytes.Length, bytes.Length));
    }

    private static byte[] WriteTheirs(Described value)
    {
        var buffer = new ByteBuffer(256, true);
        value.Encode(buffer);
        return ToArray(buffer);
    }

    private static byte[] ToArray(ByteBuffer buffer) => buffer.Buffer.AsSpan(buffer.Offset, buffer.Length).ToArray();
}
