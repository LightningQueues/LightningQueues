using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Text;

namespace LightningQueues.Serialization;

public class MessageSerializer : IMessageSerializer
{
    private readonly ConcurrentDictionary<string, string> _commonStrings = new(StringComparer.Ordinal);
    private const int MaxCacheSize = 1000; // Prevent cache from growing too large

    // Thread-local pooling for PooledBufferWriter instances to avoid contention
    [ThreadStatic]
    private static PooledBufferWriter? _tlsWriter;

    private static PooledBufferWriter RentWriter()
    {
        var writer = _tlsWriter;
        if (writer is not null)
        {
            _tlsWriter = null;
            writer.Clear();
            return writer;
        }
        return new PooledBufferWriter(256);
    }

    private static void ReturnWriter(PooledBufferWriter writer)
    {
        if (_tlsWriter is null)
        {
            writer.Clear();
            _tlsWriter = writer;
        }
        else
        {
            writer.Dispose();
        }
    }

    public ReadOnlyMemory<byte> ToMemory(List<Message> messages)
    {
        var writer = RentWriter();
        try
        {
            WriteMessages(writer, messages);
            // Return an owned copy so async callers are safe across awaits after ReturnWriter
            return writer.WrittenSpan.ToArray();
        }
        finally
        {
            ReturnWriter(writer);
        }
    }

    public IList<Message> ReadMessages(ReadOnlySequence<byte> buffer)
    {
        if (buffer.IsSingleSegment)
        {
            var spanReader = new SpanReader(buffer.FirstSpan);
            var count = spanReader.ReadInt32();
            List<Message> result = [with(count)];
            for (var i = 0; i < count; ++i)
            {
                result.Add(ReadMessage(ref spanReader));
            }
            return result;
        }

        var reader = new SequenceReader<byte>(buffer);
        if (!reader.TryReadLittleEndian(out int numberOfMessages))
            throw new EndOfStreamException("Failed to read message count");

        List<Message> messages = [with(numberOfMessages)];

        for (var i = 0; i < numberOfMessages; ++i)
        {
            messages.Add(ReadMessage(ref reader));
        }
        return messages;
    }

    private static void WriteMessages(IBufferWriter<byte> writer, List<Message> messages)
    {
        WriteLittleEndian(writer, messages.Count);
        foreach (var message in messages)
        {
            WriteMessage(writer, message);
        }
    }

    private static void WriteMessage(IBufferWriter<byte> writer, Message message)
    {
        // Write message ID (32 bytes total)
        Span<byte> id = stackalloc byte[16];
        message.Id.SourceInstanceId.TryWriteBytes(id);
        writer.Write(id);
        message.Id.MessageIdentifier.TryWriteBytes(id);
        writer.Write(id);

        // Write strings using compressed format to match reader expectations
        WriteCompressedString(writer, message.Queue.Span);
        WriteCompressedString(writer, message.SubQueue.Span);

        WriteLittleEndian(writer, message.SentAt.ToBinary());

        // Write headers directly from FixedHeaders without Dictionary allocation
        WriteFixedHeaders(writer, message.Headers);

        // Write data directly from ReadOnlyMemory
        WriteLittleEndian(writer, message.Data.Length);
        if (!message.Data.IsEmpty)
        {
            writer.Write(message.Data.Span);
        }

        // Write destination using compressed format
        WriteCompressedString(writer, message.DestinationUri.Span);

        // Write optional fields
        WriteLittleEndian(writer, Convert.ToInt32(message.DeliverBy.HasValue));
        if (message.DeliverBy.HasValue)
        {
            WriteLittleEndian(writer, message.DeliverBy.Value.ToBinary());
        }

        WriteLittleEndian(writer, Convert.ToInt32(message.MaxAttempts.HasValue));
        if (message.MaxAttempts.HasValue)
        {
            WriteLittleEndian(writer, message.MaxAttempts.Value);
        }
    }

    private static void WriteFixedHeaders(IBufferWriter<byte> writer, FixedHeaders headers)
    {
        WriteLittleEndian(writer, headers.Count);

        for (var i = 0; i < headers.Count; i++)
        {
            var (key, value) = headers.GetHeaderAt(i);
            WriteCompressedString(writer, key.Span);
            WriteCompressedString(writer, value.Span);
        }
    }

    public Message ToMessage(ReadOnlySpan<byte> buffer)
    {
        try
        {
            var reader = new SpanReader(buffer);
            return ReadMessage(ref reader);
        }
        catch (ArgumentOutOfRangeException)
        {
            throw new ProtocolViolationException("Failed to deserialize message");
        }
    }

    private Message ReadMessage(ref SpanReader reader)
    {
        var id = new MessageId
        {
            SourceInstanceId = reader.ReadGuid(),
            MessageIdentifier = reader.ReadGuid()
        };

        var queue = ReadCommonStringAsMemory(ref reader);
        var subQueue = ReadCommonStringAsMemory(ref reader);
        var sentAt = DateTime.FromBinary(reader.ReadInt64());
        var headers = ReadFixedHeaders(ref reader);

        var dataLength = reader.ReadInt32();
        ReadOnlyMemory<byte> data = default;
        if (dataLength > 0)
        {
            var dataSpan = reader.ReadBytes(dataLength);
            var dataArray = GC.AllocateUninitializedArray<byte>(dataLength);
            dataSpan.CopyTo(dataArray);
            data = dataArray;
        }

        var destinationUri = ReadCommonStringAsMemory(ref reader);

        DateTime? deliverBy = null;
        if (Convert.ToBoolean(reader.ReadInt32()))
        {
            deliverBy = DateTime.FromBinary(reader.ReadInt64()).ToLocalTime();
        }

        int? maxAttempts = null;
        if (Convert.ToBoolean(reader.ReadInt32()))
        {
            maxAttempts = reader.ReadInt32();
        }

        return new Message(
            id: id,
            data: data,
            queue: queue,
            sentAt: sentAt,
            subQueue: subQueue,
            destinationUri: destinationUri,
            deliverBy: deliverBy,
            maxAttempts: maxAttempts,
            headers: headers
        );
    }

    private FixedHeaders ReadFixedHeaders(ref SpanReader reader)
    {
        var headerCount = reader.ReadInt32();
        if (headerCount == 0)
            return default;

        var maxHeaders = Math.Min(headerCount, 4);

        ReadOnlyMemory<char> key0 = default, value0 = default;
        ReadOnlyMemory<char> key1 = default, value1 = default;
        ReadOnlyMemory<char> key2 = default, value2 = default;
        ReadOnlyMemory<char> key3 = default, value3 = default;

        if (maxHeaders > 0)
        {
            key0 = ReadCommonStringAsMemory(ref reader);
            value0 = ReadStringAsMemory(ref reader);
        }
        if (maxHeaders > 1)
        {
            key1 = ReadCommonStringAsMemory(ref reader);
            value1 = ReadStringAsMemory(ref reader);
        }
        if (maxHeaders > 2)
        {
            key2 = ReadCommonStringAsMemory(ref reader);
            value2 = ReadStringAsMemory(ref reader);
        }
        if (maxHeaders > 3)
        {
            key3 = ReadCommonStringAsMemory(ref reader);
            value3 = ReadStringAsMemory(ref reader);
        }

        if (headerCount <= 4)
            return FixedHeaders.CreateDirect(key0, value0, key1, value1, key2, value2, key3, value3);

        var overflow = new KeyValuePair<string, string>[headerCount - 4];
        for (var i = 4; i < headerCount; i++)
        {
            var k = ReadCommonStringAsMemory(ref reader).ToString();
            var v = ReadStringAsMemory(ref reader).ToString();
            overflow[i - 4] = new KeyValuePair<string, string>(k, v);
        }

        return FixedHeaders.FromInlineAndOverflow(
            key0.IsEmpty ? null : key0.ToString(), value0.ToString(),
            key1.IsEmpty ? null : key1.ToString(), value1.ToString(),
            key2.IsEmpty ? null : key2.ToString(), value2.ToString(),
            key3.IsEmpty ? null : key3.ToString(), value3.ToString(),
            overflow);
    }

    private ReadOnlyMemory<char> ReadCommonStringAsMemory(ref SpanReader reader)
    {
        var length = reader.Read7BitEncodedInt();
        if (length == 0)
            return string.Empty.AsMemory();

        var utf8Bytes = reader.ReadBytes(length);
        return InternUtf8(utf8Bytes).AsMemory();
    }

    private static ReadOnlyMemory<char> ReadStringAsMemory(ref SpanReader reader)
    {
        var length = reader.Read7BitEncodedInt();
        if (length == 0)
            return string.Empty.AsMemory();

        return Encoding.UTF8.GetString(reader.ReadBytes(length)).AsMemory();
    }

    private Message ReadMessage(ref SequenceReader<byte> reader)
    {
        var id = new MessageId
        {
            SourceInstanceId = ReadGuid(ref reader),
            MessageIdentifier = ReadGuid(ref reader)
        };

        var queue = ReadCommonStringAsMemory(ref reader);
        var subQueue = ReadCommonStringAsMemory(ref reader);

        if (!reader.TryReadLittleEndian(out long sentAtBinary))
            throw new EndOfStreamException("Failed to read SentAt");
        var sentAt = DateTime.FromBinary(sentAtBinary);

        var headers = ReadFixedHeadersEfficient(ref reader);

        if (!reader.TryReadLittleEndian(out int dataLength))
            throw new EndOfStreamException("Failed to read data length");

        ReadOnlyMemory<byte> data = default;
        if (dataLength > 0)
        {
            var dataArray = GC.AllocateUninitializedArray<byte>(dataLength);
            if (!reader.TryCopyTo(dataArray))
                throw new EndOfStreamException("Failed to read message data");
            reader.Advance(dataLength);
            data = dataArray;
        }

        var destinationUri = ReadCommonStringAsMemory(ref reader);

        if (!reader.TryReadLittleEndian(out int hasDeliverByInt))
            throw new EndOfStreamException("Failed to read DeliverBy flag");
        DateTime? deliverBy = null;
        if (Convert.ToBoolean(hasDeliverByInt))
        {
            if (!reader.TryReadLittleEndian(out long deliverByBinary))
                throw new EndOfStreamException("Failed to read DeliverBy");
            deliverBy = DateTime.FromBinary(deliverByBinary).ToLocalTime();
        }

        if (!reader.TryReadLittleEndian(out int hasMaxAttemptsInt))
            throw new EndOfStreamException("Failed to read MaxAttempts flag");
        int? maxAttempts = null;
        if (Convert.ToBoolean(hasMaxAttemptsInt))
        {
            if (!reader.TryReadLittleEndian(out int maxAttemptsValue))
                throw new EndOfStreamException("Failed to read MaxAttempts");
            maxAttempts = maxAttemptsValue;
        }

        return new Message(
            id: id,
            data: data,
            queue: queue,
            sentAt: sentAt,
            subQueue: subQueue,
            destinationUri: destinationUri,
            deliverBy: deliverBy,
            maxAttempts: maxAttempts,
            headers: headers
        );
    }

    private FixedHeaders ReadFixedHeadersEfficient(ref SequenceReader<byte> reader)
    {
        if (!reader.TryReadLittleEndian(out int headerCount))
            throw new EndOfStreamException("Failed to read header count");

        if (headerCount == 0)
            return default;

        var maxHeaders = Math.Min(headerCount, 4);

        ReadOnlyMemory<char> key0 = default, value0 = default;
        ReadOnlyMemory<char> key1 = default, value1 = default;
        ReadOnlyMemory<char> key2 = default, value2 = default;
        ReadOnlyMemory<char> key3 = default, value3 = default;

        if (maxHeaders > 0)
        {
            key0 = ReadCommonStringAsMemory(ref reader);
            value0 = ReadStringAsMemory(ref reader);
        }
        if (maxHeaders > 1)
        {
            key1 = ReadCommonStringAsMemory(ref reader);
            value1 = ReadStringAsMemory(ref reader);
        }
        if (maxHeaders > 2)
        {
            key2 = ReadCommonStringAsMemory(ref reader);
            value2 = ReadStringAsMemory(ref reader);
        }
        if (maxHeaders > 3)
        {
            key3 = ReadCommonStringAsMemory(ref reader);
            value3 = ReadStringAsMemory(ref reader);
        }

        if (headerCount <= 4)
            return FixedHeaders.CreateDirect(key0, value0, key1, value1, key2, value2, key3, value3);

        var overflow = new KeyValuePair<string, string>[headerCount - 4];
        for (var i = 4; i < headerCount; i++)
        {
            var k = ReadCommonStringAsMemory(ref reader).ToString();
            var v = ReadStringAsMemory(ref reader).ToString();
            overflow[i - 4] = new KeyValuePair<string, string>(k, v);
        }

        return FixedHeaders.FromInlineAndOverflow(
            key0.IsEmpty ? null : key0.ToString(), value0.ToString(),
            key1.IsEmpty ? null : key1.ToString(), value1.ToString(),
            key2.IsEmpty ? null : key2.ToString(), value2.ToString(),
            key3.IsEmpty ? null : key3.ToString(), value3.ToString(),
            overflow);
    }

    private static Guid ReadGuid(ref SequenceReader<byte> reader)
    {
        Span<byte> guidBuffer = stackalloc byte[16];
        if (!reader.TryCopyTo(guidBuffer))
            throw new EndOfStreamException("Failed to read GUID");
        reader.Advance(16);
        return new Guid(guidBuffer);
    }

    public ReadOnlySpan<byte> AsSpan(Message message)
    {
        var writer = RentWriter();
        try
        {
            WriteMessage(writer, message);
            return writer.WrittenSpan;
        }
        finally
        {
            ReturnWriter(writer);
        }
    }

    private ReadOnlyMemory<char> ReadCommonStringAsMemory(ref SequenceReader<byte> reader)
    {
        var length = Read7BitEncodedInt(ref reader);
        if (length == 0)
            return string.Empty.AsMemory();

        if (length <= 256)
        {
            Span<byte> utf8Bytes = stackalloc byte[length];
            if (!reader.TryCopyTo(utf8Bytes))
                throw new EndOfStreamException("Failed to read string bytes");
            reader.Advance(length);
            return InternUtf8(utf8Bytes).AsMemory();
        }

        var rentedArray = ArrayPool<byte>.Shared.Rent(length);
        try
        {
            var utf8Bytes = rentedArray.AsSpan(0, length);
            if (!reader.TryCopyTo(utf8Bytes))
                throw new EndOfStreamException("Failed to read string bytes");
            reader.Advance(length);
            return InternUtf8(utf8Bytes).AsMemory();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rentedArray);
        }
    }

    private string InternUtf8(ReadOnlySpan<byte> utf8Bytes)
    {
        // Decode into stack buffer and look up via AlternateLookup to avoid string allocation on cache hits
        var maxChars = Encoding.UTF8.GetMaxCharCount(utf8Bytes.Length);
        if (maxChars <= 256)
        {
            Span<char> charBuffer = stackalloc char[maxChars];
            var charCount = Encoding.UTF8.GetChars(utf8Bytes, charBuffer);
            var charSpan = charBuffer[..charCount];
            var lookup = _commonStrings.GetAlternateLookup<ReadOnlySpan<char>>();
            if (lookup.TryGetValue(charSpan, out var cached))
                return cached;

            var created = new string(charSpan);
            if (_commonStrings.Count < MaxCacheSize)
                _commonStrings.TryAdd(created, created);
            return created;
        }

        var str = Encoding.UTF8.GetString(utf8Bytes);
        if (_commonStrings.TryGetValue(str, out var existing))
            return existing;

        if (_commonStrings.Count < MaxCacheSize)
            _commonStrings.TryAdd(str, str);
        return str;
    }

    private static ReadOnlyMemory<char> ReadStringAsMemory(ref SequenceReader<byte> reader)
    {
        var str = ReadCompressedString(ref reader);
        return str.AsMemory();
    }

    // ═══════════════════════════════════════════════════════════════════
    // 7-bit encoding helpers (same format as BinaryReader/BinaryWriter)
    // ═══════════════════════════════════════════════════════════════════

    private static void WriteLittleEndian(IBufferWriter<byte> writer, int value)
    {
        Span<byte> buffer = stackalloc byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(buffer, value);
        writer.Write(buffer);
    }

    private static void WriteLittleEndian(IBufferWriter<byte> writer, long value)
    {
        Span<byte> buffer = stackalloc byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(buffer, value);
        writer.Write(buffer);
    }

    private static void WriteCompressedString(IBufferWriter<byte> writer, ReadOnlySpan<char> value)
    {
        var byteCount = Encoding.UTF8.GetByteCount(value);
        Write7BitEncodedInt(writer, byteCount);

        if (byteCount > 0)
        {
            var span = writer.GetSpan(byteCount);
            Encoding.UTF8.GetBytes(value, span);
            writer.Advance(byteCount);
        }
    }

    private static void Write7BitEncodedInt(IBufferWriter<byte> writer, int value)
    {
        Span<byte> buffer = stackalloc byte[5]; // Max 5 bytes for 32-bit int
        var index = 0;
        var v = (uint)value;
        while (v > 0x7F)
        {
            buffer[index++] = (byte)(v | 0x80);
            v >>= 7;
        }
        buffer[index++] = (byte)v;
        writer.Write(buffer[..index]);
    }

    private static string ReadCompressedString(ref SequenceReader<byte> reader)
    {
        var length = Read7BitEncodedInt(ref reader);
        if (length == 0)
            return string.Empty;

        if (length <= 256)
        {
            Span<byte> utf8Bytes = stackalloc byte[length];
            if (!reader.TryCopyTo(utf8Bytes))
                throw new EndOfStreamException("Failed to read string bytes");
            reader.Advance(length);
            return Encoding.UTF8.GetString(utf8Bytes);
        }

        var rentedArray = ArrayPool<byte>.Shared.Rent(length);
        try
        {
            var utf8Bytes = rentedArray.AsSpan(0, length);
            if (!reader.TryCopyTo(utf8Bytes))
                throw new EndOfStreamException("Failed to read string bytes");
            reader.Advance(length);
            return Encoding.UTF8.GetString(utf8Bytes);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rentedArray);
        }
    }

    private static int Read7BitEncodedInt(ref SequenceReader<byte> reader)
    {
        var result = 0;
        var shift = 0;
        byte b;
        do
        {
            if (!reader.TryRead(out b))
                throw new EndOfStreamException("Failed to read 7-bit encoded int");
            result |= (b & 0x7F) << shift;
            shift += 7;
        } while ((b & 0x80) != 0 && shift < 35);
        return result;
    }

    private ref struct SpanReader(ReadOnlySpan<byte> buffer)
    {
        private readonly ReadOnlySpan<byte> _buffer = buffer;
        private int _position;

        public int ReadInt32()
        {
            if (_position + sizeof(int) > _buffer.Length)
                throw new EndOfStreamException("Failed to read Int32");
            var value = BinaryPrimitives.ReadInt32LittleEndian(_buffer[_position..]);
            _position += sizeof(int);
            return value;
        }

        public long ReadInt64()
        {
            if (_position + sizeof(long) > _buffer.Length)
                throw new EndOfStreamException("Failed to read Int64");
            var value = BinaryPrimitives.ReadInt64LittleEndian(_buffer[_position..]);
            _position += sizeof(long);
            return value;
        }

        public Guid ReadGuid()
        {
            if (_position + 16 > _buffer.Length)
                throw new EndOfStreamException("Failed to read GUID");
            var value = new Guid(_buffer.Slice(_position, 16));
            _position += 16;
            return value;
        }

        public ReadOnlySpan<byte> ReadBytes(int length)
        {
            if (length < 0 || _position + length > _buffer.Length)
                throw new EndOfStreamException("Failed to read bytes");
            var slice = _buffer.Slice(_position, length);
            _position += length;
            return slice;
        }

        public int Read7BitEncodedInt()
        {
            var result = 0;
            var shift = 0;
            byte b;
            do
            {
                if (_position >= _buffer.Length)
                    throw new EndOfStreamException("Failed to read 7-bit encoded int");
                b = _buffer[_position++];
                result |= (b & 0x7F) << shift;
                shift += 7;
            } while ((b & 0x80) != 0 && shift < 35);
            return result;
        }

        public void SkipCompressedString()
        {
            var length = Read7BitEncodedInt();
            if (length < 0 || _position + length > _buffer.Length)
                throw new EndOfStreamException("Failed to skip string bytes");
            _position += length;
        }
    }
}
