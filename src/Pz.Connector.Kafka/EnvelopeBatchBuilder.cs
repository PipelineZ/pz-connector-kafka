using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Pz.Connectors.Abstractions;
using Pz.Connectors.Abstractions.Batches;

namespace Pz.Connector.Kafka;

/// <summary>Pivots consumed records into the fixed envelope through the ABI's
/// <see cref="ArrowBatchBuilder"/>, so batch buffers come from the pooled native allocator the
/// engine expects. Key and value are text: UTF-8 decoded strictly (a byte sequence that is not
/// UTF-8 is a refusal naming the record, never a replacement character -- silently altered data is
/// worse than a stopped feed), or base64 when the dataset says so. Headers are metadata and never
/// stop a read: a non-UTF-8 header value lands base64 with a <c>base64:</c> prefix. With a
/// <see cref="ValueLayout"/> the value is read into its typed columns instead.</summary>
internal sealed class EnvelopeBatchBuilder
{
    public static readonly Schema Schema = new(
    [
        new Field("topic", StringType.Default, nullable: false),
        new Field("partition", Int32Type.Default, nullable: false),
        new Field("offset", Int64Type.Default, nullable: false),
        new Field("timestamp", new TimestampType(TimeUnit.Microsecond, "UTC"), nullable: false),
        new Field("key", StringType.Default, nullable: true),
        new Field("value", StringType.Default, nullable: true),
        new Field("headers", StringType.Default, nullable: false),
    ], null);

    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    private readonly ArrowBatchBuilder _inner;
    private readonly PayloadEncoding _encoding;
    private readonly KafkaRedactor _redactor;
    private readonly ValueLayout? _layout;
    private readonly ValueDecoder? _values;
    private readonly RegistryKeys? _keys;
    private readonly object?[] _row;

    public EnvelopeBatchBuilder(PayloadEncoding encoding, BatchOptions options, KafkaRedactor redactor, ValueLayout? layout = null)
    {
        var schema = layout?.Schema ?? Schema;
        _layout = layout;
        _values = layout?.CreateDecoder();
        _keys = layout?.Registry is { } registry ? new RegistryKeys(registry, redactor) : null;
        _row = new object?[schema.FieldsList.Count];
        _inner = new ArrowBatchBuilder(schema, options.TargetBatchBytes, maxRowsPerBatch: options.MaxRowsPerBatch);
        _encoding = encoding;
        _redactor = redactor;
    }

    public int PendingRows => _inner.PendingRows;

    /// <summary>Fetches the schemas a record names, before it is appended.</summary>
    public async ValueTask PrepareAsync(byte[]? key, byte[]? value, CancellationToken ct)
    {
        if (_values is not null)
        {
            await _values.PrepareAsync(value, ct).ConfigureAwait(false);
        }

        if (_keys is not null)
        {
            await _keys.PrepareAsync(key, ct).ConfigureAwait(false);
        }
    }

    public void Append(string topic, int partition, long offset, DateTimeOffset timestamp, byte[]? key, byte[]? value,
        IReadOnlyList<KeyValuePair<string, byte[]?>> headers)
    {
        var c = _values is null ? 0 : AppendValue(_values, topic, partition, offset, value);
        _row[c++] = topic;
        _row[c++] = partition;
        _row[c++] = offset;
        _row[c++] = timestamp.ToUniversalTime();
        _row[c++] = (key is null ? null : _keys?.Text(key)) ?? Decode(key, topic, partition, offset, "key");
        if (_values is null)
        {
            _row[c++] = Decode(value, topic, partition, offset, "value");
        }

        _row[c] = HeadersToJson(headers);
        _inner.AppendRow(_row);
    }

    /// <summary>The value's typed columns, and the count of columns filled.</summary>
    private int AppendValue(ValueDecoder values, string topic, int partition, long offset, byte[]? value)
    {
        var next = values.Columns.Count;
        string? problem = null;
        if (value is null)
        {
            System.Array.Clear(_row, 0, next);
        }
        else
        {
            problem = values.Read(value, _row);
        }

        if (_layout!.KeepInvalid)
        {
            _row[next++] = problem is null ? null : InvalidText(value!);
        }
        else if (problem is not null)
        {
            throw KafkaErrors.Fatal(
                $"topic '{topic}' partition {partition} offset {offset}: the record value {problem}; " +
                "fix the dataset's `format:` or `fields:`, or set `on_invalid: keep` to land such records with their text in `_invalid`", _redactor);
        }

        _row[next++] = value is null;
        return next;
    }

    /// <summary>Text only where it is text: a value behind a schema id starts with a zero byte, which is
    /// valid UTF-8 but no use to anyone reading it.</summary>
    private static string InvalidText(byte[] value) =>
        (value.Contains((byte)0) ? null : TryUtf8(value)) ?? "base64:" + Convert.ToBase64String(value);

    public bool TryTakeBatch(out RecordBatch? batch) => _inner.TryTakeBatch(out batch);

    public RecordBatch? Flush() => _inner.Flush();

    public static string HeadersToJson(IReadOnlyList<KeyValuePair<string, byte[]?>> headers)
    {
        if (headers.Count == 0)
        {
            return "{}";
        }

        // Insertion-ordered grouping: the first occurrence fixes a name's position, repeats append.
        var order = new List<string>();
        var values = new Dictionary<string, List<string?>>(StringComparer.Ordinal);
        foreach (var (name, raw) in headers)
        {
            if (!values.TryGetValue(name, out var list))
            {
                list = [];
                values[name] = list;
                order.Add(name);
            }

            list.Add(raw is null ? null : TryUtf8(raw) ?? "base64:" + Convert.ToBase64String(raw));
        }

        var buffer = new MemoryStream();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            foreach (var name in order)
            {
                var list = values[name];
                writer.WritePropertyName(name);
                if (list.Count == 1)
                {
                    WriteValue(writer, list[0]);
                }
                else
                {
                    writer.WriteStartArray();
                    foreach (var item in list)
                    {
                        WriteValue(writer, item);
                    }

                    writer.WriteEndArray();
                }
            }

            writer.WriteEndObject();
        }

        return Encoding.UTF8.GetString(buffer.ToArray());

        static void WriteValue(Utf8JsonWriter writer, string? value)
        {
            if (value is null)
            {
                writer.WriteNullValue();
            }
            else
            {
                writer.WriteStringValue(value);
            }
        }
    }

    private string? Decode(byte[]? bytes, string topic, int partition, long offset, string which)
    {
        if (bytes is null)
        {
            return null;
        }

        if (_encoding == PayloadEncoding.Base64)
        {
            return Convert.ToBase64String(bytes);
        }

        return TryUtf8(bytes) ?? throw KafkaErrors.Fatal(
            $"topic '{topic}' partition {partition} offset {offset}: the record {which} is not valid UTF-8; " +
            "set `encoding: base64` on the dataset to land raw bytes as base64 text", _redactor);
    }

    private static string? TryUtf8(byte[] bytes)
    {
        try
        {
            return StrictUtf8.GetString(bytes);
        }
        catch (DecoderFallbackException)
        {
            return null;
        }
    }
}
