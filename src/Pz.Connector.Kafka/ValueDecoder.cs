using System.Buffers.Binary;
using System.Text;
using Apache.Arrow;
using Avro;
using Avro.Generic;
using Avro.IO;
using Pz.Connectors.Abstractions;
using Field = Apache.Arrow.Field;
using Schema = Avro.Schema;

namespace Pz.Connector.Kafka;

/// <summary>Turns record values into typed columns.</summary>
internal abstract class ValueDecoder
{
    public abstract IReadOnlyList<Field> Columns { get; }

    /// <summary>Fetches whatever <see cref="Read"/> will need for this record. Completes at once when there is
    /// nothing new, which is every record but the first of each schema.</summary>
    public virtual ValueTask PrepareAsync(byte[]? value, CancellationToken ct) => ValueTask.CompletedTask;

    /// <summary>Fills the row's first columns. Returns what is wrong with the value, naming a field but never
    /// its content, or null. On a problem those columns are left null.</summary>
    public abstract string? Read(byte[] value, object?[] row);
}

/// <summary>JSON values: plain ones, or those a registry serializer wrote, which start with a schema id.</summary>
internal sealed class JsonValueDecoder(JsonFields fields, bool framed) : ValueDecoder
{
    public override IReadOnlyList<Field> Columns => fields.Columns;

    public override string? Read(byte[] value, object?[] row)
    {
        if (!framed)
        {
            return fields.Read(value, row, 0);
        }

        System.Array.Clear(row, 0, Columns.Count);
        return Wire.SchemaId(value) is null ? Wire.NotFramed : fields.Read(value.AsMemory(Wire.Header), row, 0);
    }
}

/// <summary>Avro values written by a registry serializer. The columns come from the subject's latest schema;
/// each value is read with the schema it was written with and resolved to that one by Avro's own rules, so
/// records from before and after a schema change land in the same columns.</summary>
internal sealed class AvroValueDecoder(SchemaRegistryClient registry, Schema latest, KafkaRedactor redactor) : ValueDecoder
{
    private readonly Dictionary<int, Schema?> _writers = [];
    private readonly Dictionary<int, GenericDatumReader<object>> _readers = [];

    public override IReadOnlyList<Field> Columns { get; } = AvroColumns.Columns(latest);

    public override async ValueTask PrepareAsync(byte[]? value, CancellationToken ct)
    {
        if (value is not null && Wire.SchemaId(value) is { } id && !_writers.ContainsKey(id))
        {
            var schema = await registry.ByIdAsync(id, ct).ConfigureAwait(false);
            _writers[id] = schema is { Type: "AVRO" } ? await AvroSchemas.ParseAsync(registry, schema, redactor, ct).ConfigureAwait(false) : null;
        }
    }

    public override string? Read(byte[] value, object?[] row)
    {
        System.Array.Clear(row, 0, Columns.Count);
        if (value.Length == 0)
        {
            return null;
        }

        if (Wire.SchemaId(value) is not { } id)
        {
            return Wire.NotFramed;
        }

        if (_writers.GetValueOrDefault(id) is not { } writer)
        {
            return $"names schema id {id}, which is not an Avro schema in the registry";
        }

        object? decoded;
        try
        {
            if (!_readers.TryGetValue(id, out var reader))
            {
                _readers[id] = reader = new GenericDatumReader<object>(writer, latest);
            }

            decoded = Wire.ReadAvro(reader, value);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return $"cannot be read: it was written with schema id {id}, and it is damaged or that schema does not resolve to the subject's latest version";
        }

        if (latest is not RecordSchema record)
        {
            try
            {
                row[0] = AvroColumns.Cell(latest, decoded, Columns[0].DataType);
                return null;
            }
            catch (Exception ex) when (ex is OverflowException or FormatException or ArgumentException or InvalidCastException)
            {
                return "holds a value that its own type cannot hold";
            }
        }

        var from = (GenericRecord)decoded!;
        for (var i = 0; i < record.Count; i++)
        {
            try
            {
                row[i] = AvroColumns.Cell(record.Fields[i].Schema, from.GetValue(record.Fields[i].Pos), Columns[i].DataType);
            }
            catch (Exception ex) when (ex is OverflowException or FormatException or ArgumentException or InvalidCastException)
            {
                System.Array.Clear(row, 0, Columns.Count);
                return $"holds a value in field '{record.Fields[i].Name}' that its own type cannot hold";
            }
        }

        return null;
    }
}

/// <summary>Record keys written by a registry serializer, as text. The key's format is its own: an Avro
/// topic often has JSON or plain keys and the other way round, so each key is read by what its schema id
/// says, and one that names no known schema is left to the dataset's <c>encoding</c>.</summary>
internal sealed class RegistryKeys(SchemaRegistryClient registry, KafkaRedactor redactor)
{
    private readonly Dictionary<int, Func<byte[], string?>> _readers = [];

    public async ValueTask PrepareAsync(byte[]? key, CancellationToken ct)
    {
        if (key is null || Wire.SchemaId(key) is not { } id || _readers.ContainsKey(id))
        {
            return;
        }

        switch (await registry.ByIdAsync(id, ct).ConfigureAwait(false))
        {
            case { Type: "AVRO" } avro:
                var schema = await AvroSchemas.ParseAsync(registry, avro, redactor, ct).ConfigureAwait(false);
                var reader = new GenericDatumReader<object>(schema, schema);
                _readers[id] = message => Wire.ReadAvro(reader, message) switch { null => null, string text => text, var value => AvroColumns.Json(value) };
                break;
            case { Type: "JSON" }:
                _readers[id] = message => Wire.Utf8(message.AsSpan(Wire.Header));
                break;
            default:
                _readers[id] = _ => null;
                break;
        }
    }

    /// <summary>Null when the key was not written through the registry.</summary>
    public string? Text(byte[] key)
    {
        if (Wire.SchemaId(key) is not { } id || !_readers.TryGetValue(id, out var read))
        {
            return null;
        }

        try
        {
            return read(key);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return null; // bytes that only look like a registry key
        }
    }
}

internal static class AvroSchemas
{
    /// <summary>Parses a schema after the ones it refers to, so that their names are known.</summary>
    public static async Task<Schema> ParseAsync(SchemaRegistryClient registry, RegisteredSchema schema, KafkaRedactor redactor, CancellationToken ct)
    {
        var names = new SchemaNames();
        var done = new HashSet<(string, int)>();
        try
        {
            await AddReferencesAsync(schema).ConfigureAwait(false);
            return Schema.Parse(schema.Text, names, null);
        }
        catch (AvroException ex)
        {
            throw KafkaErrors.Fatal($"the schema registry holds an Avro schema that cannot be used: {ex.Message}", redactor);
        }

        async Task AddReferencesAsync(RegisteredSchema from)
        {
            foreach (var reference in from.References.Where(r => done.Add((r.Subject, r.Version))))
            {
                var target = await registry.ReferenceAsync(reference, ct).ConfigureAwait(false);
                await AddReferencesAsync(target).ConfigureAwait(false);
                Schema.Parse(target.Text, names, null);
            }
        }
    }
}

/// <summary>The Confluent wire format: a zero byte, a big-endian schema id, then the payload.</summary>
internal static class Wire
{
    public const int Header = 5;
    public const string NotFramed = "does not start with a schema id, so it was not written by a schema registry serializer";

    private static readonly UTF8Encoding Strict = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    public static object? ReadAvro(GenericDatumReader<object> reader, byte[] message)
    {
        using var stream = new MemoryStream(message, Header, message.Length - Header, writable: false);
        return reader.Read(null!, new BinaryDecoder(stream));
    }

    public static int? SchemaId(byte[] message) =>
        message.Length >= Header && message[0] == 0 ? BinaryPrimitives.ReadInt32BigEndian(message.AsSpan(1)) : null;

    public static string? Utf8(ReadOnlySpan<byte> bytes)
    {
        try
        {
            return Strict.GetString(bytes);
        }
        catch (DecoderFallbackException)
        {
            return null;
        }
    }
}
