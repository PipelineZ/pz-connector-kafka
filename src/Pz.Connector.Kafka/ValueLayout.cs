using Apache.Arrow;
using Apache.Arrow.Types;
using Pz.Connectors.Abstractions;
using Schema = Apache.Arrow.Schema;

namespace Pz.Connector.Kafka;

/// <summary>The rows of a dataset that reads values into typed columns: the value's columns, then the
/// record's own under names that start with an underscore, since <c>offset</c> or <c>key</c> may be names
/// inside the value. Settled once per dataset and source, so the schema pz was told and the batches it gets
/// cannot come from two versions of the registry's subject.</summary>
internal sealed class ValueLayout
{
    public const string InvalidColumn = "_invalid";

    private static readonly Field[] Metadata =
    [
        new("_tombstone", BooleanType.Default, nullable: false),
        .. EnvelopeBatchBuilder.Schema.FieldsList.Where(f => f.Name != "value").Select(f => new Field("_" + f.Name, f.DataType, f.IsNullable)),
    ];

    private readonly Func<ValueDecoder> _decoder;

    private ValueLayout(IReadOnlyList<Field> columns, bool keepInvalid, Func<ValueDecoder> decoder, SchemaRegistryClient? registry, string dataset, KafkaRedactor redactor)
    {
        var names = new HashSet<string>(Metadata.Select(f => f.Name).Append(InvalidColumn), StringComparer.OrdinalIgnoreCase);
        if (columns.FirstOrDefault(c => !names.Add(c.Name)) is { } clash)
        {
            throw KafkaErrors.Fatal($"dataset '{dataset}': the value has a field '{clash.Name}' whose name is there twice for SQL, " +
                "which ignores case, or is one the connector uses itself; read the dataset without `format:` and `fields:` instead", redactor);
        }

        KeepInvalid = keepInvalid;
        Registry = registry;
        _decoder = decoder;
        Schema = new Schema([.. columns, .. keepInvalid ? [new Field(InvalidColumn, StringType.Default, true)] : System.Array.Empty<Field>(), .. Metadata], null);
    }

    public Schema Schema { get; }

    public bool KeepInvalid { get; }

    /// <summary>Set when values, and so probably keys, were written through a registry.</summary>
    public SchemaRegistryClient? Registry { get; }

    /// <summary>A decoder holds readers that are not safe to share, so each read takes its own.</summary>
    public ValueDecoder CreateDecoder() => _decoder();

    public static async Task<ValueLayout?> CreateAsync(KafkaDatasetConfig dataset, string name, SchemaRegistryClient? registry, KafkaRedactor redactor, CancellationToken ct)
    {
        if (dataset.Format == ValueFormat.Raw)
        {
            return null;
        }

        if (dataset.Format == ValueFormat.Json)
        {
            return Json(dataset.Fields!, framed: false);
        }

        if (registry is null)
        {
            throw KafkaErrors.Fatal($"dataset '{name}': this `format:` needs a `schema_registry:` on the connection", redactor);
        }

        if (dataset.Fields is not null)
        {
            return Json(dataset.Fields, framed: true);
        }

        var subject = dataset.Subject ?? dataset.Topic + "-value";
        var latest = await registry.LatestAsync(subject, ct).ConfigureAwait(false);
        var wanted = dataset.Format == ValueFormat.Avro ? "AVRO" : "JSON";
        if (latest.Type != wanted)
        {
            throw KafkaErrors.Fatal($"dataset '{name}': subject '{subject}' holds a {latest.Type} schema, not {wanted}" +
                (latest.Type is "AVRO" or "JSON" ? "; change `format:`" : ", which this connector cannot read into columns; use `encoding: base64` without `format:`"), redactor);
        }

        if (dataset.Format == ValueFormat.Avro)
        {
            var schema = await AvroSchemas.ParseAsync(registry, latest, redactor, ct).ConfigureAwait(false);
            return new ValueLayout(AvroColumns.Columns(schema), dataset.KeepInvalid, () => new AvroValueDecoder(registry, schema, redactor), registry, name, redactor);
        }

        return Json(JsonSchemaColumns.Parse(latest.Text) ?? throw KafkaErrors.Fatal(
            $"dataset '{name}': the JSON Schema of subject '{subject}' names no properties; declare the columns under `fields:`", redactor), framed: true);

        ValueLayout Json(JsonFields fields, bool framed) =>
            new(fields.Columns, dataset.KeepInvalid, () => new JsonValueDecoder(fields, framed), framed ? registry : null, name, redactor);
    }
}
