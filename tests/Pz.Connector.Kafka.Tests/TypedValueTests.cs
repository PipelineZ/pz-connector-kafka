using System.Buffers.Binary;
using System.Net;
using System.Numerics;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Avro;
using Avro.Generic;
using Avro.IO;
using Microsoft.Extensions.Logging.Abstractions;
using Pz.Connectors.Abstractions;
using ASchema = Avro.Schema;

namespace Pz.Connector.Kafka.Tests;

/// <summary>Values read into typed columns, against a registry that answers from a table.</summary>
public sealed class TypedValueTests
{
    private const string OrderV1 = """{"type":"record","name":"Order","fields":[{"name":"id","type":"int"},{"name":"old","type":"string"}]}""";
    private const string OrderV2 = """{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"note","type":["null","string"],"default":null}]}""";

    [Fact]
    public async Task Json_fields_come_first_then_the_records_own_columns()
    {
        using var batch = await ReadAsync(new() { ["fields"] = Map(("offset", "bigint"), ("customer.name", "varchar")) }, new(),
            ("k"u8.ToArray(), """{"offset":7,"customer":{"name":"ann"}}"""u8.ToArray()), (null, null));

        Assert.Equal(["offset", "customer.name", "_tombstone", "_topic", "_partition", "_offset", "_timestamp", "_key", "_headers"],
            batch.Schema.FieldsList.Select(f => f.Name));
        Assert.Equal(7, ((Int64Array)batch.Column(0)).GetValue(0));
        Assert.Equal("ann", Text(batch, "customer.name", 0));
        Assert.Equal("k", Text(batch, "_key", 0));
        Assert.Equal([false, true], Enumerable.Range(0, 2).Select(i => ((BooleanArray)batch.Column("_tombstone")).GetValue(i)!.Value));
        Assert.True(batch.Column(0).IsNull(1));
    }

    [Fact]
    public async Task Avro_records_from_before_and_after_a_schema_change_land_in_the_latest_columns()
    {
        var registry = new Registry { Latest = { ["t-value"] = 2 }, Schemas = { [1] = (OrderV1, "AVRO"), [2] = (OrderV2, "AVRO"), [3] = ("\"string\"", "AVRO") } };
        using var batch = await ReadAsync(new() { ["format"] = "avro" }, registry,
            (Avro("\"string\"", 3, "k1"), Avro(OrderV1, 1, Record(OrderV1, ("id", 5), ("old", "x")))),
            ("plain"u8.ToArray(), Avro(OrderV2, 2, Record(OrderV2, ("id", 6L), ("note", "hi")))));

        Assert.Equal([5L, 6L], Enumerable.Range(0, 2).Select(i => ((Int64Array)batch.Column("id")).GetValue(i)!.Value));
        Assert.True(batch.Column("note").IsNull(0));
        Assert.Equal("hi", Text(batch, "note", 1));
        Assert.Equal(["k1", "plain"], Enumerable.Range(0, 2).Select(i => Text(batch, "_key", i)));
        Assert.Equal(4, registry.Requests); // the subject, and each id once
    }

    [Fact]
    public async Task Every_avro_type_has_a_column()
    {
        const string schema = """
            {"type":"record","name":"All","fields":[
              {"name":"amt","type":{"type":"bytes","logicalType":"decimal","precision":38,"scale":2}},
              {"name":"small","type":{"type":"bytes","logicalType":"decimal","precision":38,"scale":38}},
              {"name":"day","type":{"type":"int","logicalType":"date"}},
              {"name":"at","type":{"type":"long","logicalType":"timestamp-micros"}},
              {"name":"local","type":{"type":"long","logicalType":"local-timestamp-millis"}},
              {"name":"time","type":{"type":"int","logicalType":"time-millis"}},
              {"name":"uid","type":{"type":"string","logicalType":"uuid"}},
              {"name":"e","type":{"type":"enum","name":"E","symbols":["A","B"]}},
              {"name":"raw","type":"bytes"},
              {"name":"f","type":"float"},
              {"name":"m","type":{"type":"map","values":"long"}},
              {"name":"tags","type":{"type":"array","items":["null","string"]}},
              {"name":"who","type":{"type":"record","name":"Who","fields":[{"name":"n","type":"string"}]}},
              {"name":"mixed","type":["null","string","long"]},
              {"name":"tree","type":["null",{"type":"record","name":"Node","fields":[{"name":"v","type":"int"},{"name":"next","type":["null","Node"]}]}]}]}
            """;
        var s = (RecordSchema)ASchema.Parse(schema);
        var node = (RecordSchema)((UnionSchema)s["tree"].Schema)[1];
        var (inner, outer, who) = (new GenericRecord(node), new GenericRecord(node), new GenericRecord((RecordSchema)s["who"].Schema));
        inner.Add("v", 2);
        inner.Add("next", null);
        outer.Add("v", 1);
        outer.Add("next", inner);
        who.Add("n", "ann");
        var uid = Guid.Parse("7f1b6f0e-3b0f-4a53-9c1e-0f2b8f6f2f11");
        var value = Record(schema,
            ("amt", new AvroDecimal(BigInteger.Parse("-99999999999999999999999999999999999999"), 2)), ("small", new AvroDecimal(5, 38)),
            ("day", new DateTime(2024, 1, 2)), ("at", new DateTime(2024, 1, 2, 3, 4, 5, DateTimeKind.Utc).AddTicks(1234560)),
            ("local", new DateTime(2024, 1, 2, 3, 4, 5, DateTimeKind.Utc)), ("time", TimeSpan.FromMilliseconds(1234)), ("uid", uid),
            ("e", new GenericEnum((EnumSchema)s["e"].Schema, "B")), ("raw", new byte[] { 0xFF, 1 }), ("f", 1.5f),
            ("m", new Dictionary<string, object> { ["k"] = 3L }), ("tags", new object[] { "x", null! }), ("who", who), ("mixed", 9L), ("tree", outer));
        var registry = new Registry { Latest = { ["t-value"] = 1 }, Schemas = { [1] = (schema, "AVRO") } };

        using var batch = await ReadAsync(new() { ["format"] = "avro" }, registry, (null, Avro(schema, 1, value)));

        Assert.Equal("-999999999999999999999999999999999999.99", ((Decimal128Array)batch.Column("amt")).GetString(0));
        Assert.EndsWith("5", ((Decimal128Array)batch.Column("small")).GetString(0));
        Assert.Equal(new DateOnly(2024, 1, 2), ((Date32Array)batch.Column("day")).GetDateOnly(0));
        Assert.Equal(new DateTimeOffset(2024, 1, 2, 3, 4, 5, TimeSpan.Zero).AddTicks(1234560), ((TimestampArray)batch.Column("at")).GetTimestamp(0));
        Assert.Equal("00:00:01.234000", Text(batch, "time", 0));
        Assert.Equal(uid.ToString(), Text(batch, "uid", 0));
        Assert.Equal("B", Text(batch, "e", 0));
        Assert.Equal("/wE=", Text(batch, "raw", 0));
        Assert.Equal(1.5, ((DoubleArray)batch.Column("f")).GetValue(0));
        Assert.IsType<MapType>(batch.Column("m").Data.DataType);
        Assert.IsType<ListType>(batch.Column("tags").Data.DataType);
        Assert.Equal("ann", ((StringArray)((StructArray)batch.Column("who")).Fields[0]).GetString(0));
        Assert.Equal("9", Text(batch, "mixed", 0));
        Assert.Equal("""{"v":1,"next":{"v":2,"next":null}}""", Text(batch, "tree", 0));
        Assert.IsType<TimestampType>(batch.Column("local").Data.DataType);
    }

    [Fact]
    public void A_local_timestamp_keeps_its_wall_clock_time()
    {
        var schema = ASchema.Parse("""{"type":"long","logicalType":"local-timestamp-millis"}""");
        var stream = new MemoryStream();
        new BinaryEncoder(stream).WriteLong(new DateTimeOffset(2024, 7, 2, 3, 4, 5, TimeSpan.Zero).ToUnixTimeMilliseconds());
        stream.Position = 0;
        var decoded = new GenericDatumReader<object>(schema, schema).Read(null!, new BinaryDecoder(stream));
        Assert.Equal(new DateTimeOffset(2024, 7, 2, 3, 4, 5, TimeSpan.Zero), AvroColumns.Cell(schema, decoded, AvroColumns.Type(schema)));
    }

    [Fact]
    public async Task A_schema_that_refers_to_another_subject_is_read()
    {
        const string who = """{"type":"record","name":"Who","fields":[{"name":"n","type":"string"}]}""";
        const string order = """{"type":"record","name":"O","fields":[{"name":"who","type":"Who"}]}""";
        const string whole = """{"type":"record","name":"O","fields":[{"name":"who","type":{"type":"record","name":"Who","fields":[{"name":"n","type":"string"}]}}]}""";
        var registry = new Registry { Latest = { ["t-value"] = 1, ["who"] = 2 }, Schemas = { [1] = (order, "AVRO"), [2] = (who, "AVRO") }, References = { [1] = "who" } };
        var inner = Record(who, ("n", "ann"));

        using var batch = await ReadAsync(new() { ["format"] = "avro" }, registry, (null, Avro(whole, 1, Record(whole, ("who", inner)))));

        Assert.Equal("ann", ((StringArray)((StructArray)batch.Column("who")).Fields[0]).GetString(0));
    }

    [Fact]
    public async Task Json_schema_properties_become_columns_and_open_ones_stay_json()
    {
        const string schema = """
            {"type":"object","definitions":{"money":{"type":"number"}},"properties":{
              "id":{"type":"integer"},"at":{"type":"string","format":"date-time"},"total":{"$ref":"#/definitions/money"},
              "note":{"oneOf":[{"type":"null"},{"type":"string"}]},"tags":{"type":"array","items":{"type":"string"}},
              "who":{"type":"object","properties":{"n":{"type":["string","null"]}}},"any":{}}}
            """;
        var registry = new Registry { Latest = { ["orders"] = 4 }, Schemas = { [4] = (schema, "JSON") } };
        using var batch = await ReadAsync(new() { ["format"] = "json_schema", ["subject"] = "orders" }, registry,
            (Framed(4, "\"k\""u8.ToArray()), Framed(4, """{"id":1,"at":"2026-01-02T03:04:05Z","total":2,"note":"x","tags":["a"],"who":{"n":"b"},"any":[1]}"""u8.ToArray())));

        Assert.Equal(["int64", "timestamp", "double", "utf8", "list", "struct", "utf8"], batch.Schema.FieldsList.Take(7).Select(f => f.DataType.Name));
        Assert.Equal("[1]", Text(batch, "any", 0));
        Assert.Equal("\"k\"", Text(batch, "_key", 0));
    }

    [Theory]
    [InlineData("""{"id":"secret"}""", "field 'id' that is not a bigint")]
    [InlineData("secret", "is not valid JSON")]
    [InlineData("""{"m":12345678901234567890123456789012345678}""", "field 'm' that is not a decimal(38,9)")]
    [InlineData("""{"m":0.12345678901234567890123456789012}""", "field 'm' that is not a decimal(38,9)")]
    public async Task A_value_that_does_not_fit_fails_or_is_kept_and_its_content_is_never_in_the_message(string value, string why)
    {
        var options = new Dictionary<string, object?> { ["fields"] = Map(("id", "bigint"), ("m", "decimal")) };
        var ex = await Assert.ThrowsAsync<PzConnectorException>(() => ReadAsync(options, new(), (null, Encoding.UTF8.GetBytes(value))));
        Assert.Contains("topic 't' partition 0 offset 0: the record value", ex.Message);
        Assert.Contains(why, ex.Message);
        Assert.DoesNotContain("secret", ex.Message);
        Assert.False(ex.IsTransient);

        options["on_invalid"] = "keep";
        using var batch = await ReadAsync(options, new(), (null, Encoding.UTF8.GetBytes(value)), (null, """{"id":1}"""u8.ToArray()));
        Assert.Equal(value, Text(batch, "_invalid", 0));
        Assert.True(batch.Column("id").IsNull(0));
        Assert.True(batch.Column("_invalid").IsNull(1));
    }

    [Theory]
    [InlineData("int[3]", "[1,2]")]
    [InlineData("int[2][]", "[[1,2],[1]]")]
    [InlineData("decimal[]", "[1,0.1234567891]")]
    [InlineData("struct(a decimal)", "{\"a\":0.1234567891}")]
    [InlineData("map(varchar, decimal)", "{\"k\":0.1234567891}")]
    [InlineData("map(decimal, int)", "{\"0.1234567891\":1}")]
    [InlineData("decimal[]", "[12345678901234567890123456789012345678]")]
    public async Task What_the_batch_builder_would_refuse_inside_a_nested_value_is_kept_too(string type, string value)
    {
        var body = "{\"n\":" + value + "}";
        using var batch = await ReadAsync(new() { ["fields"] = Map(("n", type)), ["on_invalid"] = "keep" }, new(), (null, Encoding.UTF8.GetBytes(body)));
        Assert.Equal(body, Text(batch, "_invalid", 0));
        Assert.True(batch.Column("n").IsNull(0));
    }

    [Fact]
    public async Task An_avro_decimal_with_more_digits_than_its_schema_allows_is_kept()
    {
        const string schema = """{"type":"record","name":"R","fields":[{"name":"m","type":{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}}]}""";
        var registry = new Registry { Latest = { ["t-value"] = 1 }, Schemas = { [1] = (schema, "AVRO") } };
        // bytes field: length 3, then 0x0F4240 = 1000000, seven digits.
        using var batch = await ReadAsync(new() { ["format"] = "avro", ["on_invalid"] = "keep" }, registry, (null, Framed(1, [6, 0x0F, 0x42, 0x40])));
        Assert.StartsWith("base64:", Text(batch, "_invalid", 0));
    }

    [Theory]
    [InlineData(new byte[] { 1, 2, 3 }, "does not start with a schema id")]
    [InlineData(new byte[] { 0, 0, 0, 0, 9, 1 }, "names schema id 9")]
    [InlineData(new byte[] { 0, 0, 0, 0, 2, 1 }, "cannot be read: it was written with schema id 2")]
    public async Task A_broken_avro_value_is_named_or_kept(byte[] value, string why)
    {
        var registry = new Registry { Latest = { ["t-value"] = 2 }, Schemas = { [2] = (OrderV2, "AVRO") } };
        var options = new Dictionary<string, object?> { ["format"] = "avro" };
        Assert.Contains(why, (await Assert.ThrowsAsync<PzConnectorException>(() => ReadAsync(options, registry, (null, value)))).Message);
        options["on_invalid"] = "keep";
        using var batch = await ReadAsync(options, registry, (null, value));
        if (value[0] == 0)
        {
            Assert.Equal("base64:" + Convert.ToBase64String(value), Text(batch, "_invalid", 0));
        }
    }

    [Fact]
    public async Task Registry_problems_say_what_to_do_and_only_passing_ones_are_retried()
    {
        var avro = new Dictionary<string, object?> { ["format"] = "avro" };
        async Task<PzConnectorException> Fail(Registry r) => await Assert.ThrowsAsync<PzConnectorException>(() => ReadAsync(avro, r));

        var missing = await Fail(new());
        Assert.Contains("no subject 't-value'", missing.Message);
        Assert.False(missing.IsTransient);
        Assert.Contains("PROTOBUF", (await Fail(new() { Latest = { ["t-value"] = 1 }, Schemas = { [1] = ("syntax", "PROTOBUF") } })).Message);
        Assert.True((await Fail(new() { Status = HttpStatusCode.ServiceUnavailable })).IsTransient);
        var denied = await Fail(new() { Status = HttpStatusCode.Unauthorized });
        Assert.Contains("credentials", denied.Message);
        Assert.False(denied.IsTransient);
        Assert.Contains("whose name is there twice", (await Fail(new()
        {
            Latest = { ["t-value"] = 1 },
            Schemas = { [1] = ("""{"type":"record","name":"R","fields":[{"name":"a","type":"int"},{"name":"A","type":"int"}]}""", "AVRO") },
        })).Message);
    }

    [Fact]
    public async Task Credentials_go_out_as_configured()
    {
        var registry = new Registry { Latest = { ["t-value"] = 2 }, Schemas = { [2] = (OrderV2, "AVRO") } };
        using var batch = await ReadAsync(new() { ["format"] = "avro" }, registry, (null, null));
        Assert.Equal("Basic " + Convert.ToBase64String("user:hunter2"u8), registry.Authorization);
    }

    [Theory]
    [InlineData("format", "xml", "must be json, avro or json_schema")]
    [InlineData("format", "json", "needs 'fields'")]
    [InlineData("subject", "s", "'subject' names the registry subject")]
    [InlineData("on_invalid", "keep", "needs 'format' or 'fields'")]
    public void Options_that_cannot_work_are_refused(string key, string value, string why)
    {
        var errors = new List<string>();
        Assert.Null(KafkaDatasetConfig.Parse(new DatasetSpec("kafka", "t", new Dictionary<string, object?> { [key] = value }), errors));
        Assert.Contains(why, Assert.Single(errors));
    }

    [Theory]
    [InlineData("url", "not a url", "'schema_registry.url' is required")]
    [InlineData("url", "http://a:b@registry", "must not hold credentials")]
    [InlineData("token", "t", "not both")]
    [InlineData("password", null, "go together")]
    public void A_registry_section_that_cannot_work_is_refused(string key, string? value, string why)
    {
        var section = RegistrySection();
        section[key] = value;
        var errors = new List<string>();
        Assert.Null(KafkaConnectionConfig.Parse(Config(section), errors));
        Assert.Contains(why, Assert.Single(errors));
    }

    private static string? Text(RecordBatch batch, string column, int row) => ((StringArray)batch.Column(column)).GetString(row);

    private static Dictionary<string, object?> Map(params (string Name, string Type)[] fields) => fields.ToDictionary(f => f.Name, f => (object?)f.Type);

    private static Dictionary<string, object?> RegistrySection() => new() { ["url"] = "http://registry.invalid/api", ["username"] = "user", ["password"] = "hunter2" };

    private static ConnectorConfig Config(Dictionary<string, object?> section) =>
        new(new Dictionary<string, object?> { ["bootstrap_servers"] = "kafka.invalid:9092", ["schema_registry"] = section });

    private static async Task<RecordBatch> ReadAsync(Dictionary<string, object?> options, Registry registry, params (byte[]? Key, byte[]? Value)[] records)
    {
        var connection = KafkaConnectionConfig.Parse(Config(RegistrySection()), [])!;
        var spec = new DatasetSpec("kafka", "t", options);
        await using var source = new KafkaSource(connection, KafkaClientFactory.Instance, NullLogger.Instance, registry);
        var schema = (await source.GetSchemaAsync(spec, CancellationToken.None)).Schema;
        var dataset = KafkaDatasetConfig.Parse(spec, [])!;
        using var client = new SchemaRegistryClient(connection.SchemaRegistry!, connection.Redactor, registry);
        registry.Requests = 0;
        var layout = await ValueLayout.CreateAsync(dataset, "t", client, connection.Redactor, CancellationToken.None);
        var builder = new EnvelopeBatchBuilder(dataset.Encoding, new BatchOptions(), connection.Redactor, layout);
        for (var i = 0; i < records.Length; i++)
        {
            await builder.PrepareAsync(records[i].Key, records[i].Value, CancellationToken.None);
            builder.Append("t", 0, i, DateTimeOffset.UnixEpoch, records[i].Key, records[i].Value, []);
        }

        var batch = builder.Flush()!;
        Assert.Equal(schema.FieldsList.Select(f => (f.Name, f.DataType.Name)), batch.Schema.FieldsList.Select(f => (f.Name, f.DataType.Name)));
        return batch;
    }

    private static GenericRecord Record(string schema, params (string Name, object? Value)[] fields)
    {
        var record = new GenericRecord((RecordSchema)ASchema.Parse(schema));
        foreach (var (name, value) in fields)
        {
            record.Add(name, value);
        }

        return record;
    }

    private static byte[] Avro(string schema, int id, object value)
    {
        var stream = new MemoryStream();
        new GenericDatumWriter<object>(ASchema.Parse(schema)).Write(value, new BinaryEncoder(stream));
        return Framed(id, stream.ToArray());
    }

    private static byte[] Framed(int id, byte[] payload)
    {
        var message = new byte[5 + payload.Length];
        BinaryPrimitives.WriteInt32BigEndian(message.AsSpan(1), id);
        payload.CopyTo(message, 5);
        return message;
    }

    private sealed class Registry : HttpMessageHandler
    {
        public Dictionary<string, int> Latest { get; } = [];
        public Dictionary<int, (string Text, string Type)> Schemas { get; } = [];
        public Dictionary<int, string> References { get; } = [];
        public HttpStatusCode? Status { get; init; }
        public int Requests { get; set; }
        public string? Authorization { get; private set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            Requests++;
            Authorization = request.Headers.Authorization?.ToString();
            var path = request.RequestUri!.AbsolutePath;
            Assert.StartsWith("/api/", path);
            var parts = path.Split('/');
            int? id = parts[2] == "schemas" ? int.Parse(parts[^1]) : Latest.TryGetValue(parts[3], out var latest) ? latest : null;
            if (Status is { } status)
            {
                return Task.FromResult(new HttpResponseMessage(status));
            }

            if (id is not { } known || !Schemas.TryGetValue(known, out var schema))
            {
                return Task.FromResult(new HttpResponseMessage(HttpStatusCode.NotFound));
            }

            object[] references = References.TryGetValue(known, out var to) ? [new { name = "Who", subject = to, version = 1 }] : [];
            var body = JsonSerializer.Serialize(new { schema = schema.Text, schemaType = schema.Type, references });
            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(body) });
        }
    }
}
