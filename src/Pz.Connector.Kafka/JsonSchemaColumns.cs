using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace Pz.Connector.Kafka;

/// <summary>The columns a JSON Schema describes: one per property of the root object. A property whose shape
/// the schema leaves open anywhere inside -- no type, several types, an outside <c>$ref</c>, a schema that
/// contains itself -- is read as its JSON text, whole.</summary>
internal static class JsonSchemaColumns
{
    private const int MaxDepth = 32;

    public static JsonFields? Parse(string schema)
    {
        using var document = JsonDocument.Parse(schema);
        var root = document.RootElement;
        if (Resolve(root, root) is not { } start || !start.TryGetProperty("properties", out var properties) || properties.ValueKind != JsonValueKind.Object)
        {
            return null;
        }

        var fields = properties.EnumerateObject()
            .Select(p => Type(p.Value, root, 0) is { } type ? new JsonField(p.Name, [p.Name], type, Json: false) : new JsonField(p.Name, [p.Name], StringType.Default, Json: true))
            .ToList();
        return fields.Count == 0 ? null : new JsonFields(fields);
    }

    private static IArrowType? Type(JsonElement schema, JsonElement root, int depth)
    {
        if (depth > MaxDepth || Resolve(schema, root) is not { } s || TypeName(s) is not { } name)
        {
            return null;
        }

        switch (name)
        {
            case "string":
                return s.TryGetProperty("format", out var format) && format.ValueKind == JsonValueKind.String
                    ? format.GetString() switch
                    {
                        "date-time" => new TimestampType(TimeUnit.Microsecond, "+00:00"),
                        "date" => Date32Type.Default,
                        _ => StringType.Default,
                    }
                    : StringType.Default;
            case "integer":
                return Int64Type.Default;
            case "number":
                return DoubleType.Default;
            case "boolean":
                return BooleanType.Default;
            case "array":
                return s.TryGetProperty("items", out var items) && Type(items, root, depth + 1) is { } item
                    ? new ListType(new Field("item", item, true))
                    : null;
            case "object" when s.TryGetProperty("properties", out var properties) && properties.ValueKind == JsonValueKind.Object:
                var fields = properties.EnumerateObject().Select(p => (p.Name, Type: Type(p.Value, root, depth + 1))).ToList();
                return fields.Count > 0 && fields.All(f => f.Type is not null)
                    ? new StructType([.. fields.Select(f => new Field(f.Name, f.Type!, true))])
                    : null;
            case "object":
                return s.TryGetProperty("additionalProperties", out var values) && Type(values, root, depth + 1) is { } value
                    ? new MapType(new Field("key", StringType.Default, false), new Field("value", value, true))
                    : null;
            default:
                return null;
        }
    }

    /// <summary>The one type besides null.</summary>
    private static string? TypeName(JsonElement schema)
    {
        if (!schema.TryGetProperty("type", out var type))
        {
            return null;
        }

        if (type.ValueKind == JsonValueKind.String)
        {
            return type.GetString();
        }

        var names = type.ValueKind == JsonValueKind.Array ? type.EnumerateArray().Select(t => t.GetString()).Where(t => t != "null").ToList() : [];
        return names.Count == 1 ? names[0] : null;
    }

    /// <summary>Follows local references and the "null or this" spellings of an optional value.</summary>
    private static JsonElement? Resolve(JsonElement schema, JsonElement root)
    {
        for (var hops = 0; hops < MaxDepth && schema.ValueKind == JsonValueKind.Object; hops++)
        {
            if (schema.TryGetProperty("$ref", out var reference))
            {
                if (reference.GetString() is not { } path || !path.StartsWith("#/", StringComparison.Ordinal))
                {
                    return null;
                }

                schema = root;
                foreach (var step in path[2..].Split('/'))
                {
                    if (schema.ValueKind != JsonValueKind.Object || !schema.TryGetProperty(step.Replace("~1", "/", StringComparison.Ordinal).Replace("~0", "~", StringComparison.Ordinal), out schema))
                    {
                        return null;
                    }
                }

                continue;
            }

            if (!schema.TryGetProperty("oneOf", out var options) && !schema.TryGetProperty("anyOf", out options))
            {
                return schema;
            }

            var real = options.EnumerateArray().Where(o => !(o.ValueKind == JsonValueKind.Object && o.TryGetProperty("type", out var t) && t.ValueKind == JsonValueKind.String && t.GetString() == "null")).ToList();
            if (real.Count != 1)
            {
                return null;
            }

            schema = real[0];
        }

        return null;
    }
}
