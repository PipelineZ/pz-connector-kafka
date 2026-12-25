using System.Globalization;
using Pz.Connectors.Abstractions;

namespace Pz.Connector.Kafka;

internal enum StartKind { Earliest, Latest, Timestamp }

/// <summary>Where a partition with no stored offset begins: the first run, --full-refresh, or a
/// partition added since the token was written.</summary>
internal sealed record StartPosition(StartKind Kind, DateTimeOffset? Timestamp);

internal enum PayloadEncoding { Utf8, Base64 }

/// <summary>How a record value is read: as one text column, or into typed columns from plain JSON or from
/// what an Avro or JSON Schema registry serializer wrote.</summary>
internal enum ValueFormat { Raw, Json, Avro, JsonSchema }

/// <summary>Per-dataset read options: <c>topic</c> (defaults to the entity name), <c>start</c>, <c>encoding</c>,
/// and for typed columns <c>format</c>, <c>fields</c>, <c>subject</c> and <c>on_invalid</c>.</summary>
internal sealed record KafkaDatasetConfig(
    string Topic, StartPosition Start, PayloadEncoding Encoding,
    ValueFormat Format = ValueFormat.Raw, JsonFields? Fields = null, string? Subject = null, bool KeepInvalid = false)
{
    private static readonly string[] KnownKeys = ["topic", "start", "encoding", "format", "fields", "subject", "on_invalid"];

    public static KafkaDatasetConfig? Parse(DatasetSpec spec, List<string> errors)
    {
        var start = errors.Count;
        foreach (var key in spec.Options.Keys.Where(k => !KnownKeys.Contains(k, StringComparer.Ordinal)))
        {
            errors.Add($"dataset '{spec.Dataset}': unknown read option '{key}'; known: {string.Join(", ", KnownKeys)}");
        }

        var topic = spec.Dataset;
        if (spec.Options.TryGetValue("topic", out var topicRaw))
        {
            topic = topicRaw?.ToString() ?? "";
            if (topic.Length == 0)
            {
                errors.Add($"dataset '{spec.Dataset}': 'topic' must be a non-empty string");
            }
        }

        var position = new StartPosition(StartKind.Earliest, null);
        if (spec.Options.TryGetValue("start", out var startRaw) && startRaw is not null)
        {
            var text = startRaw.ToString()!;
            if (text == "earliest")
            {
                position = new StartPosition(StartKind.Earliest, null);
            }
            else if (text == "latest")
            {
                position = new StartPosition(StartKind.Latest, null);
            }
            else if (DateTimeOffset.TryParse(text, CultureInfo.InvariantCulture,
                         DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var ts))
            {
                position = new StartPosition(StartKind.Timestamp, ts);
            }
            else
            {
                errors.Add($"dataset '{spec.Dataset}': 'start' must be earliest, latest, or an ISO-8601 timestamp; got '{text}'");
            }
        }

        var encoding = PayloadEncoding.Utf8;
        if (spec.Options.TryGetValue("encoding", out var encodingRaw) && encodingRaw is not null)
        {
            encoding = encodingRaw.ToString() switch
            {
                "utf8" => PayloadEncoding.Utf8,
                "base64" => PayloadEncoding.Base64,
                var other => Bad(errors, spec.Dataset, other),
            };
        }

        var prefix = $"dataset '{spec.Dataset}'";
        var fieldsRaw = spec.Options.GetValueOrDefault("fields");
        var fields = fieldsRaw is null ? null : JsonFields.Parse(fieldsRaw, prefix, errors);
        ValueFormat format;
        switch (spec.Options.GetValueOrDefault("format")?.ToString())
        {
            case null: format = fieldsRaw is null ? ValueFormat.Raw : ValueFormat.Json; break;
            case "json": format = ValueFormat.Json; break;
            case "avro": format = ValueFormat.Avro; break;
            case "json_schema": format = ValueFormat.JsonSchema; break;
            case var other:
                format = ValueFormat.Raw;
                errors.Add($"{prefix}: 'format' must be json, avro or json_schema; got '{other}'");
                break;
        }

        if (format == ValueFormat.Json && fieldsRaw is null)
        {
            errors.Add($"{prefix}: 'format: json' needs 'fields' naming the columns and their types");
        }

        if (format == ValueFormat.Avro && fieldsRaw is not null)
        {
            errors.Add($"{prefix}: 'fields' is for JSON values; an Avro value's columns come from its schema");
        }

        var subject = spec.Options.GetValueOrDefault("subject")?.ToString();
        if (subject is not null && (subject.Length == 0 || fieldsRaw is not null || format is not (ValueFormat.Avro or ValueFormat.JsonSchema)))
        {
            errors.Add($"{prefix}: 'subject' names the registry subject the columns come from, so it needs 'format: avro', or 'format: json_schema' without 'fields'");
        }

        var onInvalid = spec.Options.GetValueOrDefault("on_invalid")?.ToString();
        if (onInvalid is not (null or "fail" or "keep"))
        {
            errors.Add($"{prefix}: 'on_invalid' must be fail or keep; got '{onInvalid}'");
        }
        else if (onInvalid is not null && format == ValueFormat.Raw)
        {
            errors.Add($"{prefix}: 'on_invalid' needs 'format' or 'fields'");
        }

        return errors.Count == start ? new KafkaDatasetConfig(topic, position, encoding, format, fields, subject, onInvalid == "keep") : null;

        static PayloadEncoding Bad(List<string> errors, string dataset, string? value)
        {
            errors.Add($"dataset '{dataset}': 'encoding' must be utf8 or base64; got '{value}'");
            return PayloadEncoding.Utf8;
        }
    }
}
