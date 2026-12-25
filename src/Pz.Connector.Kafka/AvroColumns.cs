using System.Buffers;
using System.Data.SqlTypes;
using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Avro;
using Avro.Generic;
using Field = Apache.Arrow.Field;
using MapSchema = Avro.MapSchema;
using Schema = Avro.Schema;

namespace Pz.Connector.Kafka;

/// <summary>An Avro schema as Arrow columns, and decoded Avro values as the cells of them. Every Avro type
/// has a column type here. What a column cannot express -- a union of several types, a record that contains
/// itself, a record without fields -- is its JSON text.</summary>
internal static class AvroColumns
{
    private const int MaxDecimalPrecision = 38;

    /// <summary>One column per field of a record; any other schema is a single column, <c>value</c>.</summary>
    public static IReadOnlyList<Field> Columns(Schema schema) => schema is RecordSchema record
        ? [.. record.Fields.Select(f => new Field(f.Name, Type(f.Schema), nullable: true))]
        : [new Field("value", Type(schema), nullable: true)];

    public static IArrowType Type(Schema schema) => Type(schema, []);

    private static IArrowType Type(Schema schema, HashSet<string> open)
    {
        switch (schema)
        {
            case LogicalSchema logical:
                return LogicalType(logical) ?? Type(logical.BaseSchema, open);
            case UnionSchema union:
                return Single(union) is { } only ? Type(only, open) : StringType.Default;
            case ArraySchema array:
                return new ListType(new Field("item", Type(array.ItemSchema, open), nullable: true));
            case MapSchema map:
                return new MapType(new Field("key", StringType.Default, false), new Field("value", Type(map.ValueSchema, open), true));
            case RecordSchema record:
                if (record.Count == 0 || Recurs(record, record, []) || !open.Add(record.Fullname))
                {
                    return StringType.Default;
                }

                var type = new StructType([.. record.Fields.Select(f => new Field(f.Name, Type(f.Schema, open), true))]);
                open.Remove(record.Fullname);
                return type;
            default:
                return schema.Tag switch
                {
                    Schema.Type.Boolean => BooleanType.Default,
                    Schema.Type.Int => Int32Type.Default,
                    Schema.Type.Long => Int64Type.Default,
                    Schema.Type.Float or Schema.Type.Double => DoubleType.Default,
                    _ => StringType.Default, // string, enum, null; bytes and fixed as base64
                };
        }
    }

    private static IArrowType? LogicalType(LogicalSchema schema) => schema.LogicalTypeName switch
    {
        "decimal" => Precision(schema) is <= MaxDecimalPrecision and var precision ? new Decimal128Type(precision, Scale(schema)) : StringType.Default,
        "date" => Date32Type.Default,
        "timestamp-millis" or "timestamp-micros" => new TimestampType(TimeUnit.Microsecond, "+00:00"),
        "local-timestamp-millis" or "local-timestamp-micros" => new TimestampType(TimeUnit.Microsecond, (string?)null),
        "time-millis" or "time-micros" or "uuid" => StringType.Default,
        _ => null,
    };

    private static int Precision(LogicalSchema schema) => int.Parse(schema.GetProperty("precision"), CultureInfo.InvariantCulture);

    private static int Scale(LogicalSchema schema) => int.TryParse(schema.GetProperty("scale"), CultureInfo.InvariantCulture, out var scale) ? scale : 0;

    /// <summary>The one non-null branch of a union, or null when there are several or none.</summary>
    private static Schema? Single(UnionSchema union)
    {
        var branches = union.Schemas.Where(s => s.Tag != Schema.Type.Null).ToList();
        return branches.Count == 1 ? branches[0] : null;
    }

    private static bool Recurs(RecordSchema target, Schema schema, HashSet<string> seen) => schema switch
    {
        RecordSchema record => seen.Add(record.Fullname) && record.Fields.Any(f => f.Schema is RecordSchema r && r.Fullname == target.Fullname || Recurs(target, f.Schema, seen)),
        UnionSchema union => union.Schemas.Any(s => s is RecordSchema r && r.Fullname == target.Fullname || Recurs(target, s, seen)),
        ArraySchema array => array.ItemSchema is RecordSchema r && r.Fullname == target.Fullname || Recurs(target, array.ItemSchema, seen),
        MapSchema map => map.ValueSchema is RecordSchema r && r.Fullname == target.Fullname || Recurs(target, map.ValueSchema, seen),
        _ => false,
    };

    /// <summary>A decoded value as the cell of a column of <paramref name="type"/>, which is this schema's own
    /// <see cref="Type(Schema)"/>.</summary>
    public static object? Cell(Schema schema, object? value, IArrowType type)
    {
        if (value is null)
        {
            return null;
        }

        if (schema is LogicalSchema logical && LogicalType(logical) is null)
        {
            schema = logical.BaseSchema;
        }

        if (schema is UnionSchema union)
        {
            return Single(union) is { } only ? Cell(only, value, type) : Json(value);
        }

        switch (type)
        {
            case ListType list:
                var items = ((ArraySchema)schema).ItemSchema;
                return ((System.Collections.IEnumerable)value).Cast<object?>().Select(v => Cell(items, v, list.ValueDataType)).ToList();
            case MapType map:
                var values = ((MapSchema)schema).ValueSchema;
                return ((IDictionary<string, object>)value).ToDictionary(e => (object)e.Key, e => Cell(values, e.Value, map.ValueField.DataType));
            case StructType row:
                var record = (GenericRecord)value;
                return row.Fields.Zip(((RecordSchema)schema).Fields).ToDictionary(
                    f => f.First.Name, f => Cell(f.Second.Schema, record.GetValue(f.Second.Pos), f.First.DataType), StringComparer.Ordinal);
            case Decimal128Type number:
                var exact = (AvroDecimal)value;
                return exact.Scale == number.Scale && BigInteger.Abs(exact.UnscaledValue) < BigInteger.Pow(10, number.Precision)
                    ? SqlDecimal.Parse(Digits(exact))
                    : throw new OverflowException(); // more digits than the schema allows
            case Date32Type:
                return DateOnly.FromDateTime((DateTime)value);
            case TimestampType:
                // The library turns a local timestamp into the machine's zone; going back to UTC undoes it and
                // leaves the wall-clock time that was written.
                return new DateTimeOffset(((DateTime)value).ToUniversalTime());
            case DoubleType:
                return System.Convert.ToDouble(value, CultureInfo.InvariantCulture);
            case StringType:
                return value is GenericRecord ? Json(value) : Text(value);
            default:
                return value;
        }
    }

    private static string Text(object value) => value switch
    {
        string s => s,
        GenericEnum e => e.Value,
        byte[] bytes => System.Convert.ToBase64String(bytes),
        GenericFixed bytes => System.Convert.ToBase64String(bytes.Value),
        AvroDecimal number => Digits(number),
        TimeSpan time => time.ToString(@"hh\:mm\:ss\.ffffff", CultureInfo.InvariantCulture),
        DateTime at => at.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff'Z'", CultureInfo.InvariantCulture),
        IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
        _ => value.ToString() ?? "",
    };

    private static string Digits(AvroDecimal value)
    {
        var digits = BigInteger.Abs(value.UnscaledValue).ToString(CultureInfo.InvariantCulture).PadLeft(value.Scale + 1, '0');
        var text = value.Scale == 0 ? digits : $"{digits[..^value.Scale]}.{digits[^value.Scale..]}";
        return value.UnscaledValue.Sign < 0 ? "-" + text : text;
    }

    /// <summary>Any decoded value as JSON text.</summary>
    public static string Json(object value)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            Write(writer, value);
        }

        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    private static void Write(Utf8JsonWriter writer, object? value)
    {
        switch (value)
        {
            case null: writer.WriteNullValue(); break;
            case bool b: writer.WriteBooleanValue(b); break;
            case int i: writer.WriteNumberValue(i); break;
            case long l: writer.WriteNumberValue(l); break;
            case float f when float.IsFinite(f): writer.WriteNumberValue(f); break;
            case double d when double.IsFinite(d): writer.WriteNumberValue(d); break;
            case GenericRecord record:
                writer.WriteStartObject();
                foreach (var field in record.Schema.Fields)
                {
                    writer.WritePropertyName(field.Name);
                    Write(writer, record.GetValue(field.Pos));
                }

                writer.WriteEndObject();
                break;
            case IDictionary<string, object> map:
                writer.WriteStartObject();
                foreach (var (key, item) in map)
                {
                    writer.WritePropertyName(key);
                    Write(writer, item);
                }

                writer.WriteEndObject();
                break;
            case string or byte[]: writer.WriteStringValue(Text(value)); break;
            case System.Collections.IEnumerable items:
                writer.WriteStartArray();
                foreach (var item in items)
                {
                    Write(writer, item);
                }

                writer.WriteEndArray();
                break;
            default: writer.WriteStringValue(Text(value)); break;
        }
    }
}
