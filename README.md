# Pz.Connector.Kafka

Apache Kafka source and sink for [PipelineZ](https://pipelinez.dev) (`pz`), served out of process.
A topic reads as a **feed**: every run lands the records between the offsets stored from the last
run and each partition's high watermark at the start of this one, and hands `pz` the new offsets as
the dataset's sync-state token. A sink output **appends**: one produced record per row.

## Installation

```yaml
# project.yml
connectors:
  - package: Pz.Connector.Kafka
    version: 0.1.0
```

`pz restore` installs the binary for your platform (linux-x64, linux-arm64, osx-arm64, win-x64) and
`pz run` spawns it. The package is self-contained (no .NET runtime needed); it is not Native AOT
because the Kafka client library does not support it.

## Connection

```yaml
# connections.yml
events:
  connector: kafka
  bootstrap_servers: ${KAFKA_BOOTSTRAP}
  security: sasl_ssl                 # plaintext (default) | ssl | sasl_plaintext | sasl_ssl
  sasl:
    mechanism: PLAIN                 # PLAIN | SCRAM-SHA-256 | SCRAM-SHA-512 | OAUTHBEARER
    username: ${KAFKA_API_KEY}
    password: ${KAFKA_API_SECRET}
  ssl:                               # optional; relative paths resolve against the project directory
    ca_location: certs/ca.pem
    certificate_location: certs/client.pem
    key_location: certs/client.key
    key_password: ${KAFKA_KEY_PASSWORD}
  client_id: pz                      # optional
  idle_timeout: 60                   # optional, seconds of silence before a read or a commit fails transiently
  group_id: pz-orders                # optional; offsets are committed here after each read, for lag dashboards only
  client:                            # optional escape hatch: raw librdkafka properties
    socket.timeout.ms: 30000
  schema_registry:                   # optional; needed for `format: avro` and `format: json_schema`
    url: https://registry.example.com
    username: ${REGISTRY_KEY}        # with password, or a bearer token: instead
    password: ${REGISTRY_SECRET}
```

`idle_timeout` bounds silence in both directions: a read whose broker delivers no record for that
long fails transiently, and so does a sink commit whose producer out-queue stops shrinking for that
long. The best-effort `group_id` commit after a read is given the same budget, then abandoned with
a warning; the read's stored offsets never depend on it.

A `client:` key that a typed key already sets (`security.protocol`, `sasl.*`, `ssl.*.location`,
`client.id`, `group.id`, `bootstrap.servers`) is refused: set each thing in one place. Passwords,
and any `client:` key containing `password`, `secret`, or `token`, are redacted from every error.
Confluent Cloud is `security: sasl_ssl` with `mechanism: PLAIN` and the API key/secret.

## Reading a topic

```yaml
  entities:
    orders:
      read:
        topic: orders            # optional; defaults to the entity name
        start: earliest          # earliest (default) | latest | 2026-01-01T00:00:00Z
        encoding: utf8           # utf8 (default) | base64
        # typed columns, all optional:
        format: avro             # json | avro | json_schema
        subject: orders-value    # avro, json_schema: defaults to <topic>-value
        on_invalid: fail         # fail (default) | keep
```

Every record lands as one row. Without `format:` or `fields:`:

| column | type | |
|---|---|---|
| `topic` | varchar | |
| `partition` | integer | |
| `offset` | bigint | |
| `timestamp` | timestamp (UTC) | the record's timestamp |
| `key` | varchar, nullable | text, or base64 of the raw bytes with `encoding: base64` |
| `value` | varchar, nullable | text, or base64 |
| `headers` | varchar | JSON object `name → value`; a repeated name becomes an array |

Decode in SQL: `json_extract_string(value, '$.customer')`. With `encoding: utf8` a key or value that
is not valid UTF-8 fails the read, naming the record; switch that dataset to `base64`.

### Typed columns

`format:` reads the value into columns of its own instead of one text column.

| `format:` | the value is | the columns come from |
|---|---|---|
| `json` | plain JSON | `fields:` |
| `avro` | written by a schema registry Avro serializer | the subject's latest schema |
| `json_schema` | written by a schema registry JSON Schema serializer | the subject's latest schema, or `fields:` |

```yaml
        fields:                  # `fields:` alone means format: json
          order_id: bigint
          customer.name: varchar # a dotted name is a path into nested objects
          total: decimal
          tags: varchar[]
          extra: json            # any value, as its JSON text
```

Types under `fields:` are those of a `columns:` contract (`int`, `bigint`, `double`, `decimal`, `varchar`,
`boolean`, `date`, `timestamp`, and nested `varchar[]`, `struct(...)`, `map(...)`), or `json`.

The value's columns come first. The columns above follow, except `value`, each with a leading underscore
(`_topic`, `_partition`, `_offset`, `_timestamp`, `_key`, `_headers`) so that they cannot clash with the
value's own names, and `_tombstone`, true for a record with a null value. A key that a registry serializer
wrote lands as its text, or as JSON when it is a record.

Avro records and arrays become structs and lists, `decimal` keeps its precision and scale, enums and
UUIDs are text, `bytes` and `fixed` are base64. A record written with an older or newer schema than the
subject's latest is resolved to it by Avro's own rules, so a new field needs no change here; the columns
themselves follow the latest schema from the next run on. A union of several types, a record that contains
itself, and a JSON Schema property without one definite type land as JSON text. Protobuf is not supported.

A value that does not fit its columns fails the read naming the record and the field; nothing is rounded or
turned into text to make it fit. One such record stops the feed at the same place every run. With
`on_invalid: keep` it lands instead with every value column null and its content in an extra column,
`_invalid` (null for every good record; `base64:` and the bytes when it is not text), so you can filter on it.

`start:` applies only when no offsets are stored for a partition: the first run, `--full-refresh`,
or a partition added since. A stored offset that retention has already dropped fails the run
(non-transient) rather than skipping records; recover with `pz run --full-refresh` or edit the
dataset's state with `pz state`.

A feed dataset paired with an `append` output needs `duplicates: accept` on that output
(`PZ0214`): a retried run can re-deliver a slice.

## Writing a topic

```yaml
  entities:
    order_events:
      write:
        topic: order-events      # optional; defaults to the entity name
        strategy: append         # the only strategy kafka supports
        key: order_id            # optional column (varchar, integer, or bigint)
        value: payload           # optional varchar column sent verbatim; omit for whole-row JSON
        headers: [source]        # optional columns sent as string headers
        compression: zstd        # none (default) | gzip | snappy | lz4 | zstd
```

Without `value:`, each row becomes a JSON object of every column not named in `key:` or
`headers:`: integers and doubles as numbers, decimals as strings (every digit of a 38-digit
value), booleans, structs and maps as JSON objects, lists as JSON arrays, dates as `yyyy-MM-dd`, timestamps as `yyyy-MM-ddTHH:mm:ss.ffffffZ`, nulls as
`null`. The producer is idempotent with `acks=all`; commit flushes and fails if any record was not
acknowledged. Delivery across runs is at-least-once, as for every `append` output. The topic must
already exist.

A row whose `value:` column is null produces a record with a null value -- on a compacted topic that
is a tombstone, deleting the key, not a skipped row. Without `value:`, the whole-row JSON carries
only pz's type matrix -- varchar, integer, bigint, double, decimal, boolean, date, timestamp, and struct, list and map of those -- and a
column of any other type is refused when the write starts, before a record is produced, naming the
column: name a `value:` column, or drop it from the pipeline's projection. A `key:` or `headers:`
column must be a flat value: a struct, list or map there is refused, naming the column.

## Development

```bash
dotnet build Pz.Connector.Kafka.slnx -c Release
dotnet test Pz.Connector.Kafka.slnx -c Release --no-build                                  # broker facts need docker; they SKIP without it
dotnet publish src/Pz.Connector.Kafka -c Release -r linux-x64                               # stage the host RID
dotnet pack src/Pz.Connector.Kafka -c Release -o packages                                  # nupkg with pz.connector.json
```

On a cold NuGet cache, restore the RID explicitly first (`dotnet restore src/Pz.Connector.Kafka -r
linux-x64`) before publishing with `--no-restore`; `publish -r` alone can skip pulling the
RID-specific `Microsoft.NETCore.App.Runtime`/`Microsoft.AspNetCore.App.Runtime` packs this
self-contained build's `FrameworkReference` needs (NETSDK1112).

Releases are tag-triggered (`v*`) and publish to nuget.org through trusted publishing.
