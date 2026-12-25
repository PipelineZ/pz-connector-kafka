using System.Reflection;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Pz.Connectors.Abstractions;

namespace Pz.Connector.Kafka;

/// <summary>Apache Kafka for pz: a topic is a feed-shaped dataset resumed from per-partition offsets
/// the engine stores as the dataset's sync-state token; a sink output is an append-only produce.
/// Capabilities: <see cref="ConnectorCapabilities.SyncState"/> and <see cref="ConnectorCapabilities.ReportsStats"/> -- one token per dataset means
/// one pz partition per dataset, and there is no SQL fragment DuckDB could scan a broker with.</summary>
public sealed class KafkaConnector : IConnector, ISourceConnector, ISinkConnector
{
    private readonly ILoggerFactory _loggerFactory;
    private readonly IKafkaClientFactory _factory;

    public KafkaConnector(ILoggerFactory? loggerFactory = null)
        : this(loggerFactory, KafkaClientFactory.Instance)
    {
    }

    internal KafkaConnector(ILoggerFactory? loggerFactory, IKafkaClientFactory factory)
    {
        _loggerFactory = loggerFactory ?? NullLoggerFactory.Instance;
        _factory = factory;
    }

    public ConnectorInfo Info { get; } = new(
        "kafka",
        typeof(KafkaConnector).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
            ?? "0.0.0",
        ProtocolVersion.Major);

    public ConnectorCapabilities Capabilities => ConnectorCapabilities.SyncState | ConnectorCapabilities.ReportsStats | ConnectorCapabilities.NestedTypes;

    public string ConnectionConfigSchema => """
        { "type": "object", "required": ["bootstrap_servers"], "properties": {
            "bootstrap_servers": { "type": "string" },
            "security": { "enum": ["plaintext", "ssl", "sasl_plaintext", "sasl_ssl"] },
            "sasl": { "type": "object", "required": ["mechanism", "username", "password"], "properties": {
                "mechanism": { "enum": ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "OAUTHBEARER"] },
                "username": { "type": "string" }, "password": { "type": "string", "writeOnly": true } },
              "additionalProperties": false },
            "ssl": { "type": "object", "properties": {
                "ca_location": { "type": "string" }, "certificate_location": { "type": "string" },
                "key_location": { "type": "string" }, "key_password": { "type": "string", "writeOnly": true } },
              "additionalProperties": false },
            "client_id": { "type": "string" },
            "idle_timeout": { "type": "integer", "minimum": 1 },
            "group_id": { "type": "string" },
            "client": { "type": "object", "additionalProperties": { "type": ["string", "number", "boolean"] } },
            "schema_registry": { "type": "object", "required": ["url"], "properties": {
                "url": { "type": "string" }, "username": { "type": "string" },
                "password": { "type": "string", "writeOnly": true }, "token": { "type": "string", "writeOnly": true } },
              "additionalProperties": false },
            "base_dir": { "type": "string" } },
          "additionalProperties": false }
        """;

    public string DatasetConfigSchema => """
        { "type": "object", "properties": {
            "topic": { "type": "string" },
            "start": { "type": "string" },
            "encoding": { "enum": ["utf8", "base64"] },
            "format": { "enum": ["json", "avro", "json_schema"] },
            "fields": { "type": "object", "additionalProperties": { "type": "string" } },
            "subject": { "type": "string" },
            "on_invalid": { "enum": ["fail", "keep"] } },
          "additionalProperties": false }
        """;

    public ValueTask<ValidationResult> ValidateAsync(ConnectorConfig config, CancellationToken ct)
    {
        var errors = new List<string>();
        KafkaConnectionConfig.Parse(config, errors);
        return ValueTask.FromResult(errors.Count == 0 ? ValidationResult.Success : new ValidationResult(errors));
    }

    public async ValueTask<ConnectionCheck> CheckConnectionAsync(ConnectorConfig config, CancellationToken ct)
    {
        var errors = new List<string>();
        var connection = KafkaConnectionConfig.Parse(config, errors);
        if (connection is null)
        {
            return new ConnectionCheck(false, string.Join("; ", errors));
        }

        try
        {
            var brokers = await Task.Run(() =>
            {
                using var admin = _factory.CreateAdmin(connection.ClientProperties);
                return admin.GetMetadata(TimeSpan.FromSeconds(10)).Brokers.Count;
            }, ct).ConfigureAwait(false);
            return new ConnectionCheck(true, $"{brokers} broker(s)");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Every failure is a failed probe, never a crash: a `client:` property librdkafka
            // refuses throws out of the builder as an ArgumentException, and reporting it is the
            // whole point of the check. Cancellation is not a probe result and still propagates.
            return new ConnectionCheck(false, connection.Redactor.Redact(
                ex is KafkaException kafka ? $"{kafka.Error.Code}: {kafka.Error.Reason}" : ex.Message));
        }
    }

    ValueTask<ISource> ISourceConnector.OpenAsync(ConnectorConfig config, CancellationToken ct)
    {
        var connection = ParseOrThrow(config);
        return ValueTask.FromResult<ISource>(new KafkaSource(connection, _factory, _loggerFactory.CreateLogger<KafkaSource>()));
    }

    ValueTask<ISink> ISinkConnector.OpenAsync(ConnectorConfig config, CancellationToken ct)
    {
        var connection = ParseOrThrow(config);
        return ValueTask.FromResult<ISink>(new KafkaSink(connection, _factory, _loggerFactory.CreateLogger<KafkaSink>()));
    }

    private static KafkaConnectionConfig ParseOrThrow(ConnectorConfig config)
    {
        var errors = new List<string>();
        return KafkaConnectionConfig.Parse(config, errors)
            ?? throw new PzConnectorException("kafka: invalid connection config: " + string.Join("; ", errors), isTransient: false);
    }
}
