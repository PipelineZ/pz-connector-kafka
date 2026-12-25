using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using Pz.Connectors.Abstractions;

namespace Pz.Connector.Kafka;

internal sealed record SchemaRegistryConfig(Uri Url, string? Username, string? Password, string? Token);

internal sealed record SchemaReference(string Name, string Subject, int Version);

/// <summary>A schema as the registry stores it. <see cref="Type"/> is <c>AVRO</c>, <c>JSON</c> or
/// <c>PROTOBUF</c>.</summary>
internal sealed record RegisteredSchema(string Type, string Text, IReadOnlyList<SchemaReference> References);

/// <summary>The three read-only calls of the Confluent Schema Registry API a consumer needs. A schema never
/// changes under its id or its subject version, so both are cached for the life of the source.</summary>
internal sealed class SchemaRegistryClient : IDisposable
{
    private readonly HttpClient _http;
    private readonly KafkaRedactor _redactor;
    private readonly ConcurrentDictionary<string, RegisteredSchema?> _cache = new(StringComparer.Ordinal);

    public SchemaRegistryClient(SchemaRegistryConfig config, KafkaRedactor redactor, HttpMessageHandler? handler = null)
    {
        _redactor = redactor;
        _http = new HttpClient(handler ?? new SocketsHttpHandler { PooledConnectionLifetime = TimeSpan.FromMinutes(5) })
        {
            BaseAddress = new Uri(config.Url.AbsoluteUri.TrimEnd('/') + "/"),
            Timeout = TimeSpan.FromSeconds(30),
        };
        _http.DefaultRequestHeaders.Accept.ParseAdd("application/vnd.schemaregistry.v1+json, application/json");
        _http.DefaultRequestHeaders.Authorization = config switch
        {
            { Token: { } token } => new AuthenticationHeaderValue("Bearer", token),
            { Username: { } user } => new AuthenticationHeaderValue("Basic", Convert.ToBase64String(Encoding.UTF8.GetBytes($"{user}:{config.Password}"))),
            _ => null,
        };
    }

    /// <summary>The newest version of a subject. Not cached: it is asked for once per read.</summary>
    public async Task<RegisteredSchema> LatestAsync(string subject, CancellationToken ct) =>
        await GetAsync($"subjects/{Uri.EscapeDataString(subject)}/versions/latest", $"subject '{subject}'", ct).ConfigureAwait(false)
        ?? throw KafkaErrors.Fatal(
            $"the schema registry has no subject '{subject}'; set `subject:` on the dataset if the producer registers its schema under another name", _redactor);

    /// <summary>The schema a message names, or null when the registry does not know the id.</summary>
    public async Task<RegisteredSchema?> ByIdAsync(int id, CancellationToken ct)
    {
        var key = $"schemas/ids/{id}";
        if (!_cache.TryGetValue(key, out var schema))
        {
            _cache[key] = schema = await GetAsync(key, $"schema id {id}", ct).ConfigureAwait(false);
        }

        return schema;
    }

    public async Task<RegisteredSchema> ReferenceAsync(SchemaReference reference, CancellationToken ct)
    {
        var key = $"subjects/{Uri.EscapeDataString(reference.Subject)}/versions/{reference.Version}";
        if (!_cache.TryGetValue(key, out var schema))
        {
            _cache[key] = schema = await GetAsync(key, $"subject '{reference.Subject}' version {reference.Version}", ct).ConfigureAwait(false);
        }

        return schema ?? throw KafkaErrors.Fatal(
            $"a schema refers to '{reference.Name}', but the schema registry has no subject '{reference.Subject}' version {reference.Version}", _redactor);
    }

    public void Dispose() => _http.Dispose();

    private async Task<RegisteredSchema?> GetAsync(string path, string what, CancellationToken ct)
    {
        try
        {
            using var response = await _http.GetAsync(path, ct).ConfigureAwait(false);
            if (response.StatusCode == HttpStatusCode.NotFound)
            {
                return null;
            }

            if (!response.IsSuccessStatusCode)
            {
                var status = (int)response.StatusCode;
                var message = $"the schema registry answered HTTP {status} for {what}";
                throw status is 401 or 403
                    ? KafkaErrors.Fatal(message + "; check the credentials under `schema_registry:`", _redactor)
                    : status is 408 or 429 or >= 500 ? KafkaErrors.Transient(message, _redactor) : KafkaErrors.Fatal(message, _redactor);
            }

            await using var body = await response.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
            using var document = await JsonDocument.ParseAsync(body, cancellationToken: ct).ConfigureAwait(false);
            var root = document.RootElement;
            return new RegisteredSchema(
                root.TryGetProperty("schemaType", out var type) ? type.GetString() ?? "AVRO" : "AVRO",
                root.GetProperty("schema").GetString()!,
                root.TryGetProperty("references", out var references) && references.ValueKind == JsonValueKind.Array
                    ? [.. references.EnumerateArray().Select(r => new SchemaReference(
                        r.GetProperty("name").GetString()!, r.GetProperty("subject").GetString()!, r.GetProperty("version").GetInt32()))]
                    : []);
        }
        catch (Exception ex) when (ex is HttpRequestException or IOException || (ex is OperationCanceledException && !ct.IsCancellationRequested))
        {
            throw KafkaErrors.Transient($"the schema registry did not answer for {what}: {ex.Message}", _redactor);
        }
        catch (Exception ex) when (ex is JsonException or KeyNotFoundException or InvalidOperationException)
        {
            throw KafkaErrors.Fatal($"what answered for {what} is not a schema registry; check `schema_registry: url:`", _redactor);
        }
    }
}
