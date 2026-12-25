using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Logging;
using Pz.Connectors.Abstractions;

namespace Pz.Connector.Kafka;

/// <summary>Every dataset is feed-shaped (<see cref="NaturalReadShape.Feed"/>): the connector owns
/// the resume position. There is no native scan -- the token only exists once the partition has
/// been drained over the data plane -- and exactly one pz partition, because the engine captures
/// one sync-state candidate per dataset.</summary>
internal sealed class KafkaSource(
    KafkaConnectionConfig connection, IKafkaClientFactory factory, ILogger logger, HttpMessageHandler? registryHandler = null)
    : ISource, INaturalReadShapeSource
{
    private readonly SchemaRegistryClient? _registry =
        connection.SchemaRegistry is { } config ? new SchemaRegistryClient(config, connection.Redactor, registryHandler) : null;
    private readonly ConcurrentDictionary<KafkaDatasetConfig, ValueLayout?> _layouts = new();

    public NaturalReadShape GetNaturalReadShape(DatasetSpec spec) => NaturalReadShape.Feed;

    public async ValueTask<DatasetSchema> GetSchemaAsync(DatasetSpec spec, CancellationToken ct)
    {
        var layout = await LayoutAsync(ParseDataset(spec), spec.Dataset, ct).ConfigureAwait(false);
        return new DatasetSchema(layout?.Schema ?? EnvelopeBatchBuilder.Schema);
    }

    public bool TryGetNativeScan(DatasetSpec spec, [NotNullWhen(true)] out NativeScan? scan)
    {
        scan = null;
        return false;
    }

    public async ValueTask<IReadOnlyList<IDatasetPartition>> PlanReadAsync(DatasetSpec spec, ReadHints hints, CancellationToken ct)
    {
        var dataset = ParseDataset(spec);
        var token = spec.PriorSyncState is { Length: > 0 } prior
            ? OffsetToken.Parse(prior, dataset.Topic, connection.Redactor)
            : null;
        var layout = await LayoutAsync(dataset, spec.Dataset, ct).ConfigureAwait(false);
        return [new KafkaPartition(connection, factory, dataset, token, logger, layout)];
    }

    public ValueTask DisposeAsync()
    {
        _registry?.Dispose();
        return ValueTask.CompletedTask;
    }

    /// <summary>Kept per dataset once it is known, never when finding it out failed.</summary>
    private async ValueTask<ValueLayout?> LayoutAsync(KafkaDatasetConfig dataset, string name, CancellationToken ct)
    {
        // Declared fields are a fresh object at every parse, and cost nothing to lay out again.
        if (dataset.Fields is not null)
        {
            return await ValueLayout.CreateAsync(dataset, name, _registry, connection.Redactor, ct).ConfigureAwait(false);
        }

        return _layouts.TryGetValue(dataset, out var known)
            ? known
            : _layouts.GetOrAdd(dataset, await ValueLayout.CreateAsync(dataset, name, _registry, connection.Redactor, ct).ConfigureAwait(false));
    }

    private KafkaDatasetConfig ParseDataset(DatasetSpec spec)
    {
        var errors = new List<string>();
        return KafkaDatasetConfig.Parse(spec, errors)
            ?? throw KafkaErrors.Fatal(string.Join("; ", errors), connection.Redactor);
    }
}
