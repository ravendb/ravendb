using System.Runtime.CompilerServices;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Engines;
using Raven.Client.Json.Serialization;
using Raven.Client.ServerWide;
using Raven.Server.Json;
using Raven.Server.ServerWide;
using Sparrow.Json;

namespace Integration.Benchmark.Json;

/// <summary>
/// What it costs to get the deserializers ready, measured once per new process. When they are built at runtime, the static
/// constructor of each class that holds them builds and compiles an expression tree for every one. When they are generated,
/// the first call pays only for the JIT of the methods it reaches.
/// </summary>
[SimpleJob(RunStrategy.ColdStart, launchCount: 20, warmupCount: 0, iterationCount: 1)]
public class JsonDeserializationStartupBenchmark
{
    private JsonOperationContext _context;
    private BlittableJsonReaderObject _databaseRecord;

    [GlobalSetup(Target = nameof(FirstDatabaseRecordRead))]
    public void Setup()
    {
        _context = JsonOperationContext.ShortTermSingleUse();
        _databaseRecord = JsonPayloads.DatabaseRecord(_context);
    }

    [GlobalCleanup(Target = nameof(FirstDatabaseRecordRead))]
    public void Cleanup()
    {
        _databaseRecord.Dispose();
        _context.Dispose();
    }

    [Benchmark]
    public void ClientClassConstructor() => RuntimeHelpers.RunClassConstructor(typeof(JsonDeserializationClient).TypeHandle);

    [Benchmark]
    public void ServerClassConstructor() => RuntimeHelpers.RunClassConstructor(typeof(JsonDeserializationServer).TypeHandle);

    [Benchmark]
    public void ClusterClassConstructor() => RuntimeHelpers.RunClassConstructor(typeof(JsonDeserializationCluster).TypeHandle);

    [Benchmark]
    public DatabaseRecord FirstDatabaseRecordRead() => JsonDeserializationCluster.DatabaseRecord(_databaseRecord);
}
