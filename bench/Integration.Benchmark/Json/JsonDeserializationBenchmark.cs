using System;
using BenchmarkDotNet.Attributes;
using Raven.Client.Documents.Commands.Batches;
using Raven.Client.Documents.Indexes;
using Raven.Client.Json.Serialization;
using Raven.Client.ServerWide;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Commands;
using Raven.Server.ServerWide.Commands.Indexes;
using Sparrow.Json;

namespace Integration.Benchmark.Json;

/// <summary>
/// Reads JSON with the deserializers held by JsonDeserializationClient and JsonDeserializationCluster. A call such as
/// JsonDeserializationClient.PutResult(json) compiles both against a static Func field built at runtime and against
/// a generated static method, so the same benchmark runs before and after the deserializers are generated at build time.
/// </summary>
[MemoryDiagnoser]
[DisassemblyDiagnoser(maxDepth: 2)]
public class JsonDeserializationBenchmark
{
    private JsonOperationContext _context;
    private BlittableJsonReaderObject _putResult;
    private BlittableJsonReaderObject _indexes;
    private BlittableJsonReaderObject _databaseRecord;
    private BlittableJsonReaderObject _putIndexCommand;
    private Func<BlittableJsonReaderObject, CommandBase> _readCommand;

    [GlobalSetup]
    public void Setup()
    {
        _context = JsonOperationContext.ShortTermSingleUse();
        _putResult = JsonPayloads.PutResult(_context);
        _indexes = JsonPayloads.Indexes(_context);
        _databaseRecord = JsonPayloads.DatabaseRecord(_context);
        _putIndexCommand = JsonPayloads.PutIndexCommand(_context);

        // The cluster state machine looks commands up by name, the same way.
        _readCommand = JsonDeserializationCluster.Commands[nameof(PutIndexCommand)];

        // Make sure every payload is read, so the benchmarks do not measure a reader that skips it.
        Check(ReadPutResult().ChangeVector != null, nameof(ReadPutResult));
        Check(ReadIndexes().Length == JsonPayloads.NumberOfIndexes, nameof(ReadIndexes));
        Check(ReadDatabaseRecord().Indexes.Count == JsonPayloads.NumberOfIndexes, nameof(ReadDatabaseRecord));
        Check(((PutIndexCommand)ReadPutIndexCommand()).Definition.Maps.Count == 1, nameof(ReadPutIndexCommand));
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _putResult.Dispose();
        _indexes.Dispose();
        _databaseRecord.Dispose();
        _putIndexCommand.Dispose();
        _context.Dispose();
    }

    [Benchmark]
    public PutResult ReadPutResult() => JsonDeserializationClient.PutResult(_putResult);

    [Benchmark]
    public IndexDefinition[] ReadIndexes() => JsonDeserializationClient.GetIndexesResponse(_indexes).Results;

    [Benchmark]
    public DatabaseRecord ReadDatabaseRecord() => JsonDeserializationCluster.DatabaseRecord(_databaseRecord);

    [Benchmark]
    public CommandBase ReadPutIndexCommand() => _readCommand(_putIndexCommand);

    private static void Check(bool condition, string benchmark)
    {
        if (condition == false)
            throw new InvalidOperationException($"{benchmark} did not read its payload.");
    }
}
