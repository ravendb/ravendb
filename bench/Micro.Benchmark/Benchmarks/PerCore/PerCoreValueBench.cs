using BenchmarkDotNet.Attributes;
using Sparrow.Server.Threading;

namespace Micro.Benchmark.Benchmarks.PerCore;

/// <summary>
/// <see cref="PerCoreValue{TOp}"/> on a single thread. The value is created in the setup, only the operations are measured.
/// </summary>
public class PerCoreValueBench
{
    private const int Applies = 8;

    private PerCoreValue<PerCoreSum> _value;

    [GlobalSetup]
    public void Setup()
    {
        _value = new PerCoreValue<PerCoreSum>();
    }

    [Benchmark(OperationsPerInvoke = Applies)]
    public void Apply()
    {
        PerCoreValue<PerCoreSum> value = _value;
        value.Apply(1);
        value.Apply(1);
        value.Apply(1);
        value.Apply(1);
        value.Apply(1);
        value.Apply(1);
        value.Apply(1);
        value.Apply(1);
    }

    [Benchmark]
    public long Value() => _value.Value;

    [Benchmark]
    public void Reset() => _value.Reset(0);
}
