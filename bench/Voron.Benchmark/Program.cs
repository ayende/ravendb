using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Running;

namespace Voron.Benchmark
{
    public class Program
    {
#if DEBUG
        static void Main(string[] args) => BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args, new DebugInProcessConfig());
#else
        static void Main(string[] args)
        {
            if (args.Length > 0 && args[0] == "etag-delete-buffer")
            {
                Table.EtagDeleteBufferBenchmark.Run(args[1..]);
                return;
            }

            BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
        }
#endif
    }
}
