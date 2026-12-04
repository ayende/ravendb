using System;
using System.Collections.Concurrent;
using System.Diagnostics.Tracing;
using System.Linq;
using System.Threading;

namespace Micro.Benchmark.Benchmarks.Json
{
    // dotnet Micro.Benchmark.dll alloc-profile : sampled allocation breakdown (GCAllocationTick, ~100 KB per sample) of the direct-write paths
    internal static class DirectWriteAllocProfile
    {
        private sealed class Listener : EventListener
        {
            public readonly ConcurrentDictionary<string, long> Bytes = new();
            public volatile bool Recording;

            protected override void OnEventSourceCreated(EventSource source)
            {
                if (source.Name == "Microsoft-Windows-DotNETRuntime")
                    EnableEvents(source, EventLevel.Verbose, (EventKeywords)0x1);
            }

            protected override void OnEventWritten(EventWrittenEventArgs e)
            {
                if (Recording == false || e.EventName == null || e.EventName.StartsWith("GCAllocationTick") == false)
                    return;

                int typeIndex = e.PayloadNames.IndexOf("TypeName");
                int amountIndex = e.PayloadNames.IndexOf("AllocationAmount64");
                if (typeIndex < 0 || amountIndex < 0)
                    return;

                string type = (string)e.Payload[typeIndex];
                long amount = Convert.ToInt64(e.Payload[amountIndex]);
                Bytes.AddOrUpdate(type, amount, (_, v) => v + amount);
            }
        }

        public static void Run()
        {
            Profile("Batch body, direct, 100 Orders", () =>
            {
                var bench = new BatchCommandBodyBench { Documents = 100, DocumentShape = BatchCommandBodyBench.Shape.Order };
                bench.Setup();
                return (() => bench.DirectWrite().GetAwaiter().GetResult(), 3000);
            });

            Profile("Batch body, direct no-alloc, 100 Orders", () =>
            {
                var bench = new BatchCommandBodyBench { Documents = 100, DocumentShape = BatchCommandBodyBench.Shape.Order };
                bench.Setup();
                return (() => bench.DirectWriteNoAlloc().GetAwaiter().GetResult(), 3000);
            });

            Profile("Changes API, direct no-alloc, 1 connection x 100 changes", () =>
            {
                var bench = new DocumentChangeNotificationBench { Connections = 1 };
                bench.Setup();
                return (() => bench.DirectNoAlloc().GetAwaiter().GetResult(), 20000);
            });

            Profile("Changes API, direct, 1 connection x 100 changes", () =>
            {
                var bench = new DocumentChangeNotificationBench { Connections = 1 };
                bench.Setup();
                return (() => bench.Direct().GetAwaiter().GetResult(), 20000);
            });
        }

        private static void Profile(string name, Func<(Action Op, int Iterations)> create)
        {
            (Action op, int iterations) = create();
            for (int i = 0; i < 200; i++)
                op();

            using var listener = new Listener();
            Thread.Sleep(200);
            long before = GC.GetTotalAllocatedBytes(precise: true);
            listener.Recording = true;
            for (int i = 0; i < iterations; i++)
                op();
            listener.Recording = false;
            long total = GC.GetTotalAllocatedBytes(precise: true) - before;

            Console.WriteLine($"== {name}: {total / (double)iterations:N0} bytes/op (exact); sampled breakdown:");
            long sampled = listener.Bytes.Values.Sum();
            foreach ((string type, long bytes) in listener.Bytes.OrderByDescending(x => x.Value).Take(15))
                Console.WriteLine($"   {bytes * 100.0 / sampled,5:N1}%  ~{bytes / (double)iterations,8:N0} B/op  {type}");
        }
    }
}
