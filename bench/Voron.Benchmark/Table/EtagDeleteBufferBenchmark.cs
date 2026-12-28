using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Buffers.Binary;
using Sparrow.Server;
using Sparrow.Threading;
using Voron.Data.Tables;

namespace Voron.Benchmark.Table
{
    /// <summary>
    /// Updates random rows of a table shaped like the documents table (a key, a global and a per table etag index), and counts
    /// the distinct pages that each flush cycle modifies: those are the pages the flush writes to the data file. It runs with
    /// the etag delete buffer and without it.
    /// Run: dotnet run -c Release -- etag-delete-buffer [rows] [updates per transaction] [transactions per cycle] [cycles]
    /// </summary>
    public static unsafe class EtagDeleteBufferBenchmark
    {
        public static void Run(string[] args)
        {
            int rows = args.Length > 0 ? int.Parse(args[0]) : 2_000_000;
            int updatesPerTx = args.Length > 1 ? int.Parse(args[1]) : 1_000;
            int txPerCycle = args.Length > 2 ? int.Parse(args[2]) : 50;
            int cycles = args.Length > 3 ? int.Parse(args[3]) : 10;

            Console.WriteLine($"{rows:N0} rows, {updatesPerTx:N0} updates per transaction, {txPerCycle} transactions per flush cycle, {cycles} cycles");
            Console.WriteLine();
            Console.WriteLine("mode       | pages/tx | pages/cycle | pages/update | buffered deletes | buffer pages | seconds");
            Console.WriteLine("-----------|----------|-------------|--------------|------------------|--------------|--------");

            foreach (bool buffered in new[] { false, true })
                RunMode(buffered, rows, updatesPerTx, txPerCycle, cycles);
        }

        private static void RunMode(bool buffered, int rows, int updatesPerTx, int txPerCycle, int cycles)
        {
            var path = Path.Combine(Path.GetTempPath(), "etag-delete-buffer-" + Guid.NewGuid());
            EtagTree.DisabledForBenchmark = buffered == false;
            try
            {
                using var allocator = new ByteStringContext(SharedMultipleUseFlag.None);
                Slice.From(allocator, "AllEtags", out var globalName);
                Slice.From(allocator, "CollectionEtags", out var localName);
                var globalEtags = new TableSchema.FixedSizeKeyIndexDef { Name = globalName, IsGlobal = true, StartIndex = 1 };
                var localEtags = new TableSchema.FixedSizeKeyIndexDef { Name = localName, IsGlobal = false, StartIndex = 1 };
                var schema = new TableSchema()
                    .DefineKey(new TableSchema.IndexDef { StartIndex = 0, Count = 1 })
                    .DefineFixedSizeIndex(globalEtags)
                    .DefineFixedSizeIndex(localEtags);

                var options = StorageEnvironmentOptions.ForPathForTests(path);
                options.ManualFlushing = true;
                using var env = new StorageEnvironment(options);

                var payload = new byte[400];
                new Random(7).NextBytes(payload);
                var random = new Random(42);
                long etag = 0;

                using (var tx = env.WriteTransaction())
                {
                    schema.Create(tx, "docs", 16);
                    tx.Commit();
                }

                for (int start = 0; start < rows; start += 50_000)
                {
                    using var tx = env.WriteTransaction();
                    var table = tx.OpenTable(schema, "docs");
                    for (int row = start; row < Math.Min(start + 50_000, rows); row++)
                        Write(table, allocator, payload, row, ++etag);
                    tx.Commit();
                }
                env.FlushLogToDataFile();

                long totalTxPages = 0, totalCyclePages = 0;
                var cyclePages = new HashSet<long>();
                var sw = Stopwatch.StartNew();
                long bufferedDeletes = 0, bufferPages = 0;
                for (int cycle = 0; cycle < cycles; cycle++)
                {
                    cyclePages.Clear();
                    for (int t = 0; t < txPerCycle; t++)
                    {
                        using var tx = env.WriteTransaction();
                        var table = tx.OpenTable(schema, "docs");
                        for (int i = 0; i < updatesPerTx; i++)
                            Write(table, allocator, payload, random.Next(rows), ++etag);

                        // after the commit wrote the journal, so the drains that run at commit are counted too
                        tx.LowLevelTransaction.BeforeCommitFinalization += llt =>
                        {
                            totalTxPages += llt.DirtyPages.Count;
                            cyclePages.UnionWith(llt.DirtyPages);
                        };
                        var etagTree = table.GetEtagTree(localEtags);
                        bufferedDeletes = etagTree.NumberOfBufferedDeletes + table.GetEtagTree(globalEtags).NumberOfBufferedDeletes;
                        bufferPages = etagTree.DeleteBuffer.PageCount + table.GetEtagTree(globalEtags).DeleteBuffer.PageCount;
                        tx.Commit();
                    }

                    totalCyclePages += cyclePages.Count;
                    env.FlushLogToDataFile();
                }

                long updates = (long)cycles * txPerCycle * updatesPerTx;
                Console.WriteLine($"{(buffered ? "buffer" : "direct"),-10} | {totalTxPages / (double)(cycles * txPerCycle),8:N0} | {totalCyclePages / (double)cycles,11:N0} | {totalCyclePages / (double)updates,12:N3} | {bufferedDeletes,16:N0} | {bufferPages,12:N0} | {sw.Elapsed.TotalSeconds,6:N1}");
            }
            finally
            {
                EtagTree.DisabledForBenchmark = false;
                try
                {
                    Directory.Delete(path, recursive: true);
                }
                catch (IOException)
                {
                }
            }
        }

        private static void Write(Data.Tables.Table table, ByteStringContext allocator, byte[] payload, int row, long etag)
        {
            using (table.Allocate(out TableValueBuilder builder))
            using (Slice.From(allocator, $"docs/{row:D9}", out var id))
            {
                builder.Add(id);
                builder.Add(BinaryPrimitives.ReverseEndianness(etag));
                fixed (byte* p = payload)
                {
                    builder.Add(p, payload.Length);
                    table.Set(builder);
                }
            }
        }
    }
}
