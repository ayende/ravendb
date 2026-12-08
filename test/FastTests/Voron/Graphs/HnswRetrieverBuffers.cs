using System;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading;
using Sparrow.Server.Collections;
using Tests.Infrastructure;
using Voron;
using Voron.Data.Graphs;
using Voron.Global;
using Xunit;
using VectorEmbeddingType = Voron.Data.Graphs.VectorEmbeddingType;

namespace FastTests.Voron.Graphs;

public class HnswRetrieverBuffers(ITestOutputHelper output) : StorageTest(output)
{
    // Each search over a large posting list opens a decoder on the transaction allocator, whether it reads the list to the end or not.
    [RavenTheory(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    [InlineData(true)]
    [InlineData(false)]
    public void ExactSearchOverALargePostingListReleasesItsBuffers(bool readToTheEnd)
    {
        using var _ = Slice.From(Allocator, "test", out var treeName);
        var random = new Random(3);
        var entries = Enumerable.Range(0, 12_000).Select(i => (long)i * 400 + random.Next(1, 400)).ToArray();
        var vector = Enumerable.Range(0, 8).Select(_ => (float)(random.NextDouble() * 2 - 1)).ToArray();
        using (var wtx = Env.WriteTransaction())
        {
            Hnsw.Create(wtx.LowLevelTransaction, treeName, 8 * sizeof(float), 12, 16, VectorEmbeddingType.Single);
            using (var registration = Hnsw.RegistrationFor(wtx.LowLevelTransaction, treeName, random))
            {
                foreach (var entry in entries)
                    registration.Register(entry, MemoryMarshal.AsBytes(vector.AsSpan()));

                registration.Commit(CancellationToken.None);
            }

            wtx.Commit();
        }

        var filter = new GrowableBitArray(Allocator, entries[^1] + 1);
        for (var i = 0; i < entries.Length; i += 2)
            filter.Add(entries[i]);
        filter.Count = entries.Length / 2;
        var query = MemoryMarshal.AsBytes(vector.AsSpan()).ToArray();

        using var tx = Env.ReadTransaction();
        using (var state = new Hnsw.SearchState(tx.LowLevelTransaction, treeName))
            Assert.Equal(Constants.Graphs.VectorId.PostingList, state.GetNodeByIndex(state.GetNodeIndexById(1)).PostingListId & Constants.Graphs.VectorId.EnsureIsSingleMask);

        var matches = new long[64];
        var distances = new float[64];
        void Search()
        {
            using var retriever = Hnsw.ExactNearest(tx.LowLevelTransaction, treeName, 16, query, 0f, hasFilterMatch: true);
            for (var read = retriever.Fill(matches, distances, filter); readToTheEnd && read > 0; read = retriever.Fill(matches, distances, filter))
            {
            }
        }

        var allocator = tx.LowLevelTransaction.Allocator;
        Search();
        var allocated = allocator._currentlyAllocated;
        for (var i = 0; i < 10; i++)
            Search();
        // The decoder of a large posting list holds several KB, so ten searches that kept their decoders would keep more than 10 KB.
        var kept = allocator._currentlyAllocated - allocated;
        Assert.True(kept < 10 * 1024, $"ten searches kept {kept:N0} bytes");
    }
}
