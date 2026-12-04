using System;
using System.Collections.Generic;
using System.IO;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
using Raven.Client.Documents.Conventions;
using Sparrow.Extensions;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Micro.Benchmark.Benchmarks.Json
{
    /// <summary>
    /// How the server writes documents for GET, queries and streaming: Raven.Server's WriteDocumentProperties
    /// (GetPropertyByIndex + WriteValue per top-level property, WriteObject below it) against blittable.WriteJsonTo.
    /// Each operation reads the stored documents into a fresh request context, as the server does per request.
    /// The server's extra metadata fields (@change-vector, @id, @last-modified, @flags) are left out of both.
    /// </summary>
    [Config(typeof(DirectWriteConfig))]
    public unsafe class ServerDocumentWriteBench
    {
        [Params(1, 100, 1000)]
        public int Documents;

        [Params(BatchCommandBodyBench.Shape.User, BatchCommandBodyBench.Shape.Order, BatchCommandBodyBench.Shape.LargeOrder)]
        public BatchCommandBodyBench.Shape DocumentShape;

        private JsonContextPool _pool;
        private JsonOperationContext _storage;
        private readonly List<(IntPtr Pointer, int Size)> _stored = new();
        private Stream _sink = Stream.Null;

        [GlobalSetup]
        public void Setup()
        {
            _pool = new JsonContextPool();
            _storage = JsonOperationContext.ShortTermSingleUse();
            var conventions = new DocumentConventions();

            for (int i = 0; i < Documents; i++)
            {
                object entity = DocumentShape switch
                {
                    BatchCommandBodyBench.Shape.User => Entities.NewUser(i),
                    BatchCommandBodyBench.Shape.Order => Entities.NewOrder(i, lines: 4),
                    _ => Entities.NewOrder(i, lines: 60)
                };

                BlittableJsonReaderObject document = conventions.Serialization.DefaultConverter.ToBlittable(entity, _storage);
                document.Modifications = new DynamicJsonValue(document)
                {
                    [Raven.Client.Constants.Documents.Metadata.Key] = new DynamicJsonValue
                    {
                        [Raven.Client.Constants.Documents.Metadata.Collection] = DocumentShape == BatchCommandBodyBench.Shape.User ? "Users" : "Orders",
                        [Raven.Client.Constants.Documents.Metadata.RavenClrType] = entity.GetType().FullName + ", Micro.Benchmark"
                    }
                };
                document = _storage.ReadObject(document, "doc");
                _stored.Add(((IntPtr)document.BasePointer, document.Size));
            }

            byte[] current = Capture(Current);
            byte[] direct = Capture(WriteJsonTo);
            Console.WriteLine($"// documents: {current.Length:N0} bytes; identical: {current.AsSpan().SequenceEqual(direct)}");
            if (current.AsSpan().SequenceEqual(direct) == false)
                throw new InvalidOperationException("Outputs differ");
        }

        [GlobalCleanup]
        public void Cleanup()
        {
            _storage.Dispose();
            _pool.Dispose();
        }

        private byte[] Capture(Func<Task> run)
        {
            var ms = new MemoryStream();
            _sink = ms;
            run().GetAwaiter().GetResult();
            _sink = Stream.Null;
            return ms.ToArray();
        }

        [Benchmark(Baseline = true, Description = "Current: WriteDocumentProperties (GetPropertyByIndex + WriteValue)")]
        public async Task Current()
        {
            using (_pool.AllocateOperationContext(out JsonOperationContext ctx))
            await using (var writer = new AsyncBlittableJsonTextWriter(ctx, _sink))
            {
                writer.WriteStartArray();
                for (int i = 0; i < _stored.Count; i++)
                {
                    if (i > 0)
                        writer.WriteComma();

                    using var data = new BlittableJsonReaderObject((byte*)_stored[i].Pointer, _stored[i].Size, ctx);
                    WriteDocumentLikeServer(writer, ctx, data);
                }
                writer.WriteEndArray();
            }
        }

        [Benchmark(Description = "WriteJsonTo: walk blittable memory")]
        public async Task WriteJsonTo()
        {
            using (_pool.AllocateOperationContext(out JsonOperationContext ctx))
            await using (var writer = new AsyncBlittableJsonTextWriter(ctx, _sink))
            {
                writer.WriteStartArray();
                for (int i = 0; i < _stored.Count; i++)
                {
                    if (i > 0)
                        writer.WriteComma();

                    using var data = new BlittableJsonReaderObject((byte*)_stored[i].Pointer, _stored[i].Size, ctx);
                    data.WriteJsonTo(writer);
                }
                writer.WriteEndArray();
            }
        }

        // Raven.Server.Json.BlittableJsonTextWriterExtensions.WriteDocumentProperties, metadata written as stored
        private static void WriteDocumentLikeServer(AbstractBlittableJsonTextWriter writer, JsonOperationContext context, BlittableJsonReaderObject data)
        {
            writer.WriteStartObject();
            var first = true;
            BlittableJsonReaderObject metadata = null;
            var metadataField = context.GetLazyStringForFieldWithCaching(Raven.Client.Constants.Documents.Metadata.Key);

            var prop = new BlittableJsonReaderObject.PropertyDetails();
            using (var buffers = data.GetPropertiesByInsertionOrder())
            {
                for (var i = 0; i < buffers.Size; i++)
                {
                    data.GetPropertyByIndex(buffers.Properties[i], ref prop);
                    if (metadataField.Equals(prop.Name))
                    {
                        metadata = (BlittableJsonReaderObject)prop.Value;
                        continue;
                    }

                    if (first == false)
                        writer.WriteComma();
                    first = false;
                    writer.WritePropertyName(prop.Name);
                    writer.WriteValue(prop.Token & BlittableJsonReaderBase.TypesMask, prop.Value);
                }
            }

            if (first == false)
                writer.WriteComma();
            writer.WritePropertyName(Raven.Client.Constants.Documents.Metadata.Key);
            writer.WriteObject(metadata);
            writer.WriteEndObject();
        }
    }

    /// <summary>
    /// The bulk_docs reply: TransactionMergedCommand.AddPutResult builds one DynamicJsonValue per PUT on the merger thread,
    /// and the handler writes them with context.Write. Direct = keep the put results, write them at the end.
    /// </summary>
    [Config(typeof(DirectWriteConfig))]
    public class BatchReplyBench
    {
        [Params(1, 10, 100)]
        public int Commands;

        private JsonContextPool _pool;
        private PutResult[] _results;
        private Stream _sink = Stream.Null;

        public struct PutResult
        {
            public string Id;
            public string Collection;
            public string ChangeVector;
            public DateTime LastModified;
        }

        [GlobalSetup]
        public void Setup()
        {
            _pool = new JsonContextPool();
            _results = new PutResult[Commands];
            for (int i = 0; i < Commands; i++)
            {
                _results[i] = new PutResult
                {
                    Id = "orders/" + i + "-A",
                    Collection = "Orders",
                    ChangeVector = "A:" + (1000 + i) + "-Lk3B2N0pUkWvQWpWVvTDUQ",
                    LastModified = new DateTime(2026, 12, 4, 10, 0, 0, DateTimeKind.Utc).AddTicks(i * 12345)
                };
            }

            byte[] current = Capture(Current);
            byte[] direct = Capture(Direct);
            Console.WriteLine($"// reply: {current.Length:N0} bytes; identical: {current.AsSpan().SequenceEqual(direct)}");
            if (current.AsSpan().SequenceEqual(direct) == false)
                throw new InvalidOperationException("Outputs differ:\n" + System.Text.Encoding.UTF8.GetString(current) + "\n" + System.Text.Encoding.UTF8.GetString(direct));
        }

        [GlobalCleanup]
        public void Cleanup() => _pool.Dispose();

        private byte[] Capture(Func<Task> run)
        {
            var ms = new MemoryStream();
            _sink = ms;
            run().GetAwaiter().GetResult();
            _sink = Stream.Null;
            return ms.ToArray();
        }

        // AddPutResult, run once per PUT on the merger thread
        private DynamicJsonArray BuildReplyOnMerger()
        {
            var reply = new DynamicJsonArray();
            foreach (PutResult r in _results)
            {
                reply.Add(new DynamicJsonValue
                {
                    ["Type"] = "PUT",
                    [Raven.Client.Constants.Documents.Metadata.Id] = r.Id,
                    [Raven.Client.Constants.Documents.Metadata.Collection] = r.Collection,
                    [Raven.Client.Constants.Documents.Metadata.ChangeVector] = r.ChangeVector,
                    [Raven.Client.Constants.Documents.Metadata.LastModified] = r.LastModified
                });
            }

            return reply;
        }

        [Benchmark(Description = "Merger part, current: a DJV per PUT")]
        public DynamicJsonArray CurrentMergerPart() => BuildReplyOnMerger();

        [Benchmark(Description = "Merger part, direct: keep the put results")]
        public PutResult[] DirectMergerPart()
        {
            var kept = new PutResult[_results.Length];
            for (int i = 0; i < _results.Length; i++)
                kept[i] = _results[i];
            return kept;
        }

        [Benchmark(Baseline = true, Description = "Total, current: DJV per PUT + context.Write")]
        public async Task Current()
        {
            DynamicJsonArray results = BuildReplyOnMerger();
            using (_pool.AllocateOperationContext(out JsonOperationContext ctx))
            await using (var writer = new AsyncBlittableJsonTextWriter(ctx, _sink))
            {
                ctx.Write(writer, new DynamicJsonValue
                {
                    ["Results"] = results
                });
            }
        }

        [Benchmark(Description = "Total, direct: keep results + write directly")]
        public async Task Direct()
        {
            PutResult[] kept = DirectMergerPart();
            using (_pool.AllocateOperationContext(out JsonOperationContext ctx))
            await using (var writer = new AsyncBlittableJsonTextWriter(ctx, _sink))
            {
                writer.WriteStartObject();
                writer.WritePropertyName("\"Results\":"u8);
                writer.WriteStartArray();
                for (int i = 0; i < kept.Length; i++)
                {
                    if (i > 0)
                        writer.WriteComma();

                    writer.WriteStartObject();
                    writer.WritePropertyName("\"Type\":"u8);
                    writer.WriteRawString("\"PUT\""u8);
                    writer.WriteComma();
                    writer.WritePropertyName("\"@id\":"u8);
                    NoAllocWriter.WriteString(writer, kept[i].Id);
                    writer.WriteComma();
                    writer.WritePropertyName("\"@collection\":"u8);
                    NoAllocWriter.WriteString(writer, kept[i].Collection);
                    writer.WriteComma();
                    writer.WritePropertyName("\"@change-vector\":"u8);
                    NoAllocWriter.WriteString(writer, kept[i].ChangeVector);
                    writer.WriteComma();
                    writer.WritePropertyName("\"@last-modified\":"u8);
                    writer.WriteDateTime(kept[i].LastModified, kept[i].LastModified.Kind == DateTimeKind.Utc);
                    writer.WriteEndObject();
                }
                writer.WriteEndArray();
                writer.WriteEndObject();
            }
        }
    }
}
