using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Columns;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Environments;
using BenchmarkDotNet.Jobs;
using Raven.Client.Documents.Changes;
using Raven.Client.Documents.Commands.Batches;
using Raven.Client.Documents.Conventions;
using Raven.Client.Documents.Session;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Sparrow.Utils;

namespace Micro.Benchmark.Benchmarks.Json
{
    internal sealed class DirectWriteConfig : ManualConfig
    {
        public DirectWriteConfig()
        {
            AddJob(new Job
            {
                Environment = { Platform = Platform.X64, Jit = Jit.RyuJit },
                Infrastructure = { Runtime = CoreRuntime.Core11_0 }
            }.WithWarmupCount(5).WithIterationCount(15));

            AddDiagnoser(BenchmarkDotNet.Diagnosers.MemoryDiagnoser.Default);
            AddColumnProvider(DefaultColumnProviders.Instance);
            AddLogger(BenchmarkDotNet.Loggers.ConsoleLogger.Default);
            AddExporter(BenchmarkDotNet.Exporters.MarkdownExporter.GitHub);
        }
    }

    /// <summary>
    /// The body of a SaveChanges batch: SingleNodeBatchCommand today (ToJson, ReadObject, WriteArray)
    /// against keeping the DynamicJsonValue and against writing each put directly.
    /// </summary>
    [Config(typeof(DirectWriteConfig))]
    public class BatchCommandBodyBench
    {
        public enum Shape
        {
            User,
            Order,
            LargeOrder
        }

        [Params(1, 10, 100)]
        public int Documents;

        [Params(Shape.User, Shape.Order, Shape.LargeOrder)]
        public Shape DocumentShape;

        private readonly DocumentConventions _conventions = new DocumentConventions();
        private JsonContextPool _pool;
        private JsonOperationContext _sessionContext;
        private List<object> _entities;
        private List<BenchPut> _commands;

        [GlobalSetup]
        public void Setup()
        {
            _pool = new JsonContextPool();
            _sessionContext = JsonOperationContext.ShortTermSingleUse();
            _entities = new List<object>();
            _commands = new List<BenchPut>();

            for (int i = 0; i < Documents; i++)
            {
                object entity = DocumentShape switch
                {
                    Shape.User => Entities.NewUser(i),
                    Shape.Order => Entities.NewOrder(i, lines: 4),
                    _ => Entities.NewOrder(i, lines: 60)
                };
                _entities.Add(entity);

                string collection = DocumentShape == Shape.User ? "Users" : "Orders";
                BlittableJsonReaderObject document = _conventions.Serialization.DefaultConverter.ToBlittable(entity, _sessionContext);
                document.Modifications = new DynamicJsonValue(document)
                {
                    [Raven.Client.Constants.Documents.Metadata.Key] = new DynamicJsonValue
                    {
                        [Raven.Client.Constants.Documents.Metadata.Collection] = collection,
                        [Raven.Client.Constants.Documents.Metadata.RavenClrType] = entity.GetType().FullName + ", Micro.Benchmark"
                    }
                };
                document = _sessionContext.ReadObject(document, "doc");

                _commands.Add(new BenchPut($"{collection.ToLowerInvariant()}/{i}-A", changeVector: null, originalChangeVector: null, document));
            }

            byte[] current = Capture(Current);
            byte[] djv = Capture(KeepDynamicJsonValue);
            byte[] direct = Capture(DirectWrite);
            byte[] noAlloc = Capture(DirectWriteNoAlloc);
            if (current.AsSpan().SequenceEqual(noAlloc) == false)
                throw new InvalidOperationException("No-alloc output differs:\n" + System.Text.Encoding.UTF8.GetString(current) + "\n" + System.Text.Encoding.UTF8.GetString(noAlloc));

            Console.WriteLine($"// body size: {current.Length:N0} bytes; djv identical: {current.AsSpan().SequenceEqual(djv)}; direct identical: {current.AsSpan().SequenceEqual(direct)}");
            if (current.AsSpan().SequenceEqual(direct) == false || current.AsSpan().SequenceEqual(djv) == false)
                throw new InvalidOperationException("Outputs differ:\n" + System.Text.Encoding.UTF8.GetString(current) + "\n" + System.Text.Encoding.UTF8.GetString(direct));
        }

        [GlobalCleanup]
        public void Cleanup()
        {
            _sessionContext.Dispose();
            _pool.Dispose();
        }

        private Stream _sink = Stream.Null;

        private byte[] Capture(Func<Task> run)
        {
            var ms = new MemoryStream();
            _sink = ms;
            run().GetAwaiter().GetResult();
            _sink = Stream.Null;
            return ms.ToArray();
        }

        // the session builds fresh documents on every SaveChanges, so no Modifications carry over between operations
        private void ResetDocuments()
        {
            foreach (BenchPut command in _commands)
                command.Document.Modifications = null;
        }

        [Benchmark(Baseline = true, Description = "Current: ToJson + ReadObject + WriteArray")]
        public async Task Current()
        {
            ResetDocuments();
            using (_pool.AllocateOperationContext(out JsonOperationContext ctx))
            {
                var commandsAsJson = new BlittableJsonReaderObject[_commands.Count];
                for (int i = 0; i < _commands.Count; i++)
                    commandsAsJson[i] = ctx.ReadObject(_commands[i].ToJson(_conventions, ctx), "command");

                await using (var writer = new AsyncBlittableJsonTextWriter(ctx, _sink))
                {
                    writer.WriteStartObject();
                    writer.WriteArray("Commands", commandsAsJson);
                    writer.WriteEndObject();
                }

                foreach (BlittableJsonReaderObject json in commandsAsJson)
                    json.Dispose();
            }
        }

        [Benchmark(Description = "ToJson + ctx.Write (no ReadObject)")]
        public async Task KeepDynamicJsonValue()
        {
            ResetDocuments();
            using (_pool.AllocateOperationContext(out JsonOperationContext ctx))
            {
                var commandsAsJson = new DynamicJsonValue[_commands.Count];
                for (int i = 0; i < _commands.Count; i++)
                    commandsAsJson[i] = _commands[i].ToJson(_conventions, ctx);

                await using (var writer = new AsyncBlittableJsonTextWriter(ctx, _sink))
                {
                    writer.WriteStartObject();
                    writer.WritePropertyName("Commands");
                    writer.WriteStartArray();
                    for (int i = 0; i < commandsAsJson.Length; i++)
                    {
                        if (i > 0)
                            writer.WriteComma();
                        ctx.Write(writer, commandsAsJson[i]);
                    }
                    writer.WriteEndArray();
                    writer.WriteEndObject();
                }
            }
        }

        [Benchmark(Description = "Direct WriteTo + WriteObject(document)")]
        public async Task DirectWrite()
        {
            ResetDocuments();
            using (_pool.AllocateOperationContext(out JsonOperationContext ctx))
            {
                await using (var writer = new AsyncBlittableJsonTextWriter(ctx, _sink))
                {
                    writer.WriteStartObject();
                    writer.WritePropertyName("Commands");
                    writer.WriteStartArray();
                    for (int i = 0; i < _commands.Count; i++)
                    {
                        if (i > 0)
                            writer.WriteComma();
                        _commands[i].WriteTo(writer, ctx);
                    }
                    writer.WriteEndArray();
                    writer.WriteEndObject();
                }
            }
        }

        [Benchmark(Description = "Direct, no allocations: WriteJsonTo + raw UTF-8")]
        public async Task DirectWriteNoAlloc()
        {
            ResetDocuments();
            using (_pool.AllocateOperationContext(out JsonOperationContext ctx))
            {
                await using (var writer = new AsyncBlittableJsonTextWriter(ctx, _sink))
                {
                    writer.WriteStartObject();
                    writer.WritePropertyName("\"Commands\":"u8);
                    writer.WriteStartArray();
                    for (int i = 0; i < _commands.Count; i++)
                    {
                        if (i > 0)
                            writer.WriteComma();
                        _commands[i].WriteToNoAlloc(writer, ctx);
                    }
                    writer.WriteEndArray();
                    writer.WriteEndObject();
                }
            }
        }

        [Benchmark(Description = "Reference: entity -> blittable (STJ), same docs")]
        public void EntityToBlittable()
        {
            using (_pool.AllocateOperationContext(out JsonOperationContext ctx))
            {
                foreach (object entity in _entities)
                    _conventions.Serialization.DefaultConverter.ToBlittable(entity, ctx).Dispose();
            }
        }

        private sealed class BenchPut : PutCommandDataBase<BlittableJsonReaderObject>
        {
            public BenchPut(string id, string changeVector, string originalChangeVector, BlittableJsonReaderObject document)
                : base(id, changeVector, originalChangeVector, document)
            {
            }

            public override void OnBeforeSaveChanges(InMemoryDocumentSessionOperations session)
            {
            }

            public void WriteToNoAlloc(AbstractBlittableJsonTextWriter writer, JsonOperationContext context)
            {
                writer.WriteStartObject();
                writer.WritePropertyName("\"Id\":"u8);
                NoAllocWriter.WriteString(writer, Id);
                writer.WriteComma();
                writer.WritePropertyName("\"ChangeVector\":"u8);
                NoAllocWriter.WriteString(writer, ChangeVector);
                writer.WriteComma();
                writer.WritePropertyName("\"Document\":"u8);
                if (Document.Modifications == null) // stands in for HasModificationsInTree(): O(1) for a fresh document
                    Document.WriteJsonTo(writer);
                else
                    context.Write(writer, Document);
                writer.WriteComma();
                writer.WritePropertyName("\"Type\":"u8);
                writer.WriteRawString("\"PUT\""u8);

                if (OriginalChangeVector != null)
                {
                    writer.WriteComma();
                    writer.WritePropertyName("\"OriginalChangeVector\":"u8);
                    NoAllocWriter.WriteString(writer, OriginalChangeVector);
                }

                writer.WriteEndObject();
            }

            // the proposed PutCommandDataBase.WriteTo: same properties and order as ToJson
            public void WriteTo(AbstractBlittableJsonTextWriter writer, JsonOperationContext context)
            {
                writer.WriteStartObject();
                writer.WritePropertyName(nameof(Id));
                writer.WriteString(Id);
                writer.WriteComma();
                writer.WritePropertyName(nameof(ChangeVector));
                writer.WriteString(ChangeVector);
                writer.WriteComma();
                writer.WritePropertyName(nameof(Document));
                if (Document.Modifications == null) // stands in for HasModificationsInTree(): O(1) for a fresh document
                    writer.WriteObject(Document);
                else
                    context.Write(writer, Document);
                writer.WriteComma();
                writer.WritePropertyName(nameof(Type));
                writer.WriteString(nameof(CommandType.PUT));

                if (OriginalChangeVector != null)
                {
                    writer.WriteComma();
                    writer.WritePropertyName(nameof(OriginalChangeVector));
                    writer.WriteString(OriginalChangeVector);
                }

                writer.WriteEndObject();
            }
        }
    }

    /// <summary>
    /// One document change sent to N Changes API connections: ChangesClientConnection today
    /// (ToJson + CreateValueToSend per connection, ctx.Write) against direct writing and against serializing once.
    /// </summary>
    [Config(typeof(DirectWriteConfig))]
    public class DocumentChangeNotificationBench
    {
        private const int ChangesPerOperation = 100;

        [Params(1, 10)]
        public int Connections;

        private JsonContextPool _pool;
        private DocumentChange[] _changes;
        private MemoryStream[] _sinks;
        private JsonOperationContext[] _contexts;
        private IDisposable[] _returnContexts;

        private sealed class SendQueueItem
        {
            public object ValueToSend;
            public bool AllowSkip;
        }

        [GlobalSetup]
        public void Setup()
        {
            _pool = new JsonContextPool();
            _changes = Enumerable.Range(0, ChangesPerOperation).Select(i => new DocumentChange
            {
                Type = DocumentChangeTypes.Put,
                Id = "orders/" + i + "-A",
                CollectionName = "Orders",
                ChangeVector = "A:" + (1000 + i) + "-Lk3B2N0pUkWvQWpWVvTDUQ"
            }).ToArray();

            _sinks = new MemoryStream[Connections];
            _contexts = new JsonOperationContext[Connections];
            _returnContexts = new IDisposable[Connections];
            for (int i = 0; i < Connections; i++)
            {
                _sinks[i] = new MemoryStream();
                _returnContexts[i] = _pool.AllocateOperationContext(out _contexts[i]);
            }

            Current().GetAwaiter().GetResult();
            byte[] current = _sinks[0].ToArray();
            Direct().GetAwaiter().GetResult();
            byte[] direct = _sinks[0].ToArray();
            SerializeOnce().GetAwaiter().GetResult();
            byte[] once = _sinks[0].ToArray();
            DirectNoAlloc().GetAwaiter().GetResult();
            byte[] directNoAlloc = _sinks[0].ToArray();
            SerializeOnceNoAlloc().GetAwaiter().GetResult();
            byte[] onceNoAlloc = _sinks[0].ToArray();
            if (current.AsSpan().SequenceEqual(directNoAlloc) == false || current.AsSpan().SequenceEqual(onceNoAlloc) == false)
                throw new InvalidOperationException("No-alloc output differs:\n" + System.Text.Encoding.UTF8.GetString(current) + "\n" + System.Text.Encoding.UTF8.GetString(directNoAlloc));

            Console.WriteLine($"// per-connection payload: {current.Length:N0} bytes; direct identical: {current.AsSpan().SequenceEqual(direct)}; once identical: {current.AsSpan().SequenceEqual(once)}");
            if (current.AsSpan().SequenceEqual(direct) == false || current.AsSpan().SequenceEqual(once) == false)
                throw new InvalidOperationException("Outputs differ:\n" + System.Text.Encoding.UTF8.GetString(current) + "\n" + System.Text.Encoding.UTF8.GetString(direct));
        }

        [GlobalCleanup]
        public void Cleanup()
        {
            foreach (IDisposable d in _returnContexts)
                d.Dispose();
            _pool.Dispose();
        }

        private static DynamicJsonValue CreateValueToSend(string type, DynamicJsonValue value)
        {
            return new DynamicJsonValue
            {
                ["Type"] = type,
                ["Value"] = value
            };
        }

        // the send loop: one writer per drain, a flush per message
        private async Task Drain(int connection, Func<AsyncBlittableJsonTextWriter, JsonOperationContext, int, ValueTask> writeMessage)
        {
            MemoryStream ms = _sinks[connection];
            JsonOperationContext context = _contexts[connection];
            ms.SetLength(0);
            context.Reset();
            context.Renew();

            await using (var writer = new AsyncBlittableJsonTextWriter(context, ms))
            {
                writer.WriteStartArray();
                for (int i = 0; i < ChangesPerOperation; i++)
                {
                    if (i > 0)
                        writer.WriteComma();
                    await writeMessage(writer, context, i);
                    await writer.FlushAsync();
                }
                writer.WriteEndArray();
            }
        }

        [Benchmark(Baseline = true, Description = "Current: ToJson + wrapper DJV per connection")]
        public async Task Current()
        {
            // producer: every matching connection builds its own queue item
            var queues = new SendQueueItem[Connections][];
            for (int c = 0; c < Connections; c++)
            {
                queues[c] = new SendQueueItem[ChangesPerOperation];
                for (int i = 0; i < ChangesPerOperation; i++)
                    queues[c][i] = new SendQueueItem { ValueToSend = CreateValueToSend(nameof(DocumentChange), _changes[i].ToJson()), AllowSkip = true };
            }

            for (int c = 0; c < Connections; c++)
            {
                SendQueueItem[] queue = queues[c];
                await Drain(c, (writer, context, i) =>
                {
                    context.Write(writer, (DynamicJsonValue)queue[i].ValueToSend);
                    return ValueTask.CompletedTask;
                });
            }
        }

        [Benchmark(Description = "Direct: queue the change, write it directly")]
        public async Task Direct()
        {
            for (int c = 0; c < Connections; c++)
            {
                await Drain(c, (writer, context, i) =>
                {
                    WriteChange(writer, _changes[i]);
                    return ValueTask.CompletedTask;
                });
            }
        }

        [Benchmark(Description = "Serialize once, share bytes across connections")]
        public async Task SerializeOnce()
        {
            var shared = new byte[ChangesPerOperation][];
            using (_pool.AllocateOperationContext(out JsonOperationContext context))
            using (var ms = new MemoryStream())
            {
                for (int i = 0; i < ChangesPerOperation; i++)
                {
                    ms.SetLength(0);
                    await using (var writer = new AsyncBlittableJsonTextWriter(context, ms))
                        WriteChange(writer, _changes[i]);
                    shared[i] = ms.ToArray();
                }
            }

            for (int c = 0; c < Connections; c++)
            {
                await Drain(c, (writer, context, i) =>
                {
                    writer.WriteRawString(shared[i]);
                    return ValueTask.CompletedTask;
                });
            }
        }

        [Benchmark(Description = "Direct, no allocations: raw UTF-8")]
        public async Task DirectNoAlloc()
        {
            for (int c = 0; c < Connections; c++)
            {
                await Drain(c, (writer, context, i) =>
                {
                    WriteChangeNoAlloc(writer, _changes[i]);
                    return ValueTask.CompletedTask;
                });
            }
        }

        [Benchmark(Description = "Serialize once (no-alloc writer), share bytes")]
        public async Task SerializeOnceNoAlloc()
        {
            var shared = new byte[ChangesPerOperation][];
            using (_pool.AllocateOperationContext(out JsonOperationContext context))
            using (var ms = new MemoryStream())
            {
                for (int i = 0; i < ChangesPerOperation; i++)
                {
                    ms.SetLength(0);
                    await using (var writer = new AsyncBlittableJsonTextWriter(context, ms))
                        WriteChangeNoAlloc(writer, _changes[i]);
                    shared[i] = ms.ToArray();
                }
            }

            for (int c = 0; c < Connections; c++)
            {
                await Drain(c, (writer, context, i) =>
                {
                    writer.WriteRawString(shared[i]);
                    return ValueTask.CompletedTask;
                });
            }
        }

        private static void WriteChangeNoAlloc(AbstractBlittableJsonTextWriter writer, DocumentChange change)
        {
            writer.WriteStartObject();
            writer.WritePropertyName("\"Type\":"u8);
            writer.WriteRawString("\"DocumentChange\""u8);
            writer.WriteComma();
            writer.WritePropertyName("\"Value\":"u8);
            writer.WriteStartObject();
            writer.WritePropertyName("\"Type\":"u8);
            NoAllocWriter.WriteChangeType(writer, change.Type);
            writer.WriteComma();
            writer.WritePropertyName("\"Id\":"u8);
            NoAllocWriter.WriteString(writer, change.Id);
            writer.WriteComma();
            writer.WritePropertyName("\"CollectionName\":"u8);
            NoAllocWriter.WriteString(writer, change.CollectionName);
            writer.WriteComma();
            writer.WritePropertyName("\"ChangeVector\":"u8);
            NoAllocWriter.WriteString(writer, change.ChangeVector);
            writer.WriteEndObject();
            writer.WriteEndObject();
        }

        private static void WriteChange(AbstractBlittableJsonTextWriter writer, DocumentChange change)
        {
            writer.WriteStartObject();
            writer.WritePropertyName("Type");
            writer.WriteString(nameof(DocumentChange));
            writer.WriteComma();
            writer.WritePropertyName("Value");
            writer.WriteStartObject();
            writer.WritePropertyName(nameof(DocumentChange.Type));
            writer.WriteString(change.Type.ToString());
            writer.WriteComma();
            writer.WritePropertyName(nameof(DocumentChange.Id));
            writer.WriteString(change.Id);
            writer.WriteComma();
            writer.WritePropertyName(nameof(DocumentChange.CollectionName));
            writer.WriteString(change.CollectionName);
            writer.WriteComma();
            writer.WritePropertyName(nameof(DocumentChange.ChangeVector));
            writer.WriteString(change.ChangeVector);
            writer.WriteEndObject();
            writer.WriteEndObject();
        }
    }


    internal static unsafe class NoAllocWriter
    {
        [ThreadStatic]
        private static JsonParserState _state;

        // the same bytes as writer.WriteString(string): UTF-8 followed by the escape positions the writer reads,
        // but in scratch memory instead of a LazyStringValue and context memory
        public static void WriteString(AbstractBlittableJsonTextWriter writer, string value)
        {
            if (value == null)
            {
                writer.WriteNull();
                return;
            }

            int escapePositionsSize = StringUtils.FindMaxEscapePositionSize(value.AsSpan());
            int size = System.Text.Encoding.UTF8.GetMaxByteCount(value.Length) + escapePositionsSize;
            byte[] rented = null;
            Span<byte> scratch = size <= 512 ? stackalloc byte[size] : (rented = System.Buffers.ArrayPool<byte>.Shared.Rent(size));
            try
            {
                fixed (byte* p = scratch)
                {
                    int length = System.Text.Encoding.UTF8.GetBytes(value, scratch);
                    JsonParserState state = _state ??= new JsonParserState();
                    state.Reset();
                    state.FindEscapedPositions(p, length, escapePositionsSize);
                    state.WriteEscapedPositionsTo(p + length);
                    writer.WriteString(p, length, skipEscaping: false);
                }
            }
            finally
            {
                if (rented != null)
                    System.Buffers.ArrayPool<byte>.Shared.Return(rented);
            }
        }

        private static readonly System.Collections.Concurrent.ConcurrentDictionary<DocumentChangeTypes, byte[]> ChangeTypeNames = new();

        public static void WriteChangeType(AbstractBlittableJsonTextWriter writer, DocumentChangeTypes type)
        {
            if (ChangeTypeNames.TryGetValue(type, out byte[] quoted) == false)
                quoted = ChangeTypeNames.GetOrAdd(type, static t => System.Text.Encoding.UTF8.GetBytes("\"" + t + "\""));
            writer.WriteRawString(quoted);
        }
    }

    internal static class Entities
    {
        public sealed class User
        {
            public string Name { get; set; }
            public string Email { get; set; }
            public int Age { get; set; }
            public bool IsActive { get; set; }
            public DateTime CreatedAt { get; set; }
        }

        public sealed class Location
        {
            public double Latitude { get; set; }
            public double Longitude { get; set; }
        }

        public sealed class Address
        {
            public string Line1 { get; set; }
            public string Line2 { get; set; }
            public string City { get; set; }
            public string Region { get; set; }
            public string PostalCode { get; set; }
            public string Country { get; set; }
            public Location Location { get; set; }
        }

        public sealed class OrderLine
        {
            public string Product { get; set; }
            public string ProductName { get; set; }
            public decimal PricePerUnit { get; set; }
            public int Quantity { get; set; }
            public decimal Discount { get; set; }
        }

        public sealed class Order
        {
            public string Company { get; set; }
            public string Employee { get; set; }
            public DateTime OrderedAt { get; set; }
            public DateTime RequireAt { get; set; }
            public DateTime? ShippedAt { get; set; }
            public Address ShipTo { get; set; }
            public string ShipVia { get; set; }
            public decimal Freight { get; set; }
            public List<OrderLine> Lines { get; set; }
        }

        public static User NewUser(int i) => new User
        {
            Name = "User number " + i,
            Email = "user" + i + "@example.com",
            Age = 20 + i % 50,
            IsActive = i % 3 != 0,
            CreatedAt = new DateTime(2026, 1, 1, 10, 0, 0, DateTimeKind.Utc).AddMinutes(i)
        };

        public static Order NewOrder(int i, int lines) => new Order
        {
            Company = "companies/" + (i % 90) + "-A",
            Employee = "employees/" + (i % 9) + "-A",
            OrderedAt = new DateTime(2026, 3, 1, 0, 0, 0, DateTimeKind.Utc).AddHours(i),
            RequireAt = new DateTime(2026, 3, 15, 0, 0, 0, DateTimeKind.Utc).AddHours(i),
            ShippedAt = i % 4 == 0 ? null : new DateTime(2026, 3, 5, 0, 0, 0, DateTimeKind.Utc).AddHours(i),
            ShipTo = new Address
            {
                Line1 = i + " Rue du Commerce",
                Line2 = null,
                City = "Lyon",
                Region = null,
                PostalCode = "69004",
                Country = "France",
                Location = new Location { Latitude = 45.7745 + i / 1000.0, Longitude = 4.8273 }
            },
            ShipVia = "shippers/" + (i % 3 + 1) + "-A",
            Freight = 12.75m + i,
            Lines = Enumerable.Range(0, lines).Select(l => new OrderLine
            {
                Product = "products/" + (l + 1) + "-A",
                ProductName = "Product with a reasonably long name " + l,
                PricePerUnit = 9.5m + l,
                Quantity = 1 + l % 7,
                Discount = l % 5 == 0 ? 0.15m : 0m
            }).ToList()
        };
    }
}
