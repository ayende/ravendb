# System.Text.Json performance review: Raven.Server and its dependencies

Base: ravendb/v8.0 @ 50dd47c1bd4 (merge of PR #24123, RavenDB-27912). Read-only review. No numbers were measured; all gains are estimates from reading the code.
Scope: Raven.Server, Raven.Client, Sparrow, Sparrow.Server, Voron, Corax.

## Summary

- On the server, STJ is NOT on any per-document read/write path. Request parsing, replication, patching, counters, time series, smuggler, Rachis and sharded streaming use blittable-native code: JsonDeserialization* expression-tree readers, UnmanagedJsonParser and BlittableJsonTextWriter.
- Every STJ conversion is a text round trip:
  - object -> blittable: Utf8JsonWriter text -> ParseBuffer.
  - blittable -> object: BlittableJsonTextWriter text -> JsonSerializer.Deserialize.
  - This is unavoidable with STJ, so the gains come from removing extra copies and allocations around that round trip.

## A. Server paths that are always on

| # | Where | Now | Hotness | Fix | Gain |
|---|---|---|---|---|---|
| A1 | Documents/Indexes/MapReduce/Static/MapReduceIndex.cs:785 | `writer.WritePropertyName((string)propertyDetails.Name)`. GetPropertyByIndex makes a new LazyStringValue; the cast decodes it to a string; the builder hashes the string to get a LazyStringValue back. | Per nested property, per map output, per indexed doc (map-reduce outputs with sub-objects). | Pass the LazyStringValue (the builder already has `WritePropertyName(LazyStringValue)`, ManualBlittableJsonDocumentBuilder.cs:59) or `.AsSpan()` to the internal span overload. | 1 string + 1 UTF-8 decode + 1 hash per nested property. |
| A2 | Documents/ETL/Providers/Queue/CloudEventConverter.cs:43 | `WriteRawValue(((BlittableJsonReaderObject)cloudEvent.Data).ToString())`. ToString writes UTF-8 to a stream, decodes it to UTF-16 with StreamReader, then WriteRawValue re-encodes it and validates it (skipInputValidation defaults to false). | Per ETL item, Azure Queue Storage + SQS. | Write the blittable into a recyclable stream with BlittableJsonTextWriter (as BlittableJsonEventBinaryFormatter does), then `WriteRawValue(span, skipInputValidation: true)`. Keep the Quoted NaN format; do NOT reuse SystemTextJsonBlittable.Write (Bare NaN). | About 4N bytes of garbage, 2 transcodes and 1 validation pass per item. Large docs go to the LOH. |
| A3 | Documents/ETL/Providers/Queue/AzureQueueStorage/AzureQueueStorageEtl.cs:108-110 | `new JsonSerializerOptions { Converters = { CloudEventConverter.Instance } }` per item, then SerializeToUtf8Bytes to a byte[] that only feeds Convert.ToBase64String. | Per ETL item. | Use static options (SQS already does). Optionally reuse an ArrayBufferWriter + Utf8JsonWriter per batch. | Options allocation + cache-equality lookup per item; 1 doc-size byte[]. |
| A4 | Raven.Client/Documents/Operations/Revisions/RevisionsConfiguration.cs:85-95 (FillFromBlittableJson) | `FromBlittable<RevisionsConfiguration>` inside a JsonDeserialization routine hook: STJ text round trip. Same pattern in CdcSink/CdcSinkEmbeddedTableConfig.cs:86-89. | Every DatabaseRecord / RawDatabaseRecord.RevisionsConfiguration materialization with revisions configured. | Fill by hand with the JsonDeserialization routines. | About 5-15 us per materialization. |
| A5 | ServerWide/ClusterStateMachine.cs:1420,1674,1834,2028,2817,3142 | `DefaultConverter.ToBlittable(databaseRecord)`: STJ text of the whole record, including all IndexDefinitions, then ParseBuffer. Before the PR, Newtonsoft wrote directly into the blittable builder. | Per record-changing cluster command, per node. | Structural: see C1/C7. | O(record size) per command. |
| A6 | Documents/Queries/FieldOptionsHelper.cs:35 | `FromBlittable<T>` for facet/highlight/suggestion/explanation options. | Per such field per query. | Use JsonDeserializationServer.FacetOptions (it exists) and add routines for the other 3 types. | About 1 us per field. Low value. |

## B. Server paths that are not always on (recording, sharding, AI)

- **B1. Transaction recording** (ReplayTxCommandHelper.cs:297-305, AbstractTransactionOperationsMerger.Recording.cs:84-99). Active only while recording is on.
  - Now: text -> SystemTextJsonBlittable.ReadObject (a blittable built only to be written) -> text in the GZip stream. It runs on the merger thread for each command and for each TxInstruction.
  - Before the PR, Newtonsoft wrote straight into the blittable writer, so this PR added a pass.
  - Fix: write `SerializeEscapedToBuffer(...).WrittenSpan` straight to the stream. Optional: CompressionLevel.Fastest.
- **B2. Json/Converters/SystemTextJsonBlittable.cs**
  - :85-111: `new MemoryStream()` per blittable/vector value. It doubles from 256 B, and each array item gets its own stream.
  - :49-57: `lazyString.ToString()`, `lazyNumber.Inner.ToString()` then re-encode.
  - :186-194 (CopyToken): `GetString()` for every name and string value. The client copy loop already uses ValueSpan when the value is not escaped.
  - Fix: context buffer writer + span overloads; one text writer per array.
- **B3. Json/Converters/StreamConverter.cs:30-33.** `ReadData()` copies the whole attachment (LOH), sync I/O on the merger thread. Recording only.
- **B4. Sharding/Queries/ShardedQueryProcessor.cs:199.** The time-series include fill-in does blittable -> objects -> STJ text -> blittable. Keep the raw response.
- **B5. Client commands used by the orchestrator** (CounterBatchOperation.cs:48, GetMultipleTimeSeriesRangesCommand.cs:64, DeleteRevisionsCommand.cs:39, and others): `ctx.WriteAsync(stream, ToBlittable(x, ctx))` gives text -> blittable -> text, and the blittable is not disposed. Add a helper that writes the STJ buffer straight to the request stream (see C1).
- **B6. AI.**
  - GoogleChatCompletionProvider.cs:240-249: JsonDocument -> ToString -> ReadForMemory, a triple parse per non-streaming call.
  - ChatCompletionClient.cs:686-715: rebuilds the JSON schema per GenAI doc and per agent turn. JsonDocument is not disposed and `new JsonSerializerOptions` is made per call.
  - All of this is small next to an LLM call.

## C. Client STJ bridge (on every entity on the client; same code runs for server FromBlittable/ToBlittable)

- **C1. Blittable -> text for each read** (SystemTextJsonBlittableReader.cs:21-44).
  - Now: BlittableJsonTextWriter takes a 32 KB context buffer, writes into it, then FlushInternal copies to a Stream adapter, which copies into ContextMemoryBufferWriter. That is about 10 objects plus one extra full copy per entity read.
  - The size guess Math.Max(Size*2, 512) over-reserves arena memory. When the guess is too small, the buffer cannot grow in place, because the 32 KB buffer sits above it.
  - Fix: a stream-less AbstractBlittableJsonTextWriter subclass (FlushInternal is protected virtual; RachisBlittableJsonTextWriter already overrides it). When the text fits in one buffer, use the writer buffer directly. Cache the writer on the context, as ParseBuffer caches its parser and builder.
- **C2. SystemTextJsonBlittableEntitySerializer.cs:31.** `GetOrAdd(type, t => ...(_conventions.Options, t))` captures `this`, so it allocates a delegate on every entity read. Use TryGetValue or the static-lambda overload with state.
- **C3. TypeNameConverter, TypeNameHandling.Auto** (the default for entities).
  - Every non-sealed class property, every collection of non-sealed/object items, and every `Dictionary<,>` property goes through WriteValue/Read. The reason is that `IsOpen(Dictionary<,>)` is true because Dictionary is not sealed.
  - Per value: about 5 cache lookups, then a nested root `JsonSerializer.Serialize(writer, value, typeInfo)` (TypeNameConverter.cs:634), which makes a new WriteStack and calls Flush.
  - Per collection: a boxed enumerator.
  - Per read: a reader copy plus `ValueTextEquals("$type")` with a string (a UTF-16 -> UTF-8 transcode on each call).
  - Fix: cache per converter instance; fast path when runtime type == declared type; generic collection reader/writer; `"$type"u8`.
- **C4. TypeNameConverter.cs:660-690.** For a typed value without the $type placeholder: `new PooledByteBufferWriter` + `new Utf8JsonWriter` per value, serialize into it, then WriteRawValue copies it into the outer writer. Nested values copy again at each level.
- **C5. BlittableJsonConverterWithMissingProperties.cs:144-210.** On each tracked load (PreserveDocumentPropertiesNotFoundOnModel is on by default):
  - `foreach (DictionaryEntry ...)` / `foreach (object item ...)` boxes the enumerator and every value-type element, only to reject it.
  - Fix: skip by static item/value type from TypeShape.
- **C6. MetadataValueWriter.WriteBlittable** (SystemTextJsonJsonSerializer.cs:194-197). On each SaveChanges it re-encodes the metadata of every tracked entity through LazyStringValue objects and boxes. Write the raw blittable with the text writer instead.
- **C7. ContextMemoryBufferWriter.GetMemory.** Utf8JsonWriter calls GetMemory, and AllocatedMemoryData.AsMemory makes a MemoryManager per allocation. Make the buffer writer its own MemoryManager<byte>.
- **C8. Bulk insert** (SystemTextJsonSerializationConventions.cs:257-275). It serializes into context memory, then `stream.Write(buffer.WrittenSpan)` copies into a RecyclableMemoryStream. RecyclableMemoryStream is itself an IBufferWriter<byte>, so serialize straight into it.
- **C9. Query parameters** (BlittableJsonTextWriterExtensions.cs:48). `WriteObject(ToBlittable(query.QueryParameters))` gives text -> blittable -> text for each query, and the blittable is not disposed. Also, ParametersConverter.cs:90 sends strings through the IEnumerable branch. Write the STJ buffer raw (WriteRawString exists).
- **C10. PopulateEntity** (BlittableJsonConverterBase.cs:97,168-179).
  - `GetPropertyNames()` allocates an int[], a string[], and N LazyStringValue + N strings.
  - GetMemberSetter makes a closure per property per call and uses reflection SetValue.
- **C11. RavenJsonTypeInfoResolver.**
  - :603-604, :700-745: untyped `Func<object,object>` accessors box value-type members per value. Struct declaring types use PropertyInfo.GetValue/SetValue per value.
  - :1004-1018: `MethodInfo.Invoke` for [OnDeserialized] runs per object, which means per TimeSeriesEntry row.
  - :1587-1662: PresentMembersConverter builds a name HashSet that is then thrown away when $type is present.
- **C12. Smaller items.**
  - Facet/Suggestion results through FromBlittable instead of JsonDeserializationClient.
  - VectorConverter: List growth + ToArray.
  - DateTime/Guid/enum dictionary keys go through GetString.
  - ObjectConverter: lookups for each boxed primitive.
  - JsonDynamicValueConverter: a root Serialize per value.
  - QueryOperation.cs:286: GetOrAdd runs its value argument on every projected doc.
  - ReadForMemory(string) builds a new parser per call.

## D. Possible bug (not run)

- **Where:** Raven.Client/Documents/Session/TimeSeries/TimeSeriesEntry.cs:60-77.
- **Cause:** `Value` has only `[JsonDeserializationIgnore]`, and the STJ resolver does not honor it. So STJ serializes the property.
- **Effect:** the getter throws when there is more than one value. That happens in `ToBlittable(tsInclude.Values)` at ShardedQueryProcessor.cs:199.
- **Fix:** add `[JsonIgnore]`. This needs a repro test.

## Checked and fine

- JsonSerializerOptions are cached per conventions instance and per TypeNameHandling. DefaultForServer is a frozen singleton. No per-call options exist outside A3, the AI schema code and AbstractCodeGenerator (cold).
- Utf8JsonWriter is reused through [ThreadStatic] in SerializeToBuffer.
- All other JsonDocument uses are disposed.
- The primitive converters do not allocate on canonical input.
- Kafka/RabbitMQ/Elasticsearch ETL, SSE parsing and AI request bodies stream with no double buffering.
- The JsonIgnore attributes on IndexDefinition, DatabaseRecord and similar types cost nothing at runtime.
- Voron/Corax: attribute-only or #if DEBUG.

---

# Part 2: ToJson / DynamicJsonValue built only to be written

## Three different costs

1. **P1. DJV -> `context.ReadObject` -> `writer.WriteObject` -> discard.**
   - Builds a full blittable only to walk it again.
   - Count: 71 sites (53 server, 18 client). 41 of them are one-line, byte-identical swaps to `context.Write(writer, djv)`: both paths use the same ObjectJsonParser, so the value formatting is the same.
   - Where the output can differ:
     - a hand-written ToJson that sets the same key twice (the blittable keeps the last value; the direct write emits both);
     - RawBlob (`context.Write` throws);
     - AsyncBlittableJsonTextWriterForDebug adds the @metadata header (3 sites).
2. **`context.Write(writer, blittable)` is NOT the cheap path.**
   - It goes through ObjectJsonParser.
   - For each nested object it runs `bjro.Modifications ??= new DynamicJsonValue(bjro)` and leaves it set, plus a `GetPropertiesByInsertionOrder` sort and the `_seenValues` HashSet operations.
   - Use `writer.WriteObject(bjro)` when there are no Modifications.
   - A systemic fix in JsonOperationContext.Write is possible only if nested objects carry no Modifications. Check that before relying on it.
3. **P2. A DJV tree written with `context.Write`.**
   - Costs a boxed tuple per property, boxed values, enum and DateTime strings, and IEnumerable -> DynamicJsonArray.
   - Fix this only on hot paths, with direct writer calls.

## Hot sites (ranked)

| # | Where | Pattern | Hotness | Fix |
|---|---|---|---|---|
| D1 | Raven.Client BatchCommand.cs:86-93 (SingleNodeBatchCommand.CreateRequest) | `ctx.ReadObject(command.ToJson(...))`. PutCommandDataBase.ToJson puts the document blittable inside the DJV, so ReadObject walks each document through the parser and REBUILDS it, then WriteArray walks it again. | Every client SaveChanges, per document. Server: Raven ETL per batch (RavenEtl.cs:198). | Write the commands directly; write the Document with `writer.WriteObject`. |
| D2 | MergedBatchCommand.cs / TransactionMergedCommand / PatchDocumentCommand.cs:347-362 / JsonPatchCommand.cs:147-160 | Reply DJV per command, built on the MERGER thread, written later with `context.Write`. PATCH with ReturnDocument walks the modified document through the parser. | Per command in every batch. | Struct reply records, written directly by the bulk-docs processor. |
| D3 | ClusterTransactionMergedCommand.cs:20,41-42 | `Replies` is filled per command; nothing reads it. | Per cluster-tx command, on the merger thread. | `IncludeReply = false`; count separately. Line 185 returns only the last command's Reply.Count (likely bug). |
| D4 | ChangesClientConnection.cs:197-239 + DocumentsChanges.cs:33-39 | `change.ToJson()` + a CreateValueToSend wrapper DJV, per change, PER matching connection. | Per document/counter/time-series change × connections that watch documents (aggressive caching uses the shared pulse, so it is fine). | Serialize once per change to bytes (or write the change directly); share across connections. |
| D5 | TrafficWatchConnection.cs:104-117, TrafficWatchManager.cs:28-43 | ~19-property DJV (~2 KB, ~35 objects) per HTTP request, per connection, plus a new writer per message. | Per request while Traffic Watch is open. | Serialize once to bytes; send to each connection. |
| D6 | StreamingHandlerProcessorForGetTimeSeries.cs:32-37 via TimeSeriesReader.cs:34-49 | DJV + DynamicJsonArray + boxes per entry (~13-15 objects). | Per streamed time-series entry (can be millions). | Use the direct writer in AbstractTimeSeriesHandlerProcessor.WriteEntries (mind property order, "5" vs "5.0", the trailing comma). |
| D7 | Rachis/Remote/RemoteConnection.cs:98-114 | Send(DJV) = ReadObject + `context.Write(blittable)`. Raft entries go through `context.Write(blittable)`, the slow path. | Per entry × followers; AppendEntries heartbeat every ~100 ms. | `writer.WriteObject(msg)`; `context.Write(writer, djv)` for DJVs. |
| D8 | ClusterTransactionCommand.cs:1134-1141 | Inner `context.ReadObject(databaseCommands)` of all tx documents, then the outer ReadObject walks it again. | Per cluster-wide transaction. | Assign the DJV, not the blittable. |
| D9 | RavenEtlDocumentTransformer.cs:99-101 | `ReadObject(transformed)`: an identity copy of a fresh blittable, never disposed. | Per Raven ETL document. | Use `transformed` directly. |
| D10 | ElasticSearchEtl.cs:135,161-185 | ReadObject per document only to apply Modifications (the serializer uses WriteObject, which ignores them). | Per Elasticsearch ETL document. | Write the id property in the serializer. |
| D11 | BlittableJsonEventBinaryFormatter.cs:37-42 | `_ctx.Write(writer, blittable)`: slow path. | Per Kafka/RabbitMQ message. | `writer.WriteObject(data)`. |
| D12 | CountersStorage.cs:2273-2305 (export) | Builds a DynamicJsonArray of boxed longs + Modifications, ReadObject per group, written once. | Per counter group in export/backup. | Walk the RawBlob with the writer. |
| D13 | StreamDestination.cs:1599-1609 | 8-property DJV per tombstone (enum ToString, DateTime string). | Per tombstone in export/backup. | Direct writer (`WriteDateTime`). |
| D14 | ShardedBatchCommand.cs:26,143; AbstractCompareExchangeHandlerProcessorForGetCompareExchangeValues.cs:56-66,98-109; AbstractMultiGetHandlerProcessorForPost.cs:255-257; AbstractChangesClientConnection.cs:198 | Blittables wrapped in a DJV or passed to `context.Write` (slow path). | Per sharded batch command, per CmpXchg GET, per lazy request, per sharded change. | `writer.WriteObject`. |
| D15 | AbstractCountersHandlerProcessorForGetCounters.cs:31 / ...PostCounters.cs:36 | `CountersDetail.ToJson()` with a LINQ DJV per counter. | Per request. | Direct helper (shared with D2). |
| D16 | Raven.Client TimeSeriesBatchOperation.cs:55-56 | P1. | Sharded POST /timeseries per request. | `ctx.Write`, or forward the parsed request. |

## Periodic sites

- **Live performance websockets** (BlittableJsonTextWriterExtensions.cs:1122/1128/1134/1169/1175/1181, LiveReplicationPerformanceCollector.cs:342): TypeConverter reflection DJV -> ReadObject -> WriteObject. Every 3 s per open Studio page, can be 100 KB-1 MB. One-line P1 fix.
- **/indexes/stats** (:1808): Studio refetches it every 3 s during indexing. One-line P1 fix.
- **ClusterMaintenanceWorker.cs:165-169**: DatabaseStatusReport.ToJson for each database every 500 ms per node, plus a DJV per index. Direct writer; keep the wire format, because older leaders read it.
- **ClusterDashboard / ThreadsInfo / NotificationCenter**: each connection re-serializes the same data. Low.
- **GetTypeNameForSerialization** (`new DynamicJsonValue(GetType())`, 43 sites): builds AssemblyQualifiedName with a StringBuilder on every call. Cache it per Type.

## Side bugs found

- BatchPatchDocumentCommand.HandleReply (PatchDocumentCommand.cs:430-436) calls `reply.Add` with no null check. `?noreply=true` passes null (MergedBatchCommand.cs:139), so it throws a NullReferenceException.
- ClusterTransactionMergedCommand.cs:185 returns only the last command's Reply.Count.
- AbstractChangesClientConnection.cs:306-311: throttled connections build the DJV for every change, then drop it.

## P1 list

One-line, byte-identical (`writer.WriteObject(ctx.ReadObject(djv,..))` -> `ctx.Write(writer, djv)`), 41 sites:
Server: LiveReplicationPerformanceCollector.cs:342; AiAssistantHandler.cs:91; EtlHandlerProcessorForDebugStats.cs:40; EtlHandlerProcessorForStats.cs:50; AbstractTaskErrorsHandlerProcessorBase.cs:57; AbstractEtlHandlerProcessorForTest.cs:34; AiAgentProcessorForGetAiAgent.cs:57; AbstractReplicationHandlerProcessorForGetPerformance.cs:47,68; AbstractStorageHandlerProcessorForGetEnvironmentReport.cs:96; StorageHandlerProcessorForGetReport.cs:67; StorageHandler.cs:235; PostgreSqlIntegrationHandlerProcessorForGetServerStatus.cs:28; AbstractPostgreSqlIntegrationHandlerProcessorForGetUsernamesList.cs:52; BlittableJsonTextWriterExtensions.cs:1073,1122,1128,1134,1169,1175,1181,1794,1808; AdminStorageHandler.cs:35,66; RavenServerStartup.cs:242; AdminLogsHandler.cs:67,223; AdminScriptRunnersDebugInfoHandler.cs:29; ScriptRunnersDebugInfoHandler.cs:29; AbstractMultiGetHandlerProcessorForPost.cs:115; SubscriptionsHandlerProcessorForTrySubscription.cs:117; ...GetTimeSeriesConfiguration.cs:33; ...GetStudioConfiguration.cs:33; NodeDebugHandler.cs:274; ThreadsHandler.cs:77; MapIndexDefinition.cs:79; TrafficWatchHandler.cs:79; SnmpHandler.cs:91; SystemTextJsonBlittable.cs:89. Client: SystemTextJsonBlittableReader.cs:32.
Debug-writer header changes, 3 sites: AdminCpuCreditsHandler.cs:37; AbstractBucketsHandlerProcessorForGetBucket.cs:38; ...ForGetBuckets.cs:44.
Need more change, 27 sites: client BatchCommand.cs:92 (= D1), TimeSeriesBatchOperation.cs:55 (= D16), PatchOperation.cs:98, ~12 client operation bodies (a `WriteAsync(Stream, DynamicJsonValue)` overload makes them one-liners), AdminCertificatesHandler.cs:719/739/814/866/873, AbstractStudioCollectionsHandlerProcessorForPreviewCollection.cs:254/259, AbstractIncomingReplicationHandler.cs:551, ServerWideDebugInfoPackageHandler.cs:547, ...GetClientConfiguration.cs:40.
