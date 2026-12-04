```

BenchmarkDotNet v0.16.0-preview.2, Linux Ubuntu 24.04.3 LTS (Noble Numbat)
Intel Core i7-8700K CPU 3.70GHz (Max: 4.70GHz) (Coffee Lake), 1 CPU, 12 logical and 6 physical cores
Memory: 62.65 GB Total, 13.73 GB Available
.NET SDK 11.0.100
  [Host]     : .NET 11.0.0 (11.0.0, 11.0.26.53018), X64 RyuJIT x86-64-v3
  Job-XVZTBC : .NET 11.0.0 (11.0.0, 11.0.26.53018), X64 RyuJIT x86-64-v3

Jit=RyuJit  Platform=X64  Runtime=.NET 11.0  
IterationCount=15  WarmupCount=5  

```
| Method                                                               | Documents | DocumentShape | Mean            | Error         | StdDev        | Ratio | RatioSD | Gen0       | Gen1     | Allocated  | Alloc Ratio |
|--------------------------------------------------------------------- |---------- |-------------- |----------------:|--------------:|--------------:|------:|--------:|-----------:|---------:|-----------:|------------:|
| **&#39;Current: WriteDocumentProperties (GetPropertyByIndex + WriteValue)&#39;** | **1**         | **User**          |      **1,134.2 ns** |      **36.48 ns** |      **30.46 ns** |  **1.00** |    **0.00** |     **0.3319** |        **-** |     **2088 B** |        **1.00** |
| &#39;WriteJsonTo: walk blittable memory&#39;                                 | 1         | User          |        861.3 ns |      13.23 ns |      11.73 ns |  0.76 |    0.02 |     0.1211 |        - |      760 B |        0.36 |
|                                                                      |           |               |                 |               |               |       |         |            |          |            |             |
| **&#39;Current: WriteDocumentProperties (GetPropertyByIndex + WriteValue)&#39;** | **1**         | **Order**         |      **3,586.0 ns** |      **47.69 ns** |      **44.61 ns** |  **1.00** |    **0.00** |     **1.5640** |   **0.0114** |     **9832 B** |        **1.00** |
| &#39;WriteJsonTo: walk blittable memory&#39;                                 | 1         | Order         |      1,737.6 ns |      21.88 ns |      19.40 ns |  0.48 |    0.01 |     0.1202 |        - |      760 B |        0.08 |
|                                                                      |           |               |                 |               |               |       |         |            |          |            |             |
| **&#39;Current: WriteDocumentProperties (GetPropertyByIndex + WriteValue)&#39;** | **1**         | **LargeOrder**    |     **25,064.1 ns** |     **460.77 ns** |     **384.76 ns** |  **1.00** |    **0.00** |    **12.7563** |   **0.5493** |    **80096 B** |       **1.000** |
| &#39;WriteJsonTo: walk blittable memory&#39;                                 | 1         | LargeOrder    |      9,817.7 ns |      69.84 ns |      58.32 ns |  0.39 |    0.01 |     0.1068 |        - |      760 B |       0.009 |
|                                                                      |           |               |                 |               |               |       |         |            |          |            |             |
| **&#39;Current: WriteDocumentProperties (GetPropertyByIndex + WriteValue)&#39;** | **100**       | **User**          |     **48,224.3 ns** |     **873.43 ns** |     **774.28 ns** |  **1.00** |    **0.00** |    **23.6816** |   **0.0610** |   **148608 B** |        **1.00** |
| &#39;WriteJsonTo: walk blittable memory&#39;                                 | 100       | User          |     30,371.4 ns |   7,356.78 ns |   6,881.54 ns |  0.63 |    0.14 |     2.5024 |        - |    15808 B |        0.11 |
|                                                                      |           |               |                 |               |               |       |         |            |          |            |             |
| **&#39;Current: WriteDocumentProperties (GetPropertyByIndex + WriteValue)&#39;** | **100**       | **Order**         |    **308,934.2 ns** |   **6,901.31 ns** |   **5,762.91 ns** |  **1.00** |    **0.00** |   **147.9492** |   **0.4883** |   **929208 B** |        **1.00** |
| &#39;WriteJsonTo: walk blittable memory&#39;                                 | 100       | Order         |    154,579.5 ns |  37,347.85 ns |  34,935.20 ns |  0.50 |    0.11 |     2.4414 |        - |    16008 B |        0.02 |
|                                                                      |           |               |                 |               |               |       |         |            |          |            |             |
| **&#39;Current: WriteDocumentProperties (GetPropertyByIndex + WriteValue)&#39;** | **100**       | **LargeOrder**    |  **3,037,239.7 ns** | **446,309.34 ns** | **417,478.03 ns** |  **1.00** |    **0.00** |  **1265.6250** |  **54.6875** |  **7959568 B** |       **1.000** |
| &#39;WriteJsonTo: walk blittable memory&#39;                                 | 100       | LargeOrder    |    946,565.9 ns |  28,140.05 ns |  26,322.22 ns |  0.32 |    0.04 |     2.9297 |        - |    19968 B |       0.003 |
|                                                                      |           |               |                 |               |               |       |         |            |          |            |             |
| **&#39;Current: WriteDocumentProperties (GetPropertyByIndex + WriteValue)&#39;** | **1000**      | **User**          |    **484,666.9 ns** |   **9,666.93 ns** |   **9,042.45 ns** |  **1.00** |    **0.00** |   **235.3516** |   **0.9766** |  **1481240 B** |        **1.00** |
| &#39;WriteJsonTo: walk blittable memory&#39;                                 | 1000      | User          |    250,165.3 ns |   2,874.26 ns |   2,547.96 ns |  0.52 |    0.01 |    24.4141 |        - |   153240 B |        0.10 |
|                                                                      |           |               |                 |               |               |       |         |            |          |            |             |
| **&#39;Current: WriteDocumentProperties (GetPropertyByIndex + WriteValue)&#39;** | **1000**      | **Order**         |  **3,048,014.5 ns** |  **41,652.20 ns** |  **36,923.59 ns** |  **1.00** |    **0.00** |  **1480.4688** |  **11.7188** |  **9290520 B** |        **1.00** |
| &#39;WriteJsonTo: walk blittable memory&#39;                                 | 1000      | Order         |  1,203,584.0 ns |  15,511.35 ns |  13,750.41 ns |  0.39 |    0.01 |    23.4375 |        - |   158520 B |        0.02 |
|                                                                      |           |               |                 |               |               |       |         |            |          |            |             |
| **&#39;Current: WriteDocumentProperties (GetPropertyByIndex + WriteValue)&#39;** | **1000**      | **LargeOrder**    | **24,715,715.4 ns** | **702,647.93 ns** | **657,257.31 ns** |  **1.00** |    **0.00** | **12718.7500** | **625.0000** | **79826008 B** |       **1.000** |
| &#39;WriteJsonTo: walk blittable memory&#39;                                 | 1000      | LargeOrder    |  9,363,142.6 ns | 159,024.40 ns | 148,751.52 ns |  0.38 |    0.01 |    62.5000 |        - |   430008 B |       0.005 |
