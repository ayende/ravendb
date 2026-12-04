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
| Method                                         | Commands | Mean         | Error      | StdDev     | Ratio | Gen0    | Gen1   | Allocated | Alloc Ratio |
|----------------------------------------------- |--------- |-------------:|-----------:|-----------:|------:|--------:|-------:|----------:|------------:|
| **&#39;Merger part, current: a DJV per PUT&#39;**          | **1**        |    **100.81 ns** |   **1.017 ns** |   **0.951 ns** | **0.053** |  **0.0829** |      **-** |     **520 B** |        **0.20** |
| &#39;Merger part, direct: keep the put results&#39;    | 1        |     11.84 ns |   0.101 ns |   0.089 ns | 0.006 |  0.0089 |      - |      56 B |        0.02 |
| &#39;Total, current: DJV per PUT + context.Write&#39;  | 1        |  1,904.03 ns |  27.263 ns |  24.168 ns | 1.000 |  0.4215 |      - |    2656 B |        1.00 |
| &#39;Total, direct: keep results + write directly&#39; | 1        |    796.87 ns |   8.741 ns |   7.748 ns | 0.419 |  0.1049 |      - |     664 B |        0.25 |
|                                                |          |              |            |            |       |         |        |           |             |
| **&#39;Merger part, current: a DJV per PUT&#39;**          | **10**       |    **797.18 ns** |  **12.753 ns** |  **11.305 ns** | **0.082** |  **0.6714** | **0.0076** |    **4216 B** |        **0.27** |
| &#39;Merger part, direct: keep the put results&#39;    | 10       |     53.67 ns |   0.545 ns |   0.455 ns | 0.006 |  0.0548 |      - |     344 B |        0.02 |
| &#39;Total, current: DJV per PUT + context.Write&#39;  | 10       |  9,747.19 ns | 120.921 ns | 107.193 ns | 1.000 |  2.5024 | 0.0305 |   15712 B |        1.00 |
| &#39;Total, direct: keep results + write directly&#39; | 10       |  1,924.39 ns |  17.699 ns |  15.690 ns | 0.197 |  0.1488 |      - |     952 B |        0.06 |
|                                                |          |              |            |            |       |         |        |           |             |
| **&#39;Merger part, current: a DJV per PUT&#39;**          | **100**      |  **7,762.54 ns** |  **78.976 ns** |  **65.949 ns** | **0.088** |  **6.4697** | **0.6104** |   **40640 B** |        **0.28** |
| &#39;Merger part, direct: keep the put results&#39;    | 100      |    475.87 ns |   6.583 ns |   5.835 ns | 0.005 |  0.5136 |      - |    3224 B |        0.02 |
| &#39;Total, current: DJV per PUT + context.Write&#39;  | 100      | 88,650.28 ns | 797.803 ns | 707.232 ns | 1.000 | 23.1934 | 2.1973 |  145736 B |        1.00 |
| &#39;Total, direct: keep results + write directly&#39; | 100      | 13,738.74 ns | 130.151 ns | 115.375 ns | 0.155 |  0.6104 |      - |    3832 B |        0.03 |
