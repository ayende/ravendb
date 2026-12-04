```

BenchmarkDotNet v0.16.0-preview.2, Linux Ubuntu 24.04.3 LTS (Noble Numbat)
Intel Core i7-8700K CPU 3.70GHz (Max: 0.80GHz) (Coffee Lake), 1 CPU, 12 logical and 6 physical cores
Memory: 62.65 GB Total, 12.76 GB Available
.NET SDK 11.0.100
  [Host]     : .NET 11.0.0 (11.0.0, 11.0.26.53018), X64 RyuJIT x86-64-v3
  Job-XVZTBC : .NET 11.0.0 (11.0.0, 11.0.26.53018), X64 RyuJIT x86-64-v3

Jit=RyuJit  Platform=X64  Runtime=.NET 11.0  
IterationCount=15  WarmupCount=5  

```
| Method                                            | Documents | DocumentShape | Mean           | Error         | StdDev        | Median         | Ratio | RatioSD | Gen0      | Gen1     | Allocated  | Alloc Ratio |
|-------------------------------------------------- |---------- |-------------- |---------------:|--------------:|--------------:|---------------:|------:|--------:|----------:|---------:|-----------:|------------:|
| **&#39;Current: ToJson + ReadObject + WriteArray&#39;**       | **1**         | **User**          |     **4,884.7 ns** |      **46.10 ns** |      **35.99 ns** |     **4,896.2 ns** |  **1.00** |    **0.00** |    **0.8163** |        **-** |     **5137 B** |        **1.00** |
| &#39;Direct WriteTo + WriteObject(document)&#39;          | 1         | User          |     1,506.5 ns |      11.69 ns |       9.76 ns |     1,506.4 ns |  0.31 |    0.00 |    0.3510 |        - |     2208 B |        0.43 |
| &#39;Direct, no allocations: WriteJsonTo + raw UTF-8&#39; | 1         | User          |       944.3 ns |      11.18 ns |       9.91 ns |       943.2 ns |  0.19 |    0.00 |    0.0963 |        - |      608 B |        0.12 |
|                                                   |           |               |                |               |               |                |       |         |           |          |            |             |
| **&#39;Current: ToJson + ReadObject + WriteArray&#39;**       | **1**         | **Order**         |    **15,622.6 ns** |     **328.67 ns** |     **256.61 ns** |    **15,624.2 ns** |  **1.00** |    **0.00** |    **3.3875** |        **-** |    **21366 B** |        **1.00** |
| &#39;Direct WriteTo + WriteObject(document)&#39;          | 1         | Order         |     4,032.4 ns |      56.23 ns |      46.96 ns |     4,036.4 ns |  0.26 |    0.00 |    1.5793 |   0.0076 |     9952 B |        0.47 |
| &#39;Direct, no allocations: WriteJsonTo + raw UTF-8&#39; | 1         | Order         |     1,931.5 ns |      21.99 ns |      20.57 ns |     1,934.5 ns |  0.12 |    0.00 |    0.0954 |        - |      608 B |        0.03 |
|                                                   |           |               |                |               |               |                |       |         |           |          |            |             |
| **&#39;Current: ToJson + ReadObject + WriteArray&#39;**       | **1**         | **LargeOrder**    |    **98,347.8 ns** |   **2,200.02 ns** |   **1,950.26 ns** |    **98,075.4 ns** |  **1.00** |    **0.00** |   **26.8555** |   **1.4648** |   **168653 B** |       **1.000** |
| &#39;Direct WriteTo + WriteObject(document)&#39;          | 1         | LargeOrder    |    25,676.6 ns |     233.72 ns |     218.62 ns |    25,607.2 ns |  0.26 |    0.01 |   12.7869 |   0.5798 |    80216 B |       0.476 |
| &#39;Direct, no allocations: WriteJsonTo + raw UTF-8&#39; | 1         | LargeOrder    |     9,865.2 ns |     236.57 ns |     209.71 ns |     9,795.8 ns |  0.10 |    0.00 |    0.0916 |        - |      608 B |       0.004 |
|                                                   |           |               |                |               |               |                |       |         |           |          |            |             |
| **&#39;Current: ToJson + ReadObject + WriteArray&#39;**       | **10**        | **User**          |    **36,020.7 ns** |     **976.92 ns** |     **866.01 ns** |    **35,785.2 ns** |  **1.00** |    **0.00** |    **7.0801** |   **0.0610** |    **44740 B** |        **1.00** |
| &#39;Direct WriteTo + WriteObject(document)&#39;          | 10        | User          |     7,594.3 ns |     203.92 ns |     180.77 ns |     7,568.9 ns |  0.21 |    0.01 |    2.6398 |        - |    16608 B |        0.37 |
| &#39;Direct, no allocations: WriteJsonTo + raw UTF-8&#39; | 10        | User          |     4,074.1 ns |   1,321.86 ns |   1,236.47 ns |     3,376.2 ns |  0.11 |    0.03 |    0.0916 |        - |      608 B |        0.01 |
|                                                   |           |               |                |               |               |                |       |         |           |          |            |             |
| **&#39;Current: ToJson + ReadObject + WriteArray&#39;**       | **10**        | **Order**         |   **136,520.4 ns** |   **2,743.05 ns** |   **2,431.64 ns** |   **136,365.0 ns** |  **1.00** |    **0.00** |   **32.9590** |   **0.4883** |   **208143 B** |       **1.000** |
| &#39;Direct WriteTo + WriteObject(document)&#39;          | 10        | Order         |    32,555.4 ns |     626.62 ns |     555.48 ns |    32,382.9 ns |  0.24 |    0.01 |   15.0757 |   0.0610 |    94608 B |       0.455 |
| &#39;Direct, no allocations: WriteJsonTo + raw UTF-8&#39; | 10        | Order         |    12,281.6 ns |      92.51 ns |      82.01 ns |    12,278.8 ns |  0.09 |    0.00 |    0.0916 |        - |      608 B |       0.003 |
|                                                   |           |               |                |               |               |                |       |         |           |          |            |             |
| **&#39;Current: ToJson + ReadObject + WriteArray&#39;**       | **10**        | **LargeOrder**    |   **968,168.2 ns** |  **14,296.04 ns** |  **11,937.84 ns** |   **968,989.4 ns** |  **1.00** |    **0.00** |  **267.5781** |  **17.5781** |  **1681191 B** |       **1.000** |
| &#39;Direct WriteTo + WriteObject(document)&#39;          | 10        | LargeOrder    |   255,586.5 ns |   3,306.01 ns |   2,760.67 ns |   256,079.8 ns |  0.26 |    0.00 |  126.9531 |   5.8594 |   797360 B |       0.474 |
| &#39;Direct, no allocations: WriteJsonTo + raw UTF-8&#39; | 10        | LargeOrder    |   131,569.4 ns |  44,353.21 ns |  41,488.02 ns |   101,389.6 ns |  0.14 |    0.04 |         - |        - |      720 B |       0.000 |
|                                                   |           |               |                |               |               |                |       |         |           |          |            |             |
| **&#39;Current: ToJson + ReadObject + WriteArray&#39;**       | **100**       | **User**          |   **343,741.5 ns** |   **3,129.57 ns** |   **2,443.36 ns** |   **343,818.5 ns** |  **1.00** |    **0.00** |   **69.8242** |   **6.8359** |   **440061 B** |       **1.000** |
| &#39;Direct WriteTo + WriteObject(document)&#39;          | 100       | User          |    64,808.4 ns |   1,037.34 ns |     970.33 ns |    64,602.7 ns |  0.19 |    0.00 |   25.5127 |        - |   160608 B |       0.365 |
| &#39;Direct, no allocations: WriteJsonTo + raw UTF-8&#39; | 100       | User          |    26,027.0 ns |     280.31 ns |     262.20 ns |    25,965.3 ns |  0.08 |    0.00 |    0.0916 |        - |      608 B |       0.001 |
|                                                   |           |               |                |               |               |                |       |         |           |          |            |             |
| **&#39;Current: ToJson + ReadObject + WriteArray&#39;**       | **100**       | **Order**         | **1,344,038.9 ns** |  **16,533.57 ns** |  **14,656.58 ns** | **1,341,584.9 ns** |  **1.00** |    **0.00** |  **330.0781** |  **35.1563** |  **2075096 B** |       **1.000** |
| &#39;Direct WriteTo + WriteObject(document)&#39;          | 100       | Order         |   314,846.1 ns |   7,349.69 ns |   6,874.90 ns |   315,279.3 ns |  0.23 |    0.01 |  149.9023 |   0.4883 |   941208 B |       0.454 |
| &#39;Direct, no allocations: WriteJsonTo + raw UTF-8&#39; | 100       | Order         |   118,768.3 ns |   1,139.63 ns |   1,066.01 ns |   118,599.2 ns |  0.09 |    0.00 |    0.1221 |        - |      808 B |       0.000 |
|                                                   |           |               |                |               |               |                |       |         |           |          |            |             |
| **&#39;Current: ToJson + ReadObject + WriteArray&#39;**       | **100**       | **LargeOrder**    | **9,674,636.8 ns** | **172,308.18 ns** | **161,177.18 ns** | **9,668,817.5 ns** |  **1.00** |    **0.00** | **2671.8750** | **265.6250** | **16807256 B** |       **1.000** |
| &#39;Direct WriteTo + WriteObject(document)&#39;          | 100       | LargeOrder    | 2,526,757.4 ns |  85,868.94 ns |  80,321.86 ns | 2,511,747.9 ns |  0.26 |    0.01 | 1269.5313 |  58.5938 |  7971568 B |       0.474 |
| &#39;Direct, no allocations: WriteJsonTo + raw UTF-8&#39; | 100       | LargeOrder    |   899,361.1 ns |  11,205.93 ns |  10,482.04 ns |   901,002.4 ns |  0.09 |    0.00 |         - |        - |     4768 B |       0.000 |
