```

BenchmarkDotNet v0.16.0-preview.2, Linux Ubuntu 24.04.3 LTS (Noble Numbat)
Intel Core i7-8700K CPU 3.70GHz (Max: 4.70GHz) (Coffee Lake), 1 CPU, 12 logical and 6 physical cores
Memory: 62.65 GB Total, 5.01 GB Available
.NET SDK 11.0.100
  [Host]     : .NET 11.0.0 (11.0.0, 11.0.26.53018), X64 RyuJIT x86-64-v3
  Job-XVZTBC : .NET 11.0.0 (11.0.0, 11.0.26.53018), X64 RyuJIT x86-64-v3

Jit=RyuJit  Platform=X64  Runtime=.NET 11.0  
IterationCount=15  WarmupCount=5  

```
| Method                                            | Documents | DocumentShape | Mean         | Error       | StdDev     | Ratio | RatioSD | Gen0      | Gen1     | Allocated  | Alloc Ratio |
|-------------------------------------------------- |---------- |-------------- |-------------:|------------:|-----------:|------:|--------:|----------:|---------:|-----------:|------------:|
| **&#39;Current: ToJson + ReadObject + WriteArray&#39;**       | **1**         | **User**          |     **4.778 μs** |   **0.0607 μs** |  **0.0538 μs** |  **1.00** |    **0.00** |    **0.8163** |        **-** |     **5137 B** |        **1.00** |
| &#39;ToJson + ctx.Write (no ReadObject)&#39;              | 1         | User          |     2.847 μs |   0.0769 μs |  0.0719 μs |  0.60 |    0.02 |    0.6790 |        - |     4265 B |        0.83 |
| &#39;Direct WriteTo + WriteObject(document)&#39;          | 1         | User          |     1.412 μs |   0.0293 μs |  0.0260 μs |  0.30 |    0.01 |    0.3510 |        - |     2208 B |        0.43 |
| &#39;Reference: entity -&gt; blittable (STJ), same docs&#39; | 1         | User          |     1.672 μs |   0.0129 μs |  0.0114 μs |  0.35 |    0.00 |    0.1011 |        - |      640 B |        0.12 |
|                                                   |           |               |              |             |            |       |         |           |          |            |             |
| **&#39;Current: ToJson + ReadObject + WriteArray&#39;**       | **1**         | **Order**         |    **14.971 μs** |   **0.2703 μs** |  **0.2396 μs** |  **1.00** |    **0.00** |    **3.4027** |   **0.0153** |    **21366 B** |        **1.00** |
| &#39;ToJson + ctx.Write (no ReadObject)&#39;              | 1         | Order         |     9.088 μs |   0.1699 μs |  0.1506 μs |  0.61 |    0.01 |    2.9449 |   0.0153 |    18533 B |        0.87 |
| &#39;Direct WriteTo + WriteObject(document)&#39;          | 1         | Order         |     3.971 μs |   0.0996 μs |  0.0832 μs |  0.27 |    0.01 |    1.5793 |   0.0076 |     9952 B |        0.47 |
| &#39;Reference: entity -&gt; blittable (STJ), same docs&#39; | 1         | Order         |     8.993 μs |   0.0798 μs |  0.0666 μs |  0.60 |    0.01 |    0.1373 |        - |      952 B |        0.04 |
|                                                   |           |               |              |             |            |       |         |           |          |            |             |
| **&#39;Current: ToJson + ReadObject + WriteArray&#39;**       | **1**         | **LargeOrder**    |    **94.840 μs** |   **1.8170 μs** |  **1.5173 μs** |  **1.00** |    **0.00** |   **26.8555** |   **1.4648** |   **168653 B** |       **1.000** |
| &#39;ToJson + ctx.Write (no ReadObject)&#39;              | 1         | LargeOrder    |    65.465 μs |   0.7257 μs |  0.6434 μs |  0.69 |    0.01 |   23.4375 |   1.4648 |   147519 B |       0.875 |
| &#39;Direct WriteTo + WriteObject(document)&#39;          | 1         | LargeOrder    |    25.090 μs |   0.2481 μs |  0.1937 μs |  0.26 |    0.00 |   12.7869 |   0.5798 |    80216 B |       0.476 |
| &#39;Reference: entity -&gt; blittable (STJ), same docs&#39; | 1         | LargeOrder    |    62.838 μs |   0.4781 μs |  0.4238 μs |  0.66 |    0.01 |    0.1221 |        - |      952 B |       0.006 |
|                                                   |           |               |              |             |            |       |         |           |          |            |             |
| **&#39;Current: ToJson + ReadObject + WriteArray&#39;**       | **10**        | **User**          |    **36.560 μs** |   **1.2703 μs** |  **0.9917 μs** |  **1.00** |    **0.00** |    **7.0801** |   **0.0610** |    **44740 B** |        **1.00** |
| &#39;ToJson + ctx.Write (no ReadObject)&#39;              | 10        | User          |    21.528 μs |   0.5718 μs |  0.4464 μs |  0.59 |    0.02 |    5.8899 |   0.0610 |    36962 B |        0.83 |
| &#39;Direct WriteTo + WriteObject(document)&#39;          | 10        | User          |     7.548 μs |   0.4023 μs |  0.3566 μs |  0.21 |    0.01 |    2.6474 |        - |    16608 B |        0.37 |
| &#39;Reference: entity -&gt; blittable (STJ), same docs&#39; | 10        | User          |    12.713 μs |   0.2924 μs |  0.2736 μs |  0.35 |    0.01 |    0.8087 |        - |     5104 B |        0.11 |
|                                                   |           |               |              |             |            |       |         |           |          |            |             |
| **&#39;Current: ToJson + ReadObject + WriteArray&#39;**       | **10**        | **Order**         |   **135.738 μs** |   **3.9453 μs** |  **3.4974 μs** |  **1.00** |    **0.00** |   **32.9590** |   **0.4883** |   **208143 B** |        **1.00** |
| &#39;ToJson + ctx.Write (no ReadObject)&#39;              | 10        | Order         |    83.718 μs |   1.5204 μs |  1.3478 μs |  0.62 |    0.02 |   28.8086 |   0.4883 |   180760 B |        0.87 |
| &#39;Direct WriteTo + WriteObject(document)&#39;          | 10        | Order         |    31.390 μs |   0.7478 μs |  0.6629 μs |  0.23 |    0.01 |   15.0757 |   0.0610 |    94608 B |        0.45 |
| &#39;Reference: entity -&gt; blittable (STJ), same docs&#39; | 10        | Order         |    86.125 μs |   4.6241 μs |  4.0992 μs |  0.63 |    0.03 |    1.2207 |        - |     8224 B |        0.04 |
|                                                   |           |               |              |             |            |       |         |           |          |            |             |
| **&#39;Current: ToJson + ReadObject + WriteArray&#39;**       | **10**        | **LargeOrder**    |   **951.089 μs** |  **16.8251 μs** | **15.7382 μs** |  **1.00** |    **0.00** |  **267.5781** |  **17.5781** |  **1681191 B** |       **1.000** |
| &#39;ToJson + ctx.Write (no ReadObject)&#39;              | 10        | LargeOrder    |   634.067 μs |  16.4512 μs | 14.5836 μs |  0.67 |    0.02 |  234.3750 |  17.5781 |  1470734 B |       0.875 |
| &#39;Direct WriteTo + WriteObject(document)&#39;          | 10        | LargeOrder    |   244.865 μs |   4.6795 μs |  4.3772 μs |  0.26 |    0.01 |  126.9531 |   5.8594 |   797360 B |       0.474 |
| &#39;Reference: entity -&gt; blittable (STJ), same docs&#39; | 10        | LargeOrder    |   634.075 μs |   9.3415 μs |  8.2810 μs |  0.67 |    0.01 |    0.9766 |        - |     9664 B |       0.006 |
|                                                   |           |               |              |             |            |       |         |           |          |            |             |
| **&#39;Current: ToJson + ReadObject + WriteArray&#39;**       | **100**       | **User**          |   **342.658 μs** |   **3.7516 μs** |  **3.3257 μs** |  **1.00** |    **0.00** |   **69.8242** |   **6.8359** |   **440061 B** |        **1.00** |
| &#39;ToJson + ctx.Write (no ReadObject)&#39;              | 100       | User          |   207.865 μs |   2.8120 μs |  2.3481 μs |  0.61 |    0.01 |   57.8613 |   5.1270 |   363929 B |        0.83 |
| &#39;Direct WriteTo + WriteObject(document)&#39;          | 100       | User          |    64.651 μs |   0.9669 μs |  0.8572 μs |  0.19 |    0.00 |   25.5127 |        - |   160608 B |        0.36 |
| &#39;Reference: entity -&gt; blittable (STJ), same docs&#39; | 100       | User          |   120.252 μs |   1.6208 μs |  1.3535 μs |  0.35 |    0.01 |    7.8125 |        - |    49744 B |        0.11 |
|                                                   |           |               |              |             |            |       |         |           |          |            |             |
| **&#39;Current: ToJson + ReadObject + WriteArray&#39;**       | **100**       | **Order**         | **1,333.481 μs** |  **27.9861 μs** | **26.1782 μs** |  **1.00** |    **0.00** |  **330.0781** |  **35.1563** |  **2075096 B** |        **1.00** |
| &#39;ToJson + ctx.Write (no ReadObject)&#39;              | 100       | Order         |   843.273 μs |  15.9355 μs | 14.9061 μs |  0.63 |    0.02 |  287.1094 |  27.3438 |  1802911 B |        0.87 |
| &#39;Direct WriteTo + WriteObject(document)&#39;          | 100       | Order         |   310.725 μs |   4.6791 μs |  4.1479 μs |  0.23 |    0.01 |  149.9023 |   0.4883 |   941208 B |        0.45 |
| &#39;Reference: entity -&gt; blittable (STJ), same docs&#39; | 100       | Order         |   847.553 μs |  13.3882 μs | 11.8683 μs |  0.64 |    0.01 |   12.6953 |        - |    80944 B |        0.04 |
|                                                   |           |               |              |             |            |       |         |           |          |            |             |
| **&#39;Current: ToJson + ReadObject + WriteArray&#39;**       | **100**       | **LargeOrder**    | **9,832.852 μs** | **111.3319 μs** | **92.9671 μs** |  **1.00** |    **0.00** | **2671.8750** | **265.6250** | **16807256 B** |       **1.000** |
| &#39;ToJson + ctx.Write (no ReadObject)&#39;              | 100       | LargeOrder    | 6,406.129 μs |  90.1344 μs | 70.3710 μs |  0.65 |    0.01 | 2343.7500 | 242.1875 | 14703256 B |       0.875 |
| &#39;Direct WriteTo + WriteObject(document)&#39;          | 100       | LargeOrder    | 2,478.339 μs |  23.7102 μs | 21.0185 μs |  0.25 |    0.00 | 1269.5313 |  58.5938 |  7971568 B |       0.474 |
| &#39;Reference: entity -&gt; blittable (STJ), same docs&#39; | 100       | LargeOrder    | 6,479.944 μs |  94.0629 μs | 83.3843 μs |  0.66 |    0.01 |    7.8125 |        - |    96784 B |       0.006 |
