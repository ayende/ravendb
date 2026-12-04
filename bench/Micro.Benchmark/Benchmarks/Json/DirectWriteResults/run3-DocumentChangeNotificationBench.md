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
| Method                                           | Connections | Mean        | Error     | StdDev    | Ratio | Gen0     | Gen1     | Allocated | Alloc Ratio |
|------------------------------------------------- |------------ |------------:|----------:|----------:|------:|---------:|---------:|----------:|------------:|
| **&#39;Current: ToJson + wrapper DJV per connection&#39;**   | **1**           |   **110.51 μs** |  **1.358 μs** |  **1.203 μs** |  **1.00** |  **27.4658** |   **3.9063** |  **172862 B** |       **1.000** |
| &#39;Direct: queue the change, write it directly&#39;    | 1           |    51.76 μs |  0.513 μs |  0.480 μs |  0.47 |  11.2915 |        - |   71169 B |       0.412 |
| &#39;Serialize once, share bytes across connections&#39; | 1           |    85.95 μs |  0.719 μs |  0.638 μs |  0.78 |  23.3154 |   1.3428 |  146683 B |       0.849 |
| &#39;Direct, no allocations: raw UTF-8&#39;              | 1           |    17.33 μs |  0.208 μs |  0.194 μs |  0.16 |   0.0916 |        - |     632 B |       0.004 |
| &#39;Serialize once (no-alloc writer), share bytes&#39;  | 1           |    52.00 μs |  0.501 μs |  0.418 μs |  0.47 |  12.1460 |   0.7324 |   76264 B |       0.441 |
|                                                  |             |             |           |           |       |          |          |           |             |
| **&#39;Current: ToJson + wrapper DJV per connection&#39;**   | **10**          | **1,187.21 μs** | **10.775 μs** | **10.079 μs** |  **1.00** | **275.3906** | **203.1250** | **1728404 B** |       **1.000** |
| &#39;Direct: queue the change, write it directly&#39;    | 10          |   514.54 μs |  9.128 μs |  8.538 μs |  0.43 | 113.2813 |        - |  711691 B |       0.412 |
| &#39;Serialize once, share bytes across connections&#39; | 10          |   157.77 μs |  1.497 μs |  1.250 μs |  0.13 |  24.1699 |   1.4648 |  151868 B |       0.088 |
| &#39;Direct, no allocations: raw UTF-8&#39;              | 10          |   172.33 μs |  1.763 μs |  1.472 μs |  0.15 |   0.9766 |        - |    6320 B |       0.004 |
| &#39;Serialize once (no-alloc writer), share bytes&#39;  | 10          |   121.72 μs |  0.829 μs |  0.735 μs |  0.10 |  12.9395 |   0.7324 |   81448 B |       0.047 |
