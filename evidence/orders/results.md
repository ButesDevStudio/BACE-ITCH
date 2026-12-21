# Individual displayed order retrieval

Both readers matched the original framed ITCH bytes on 2,784 timed queries. The 116 windows returned 345,697 records counting each window once. Overlapping windows can include the same order. The CLI also passed separate JSON and binary output checks for every window.

All 637,207,025 messages were reconstructed from each archive and checked against 19,553,633,675 source bytes. Separate BACE file restores matched byte for byte.

| Dataset | Messages | Source bytes | BACE AP1 bytes | Parquet bytes | BACE space saved |
|---|---:|---:|---:|---:|---:|
| 2019 slice | 80,733,588 | 2,473,980,871 | 558,338,019 | 985,182,452 | 43.3% |
| 2021 slice | 133,187,728 | 4,127,602,050 | 973,207,803 | 1,698,328,219 | 42.7% |
| 2020 full | 423,285,709 | 12,952,050,754 | 2,976,907,728 | 5,233,145,999 | 43.1% |

## Median elapsed time in milliseconds

Each timing runs from file open through materializing all matching A/F records in exchange order in RAM and closing the file. Terminal output, JSON formatting, process startup and comparison to raw data are excluded. Wins count windows where the BACE median was lower across six calls per reader and cache state.

| Dataset | Window | Windows | Records | Cold BACE | Cold Parquet | Cold wins | Warm BACE | Warm Parquet | Warm wins |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2019 slice | 1 second | 24 | 257 | 2.392 | 8.984 | 24/24 | 1.475 | 6.135 | 24/24 |
| 2019 slice | AAPL open 1 s | 16 | 1,478 | 3.930 | 11.603 | 16/16 | 2.709 | 7.208 | 16/16 |
| 2019 slice | 1 minute | 3 | 58,899 | 48.205 | 143.729 | 3/3 | 45.311 | 72.953 | 3/3 |
| 2019 slice | 5 minutes | 3 | 38,976 | 87.629 | 355.907 | 3/3 | 84.547 | 198.625 | 3/3 |
| 2019 slice | Empty | 2 | 0 | 2.227 | 8.707 | 2/2 | 1.162 | 6.495 | 2/2 |
| 2021 slice | 1 second | 24 | 499 | 3.125 | 13.646 | 24/24 | 1.535 | 9.514 | 24/24 |
| 2021 slice | AAPL open 1 s | 16 | 3,238 | 5.014 | 18.172 | 16/16 | 2.870 | 11.800 | 16/16 |
| 2021 slice | 1 minute | 3 | 108,200 | 101.443 | 299.965 | 3/3 | 97.197 | 154.223 | 3/3 |
| 2021 slice | 5 minutes | 3 | 52,844 | 134.267 | 521.780 | 3/3 | 126.526 | 277.518 | 3/3 |
| 2021 slice | Empty | 2 | 0 | 3.099 | 11.699 | 2/2 | 1.329 | 10.044 | 2/2 |
| 2020 full | 1 second | 12 | 1,693 | 7.168 | 39.365 | 12/12 | 4.516 | 31.287 | 12/12 |
| 2020 full | 1 minute | 4 | 13,090 | 37.421 | 178.069 | 4/4 | 33.327 | 107.506 | 4/4 |
| 2020 full | 5 minutes | 4 | 66,523 | 190.063 | 864.005 | 4/4 | 182.672 | 451.514 | 4/4 |

BACE had the lower median on 116/116 cold windows and 116/116 warm windows. It incurred more median OS disk bytes on 36/116 cold windows. All window categories, including empty results, count here.

Of the cold calls, 0 had zero OS disk bytes. Of the warm calls, 0 incurred OS disk reads.

## Latency, memory and reads

Percentiles pool individual calls per row. p95 and p99 use nearest ranks. Small samples often put p99 at the maximum. Peak RSS is the highest child process high-water mark through materialization. Both byte columns are medians. The macOS disk counter includes read-ahead. It cannot measure physical NAND traffic.

| Dataset | Window | Cache | Reader | Calls | p50 ms | p95 ms | p99 ms | Max ms | Peak MiB | Requested B | OS disk B |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2019 slice | 1 second | cold | bace | 144 | 2.392 | 2.955 | 3.173 | 5.080 | 10.09 | 627,698 | 659,456 |
| 2019 slice | 1 second | cold | parquet | 144 | 8.984 | 9.933 | 10.404 | 11.336 | 19.30 | 759,029 | 1,048,576 |
| 2019 slice | 1 second | warm | bace | 144 | 1.475 | 1.711 | 1.959 | 2.111 | 9.98 | 627,698 | 0 |
| 2019 slice | 1 second | warm | parquet | 144 | 6.135 | 6.650 | 6.750 | 6.945 | 19.42 | 759,029 | 0 |
| 2019 slice | AAPL open 1 s | cold | bace | 96 | 3.930 | 10.841 | 11.345 | 11.345 | 13.77 | 1,189,071 | 1,757,184 |
| 2019 slice | AAPL open 1 s | cold | parquet | 96 | 11.603 | 35.223 | 37.900 | 37.900 | 20.58 | 1,026,460 | 1,499,136 |
| 2019 slice | AAPL open 1 s | warm | bace | 96 | 2.709 | 9.495 | 9.945 | 9.945 | 13.84 | 1,189,071 | 0 |
| 2019 slice | AAPL open 1 s | warm | parquet | 96 | 7.208 | 18.834 | 19.980 | 19.980 | 20.59 | 1,026,460 | 0 |
| 2019 slice | 1 minute | cold | bace | 18 | 48.205 | 49.924 | 49.924 | 49.924 | 17.61 | 21,198,583 | 36,900,864 |
| 2019 slice | 1 minute | cold | parquet | 18 | 143.729 | 157.097 | 157.097 | 157.097 | 24.58 | 18,968,358 | 26,820,608 |
| 2019 slice | 1 minute | warm | bace | 18 | 45.311 | 47.002 | 47.002 | 47.002 | 16.91 | 21,198,583 | 0 |
| 2019 slice | 1 minute | warm | parquet | 18 | 72.953 | 120.594 | 120.594 | 120.594 | 24.58 | 18,968,358 | 0 |
| 2019 slice | 5 minutes | cold | bace | 18 | 87.629 | 88.662 | 88.662 | 88.662 | 15.62 | 40,183,936 | 46,796,800 |
| 2019 slice | 5 minutes | cold | parquet | 18 | 355.907 | 374.186 | 374.186 | 374.186 | 25.75 | 56,767,694 | 63,193,088 |
| 2019 slice | 5 minutes | warm | bace | 18 | 84.547 | 85.739 | 85.739 | 85.739 | 15.69 | 40,183,936 | 0 |
| 2019 slice | 5 minutes | warm | parquet | 18 | 198.625 | 206.679 | 206.679 | 206.679 | 25.92 | 56,767,694 | 0 |
| 2019 slice | Empty | cold | bace | 12 | 2.227 | 4.182 | 4.182 | 4.182 | 9.53 | 2,479,382 | 2,887,680 |
| 2019 slice | Empty | cold | parquet | 12 | 8.707 | 10.358 | 10.358 | 10.358 | 19.70 | 918,560 | 1,212,416 |
| 2019 slice | Empty | warm | bace | 12 | 1.162 | 2.292 | 2.292 | 2.292 | 9.52 | 2,479,382 | 0 |
| 2019 slice | Empty | warm | parquet | 12 | 6.495 | 8.263 | 8.263 | 8.263 | 20.05 | 918,560 | 0 |
| 2021 slice | 1 second | cold | bace | 144 | 3.125 | 5.329 | 5.799 | 6.386 | 11.64 | 773,129 | 819,200 |
| 2021 slice | 1 second | cold | parquet | 144 | 13.646 | 16.185 | 18.245 | 27.549 | 25.70 | 1,230,332 | 1,536,000 |
| 2021 slice | 1 second | warm | bace | 144 | 1.535 | 2.517 | 2.631 | 2.643 | 11.19 | 773,129 | 0 |
| 2021 slice | 1 second | warm | parquet | 144 | 9.514 | 10.238 | 10.642 | 10.651 | 26.25 | 1,230,332 | 0 |
| 2021 slice | AAPL open 1 s | cold | bace | 96 | 5.014 | 12.592 | 13.699 | 13.699 | 14.16 | 1,338,504 | 1,933,312 |
| 2021 slice | AAPL open 1 s | cold | parquet | 96 | 18.172 | 43.697 | 48.883 | 48.883 | 26.58 | 1,776,414 | 2,232,320 |
| 2021 slice | AAPL open 1 s | warm | bace | 96 | 2.870 | 10.761 | 10.930 | 10.930 | 14.12 | 1,338,504 | 0 |
| 2021 slice | AAPL open 1 s | warm | parquet | 96 | 11.800 | 21.562 | 22.239 | 22.239 | 26.95 | 1,776,414 | 0 |
| 2021 slice | 1 minute | cold | bace | 18 | 101.443 | 104.005 | 104.005 | 104.005 | 18.48 | 43,065,238 | 54,902,784 |
| 2021 slice | 1 minute | cold | parquet | 18 | 299.965 | 341.304 | 341.304 | 341.304 | 36.02 | 40,518,072 | 53,309,440 |
| 2021 slice | 1 minute | warm | bace | 18 | 97.197 | 99.178 | 99.178 | 99.178 | 19.66 | 43,065,238 | 0 |
| 2021 slice | 1 minute | warm | parquet | 18 | 154.223 | 228.379 | 228.379 | 228.379 | 36.36 | 40,518,072 | 0 |
| 2021 slice | 5 minutes | cold | bace | 18 | 134.267 | 138.634 | 138.634 | 138.634 | 15.80 | 64,809,663 | 83,640,320 |
| 2021 slice | 5 minutes | cold | parquet | 18 | 521.780 | 623.825 | 623.825 | 623.825 | 34.83 | 79,023,130 | 95,531,008 |
| 2021 slice | 5 minutes | warm | bace | 18 | 126.526 | 128.731 | 128.731 | 128.731 | 15.78 | 64,809,663 | 0 |
| 2021 slice | 5 minutes | warm | parquet | 18 | 277.518 | 298.407 | 298.407 | 298.407 | 34.91 | 79,023,130 | 0 |
| 2021 slice | Empty | cold | bace | 12 | 3.099 | 6.785 | 6.785 | 6.785 | 9.75 | 2,992,888 | 5,726,208 |
| 2021 slice | Empty | cold | parquet | 12 | 11.699 | 15.290 | 15.290 | 15.290 | 25.50 | 1,384,034 | 1,675,264 |
| 2021 slice | Empty | warm | bace | 12 | 1.329 | 2.562 | 2.562 | 2.562 | 9.78 | 2,992,888 | 0 |
| 2021 slice | Empty | warm | parquet | 12 | 10.044 | 11.869 | 11.869 | 11.869 | 26.47 | 1,384,034 | 0 |
| 2020 full | 1 second | cold | bace | 72 | 7.168 | 12.930 | 13.243 | 13.243 | 14.06 | 3,010,498 | 3,850,240 |
| 2020 full | 1 second | cold | parquet | 72 | 39.365 | 59.340 | 61.657 | 61.657 | 62.75 | 4,240,304 | 5,398,528 |
| 2020 full | 1 second | warm | bace | 72 | 4.516 | 9.946 | 10.230 | 10.230 | 14.05 | 3,010,498 | 0 |
| 2020 full | 1 second | warm | parquet | 72 | 31.287 | 40.311 | 41.163 | 41.163 | 63.12 | 4,240,304 | 0 |
| 2020 full | 1 minute | cold | bace | 24 | 37.421 | 37.940 | 38.306 | 38.306 | 16.19 | 23,660,223 | 37,781,504 |
| 2020 full | 1 minute | cold | parquet | 24 | 178.069 | 202.784 | 214.661 | 214.661 | 64.98 | 26,740,128 | 29,065,216 |
| 2020 full | 1 minute | warm | bace | 24 | 33.327 | 35.759 | 36.857 | 36.857 | 15.14 | 23,660,223 | 0 |
| 2020 full | 1 minute | warm | parquet | 24 | 107.506 | 109.849 | 111.238 | 111.238 | 65.12 | 26,740,128 | 0 |
| 2020 full | 5 minutes | cold | bace | 24 | 190.063 | 245.271 | 256.662 | 256.662 | 19.03 | 126,785,231 | 138,444,800 |
| 2020 full | 5 minutes | cold | parquet | 24 | 864.005 | 1078.323 | 1185.917 | 1185.917 | 75.52 | 131,392,802 | 148,004,864 |
| 2020 full | 5 minutes | warm | bace | 24 | 182.672 | 184.504 | 185.803 | 185.803 | 17.42 | 126,785,231 | 0 |
| 2020 full | 5 minutes | warm | parquet | 24 | 451.514 | 482.779 | 486.241 | 486.241 | 75.06 | 131,392,802 | 0 |

[Benchmark protocol](../../BENCHMARKS.md#individual-order-records) · [2019 trials](2019/orders.jsonl) · [2021 trials](2021/orders.jsonl) · [Full-day trials](whole/orders.jsonl)
