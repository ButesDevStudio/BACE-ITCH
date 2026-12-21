# Original BACE 0.2.0-dev · projection comparison

Across 213,921,316 messages, both BACE writers produced identical files totaling 1,531,545,822 bytes. The Parquet files totaled 2,683,510,671 bytes. BACE saved 42.9%.

## Sum of add-order shares

Median time ratios across the four session and cache combinations were 10.85–13.23× for 0.1.1 / 0.2.0-dev and 2.33–2.65× for Parquet / 0.2.0-dev. Six measurements per cell. RSS is the highest process peak. OS bytes are median per-process disk counters.

| Year | File cache | Reader | File bytes | Median ms | Min–max ms | OS bytes | Peak MiB |
|---|---|---|---:|---:|---:|---:|---:|
| 2019 | cold | BACE 0.1.1 | 558,338,019 | 2531.87 | 2522.46–2618.87 | 558,338,048 | 22.3 |
| 2019 | cold | BACE 0.2.0-dev | 558,338,019 | 233.39 | 232.10–235.63 | 558,338,048 | 8.5 |
| 2019 | cold | Parquet 262K | 985,182,452 | 618.67 | 614.44–628.85 | 87,752,704 | 18.7 |
| 2019 | warm | BACE 0.1.1 | 558,338,019 | 2514.88 | 2496.70–2596.51 | 0 | 24.0 |
| 2019 | warm | BACE 0.2.0-dev | 558,338,019 | 211.10 | 206.95–215.16 | 0 | 8.4 |
| 2019 | warm | Parquet 262K | 985,182,452 | 496.37 | 490.54–515.80 | 0 | 19.1 |
| 2021 | cold | BACE 0.1.1 | 973,207,803 | 4664.87 | 4649.38–4722.56 | 973,209,600 | 24.8 |
| 2021 | cold | BACE 0.2.0-dev | 973,207,803 | 390.47 | 386.22–395.33 | 973,209,600 | 9.0 |
| 2021 | cold | Parquet 262K | 1,698,328,219 | 1012.42 | 1004.40–1084.23 | 145,453,056 | 25.7 |
| 2021 | warm | BACE 0.1.1 | 973,207,803 | 4600.87 | 4599.19–4623.39 | 0 | 22.6 |
| 2021 | warm | BACE 0.2.0-dev | 973,207,803 | 347.79 | 346.39–350.67 | 0 | 8.5 |
| 2021 | warm | Parquet 262K | 1,698,328,219 | 809.00 | 805.91–812.94 | 0 | 25.3 |

## One stock for one second

Fixed and AAPL opening windows are separate. Each window has 12 trials per reader. Percentiles use individual calls. The last column counts windows where the 0.2.0-dev median beat Parquet. All latencies are in milliseconds.

| Year | Cache | Windows | Reader | Calls | p50 | p95 | p99 | Max | OS bytes | Peak MiB | Wins |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2019 | cold | Fixed | BACE 0.1.1 | 288 | 0.815 | 0.982 | 1.157 | 2.430 | 176,128 | 6.7 | — |
| 2019 | cold | Fixed | BACE 0.2.0-dev | 288 | 0.823 | 0.981 | 1.071 | 1.923 | 176,128 | 6.8 | 24/24 |
| 2019 | cold | Fixed | Parquet 262K | 288 | 8.602 | 9.367 | 11.401 | 12.295 | 999,424 | 19.8 | — |
| 2019 | cold | AAPL | BACE 0.1.1 | 192 | 0.932 | 2.767 | 3.559 | 3.602 | 299,008 | 7.1 | — |
| 2019 | cold | AAPL | BACE 0.2.0-dev | 192 | 0.953 | 2.438 | 3.454 | 3.470 | 299,008 | 7.1 | 16/16 |
| 2019 | cold | AAPL | Parquet 262K | 192 | 9.895 | 25.263 | 25.822 | 25.964 | 1,343,488 | 31.8 | — |
| 2019 | warm | Fixed | BACE 0.1.1 | 288 | 0.279 | 0.353 | 0.401 | 0.472 | 0 | 6.7 | — |
| 2019 | warm | Fixed | BACE 0.2.0-dev | 288 | 0.290 | 0.363 | 0.402 | 0.423 | 0 | 6.8 | 24/24 |
| 2019 | warm | Fixed | Parquet 262K | 288 | 6.183 | 6.626 | 6.833 | 7.299 | 0 | 20.0 | — |
| 2019 | warm | AAPL | BACE 0.1.1 | 192 | 0.390 | 1.011 | 1.210 | 5.783 | 0 | 7.1 | — |
| 2019 | warm | AAPL | BACE 0.2.0-dev | 192 | 0.395 | 1.024 | 1.116 | 1.177 | 0 | 7.0 | 16/16 |
| 2019 | warm | AAPL | Parquet 262K | 192 | 7.411 | 20.667 | 21.088 | 21.107 | 0 | 32.0 | — |
| 2021 | cold | Fixed | BACE 0.1.1 | 288 | 0.868 | 1.079 | 1.241 | 5.410 | 212,992 | 6.7 | — |
| 2021 | cold | Fixed | BACE 0.2.0-dev | 288 | 0.877 | 1.141 | 1.265 | 7.886 | 212,992 | 6.7 | 24/24 |
| 2021 | cold | Fixed | Parquet 262K | 288 | 13.338 | 14.433 | 14.858 | 15.886 | 1,462,272 | 26.4 | — |
| 2021 | cold | AAPL | BACE 0.1.1 | 192 | 1.021 | 3.120 | 4.011 | 6.325 | 294,912 | 7.1 | — |
| 2021 | cold | AAPL | BACE 0.2.0-dev | 192 | 1.041 | 3.288 | 3.792 | 6.354 | 294,912 | 7.1 | 16/16 |
| 2021 | cold | AAPL | Parquet 262K | 192 | 15.662 | 30.727 | 31.362 | 32.279 | 1,863,680 | 38.5 | — |
| 2021 | warm | Fixed | BACE 0.1.1 | 288 | 0.306 | 0.379 | 0.483 | 1.314 | 0 | 6.7 | — |
| 2021 | warm | Fixed | BACE 0.2.0-dev | 288 | 0.307 | 0.385 | 0.407 | 0.464 | 0 | 6.7 | 24/24 |
| 2021 | warm | Fixed | Parquet 262K | 288 | 9.601 | 10.140 | 10.335 | 12.076 | 0 | 27.4 | — |
| 2021 | warm | AAPL | BACE 0.1.1 | 192 | 0.454 | 1.103 | 1.260 | 1.271 | 0 | 7.1 | — |
| 2021 | warm | AAPL | BACE 0.2.0-dev | 192 | 0.465 | 1.091 | 1.242 | 1.249 | 0 | 7.1 | 16/16 |
| 2021 | warm | AAPL | Parquet 262K | 192 | 11.520 | 23.824 | 24.372 | 24.930 | 0 | 38.5 | — |
