# Original BACE · checked range reads

With the file cache cleared, range reads cut median macOS disk bytes by 75.2%–76.5% versus the previous 0.2.0 build. BACE still read 1.575–1.578× as many bytes as Parquet. Across the four warm and cold comparisons, the Parquet reader took 4.20–4.58× as long to sum the same A/F shares.

Both BACE builds produced identical files for 213,921,316 messages. BACE totaled 1,531,545,822 B versus 2,683,510,671 B for Parquet (42.9% smaller). All three reconstructed the source bytes.

## Submitted shares across a 90-minute slice

Each row uses six runs of a single reader. Only the range reader checks a subset of the BACE payload. Both BACE modes validate the directory record. OS bytes are median process disk-read counters. Peak memory is maximum process RSS.

| Year | Cache | Reader | File B | Median ms | Min–max ms | OS B | Peak MiB |
|---|---|---|---:|---:|---:|---:|---:|
| 2019 | cold | BACE c5d0409 | 558,338,019 | 232.526 | 230.057–235.255 | 558,338,048 | 8.9 |
| 2019 | cold | BACE range build | 558,338,019 | 135.612 | 134.633–136.921 | 138,432,512 | 7.5 |
| 2019 | cold | Parquet 262K | 985,182,452 | 620.226 | 606.397–681.930 | 87,752,704 | 14.9 |
| 2019 | warm | BACE c5d0409 | 558,338,019 | 207.389 | 206.505–213.656 | 0 | 8.5 |
| 2019 | warm | BACE range build | 558,338,019 | 116.746 | 116.558–119.693 | 0 | 7.4 |
| 2019 | warm | Parquet 262K | 985,182,452 | 490.857 | 489.354–494.324 | 0 | 18.8 |
| 2021 | cold | BACE c5d0409 | 973,207,803 | 389.808 | 385.279–390.855 | 973,209,600 | 8.8 |
| 2021 | cold | BACE range build | 973,207,803 | 219.173 | 216.185–220.467 | 229,031,936 | 7.5 |
| 2021 | cold | Parquet 262K | 1,698,328,219 | 1004.313 | 999.016–1009.050 | 145,453,056 | 25.3 |
| 2021 | warm | BACE c5d0409 | 973,207,803 | 351.519 | 347.833–353.374 | 0 | 8.5 |
| 2021 | warm | BACE range build | 973,207,803 | 186.853 | 186.218–187.645 | 0 | 7.5 |
| 2021 | warm | Parquet 262K | 1,698,328,219 | 806.349 | 804.668–812.333 | 0 | 25.4 |

## One-second stock lookups

All times are milliseconds. Each window ran 12 times per reader. The final column counts windows where the range build had a lower median than the previous build and Parquet, respectively.

| Year | Cache | Set | Reader | n | p50 | p95 | p99 | Max | OS B | Wins vs prior / PQ |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| 2019 | cold | Fixed | BACE c5d0409 | 288 | 0.830 | 0.985 | 1.747 | 2.315 | 176,128 | — |
| 2019 | cold | Fixed | BACE range build | 288 | 0.820 | 0.964 | 1.036 | 1.040 | 176,128 | 17 / 24 of 24 |
| 2019 | cold | Fixed | Parquet 262K | 288 | 8.214 | 9.062 | 9.433 | 10.107 | 999,424 | — |
| 2019 | cold | AAPL | BACE c5d0409 | 192 | 0.957 | 2.513 | 3.701 | 62.331 | 299,008 | — |
| 2019 | cold | AAPL | BACE range build | 192 | 0.889 | 2.213 | 3.213 | 3.403 | 299,008 | 14 / 16 of 16 |
| 2019 | cold | AAPL | Parquet 262K | 192 | 9.525 | 24.830 | 25.278 | 25.500 | 1,343,488 | — |
| 2019 | warm | Fixed | BACE c5d0409 | 288 | 0.286 | 0.358 | 0.401 | 0.872 | 0 | — |
| 2019 | warm | Fixed | BACE range build | 288 | 0.262 | 0.318 | 0.342 | 0.403 | 0 | 23 / 24 of 24 |
| 2019 | warm | Fixed | Parquet 262K | 288 | 5.862 | 6.405 | 6.682 | 6.744 | 0 | — |
| 2019 | warm | AAPL | BACE c5d0409 | 192 | 0.393 | 1.016 | 1.196 | 2.558 | 0 | — |
| 2019 | warm | AAPL | BACE range build | 192 | 0.334 | 0.930 | 1.032 | 14.700 | 0 | 16 / 16 of 16 |
| 2019 | warm | AAPL | Parquet 262K | 192 | 7.139 | 20.388 | 21.066 | 21.223 | 0 | — |
| 2021 | cold | Fixed | BACE c5d0409 | 288 | 0.885 | 1.099 | 1.259 | 1.606 | 212,992 | — |
| 2021 | cold | Fixed | BACE range build | 288 | 0.860 | 1.074 | 1.177 | 1.899 | 212,992 | 20 / 24 of 24 |
| 2021 | cold | Fixed | Parquet 262K | 288 | 12.759 | 14.048 | 14.509 | 15.200 | 1,462,272 | — |
| 2021 | cold | AAPL | BACE c5d0409 | 192 | 1.035 | 3.098 | 3.575 | 5.334 | 294,912 | — |
| 2021 | cold | AAPL | BACE range build | 192 | 0.999 | 3.054 | 3.502 | 3.516 | 294,912 | 14 / 16 of 16 |
| 2021 | cold | AAPL | Parquet 262K | 192 | 15.035 | 29.956 | 31.231 | 56.718 | 1,863,680 | — |
| 2021 | warm | Fixed | BACE c5d0409 | 288 | 0.306 | 0.394 | 0.477 | 0.554 | 0 | — |
| 2021 | warm | Fixed | BACE range build | 288 | 0.284 | 0.361 | 0.395 | 0.421 | 0 | 24 / 24 of 24 |
| 2021 | warm | Fixed | Parquet 262K | 288 | 9.162 | 9.956 | 10.292 | 43.520 | 0 | — |
| 2021 | warm | AAPL | BACE c5d0409 | 192 | 0.459 | 1.093 | 1.225 | 1.279 | 0 | — |
| 2021 | warm | AAPL | BACE range build | 192 | 0.417 | 0.948 | 0.997 | 1.004 | 0 | 16 / 16 of 16 |
| 2021 | warm | AAPL | Parquet 262K | 192 | 11.097 | 23.497 | 24.334 | 24.596 | 0 | — |
