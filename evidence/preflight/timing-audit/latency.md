# One-stock, one-second lookup latency

17,280 matched calls passed the answer, ordering and file-cache checks. Pooled rows combine individual observations from both dates within each workload. Latency is in milliseconds. The median averages the two middle values for even n. Other percentiles use nearest rank.

**Tail warning.** With fewer than 1,000 calls, p99.9 equals the maximum. With 1,000–1,999 calls it is the second slowest. Repeated calls on the same windows give limited evidence about rare delays on other dates.

OS disk counters flagged 0 calls (cold with zero or negative bytes, warm with nonzero bytes). All timings count. A dash means a negative counter invalidated that group’s disk median. Process counters cannot establish physical SSD traffic.

| Year | Group | Cache | Reader | n | p50 | p95 | p99 | p99.9 | Max | OS median B | Flags |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2019 | frozen | cold | BACE | 864 | 0.8759 | 0.9920 | 1.0541 | 2.1941 | 2.1941 | 176,128 | 0 |
| 2019 | frozen | cold | PQ65 | 864 | 22.6050 | 24.0390 | 24.4412 | 26.0348 | 26.0348 | 2,658,304 | 0 |
| 2019 | frozen | cold | PQ262 | 864 | 8.3154 | 9.1338 | 9.5989 | 11.4828 | 11.4828 | 999,424 | 0 |
| 2019 | frozen | warm | BACE | 864 | 0.2869 | 0.3571 | 0.3843 | 0.4565 | 0.4565 | 0 | 0 |
| 2019 | frozen | warm | PQ65 | 864 | 20.0066 | 21.4400 | 22.0042 | 84.4343 | 84.4343 | 0 | 0 |
| 2019 | frozen | warm | PQ262 | 864 | 5.9427 | 6.4940 | 6.6418 | 11.8057 | 11.8057 | 0 | 0 |
| 2019 | AAPL | cold | BACE | 576 | 0.9661 | 3.0800 | 3.4519 | 4.8930 | 4.8930 | 299,008 | 0 |
| 2019 | AAPL | cold | PQ65 | 576 | 24.4743 | 40.9683 | 43.4395 | 45.6968 | 45.6968 | 3,026,944 | 0 |
| 2019 | AAPL | cold | PQ262 | 576 | 9.6636 | 24.7827 | 26.6137 | 29.0498 | 29.0498 | 1,343,488 | 0 |
| 2019 | AAPL | warm | BACE | 576 | 0.3951 | 1.0057 | 1.1180 | 1.1990 | 1.1990 | 0 | 0 |
| 2019 | AAPL | warm | PQ65 | 576 | 21.7056 | 34.7926 | 36.1165 | 88.1320 | 88.1320 | 0 | 0 |
| 2019 | AAPL | warm | PQ262 | 576 | 7.2126 | 20.2102 | 20.7355 | 21.0590 | 21.0590 | 0 | 0 |
| 2021 | frozen | cold | BACE | 864 | 0.9264 | 1.1747 | 3.4034 | 7.1580 | 7.1580 | 212,992 | 0 |
| 2021 | frozen | cold | PQ65 | 864 | 36.8646 | 39.3083 | 40.3477 | 102.8685 | 102.8685 | 4,251,648 | 0 |
| 2021 | frozen | cold | PQ262 | 864 | 12.9545 | 14.3588 | 17.1502 | 35.4910 | 35.4910 | 1,462,272 | 0 |
| 2021 | frozen | warm | BACE | 864 | 0.3043 | 0.3821 | 0.4163 | 0.5310 | 0.5310 | 0 | 0 |
| 2021 | frozen | warm | PQ65 | 864 | 32.3671 | 34.4773 | 35.2548 | 56.5614 | 56.5614 | 0 | 0 |
| 2021 | frozen | warm | PQ262 | 864 | 9.2252 | 10.0126 | 10.3718 | 41.3732 | 41.3732 | 0 | 0 |
| 2021 | AAPL | cold | BACE | 576 | 1.0545 | 3.7795 | 6.4188 | 17.4573 | 17.4573 | 294,912 | 0 |
| 2021 | AAPL | cold | PQ65 | 576 | 39.7221 | 55.1860 | 57.1245 | 59.4816 | 59.4816 | 4,595,712 | 0 |
| 2021 | AAPL | cold | PQ262 | 576 | 15.1582 | 29.9177 | 30.8203 | 33.3045 | 33.3045 | 1,863,680 | 0 |
| 2021 | AAPL | warm | BACE | 576 | 0.4575 | 1.0919 | 1.2245 | 1.3326 | 1.3326 | 0 | 0 |
| 2021 | AAPL | warm | PQ65 | 576 | 34.9385 | 46.7053 | 49.0224 | 49.3975 | 49.3975 | 0 | 0 |
| 2021 | AAPL | warm | PQ262 | 576 | 11.2018 | 23.4220 | 24.0792 | 24.2531 | 24.2531 | 0 | 0 |
| pooled | frozen | cold | BACE | 1728 | 0.8968 | 1.0847 | 1.7172 | 5.3818 | 7.1580 | 198,656 | 0 |
| pooled | frozen | cold | PQ65 | 1728 | 29.7859 | 38.8248 | 39.6479 | 56.7191 | 102.8685 | 3,471,360 | 0 |
| pooled | frozen | cold | PQ262 | 1728 | 11.0054 | 13.9444 | 15.2338 | 20.3868 | 35.4910 | 1,243,136 | 0 |
| pooled | frozen | warm | BACE | 1728 | 0.2948 | 0.3720 | 0.4064 | 0.4584 | 0.5310 | 0 | 0 |
| pooled | frozen | warm | PQ65 | 1728 | 30.9695 | 34.1990 | 34.8253 | 56.5614 | 84.4343 | 0 | 0 |
| pooled | frozen | warm | PQ262 | 1728 | 8.4457 | 9.8539 | 10.2472 | 11.8057 | 41.3732 | 0 | 0 |
| pooled | AAPL | cold | BACE | 1152 | 1.0074 | 3.3422 | 5.1701 | 7.6227 | 17.4573 | 299,008 | 0 |
| pooled | AAPL | cold | PQ65 | 1152 | 37.1912 | 53.1673 | 56.1535 | 58.6074 | 59.4816 | 4,431,872 | 0 |
| pooled | AAPL | cold | PQ262 | 1152 | 14.0509 | 27.0293 | 30.5166 | 32.7097 | 33.3045 | 1,683,456 | 0 |
| pooled | AAPL | warm | BACE | 1152 | 0.4328 | 1.0336 | 1.1627 | 1.3070 | 1.3326 | 0 | 0 |
| pooled | AAPL | warm | PQ65 | 1152 | 33.2639 | 44.4524 | 48.7683 | 69.9832 | 88.1320 | 0 | 0 |
| pooled | AAPL | warm | PQ262 | 1152 | 10.4087 | 21.0215 | 23.9040 | 24.1775 | 24.2531 | 0 | 0 |

## Matched Parquet / Original BACE latency ratios

Each ratio divides the Parquet quantile by the BACE quantile for the same set of trials. Above 1 means BACE was faster at that quantile. The calls at a given percentile may come from different windows.

| Year | Group | Cache | Parquet | p50 | p95 | p99 | p99.9 | Max |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 2019 | frozen | cold | PQ65 | 25.807 | 24.233 | 23.186 | 11.866 | 11.866 |
| 2019 | frozen | cold | PQ262 | 9.493 | 9.207 | 9.106 | 5.234 | 5.234 |
| 2019 | frozen | warm | PQ65 | 69.730 | 60.042 | 57.253 | 184.977 | 184.977 |
| 2019 | frozen | warm | PQ262 | 20.712 | 18.186 | 17.281 | 25.864 | 25.864 |
| 2019 | AAPL | cold | PQ65 | 25.332 | 13.301 | 12.584 | 9.339 | 9.339 |
| 2019 | AAPL | cold | PQ262 | 10.002 | 8.046 | 7.710 | 5.937 | 5.937 |
| 2019 | AAPL | warm | PQ65 | 54.931 | 34.595 | 32.303 | 73.502 | 73.502 |
| 2019 | AAPL | warm | PQ262 | 18.253 | 20.095 | 18.546 | 17.563 | 17.563 |
| 2021 | frozen | cold | PQ65 | 39.795 | 33.463 | 11.855 | 14.371 | 14.371 |
| 2021 | frozen | cold | PQ262 | 13.984 | 12.224 | 5.039 | 4.958 | 4.958 |
| 2021 | frozen | warm | PQ65 | 106.354 | 90.225 | 84.696 | 106.519 | 106.519 |
| 2021 | frozen | warm | PQ262 | 30.313 | 26.202 | 24.917 | 77.916 | 77.916 |
| 2021 | AAPL | cold | PQ65 | 37.668 | 14.601 | 8.900 | 3.407 | 3.407 |
| 2021 | AAPL | cold | PQ262 | 14.374 | 7.916 | 4.802 | 1.908 | 1.908 |
| 2021 | AAPL | warm | PQ65 | 76.361 | 42.774 | 40.035 | 37.068 | 37.068 |
| 2021 | AAPL | warm | PQ262 | 24.483 | 21.450 | 19.664 | 18.199 | 18.199 |
| pooled | frozen | cold | PQ65 | 33.215 | 35.794 | 23.089 | 10.539 | 14.371 |
| pooled | frozen | cold | PQ262 | 12.272 | 12.856 | 8.871 | 3.788 | 4.958 |
| pooled | frozen | warm | PQ65 | 105.041 | 91.943 | 85.698 | 123.395 | 159.010 |
| pooled | frozen | warm | PQ262 | 28.646 | 26.492 | 25.216 | 25.756 | 77.916 |
| pooled | AAPL | cold | PQ65 | 36.917 | 15.908 | 10.861 | 7.689 | 3.407 |
| pooled | AAPL | cold | PQ262 | 13.947 | 8.087 | 5.903 | 4.291 | 1.908 |
| pooled | AAPL | warm | PQ65 | 76.859 | 43.008 | 41.944 | 53.547 | 66.134 |
| pooled | AAPL | warm | PQ262 | 24.050 | 20.338 | 20.559 | 18.499 | 18.199 |

## AAPL / frozen latency ratios across both dates

Above 1 means the reader took longer on AAPL. The two sets contain different windows, so this comparison cannot isolate ticker activity as the cause. Per-date ratios are in [the complete results](latency_summary.json).

| Cache | Reader | p50 | p95 | p99 | p99.9 | Max |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| cold | BACE | 1.123 | 3.081 | 3.011 | 1.416 | 2.439 |
| cold | PQ65 | 1.249 | 1.369 | 1.416 | 1.033 | 0.578 |
| cold | PQ262 | 1.277 | 1.938 | 2.003 | 1.604 | 0.938 |
| warm | BACE | 1.468 | 2.779 | 2.861 | 2.851 | 2.510 |
| warm | PQ65 | 1.074 | 1.300 | 1.400 | 1.237 | 1.044 |
| warm | PQ262 | 1.232 | 2.133 | 2.333 | 2.048 | 0.586 |
