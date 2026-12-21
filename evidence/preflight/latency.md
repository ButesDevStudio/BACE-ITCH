# One-stock, one-second lookup latency

17,280 matched calls passed the answer, ordering and file-cache checks. Pooled rows combine individual observations from both dates within each workload. Latency is in milliseconds. The median averages the two middle values for even n. Other percentiles use nearest rank.

**Tail warning.** With fewer than 1,000 calls, p99.9 equals the maximum. With 1,000–1,999 calls it is the second slowest. Repeated calls on the same windows give limited evidence about rare delays on other dates.

OS disk counters flagged 0 calls (cold with zero or negative bytes, warm with nonzero bytes). All timings count. A dash means a negative counter invalidated that group’s disk median. Process counters cannot establish physical SSD traffic.

| Year | Group | Cache | Reader | n | p50 | p95 | p99 | p99.9 | Max | OS median B | Flags |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2019 | frozen | cold | BACE | 864 | 0.8852 | 1.0165 | 1.4986 | 4.1686 | 4.1686 | 180,224 | 0 |
| 2019 | frozen | cold | PQ65 | 864 | 23.9967 | 27.2153 | 27.7979 | 56.9511 | 56.9511 | 2,658,304 | 0 |
| 2019 | frozen | cold | PQ262 | 864 | 8.7652 | 11.8982 | 12.4720 | 21.7870 | 21.7870 | 999,424 | 0 |
| 2019 | frozen | warm | BACE | 864 | 0.2778 | 0.3558 | 0.3974 | 0.7715 | 0.7715 | 0 | 0 |
| 2019 | frozen | warm | PQ65 | 864 | 21.2239 | 22.0947 | 22.9630 | 23.5913 | 23.5913 | 0 | 0 |
| 2019 | frozen | warm | PQ262 | 864 | 6.2362 | 6.7400 | 7.0011 | 10.3032 | 10.3032 | 0 | 0 |
| 2019 | AAPL | cold | BACE | 576 | 0.9815 | 3.0256 | 3.4583 | 31.2093 | 31.2093 | 299,008 | 0 |
| 2019 | AAPL | cold | PQ65 | 576 | 26.0423 | 42.1819 | 45.3368 | 46.3814 | 46.3814 | 3,026,944 | 0 |
| 2019 | AAPL | cold | PQ262 | 576 | 10.3842 | 25.2692 | 26.6943 | 28.3528 | 28.3528 | 1,343,488 | 0 |
| 2019 | AAPL | warm | BACE | 576 | 0.3911 | 1.0389 | 1.1001 | 1.2988 | 1.2988 | 0 | 0 |
| 2019 | AAPL | warm | PQ65 | 576 | 22.5442 | 36.1158 | 37.9203 | 38.5050 | 38.5050 | 0 | 0 |
| 2019 | AAPL | warm | PQ262 | 576 | 7.4850 | 20.7946 | 21.7973 | 22.3500 | 22.3500 | 0 | 0 |
| 2021 | frozen | cold | BACE | 864 | 0.9292 | 1.1424 | 1.2270 | 1.4693 | 1.4693 | 212,992 | 0 |
| 2021 | frozen | cold | PQ65 | 864 | 37.1972 | 38.3953 | 38.8466 | 93.5915 | 93.5915 | 4,251,648 | 0 |
| 2021 | frozen | cold | PQ262 | 864 | 13.2685 | 14.1847 | 14.7677 | 14.9622 | 14.9622 | 1,462,272 | 0 |
| 2021 | frozen | warm | BACE | 864 | 0.2981 | 0.3783 | 0.4200 | 0.4728 | 0.4728 | 0 | 0 |
| 2021 | frozen | warm | PQ65 | 864 | 33.9455 | 34.8173 | 35.3450 | 79.2149 | 79.2149 | 0 | 0 |
| 2021 | frozen | warm | PQ262 | 864 | 9.6081 | 10.2379 | 10.4624 | 10.5732 | 10.5732 | 0 | 0 |
| 2021 | AAPL | cold | BACE | 576 | 1.0665 | 3.3040 | 5.7674 | 6.4703 | 6.4703 | 294,912 | 0 |
| 2021 | AAPL | cold | PQ65 | 576 | 39.6044 | 55.7235 | 56.6895 | 111.5173 | 111.5173 | 4,595,712 | 0 |
| 2021 | AAPL | cold | PQ262 | 576 | 15.5650 | 30.1944 | 30.8472 | 95.3353 | 95.3353 | 1,863,680 | 0 |
| 2021 | AAPL | warm | BACE | 576 | 0.4509 | 1.0881 | 1.1963 | 1.2945 | 1.2945 | 0 | 0 |
| 2021 | AAPL | warm | PQ65 | 576 | 35.8587 | 48.6942 | 49.2623 | 50.1308 | 50.1308 | 0 | 0 |
| 2021 | AAPL | warm | PQ262 | 576 | 11.5298 | 23.7347 | 24.3617 | 24.6141 | 24.6141 | 0 | 0 |
| pooled | frozen | cold | BACE | 1728 | 0.9062 | 1.0843 | 1.2270 | 2.9585 | 4.1686 | 198,656 | 0 |
| pooled | frozen | cold | PQ65 | 1728 | 35.1257 | 38.1327 | 38.6613 | 56.9511 | 93.5915 | 3,471,360 | 0 |
| pooled | frozen | cold | PQ262 | 1728 | 12.1685 | 13.9685 | 14.7085 | 17.3517 | 21.7870 | 1,243,136 | 0 |
| pooled | frozen | warm | BACE | 1728 | 0.2879 | 0.3679 | 0.4083 | 0.5102 | 0.7715 | 0 | 0 |
| pooled | frozen | warm | PQ65 | 1728 | 28.1816 | 34.5958 | 35.0567 | 61.6837 | 79.2149 | 0 | 0 |
| pooled | frozen | warm | PQ262 | 1728 | 8.8818 | 10.1269 | 10.3620 | 10.5720 | 10.5732 | 0 | 0 |
| pooled | AAPL | cold | BACE | 1152 | 1.0180 | 3.1340 | 3.7466 | 6.4703 | 31.2093 | 299,008 | 0 |
| pooled | AAPL | cold | PQ65 | 1152 | 38.3154 | 53.3873 | 56.2516 | 57.2598 | 111.5173 | 4,431,872 | 0 |
| pooled | AAPL | cold | PQ262 | 1152 | 14.5599 | 27.1388 | 30.5483 | 31.5433 | 95.3353 | 1,683,456 | 0 |
| pooled | AAPL | warm | BACE | 1152 | 0.4240 | 1.0518 | 1.1602 | 1.2945 | 1.2988 | 0 | 0 |
| pooled | AAPL | warm | PQ65 | 1152 | 34.9824 | 46.2790 | 49.0725 | 49.5200 | 50.1308 | 0 | 0 |
| pooled | AAPL | warm | PQ262 | 1152 | 10.9523 | 21.6259 | 24.2017 | 24.4730 | 24.6141 | 0 | 0 |

## Matched Parquet / Original BACE latency ratios

Each ratio divides the Parquet quantile by the BACE quantile for the same set of trials. Above 1 means BACE was faster at that quantile. The calls at a given percentile may come from different windows.

| Year | Group | Cache | Parquet | p50 | p95 | p99 | p99.9 | Max |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 2019 | frozen | cold | PQ65 | 27.107 | 26.773 | 18.549 | 13.662 | 13.662 |
| 2019 | frozen | cold | PQ262 | 9.901 | 11.705 | 8.323 | 5.226 | 5.226 |
| 2019 | frozen | warm | PQ65 | 76.402 | 62.093 | 57.787 | 30.580 | 30.580 |
| 2019 | frozen | warm | PQ262 | 22.449 | 18.942 | 17.618 | 13.355 | 13.355 |
| 2019 | AAPL | cold | PQ65 | 26.533 | 13.942 | 13.110 | 1.486 | 1.486 |
| 2019 | AAPL | cold | PQ262 | 10.580 | 8.352 | 7.719 | 0.908 | 0.908 |
| 2019 | AAPL | warm | PQ65 | 57.636 | 34.764 | 34.469 | 29.646 | 29.646 |
| 2019 | AAPL | warm | PQ262 | 19.136 | 20.016 | 19.813 | 17.208 | 17.208 |
| 2021 | frozen | cold | PQ65 | 40.030 | 33.609 | 31.660 | 63.697 | 63.697 |
| 2021 | frozen | cold | PQ262 | 14.279 | 12.416 | 12.036 | 10.183 | 10.183 |
| 2021 | frozen | warm | PQ65 | 113.887 | 92.028 | 84.163 | 167.547 | 167.547 |
| 2021 | frozen | warm | PQ262 | 32.235 | 27.061 | 24.913 | 22.363 | 22.363 |
| 2021 | AAPL | cold | PQ65 | 37.135 | 16.866 | 9.829 | 17.235 | 17.235 |
| 2021 | AAPL | cold | PQ262 | 14.594 | 9.139 | 5.349 | 14.734 | 14.734 |
| 2021 | AAPL | warm | PQ65 | 79.535 | 44.751 | 41.181 | 38.727 | 38.727 |
| 2021 | AAPL | warm | PQ262 | 25.573 | 21.813 | 20.365 | 19.015 | 19.015 |
| pooled | frozen | cold | PQ65 | 38.760 | 35.168 | 31.509 | 19.250 | 22.451 |
| pooled | frozen | cold | PQ262 | 13.428 | 12.883 | 11.987 | 5.865 | 5.226 |
| pooled | frozen | warm | PQ65 | 97.902 | 94.032 | 85.871 | 120.899 | 102.682 |
| pooled | frozen | warm | PQ262 | 30.855 | 27.525 | 25.382 | 20.721 | 13.705 |
| pooled | AAPL | cold | PQ65 | 37.639 | 17.035 | 15.014 | 8.850 | 3.573 |
| pooled | AAPL | cold | PQ262 | 14.303 | 8.659 | 8.154 | 4.875 | 3.055 |
| pooled | AAPL | warm | PQ65 | 82.506 | 44.000 | 42.298 | 38.255 | 38.597 |
| pooled | AAPL | warm | PQ262 | 25.831 | 20.561 | 20.861 | 18.906 | 18.951 |

## AAPL / frozen latency ratios across both dates

Above 1 means the reader took longer on AAPL. The two sets contain different windows, so this comparison cannot isolate ticker activity as the cause. Per-date ratios are in [the complete results](latency_summary.json).

| Cache | Reader | p50 | p95 | p99 | p99.9 | Max |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| cold | BACE | 1.123 | 2.890 | 3.053 | 2.187 | 7.487 |
| cold | PQ65 | 1.091 | 1.400 | 1.455 | 1.005 | 1.192 |
| cold | PQ262 | 1.197 | 1.943 | 2.077 | 1.818 | 4.376 |
| warm | BACE | 1.473 | 2.859 | 2.842 | 2.537 | 1.684 |
| warm | PQ65 | 1.241 | 1.338 | 1.400 | 0.803 | 0.633 |
| warm | PQ262 | 1.233 | 2.135 | 2.336 | 2.315 | 2.328 |
