# Original BACE · AP1 placement comparison

On the two 90-minute Nasdaq slices, AP1 used the same storage as BACE 0ed1760. For the A/F share sum it cut median cold disk bytes charged by macOS by 32.9%–36.8%. It read 0.997–1.057× the bytes of the tested Parquet reader. Across both cache states, Parquet took 4.75–4.90× as long for that sum.

Each BACE configuration used 1,531,545,822 bytes across 213,921,316 messages. Parquet totaled 2,683,510,671 bytes. BACE used 42.9% less space. All three readers reconstructed the original framed messages byte for byte.

## Cold medians

Lookups use the 24 fixed windows per date. Opening stress tests are separate below. The sum covers the whole 90-minute slice. Disk MB use decimal units.

| Date | Reader | Archive MB | Scan disk MB | Scan ms | Lookup ms |
|---|---|---:|---:|---:|---:|
| 2019 | BACE 0ed1760 | 558.34 | 138.43 | 136.23 | 0.867 |
| 2019 | BACE AP1 | 558.34 | 87.53 | 128.82 | 0.839 |
| 2019 | Parquet 262K | 985.18 | 87.75 | 612.01 | 8.342 |
| 2021 | BACE 0ed1760 | 973.21 | 229.03 | 220.44 | 0.894 |
| 2021 | BACE AP1 | 973.21 | 153.78 | 210.15 | 0.897 |
| 2021 | Parquet 262K | 1,698.33 | 145.45 | 1009.76 | 12.893 |

## Sum of shares in new displayed orders

Each row summarizes six calls on one configuration. Disk bytes are median macOS process counters. Memory is the highest observed peak RSS. Both BACE readers use checked ranges. AP1 checks the quantity streams together, while 0ed1760 checks all eight buckets. Full verification is separate.

| Year | Cache | Reader | File bytes | p50 ms | Min–max ms | Disk bytes | Peak MiB |
|---|---|---|---:|---:|---:|---:|---:|
| 2019 | cold | BACE 0ed1760 | 558,338,019 | 136.228 | 135.783–137.616 | 138,432,512 | 7.5 |
| 2019 | cold | BACE AP1 | 558,338,019 | 128.820 | 127.985–130.656 | 87,527,424 | 7.5 |
| 2019 | cold | Parquet 262K | 985,182,452 | 612.014 | 609.700–616.521 | 87,752,704 | 18.7 |
| 2019 | warm | BACE 0ed1760 | 558,338,019 | 118.690 | 116.108–119.346 | 0 | 7.4 |
| 2019 | warm | BACE AP1 | 558,338,019 | 103.851 | 103.299–105.287 | 0 | 7.5 |
| 2019 | warm | Parquet 262K | 985,182,452 | 494.283 | 493.271–500.713 | 0 | 18.7 |
| 2021 | cold | BACE 0ed1760 | 973,207,803 | 220.443 | 211.780–222.803 | 229,031,936 | 7.5 |
| 2021 | cold | BACE AP1 | 973,207,803 | 210.155 | 201.456–237.003 | 153,780,224 | 7.6 |
| 2021 | cold | Parquet 262K | 1,698,328,219 | 1009.759 | 1001.209–1022.645 | 145,453,056 | 25.3 |
| 2021 | warm | BACE 0ed1760 | 973,207,803 | 187.369 | 186.416–188.550 | 0 | 7.5 |
| 2021 | warm | BACE AP1 | 973,207,803 | 165.899 | 164.791–167.516 | 0 | 7.6 |
| 2021 | warm | Parquet 262K | 1,698,328,219 | 813.209 | 806.240–817.949 | 0 | 25.5 |

## One-second stock lookups

The answer uses submitted shares, weighted price and order count. Each window ran 12 times per reader. Percentiles use individual calls in milliseconds. Wins count lower AP1 medians per window versus current BACE and Parquet.

| Year | Cache | Set | Reader | Calls | p50 | p95 | p99 | Max | Disk bytes | Peak MiB | Wins vs current / PQ |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2019 | cold | Fixed | BACE 0ed1760 | 288 | 0.8668 | 0.9704 | 1.0330 | 2.2625 | 176,128 | 6.6 | — |
| 2019 | cold | Fixed | BACE AP1 | 288 | 0.8390 | 0.9370 | 1.0108 | 1.0153 | 176,128 | 6.6 | 17 / 24 of 24 |
| 2019 | cold | Fixed | Parquet 262K | 288 | 8.3422 | 9.1173 | 9.5935 | 11.8941 | 999,424 | 19.5 | — |
| 2019 | cold | AAPL | BACE 0ed1760 | 192 | 0.9382 | 2.9584 | 3.4135 | 3.6780 | 299,008 | 7.0 | — |
| 2019 | cold | AAPL | BACE AP1 | 192 | 0.9088 | 2.8277 | 3.2870 | 3.4271 | 299,008 | 7.0 | 9 / 16 of 16 |
| 2019 | cold | AAPL | Parquet 262K | 192 | 9.6805 | 24.8478 | 25.7533 | 26.0951 | 1,343,488 | 31.7 | — |
| 2019 | warm | Fixed | BACE 0ed1760 | 288 | 0.2622 | 0.3145 | 0.3521 | 0.3572 | 0 | 6.6 | — |
| 2019 | warm | Fixed | BACE AP1 | 288 | 0.2566 | 0.3131 | 0.3395 | 0.3895 | 0 | 6.6 | 13 / 24 of 24 |
| 2019 | warm | Fixed | Parquet 262K | 288 | 5.9367 | 6.4560 | 6.6173 | 6.8966 | 0 | 19.9 | — |
| 2019 | warm | AAPL | BACE 0ed1760 | 192 | 0.3358 | 0.8705 | 0.9757 | 1.4157 | 0 | 7.0 | — |
| 2019 | warm | AAPL | BACE AP1 | 192 | 0.3443 | 0.8887 | 0.9952 | 1.0082 | 0 | 7.0 | 3 / 16 of 16 |
| 2019 | warm | AAPL | Parquet 262K | 192 | 7.2207 | 20.2487 | 20.9883 | 21.1074 | 0 | 31.8 | — |
| 2021 | cold | Fixed | BACE 0ed1760 | 288 | 0.8944 | 1.1142 | 1.6090 | 1.8641 | 212,992 | 6.7 | — |
| 2021 | cold | Fixed | BACE AP1 | 288 | 0.8971 | 1.0615 | 1.1469 | 1.8756 | 212,992 | 6.7 | 13 / 24 of 24 |
| 2021 | cold | Fixed | Parquet 262K | 288 | 12.8925 | 14.0619 | 14.9532 | 16.7674 | 1,462,272 | 26.3 | — |
| 2021 | cold | AAPL | BACE 0ed1760 | 192 | 1.0019 | 3.0182 | 5.1057 | 6.0506 | 294,912 | 7.1 | — |
| 2021 | cold | AAPL | BACE AP1 | 192 | 1.0019 | 3.3453 | 3.6722 | 4.9634 | 294,912 | 7.0 | 9 / 16 of 16 |
| 2021 | cold | AAPL | Parquet 262K | 192 | 15.2538 | 29.6037 | 31.1703 | 31.5185 | 1,863,680 | 38.5 | — |
| 2021 | warm | Fixed | BACE 0ed1760 | 288 | 0.2818 | 0.3437 | 0.3652 | 0.3998 | 0 | 6.7 | — |
| 2021 | warm | Fixed | BACE AP1 | 288 | 0.2781 | 0.3397 | 0.3728 | 0.3863 | 0 | 6.6 | 16 / 24 of 24 |
| 2021 | warm | Fixed | Parquet 262K | 288 | 9.3106 | 10.0080 | 10.3142 | 12.1595 | 0 | 27.2 | — |
| 2021 | warm | AAPL | BACE 0ed1760 | 192 | 0.4179 | 0.9694 | 1.0620 | 1.0895 | 0 | 7.1 | — |
| 2021 | warm | AAPL | BACE AP1 | 192 | 0.4137 | 0.9225 | 1.0204 | 1.0309 | 0 | 7.0 | 10 / 16 of 16 |
| 2021 | warm | AAPL | Parquet 262K | 192 | 11.1467 | 23.3030 | 24.2457 | 24.7263 | 0 | 38.6 | — |

## Isolating placement

Holding the narrower quantity check constant, compare the selected positions with putting every quantity at the front of its bucket. These are calculated counts of distinct 16 KiB file pages including the map and directory. The measured time and disk counters above include both the placement and checksum changes.

- 2019 used 5,343 pages versus 7,696 with the fixed placement (30.6% fewer). The shifted time map crossed an extra page in 2 blocks.
- 2021 used 9,386 pages versus 12,793 with the fixed placement (26.6% fewer). The shifted time map crossed an extra page in 2 blocks.

## Lookup regressions versus 0ed1760

These are observed differences on the same windows. A single maximum can reflect system noise. The AAPL set covers the first 16 seconds. Pooling the fixed and opening windows would hide that skew.

- 2019 warm fixed max increased from 0.3571670 to 0.3895000 ms (+9.053%).
- 2019 warm AAPL p50 increased from 0.3357920 to 0.3442710 ms (+2.525%).
- 2019 warm AAPL p99 increased from 0.9756670 to 0.9952080 ms (+2.003%).
- 2021 cold fixed p50 increased from 0.8943750 to 0.8970835 ms (+0.303%).
- 2021 cold fixed max increased from 1.8641250 to 1.8756250 ms (+0.617%).
- 2021 cold AAPL p50 increased from 1.0018545 to 1.0018960 ms (+0.004%).
- 2021 warm fixed p99 increased from 0.3652090 to 0.3727500 ms (+2.065%).

[Method and limits](../../BENCHMARKS.md#placement-comparison) · [Machine-readable results](summary.json)
