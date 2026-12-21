# Original BACE · AP1 placement and lookup checks

With the file cache cleared, the revised layout reduced macOS disk bytes for the submitted-share scan by 7.4%–9.1% versus AP1 at `1d84ba0`. It read 0.907× the Parquet bytes in 2019 and 0.979× in 2021. Across cold and warm runs the tested Parquet reader took 4.78–4.89× as long to return the same sum.

The two AP1 builds each used 1,531,545,822 bytes for 213,921,316 events. Parquet used 2,683,510,671 bytes. BACE used 42.9% less space. All three readers matched the original source bytes on these two 90-minute development slices.

## Submitted-share totals and fixed stock windows

Cold and warm medians are separate. Scan times cover opening the archive through summing new displayed orders. Stock lookups use 24 fixed one-second windows per year. Disk MB are decimal process counters on cold scans. Peak MiB is the highest scan RSS.

| Year | Reader | Archive MB | Disk MB | Cold scan ms | Warm scan ms | Cold lookup ms | Warm lookup ms | Peak MiB |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 2019 | AP1 1d84ba0 | 558.34 | 87.53 | 128.69 | 103.69 | 0.842 | 0.263 | 7.5 |
| 2019 | AP1 revised | 558.34 | 79.55 | 126.59 | 102.79 | 0.833 | 0.258 | 7.5 |
| 2019 | Parquet 262K | 985.18 | 87.75 | 610.06 | 491.18 | 8.243 | 5.840 | 18.8 |
| 2021 | AP1 1d84ba0 | 973.21 | 153.78 | 205.46 | 165.08 | 0.919 | 0.277 | 7.6 |
| 2021 | AP1 revised | 973.21 | 142.38 | 204.19 | 164.59 | 0.910 | 0.283 | 7.6 |
| 2021 | Parquet 262K | 1,698.33 | 145.45 | 999.08 | 805.52 | 12.869 | 9.144 | 25.5 |

## Scan spread

Six calls per row, including the slowest call.

| Year | Cache | Reader | Archive bytes | OS read bytes p50 | Median ms | Min–max ms | Peak MiB |
|---|---|---|---:|---:|---:|---:|---:|
| 2019 | cold | AP1 1d84ba0 | 558,338,019 | 87,527,424 | 128.688 | 127.885–129.912 | 7.5 |
| 2019 | cold | AP1 revised | 558,338,019 | 79,548,416 | 126.587 | 125.543–127.897 | 7.5 |
| 2019 | cold | Parquet 262K | 985,182,452 | 87,752,704 | 610.061 | 606.388–614.876 | 18.8 |
| 2019 | warm | AP1 1d84ba0 | 558,338,019 | 0 | 103.687 | 102.659–105.030 | 7.5 |
| 2019 | warm | AP1 revised | 558,338,019 | 0 | 102.794 | 102.423–103.507 | 7.5 |
| 2019 | warm | Parquet 262K | 985,182,452 | 0 | 491.185 | 490.155–494.160 | 18.8 |
| 2021 | cold | AP1 1d84ba0 | 973,207,803 | 153,780,224 | 205.458 | 204.497–207.717 | 7.5 |
| 2021 | cold | AP1 revised | 973,207,803 | 142,376,960 | 204.193 | 203.331–207.995 | 7.5 |
| 2021 | cold | Parquet 262K | 1,698,328,219 | 145,453,056 | 999.078 | 987.208–1003.092 | 18.2 |
| 2021 | warm | AP1 1d84ba0 | 973,207,803 | 0 | 165.076 | 164.650–174.180 | 7.6 |
| 2021 | warm | AP1 revised | 973,207,803 | 0 | 164.588 | 163.769–169.587 | 7.6 |
| 2021 | warm | Parquet 262K | 1,698,328,219 | 0 | 805.523 | 802.449–811.379 | 25.5 |

## Stock lookups including the open

Revised AP1 finished sooner than Parquet on 1,920 of 1,920 paired lookup calls. Each window ran 12 times per reader. Percentiles use individual calls. The two wins columns count lower per-window medians for revised AP1 versus each baseline. AAPL covers the first 16 seconds of each session.

| Year | Cache | Set | Reader | Calls | p50 ms | p95 ms | p99 ms | Max ms | OS bytes p50 | Peak MiB | vs AP1 | vs PQ |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2019 | cold | fixed | AP1 1d84ba0 | 288 | 0.8419 | 0.9400 | 1.0112 | 1.6532 | 176,128 | 6.6 | — | — |
| 2019 | cold | fixed | AP1 revised | 288 | 0.8334 | 0.9445 | 1.0069 | 1.0151 | 176,128 | 6.6 | 13/24 | 24/24 |
| 2019 | cold | fixed | Parquet 262K | 288 | 8.2432 | 9.0056 | 9.3336 | 10.2147 | 999,424 | 20.0 | — | — |
| 2019 | cold | AAPL | AP1 1d84ba0 | 192 | 0.9117 | 2.9899 | 3.2575 | 3.3441 | 299,008 | 6.9 | — | — |
| 2019 | cold | AAPL | AP1 revised | 192 | 0.8882 | 2.7460 | 3.1094 | 3.2392 | 299,008 | 6.9 | 12/16 | 16/16 |
| 2019 | cold | AAPL | Parquet 262K | 192 | 9.6135 | 24.6247 | 25.3708 | 25.3872 | 1,343,488 | 31.8 | — | — |
| 2019 | warm | fixed | AP1 1d84ba0 | 288 | 0.2634 | 0.3148 | 0.3463 | 0.3898 | 0 | 6.6 | — | — |
| 2019 | warm | fixed | AP1 revised | 288 | 0.2581 | 0.3152 | 0.3490 | 0.3658 | 0 | 6.6 | 14/24 | 24/24 |
| 2019 | warm | fixed | Parquet 262K | 288 | 5.8400 | 6.3138 | 6.7347 | 10.0475 | 0 | 20.1 | — | — |
| 2019 | warm | AAPL | AP1 1d84ba0 | 192 | 0.3451 | 0.9061 | 0.9715 | 0.9878 | 0 | 7.0 | — | — |
| 2019 | warm | AAPL | AP1 revised | 192 | 0.3435 | 0.8036 | 0.9326 | 0.9743 | 0 | 6.9 | 9/16 | 16/16 |
| 2019 | warm | AAPL | Parquet 262K | 192 | 7.1273 | 20.4182 | 21.0043 | 22.0922 | 0 | 31.9 | — | — |
| 2021 | cold | fixed | AP1 1d84ba0 | 288 | 0.9192 | 1.1037 | 4.5557 | 6.4202 | 212,992 | 6.6 | — | — |
| 2021 | cold | fixed | AP1 revised | 288 | 0.9103 | 1.1337 | 2.9055 | 5.5967 | 212,992 | 6.6 | 15/24 | 24/24 |
| 2021 | cold | fixed | Parquet 262K | 288 | 12.8692 | 14.3045 | 24.5611 | 25.2223 | 1,462,272 | 26.5 | — | — |
| 2021 | cold | AAPL | AP1 1d84ba0 | 192 | 1.0255 | 3.2889 | 5.9377 | 6.2860 | 294,912 | 7.0 | — | — |
| 2021 | cold | AAPL | AP1 revised | 192 | 1.0069 | 3.3258 | 4.6322 | 4.8901 | 294,912 | 7.0 | 13/16 | 16/16 |
| 2021 | cold | AAPL | Parquet 262K | 192 | 15.1177 | 29.8190 | 30.4980 | 31.1149 | 1,863,680 | 38.6 | — | — |
| 2021 | warm | fixed | AP1 1d84ba0 | 288 | 0.2769 | 0.3452 | 0.3772 | 1.0605 | 0 | 6.6 | — | — |
| 2021 | warm | fixed | AP1 revised | 288 | 0.2827 | 0.3494 | 0.3853 | 0.4161 | 0 | 6.6 | 7/24 | 24/24 |
| 2021 | warm | fixed | Parquet 262K | 288 | 9.1439 | 9.9695 | 10.1837 | 10.3000 | 0 | 27.4 | — | — |
| 2021 | warm | AAPL | AP1 1d84ba0 | 192 | 0.4115 | 0.9307 | 1.0326 | 1.0883 | 0 | 7.1 | — | — |
| 2021 | warm | AAPL | AP1 revised | 192 | 0.4154 | 0.8361 | 0.8742 | 0.8842 | 0 | 7.0 | 9/16 | 16/16 |
| 2021 | warm | AAPL | Parquet 262K | 192 | 11.0408 | 23.2912 | 24.0978 | 29.0347 | 0 | 38.6 | — | — |

## Paired lookup changes

Each time difference uses the revised reader minus prior AP1 for the same window and repetition. Negative means less time. Extra disk counts windows where the median OS byte count grew. This differs from counting the theoretical pages for each bucket.

| Year | Cache | Set | Median difference, µs | Windows with extra disk reads |
|---|---|---|---:|---:|
| 2019 | cold | fixed | -21.58 | 0/24 |
| 2019 | cold | AAPL | -40.58 | 0/16 |
| 2019 | warm | fixed | -3.10 | 0/24 |
| 2019 | warm | AAPL | -3.75 | 0/16 |
| 2021 | cold | fixed | -4.98 | 0/24 |
| 2021 | cold | AAPL | -18.83 | 0/16 |
| 2021 | warm | fixed | +6.06 | 0/24 |
| 2021 | warm | AAPL | -6.77 | 0/16 |

## What changed

Counting 16 KiB file pages models the scan footprint. The independent verifier also counts the map plus one bucket at a time. It checks every block against the earlier total, weighting all eight buckets equally. Actual reads depend on demand and read-ahead.

- 2019 went from 5,343 to 4,856 scan pages. Of 9,856 bucket placements, 723 needed one more page and 725 needed fewer.
- 2021 went from 9,386 to 8,690 scan pages. Of 16,264 bucket placements, 1,082 needed one more page and 1,085 needed fewer.

## Observed slowdowns versus prior AP1

A single maximum is sensitive to scheduling and I/O variation. The comparison cannot assign a cause to a single spike.

- 2019 warm fixed p99 increased from 0.34633 to 0.34904 ms (+0.78%).
- 2021 cold sum max increased from 207.71662 to 207.99508 ms (+0.13%).
- 2021 warm fixed p50 increased from 0.27692 to 0.28269 ms (+2.08%).
- 2021 warm fixed p99 increased from 0.37725 to 0.38533 ms (+2.14%).
- 2021 warm AAPL p50 increased from 0.41150 to 0.41544 ms (+0.96%).

[Method and reproduction](../../BENCHMARKS.md#ap1-revision) · [JSON including each window](summary.json)
