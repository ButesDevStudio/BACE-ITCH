# Sum of add_shares over the complete morning slice

Six trials per reader and condition. Each call includes opening the archive, scanning, summing and closing. Exact integer totals and row counts matched. Original decodes all 21 fields. Parquet projects only add_shares. A ratio above one means Original took longer.

| Session | Cache | Reader | Median ms | Original time / reader | Median disk B | Disk flags |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| 2019 | cold | original | 2530.490 | 1.000× | 558,338,048 | 0 |
| 2019 | cold | pq65 | 857.449 | 2.951× | 133,050,368 | 0 |
| 2019 | cold | pq262 | 612.406 | 4.132× | 87,752,704 | 0 |
| 2019 | warm | original | 2581.619 | 1.000× | 0 | 0 |
| 2019 | warm | pq65 | 527.274 | 4.896× | 0 | 0 |
| 2019 | warm | pq262 | 512.373 | 5.039× | 0 | 0 |
| 2021 | cold | original | 4651.154 | 1.000× | 973,209,600 | 0 |
| 2021 | cold | pq65 | 1404.895 | 3.311× | 233,340,928 | 0 |
| 2021 | cold | pq262 | 1010.111 | 4.605× | 145,453,056 | 0 |
| 2021 | warm | original | 4590.000 | 1.000× | 0 | 0 |
| 2021 | warm | pq65 | 838.095 | 5.477× | 0 | 0 |
| 2021 | warm | pq262 | 808.279 | 5.679× | 0 | 0 |
