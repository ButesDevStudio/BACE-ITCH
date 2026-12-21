# Sum of add_shares over the complete morning slice

Six trials per reader and condition. Each call includes opening the archive, scanning, summing and closing. Exact integer totals and row counts matched. Original decodes all 21 fields. Parquet projects only add_shares. A ratio above one means Original took longer.

| Session | Cache | Reader | Median ms | Original time / reader | Median disk B | Disk flags |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| 2019 | cold | original | 2523.068 | 1.000× | 558,338,048 | 0 |
| 2019 | cold | pq65 | 856.697 | 2.945× | 133,050,368 | 0 |
| 2019 | cold | pq262 | 613.568 | 4.112× | 87,752,704 | 0 |
| 2019 | warm | original | 2497.379 | 1.000× | 0 | 0 |
| 2019 | warm | pq65 | 510.286 | 4.894× | 0 | 0 |
| 2019 | warm | pq262 | 493.092 | 5.065× | 0 | 0 |
| 2021 | cold | original | 4694.759 | 1.000× | 973,209,600 | 0 |
| 2021 | cold | pq65 | 1413.292 | 3.322× | 233,340,928 | 0 |
| 2021 | cold | pq262 | 1003.603 | 4.678× | 145,453,056 | 0 |
| 2021 | warm | original | 4636.394 | 1.000× | 0 | 0 |
| 2021 | warm | pq65 | 834.176 | 5.558× | 0 | 0 |
| 2021 | warm | pq262 | 806.325 | 5.750× | 0 | 0 |
