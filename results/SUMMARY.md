# Live run results

Window: **2026-12-11 12:42** to **13:08 UTC**

## Stream

- **58,889** GPS pings from **572** vehicles on **117** routes
- **7,417** stop arrivals tracked, **7,417** with a measurable delay
- Average end-to-end lag (GPS ping to row in Postgres): **28.0 s**
- Dead-lettered messages: **0**

## Reliability

- On time (no more than 1 min early or 5 min late): **81.0%**
- Late by more than 5 min: **11.3%**
- Average delay: **1.9 min**

## Least reliable routes (30+ arrivals)

| Route | Name | Arrivals | On-time % | Avg delay (min) | p90 delay (min) |
|---|---|---|---|---|---|
| 227 |  | 30 | 0.0 | 7.5 | 8.3 |
| 747 |  | 53 | 7.5 | -9.2 | -1.4 |
| 805 |  | 31 | 19.4 | 7.7 | 10.0 |
| 725 |  | 37 | 32.4 | 5.7 | 8.9 |
| 25 |  | 126 | 49.2 | 6.3 | 13.3 |
| 776 |  | 32 | 53.1 | -0.7 | 5.6 |
| 5 |  | 80 | 56.3 | 3.0 | 6.8 |
| 9 |  | 158 | 60.8 | 3.2 | 7.4 |
| A Line | METRO A Line | 67 | 67.2 | 4.8 | 11.5 |
| 11 |  | 252 | 68.3 | 3.3 | 9.2 |

## Most reliable routes

| Route | Name | Arrivals | On-time % | Avg delay (min) |
|---|---|---|---|---|
| 27 |  | 34 | 100.0 | 0.5 |
| 722 |  | 36 | 100.0 | 1.0 |
| 323 |  | 36 | 100.0 | 1.1 |
| 804 |  | 34 | 100.0 | 1.5 |
| 802 |  | 36 | 100.0 | 1.6 |
