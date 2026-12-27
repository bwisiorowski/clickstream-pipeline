# clickstream-pipeline

[![tests](https://github.com/bwisiorowski/clickstream-pipeline/actions/workflows/tests.yml/badge.svg)](https://github.com/bwisiorowski/clickstream-pipeline/actions/workflows/tests.yml)

A PySpark pipeline that turns a month of clickstream data from a real online store into a few small tables. The input is a 5.7 GB CSV with 42.4 million events: who viewed, added to cart or bought which product, and when. The output answers three questions:

- How many people view, use the cart and buy in each category?
- How long do visits last, and how much do people do in them?
- What sells best in each category on each day?

Events that can't be trusted, like duplicates or products with a price of zero, are set aside with a reason and counted in a data quality report.

Everything runs in Docker with one command. It uses PySpark 4.3 and Python. A second command [replays one day through Kafka](#streaming-with-kafka) and counts it live with Spark Structured Streaming.

## Results

In October 2019 the store had 3.0 million users, 7.8 million visits and 742,773 purchases.

### Funnel by category

| Category | Viewers | Cart users | Buyers | Conversion |
|---|---:|---:|---:|---:|
| electronics | 1,683,072 | 243,015 | 200,031 | 11.88% |
| appliances | 544,209 | 42,922 | 49,280 | 9.06% |
| medicine | 3,436 | 270 | 264 | 7.68% |
| unknown | 1,513,500 | 51,803 | 104,897 | 6.93% |
| computers | 248,537 | 13,200 | 16,200 | 6.52% |
| construction | 101,805 | 4,664 | 5,353 | 5.26% |
| auto | 159,114 | 4,564 | 7,382 | 4.64% |
| stationery | 2,162 | 65 | 91 | 4.21% |
| kids | 99,991 | 1,467 | 3,689 | 3.69% |
| furniture | 202,324 | 1,263 | 5,644 | 2.79% |
| accessories | 50,679 | 306 | 1,134 | 2.24% |
| sport | 40,146 | 605 | 861 | 2.14% |
| apparel | 258,642 | 16 | 5,186 | 2.01% |
| country_yard | 4,040 | 31 | 59 | 1.46% |

Each person counts once per category, and conversion is buyers divided by viewers.

Electronics carries the store, with 57% of all purchases and 77% of the sales value. Apparel gets a few more viewers than computers but less than a third of the buyers. Most categories also have more buyers than cart users. This comes from the data, [see below](#more-buyers-than-cart-users).

### Visits per day

The first three of 31 days:

| Day | Visits | Average length | Median length | Events per visit |
|---|---:|---:|---:|---:|
| 2019-10-01 | 227,091 | 5.72 min | 1.58 min | 5.47 |
| 2019-10-02 | 221,425 | 5.65 min | 1.53 min | 5.37 |
| 2019-10-03 | 205,597 | 5.75 min | 1.60 min | 5.47 |

Most visits are short. Over the whole month half of them last 1.6 minutes or less, and 31% are a single event, which counts as zero minutes.

### Top products

The table has up to ten best sellers for every category and day. This is the top of electronics on October 1:

| Place | Product | Brand | Sold | Sales |
|---:|---:|---|---:|---:|
| 1 | 1004856 | samsung | 804 | 105,331.91 |
| 2 | 1004767 | samsung | 577 | 146,749.35 |
| 3 | 4804056 | apple | 362 | 58,618.11 |

Product 1004856 is a Samsung smartphone, and it was the best seller in electronics on all 31 days. The dataset has no product names, and it doesn't say which currency the prices are in.

### Data quality

| Status | Events | Share |
|---|---:|---:|
| total | 42,448,764 | 100.000% |
| valid | 42,349,872 | 99.767% |
| wrong price | 68,673 | 0.162% |
| duplicate | 30,217 | 0.071% |
| empty id | 2 | 0.000% |

Every wrong price here is exactly 0, and 93% of the duplicates are cart events. Nothing gets deleted: rejected events are saved in their own folder together with the reason.

## How it works

| Step | What it does | Output in `data/` |
|---|---|---|
| `ingest` | reads the CSV and saves it as Parquet, one folder per day | `events/` |
| `clean` | separates valid events from rejected ones and writes the report | `clean/`, `rejected/`, `quality_report.csv` |
| `funnel` | counts viewers, cart users and buyers per category | `funnel.csv` |
| `visits` | groups events into visits and summarizes them per day | `visits.csv` |
| `top_products` | ranks products by units sold, per category and day | `top_products.csv` |

Every step is one file in [`pipeline/`](pipeline). A full run also writes the time of each step to `performance.csv`.

Some choices that affect the numbers:

- 32% of the events have no category name. I kept them as `unknown`, because 23% of all purchases are among them.
- Categories in the data have two to four levels, for example `electronics.audio.headphone`. The tables use only the first level, which gives 13 categories.
- A new visit starts after a break of more than 30 minutes. I don't use the store's `user_session` column, because it splits some visits and keeps other sessions open for days. There are 9.24 million sessions and 7.79 million visits, and 14% of visits contain more than one session. Over 17,000 sessions last longer than a day, and the longest one lasts 30 days.
- A duplicate is a row that is the same as another one in every column. One copy stays.
- Days are in UTC, like the times in the data.

## Setup

You need Docker with at least 8 GB of memory. The container peaks at about 5.5 GB.

1. Clone the repository:

   ```bash
   git clone https://github.com/bwisiorowski/clickstream-pipeline.git
   cd clickstream-pipeline
   ```

2. Download `2019-Oct.csv` from [Kaggle](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store) and put it, unpacked, in a new folder called `data`. The pipeline looks for exactly `data/2019-Oct.csv`.

3. Run the pipeline:

   ```bash
   docker compose up
   ```

The first run takes longer, because it also builds the image. The results are printed in the terminal and saved as CSV files in `data/`.

To run a single step, or the tests:

```bash
docker compose run --rm pipeline python -m pipeline funnel
docker compose run --rm pipeline pytest
```

## Speed

Measured on a 6-core/12-thread CPU with an NVMe SSD, in Docker Desktop on Windows 10:

| Step | Seconds |
|---|---:|
| ingest | 59.5 |
| clean | 67.0 |
| funnel | 6.4 |
| visits | 16.4 |
| top_products | 3.7 |
| total | 153.0 |

Ingest and cleanup take most of the time, but the rest is fast because of them. The CSV shrinks from 5.7 GB to 0.7 GB of Parquet, and counting purchases per category takes about 1 second instead of 13.

### What the Spark settings gave

I changed one thing at a time and ran the whole pipeline again. The results were the same every time, only the speed changed:

| Settings | Seconds | Change |
|---|---:|---:|
| starting point: 12 threads, 8 GB, 200 shuffle partitions, snappy | 174 | |
| 6 threads | 205 | +17% |
| 3 threads | 299 | +71% |
| 4 GB of memory | 180 | +3% |
| 50 shuffle partitions | 172 | -2% |
| 1,000 shuffle partitions | 171 | -2% |
| zstd compression | 143 | -18% |
| zstd and 4 open files per task | 142 | -19% |

The starting point and zstd are averages of two runs. The two starting runs took 168 and 181 seconds, so a few percent up or down means nothing. The pipeline now uses the settings from the last row, but with 4 GB, because the time was almost the same: 156.5 seconds with 4 GB and 159.5 with 8 GB on the same day. Those two runs and the full run above are from different days than the table, so it's only fair to compare numbers within the table.

- zstd helps the most. The Parquet files (all events plus the clean copy) went from 3.0 GB to 1.5 GB, and writing less takes less time.
- Going from 3 to 6 threads helps more than going from 6 to 12, because the processor has 6 physical cores.
- The number of shuffle partitions didn't matter. Spark merges small partitions on its own (adaptive query execution).
- I set `spark.sql.maxConcurrentOutputFileWriters` to avoid a sort that ran out of memory in some runs. Spark normally sorts the data by day before writing one folder per day. It got through those runs, but I didn't want to rely on that. With a few files open at once it doesn't need to sort.

## Streaming with Kafka

There is also a small live version for one day, October 3. One container sends that day's clean events to Kafka, an hour's worth every few seconds, and another one counts views, carts and purchases per hour with Spark Structured Streaming.

It reads the clean data, so run the pipeline first. Then start the stream:

```bash
docker compose -f streaming.yml up --menu=false
```

The day takes about two minutes. Every 5 seconds the updated table is printed and saved to `data/stream.csv`. After the last hour the stream keeps waiting for new events, so stop it with Ctrl+C. I added `--menu=false` because the Docker Compose menu blocked Ctrl+C on my Windows computer.

I picked this day because of the [jump in cart events](#more-buyers-than-cart-users). At 18:00 they double, while views go down:

| Hour (UTC) | Views | Carts | Purchases |
|---|---:|---:|---:|
| 17:00 | 74,980 | 639 | 780 |
| 18:00 | 59,638 | 1,277 | 806 |
| 19:00 | 37,718 | 842 | 516 |

## Limits of the data

### More buyers than cart users

In 11 of the 13 categories more people bought something than used the cart. Apparel is the extreme case, with 5,186 buyers and 16 cart users. The counts match a separate count of the raw CSV, so it isn't a mistake in the pipeline. There are two parts to it:

- The store has a one-click purchase button, and buying that way leaves no cart event ([answer from the author of the dataset](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store/discussion/173011)). Out of 347,118 buyers, 144,356 (41.6%) have no cart event in the whole month.
- The cart events themselves are uneven. On October 3 and 13 they jump from under 0.9 per purchase to about 1.5, and on October 6 and 27 they drop back. Each time it happens around 18:00 UTC, and views and purchases change much less. It looks like something changed on the store's side, but the data doesn't say what.

I didn't fill in the missing cart events, so the table shows what was recorded. It's fine for seeing who used the cart, but I wouldn't use it to measure abandoned carts. Conversion isn't affected, because it only uses viewers and buyers.

## Tests

There is one test for each step and one for the whole pipeline. They run the Spark code on a few sample rows. GitHub Actions runs them in the same Docker setup on every push.

## Data source

The events come from [eCommerce behavior data from multi category store](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store) on Kaggle, provided by [REES46 Marketing Platform](https://rees46.com/). The file is not part of this repository.
