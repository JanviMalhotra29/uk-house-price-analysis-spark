# UK House Price Analysis (England & Wales, 1995–2017) with Apache Spark

**Module:** B142 Data Integration, Gisma University of Applied Sciences (School of Computer Science)
**Assessment:** Individual Project (Big Data Management with Apache Spark)

| | |
|---|---|
| **Student** | `Janvi` |
| **Student ID** | `GH1038727` |
| **Video demonstration** | [Watch Video Demonstration](https://drive.google.com/file/d/1bd1a37x2ZMQkA9I28VABiaJpm01dOibF/view?usp=drive_link) |
| **Dataset** | [UK Housing Prices Paid (Kaggle)](https://www.kaggle.com/hm-land-registry/uk-housing-prices-paid) |
| **Main notebook** | [`[JANVI 2 B142 Data Integration.ipynb](JANVI%202%20B142%20Data%20Integration.ipynb) |`]
---

## 1. Project Overview

This project builds an end-to-end **big data pipeline with Apache Spark (PySpark)** that ingests, cleans, integrates, stores and analyses roughly **22.5 million property sale records** from HM Land Registry. The result is a curated, partitioned **Parquet** dataset, a set of **Spark SQL** analyses and a series of visualisations covering price trends, regional differences, property types and the impact of the 2008 financial crisis.

### Objectives

1. Ingest a 2.4 GB CSV efficiently using an explicit schema.
2. Profile and clean the data (missing values, duplicates, invalid prices, inconsistent text).
3. Integrate the transactions with reference sources and align schemas.
4. Persist a curated Parquet dataset partitioned by year and measure its benefit over CSV.
5. Answer business questions with Spark SQL.
6. Visualise the findings.

### Business questions

- How have prices and sales volumes changed from 1995 to 2016, and what happened around the 2008 financial crisis?
- Which regions grew fastest, and how does London compare with the rest of England & Wales?
- How do property type, tenure and new-build status affect price?
- Is there seasonality in sales?
- Which towns and cities are the most expensive?

---

## 2. Dataset

| Item | Detail |
|---|---|
| Source | HM Land Registry Price Paid Data, via Kaggle |
| URL | https://www.kaggle.com/hm-land-registry/uk-housing-prices-paid |
| File | `price_paid_records.csv` |
| Size | About 2.4 GB, about 22.5 million rows |
| Period | 1 Jan 1995 to 29 Jun 2017 |
| Licence | Open Government Licence v3.0, © Crown copyright (HM Land Registry) |

**Fields:** transaction unique identifier, price, date of transfer, property type (D/S/T/F/O), old/new (Y/N), duration (F/L), town/city, district, county, PPD category (A/B), record status.

> The raw CSV is **not included** in this repository because of its size. Download it from the Kaggle link above and place it where the notebook expects it (see [How to run](#5-how-to-run)).

---

## 3. Pipeline Architecture

```
 Raw CSV (2.4 GB)          Reference sources
 price_paid_records.csv    county_region_lookup.csv + code lookup CSVs
        │                          │
        ▼  EXTRACT (explicit schema)
   Raw DataFrame                   │
        │                          │
        ▼  TRANSFORM: clean, standardise, derive date features, de-duplicate
   Cleaned DataFrame ◄─────────────┘  broadcast LEFT joins (schema alignment on county)
        │
        ▼  LOAD
   Curated Parquet (Snappy), partitioned by year
        │
        ▼  Spark SQL (temp view `housing`)
   Aggregated results ──► Charts (images/) + insights
```

### Technology choices

| Component | Choice | Reason |
|---|---|---|
| Processing | Apache Spark (PySpark) | Distributed processing; same code scales to a cluster |
| Query layer | Spark SQL | Declarative analytics, window functions, percentiles |
| Storage | Parquet (Snappy) | Columnar, compressed, schema-preserving, supports pruning |
| Partitioning | `year` | Most queries filter or group by year |
| Joins | Broadcast hash join | Lookup tables are tiny, so the 22 M-row table is not shuffled |
| Visualisation | matplotlib, seaborn | Plot small aggregated results only |

---

## 4. Implementation Summary

### Cleaning rules

| Rule | Description |
|---|---|
| C1 | Rename columns to `snake_case`; drop `record_status` |
| C2 | Trim, upper-case and convert blank text to `NULL` |
| C3 | Parse the date; derive `year`, `month`, `quarter`, `year_month` |
| C4 | Remove rows with `NULL` id, price or date |
| C5 | Remove prices below the minimum threshold (default £1,000) |
| C6 | Remove prices above the maximum threshold (default £10,000,000) |
| C7 | Impute missing `county` from `district` |
| C8 | De-duplicate on `transaction_id` |

The number of rows affected by each rule is measured and shown in the notebook.

### Data integration

| Source | Format | Join key | Purpose |
|---|---|---|---|
| `price_paid_records.csv` | CSV | n/a | Fact table of transactions |
| `data/county_region_lookup.csv` | CSV | `county` | Maps counties (including historic names) to regions and nation |
| `data/*_lookup.csv` | CSV | `property_type`, `old_new`, `duration`, `ppd_category` | Decode single-letter codes into labels |

Joins are `LEFT` broadcast joins, so no transaction is lost. Unmatched counties are labelled `UNMAPPED` and reported.

### Analytics (Spark SQL)

Annual volume, mean and median price; year-on-year change (window function); price by property type; regional price heatmap; regional growth 1995 to 2016; most expensive towns; new-build premium; tenure effect; seasonality; 2008 crisis impact by region; London versus the rest; share of Category B sales.

### Visualisations

Charts are saved to [`images/`](images/) when the notebook runs. Examples:

![Price trend](images/01_price_trend.png)
![Regional heatmap](images/04_region_heatmap.png)
![CSV vs Parquet](images/12_performance_csv_vs_parquet.png)

---

## 5. How to run

### Prerequisites

- Python 3.9 or newer
- Java 8, 11, 17 or 21 (check with `java -version`)
- About 8 GB RAM recommended (Spark driver memory is set to 4 GB in the notebook)

### Install

```bash
git clone <YOUR REPOSITORY URL>
cd <YOUR REPOSITORY FOLDER>

python -m venv venv
# Windows:  venv\Scripts\activate
# macOS/Linux:  source venv/bin/activate

pip install -r requirements.txt
```

### Add the dataset

1. Download `price_paid_records.csv` from Kaggle.
2. Open the notebook and set `RAW_CSV` in the configuration cell, for example:

```python
RAW_CSV = "C:/archive/price_paid_records.csv"
```

### Windows only: Hadoop winutils

Spark needs `winutils.exe` and `hadoop.dll` to write Parquet files on Windows.

1. Download both files from the `hadoop-3.3.6/bin` folder of https://github.com/cdarlint/winutils
2. Place them in `C:\hadoop\bin`
3. Restart the Jupyter kernel before running the notebook

Linux, macOS, WSL and Google Colab do not need this step.

### Run

```bash
jupyter notebook
```

Open `UK_House_Price_Analysis_Spark.ipynb` and choose **Kernel → Restart & Run All**. Allow time for the full run, because the pipeline scans a 2.4 GB file several times.

### Outputs

| Path | Content |
|---|---|
| `output/parquet/housing_curated/` | Curated Parquet dataset, partitioned by year |
| `output/yearly_summary.parquet` | Small aggregated summary table |
| `images/` | Charts used in the report |
| `data/` | Reference lookup CSVs created by the notebook |

---

## 6. Repository structure

```
.
├── README.md
├── requirements.txt
├── .gitignore
├── UK_House_Price_Analysis_Spark.ipynb
├── data/
│   ├── county_region_lookup.csv
│   ├── property_type_lookup.csv
│   ├── old_new_lookup.csv
│   ├── duration_lookup.csv
│   └── ppd_category_lookup.csv
├── images/
│   └── *.png
└── output/            (generated; not committed)
```

Add the following to `.gitignore` so the large files are not committed:

```
price_paid_records.csv
output/
venv/
.ipynb_checkpoints/
__pycache__/
```

Suggested `requirements.txt`:

```
pyspark
pandas
numpy
matplotlib
seaborn
pyarrow
jupyter
```

---

## 7. Results

> Fill this section with your own numbers after running the notebook, so that it matches your report.

| Question | Finding |
|---|---|
| National median price 1995 vs 2016 | `<fill in>` |
| Effect of the 2008 crisis on sales volume | `<fill in>` |
| Fastest-growing region | `<fill in>` |
| London vs rest of England & Wales | `<fill in>` |
| Most expensive property type | `<fill in>` |
| New-build premium | `<fill in>` |
| Busiest and quietest months | `<fill in>` |

### Performance: CSV vs Parquet

| Query | CSV (s) | Parquet (s) | Speed-up |
|---|---|---|---|
| Average price per year | `<fill in>` | `<fill in>` | `<fill in>` |
| Sales in a single year | `<fill in>` | `<fill in>` | `<fill in>` |

---

## 8. Limitations and future work

**Limitations**

- Prices are nominal (not adjusted for inflation) and the data ends in mid-2017.
- Geography is at county level and includes historic names, so the regional mapping is approximate.
- Medians use `percentile_approx`, which is an approximation.
- The pipeline runs on a single machine.

**Future work**

- Adjust prices for inflation and join the UK House Price Index.
- Add postcode-level geography and property characteristics such as floor area.
- Ingest the monthly update files incrementally.
- Orchestrate with Apache Airflow and add automated data-quality tests.
- Deploy on a cloud Spark cluster with object storage.
- Build price prediction models with Spark MLlib.

---

## 9. Acknowledgements and licence

- Data: HM Land Registry Price Paid Data, © Crown copyright, released under the [Open Government Licence v3.0](https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/).
- Dataset hosted on Kaggle: https://www.kaggle.com/hm-land-registry/uk-housing-prices-paid
- Windows Hadoop binaries: https://github.com/cdarlint/winutils

This repository was created for academic assessment purposes at Gisma University of Applied Sciences.
