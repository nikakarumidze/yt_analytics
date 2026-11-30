# yt_analytics

A dbt + DuckDB project modelling YouTube channel performance data for a digital content agency.
The source covers 10 channels, 764 videos and ~34.5K daily metric records across 5 content categories.

The project turns raw CSV extracts into a tested **star schema** (one fact table, SCD Type 2 channel dimension, plus video, category and date dimensions), with reporting tables on top for the Power BI dashboard.

---

## Stack

| Tool | Role |
|---|---|
| dbt-core 1.11 + dbt-duckdb 1.10 | Transformation layer |
| DuckDB 1.5 | Local analytical database |
| dbt_utils | Generic tests |
| Power BI | Dashboard (`BI/`) |

---

## Quick start

```bash
pip install -r requirements.txt
cd yt_analytics
dbt deps
dbt build                    # sources → staging → snapshot → dims/fact → reporting, with all tests
dbt source freshness
sqlfluff lint models tests
```

A project-local `profiles.yml` points at `yt_analytics/dev.duckdb`, so no `~/.dbt` setup is needed. Override with `YT_ANALYTICS_DUCKDB_PATH`; point at another raw-data folder with `YT_ANALYTICS_DATA_DIR` (default `data/raw`).

Expected result on a fresh clone: `PASS=120 WARN=1 ERROR=0 NO-OP=1` (the no-op is the exposure). The one warning is deliberate (see [Known source data issues](#known-source-data-issues)). CI (`.github/workflows/ci.yml`) runs the same lint → build on every push and pull request, plus the freshness command to check its configuration runs (see the note on freshness below).

---

## Project structure

![dbt Lineage Graph](lineage.png)

```
yt_analytics/
├── data/raw/                           # Raw CSV extracts, read in place as dbt sources
│   ├── raw_dim_category.csv
│   ├── raw_dim_channel.csv
│   ├── raw_dim_video.csv
│   └── raw_fact_daily_video_metrics.csv
│
├── snapshots/
│   └── snapshots.yml                   # snap_dim_channel: SCD Type 2 on the channel dimension
│
├── models/
│   ├── exposures.yml                   # the Power BI dashboard and the marts it reads
│   ├── staging/                        # views: rename, cast, clean, deduplicate (1:1 with sources)
│   │   ├── _sources.yml                # raw files + freshness (demonstration)
│   │   ├── _staging.yml
│   │   ├── stg_dim_category.sql
│   │   ├── stg_dim_channel.sql
│   │   ├── stg_dim_video.sql
│   │   └── stg_fact_daily_video_metrics.sql
│   │
│   └── marts/
│       ├── core/                       # star schema
│       │   ├── _core.yml               # contracts, docs, tests, unit tests
│       │   ├── dim_channel.sql         # SCD2, from the snapshot
│       │   ├── dim_video.sql
│       │   ├── dim_category.sql
│       │   ├── dim_date.sql
│       │   └── fct_video_daily_metrics.sql   # incremental
│       │
│       └── reporting/                  # aggregated tables read by Power BI
│           ├── _reporting.yml          # contracts, docs, tests, unit tests
│           ├── mart_channel_summary.sql
│           ├── mart_video_performance.sql
│           └── mart_category_trends.sql
│
├── tests/                              # singular tests
│   ├── assert_marts_reconcile_to_fact.sql
│   └── assert_ctr_is_impression_weighted.sql
│
├── .sqlfluff
├── dbt_project.yml
└── profiles.yml
```

The raw extracts are declared as dbt **sources** and read in place by DuckDB (`read_csv`, all columns as text; staging does the typing). They used to be seeds, but seeds are meant for small static lookup data and can't carry freshness checks.

---

## Data flow

```
sources (data/raw/*.csv)
  └── staging (views)
        ├── stg_dim_channel ──► snap_dim_channel (snapshot, SCD2) ──► dim_channel
        ├── stg_dim_video ─────────────────────────────────────────► dim_video
        ├── stg_dim_category ──────────────────────────────────────► dim_category
        └── stg_fact_daily_video_metrics ──► dim_date
                                         └─► fct_video_daily_metrics (incremental)
                                                   └── reporting marts (tables) ──► Power BI
```

---

## Dimensional model

| Model | Type | Grain | Key |
|---|---|---|---|
| `fct_video_daily_metrics` | Fact (incremental) | one row per video per day | `metric_id` (`video_id` + `date_day`) |
| `dim_channel` | Dimension, SCD Type 2 | one row per channel **version** | `channel_key` (version), `channel_id` (durable) |
| `dim_video` | Dimension, SCD Type 1 | one row per video | `video_id` |
| `dim_category` | Dimension | one row per category | `category_id` |
| `dim_date` | Dimension | one row per calendar day | `date_day` |

**Fact columns**: keys (`date_day`, `video_id`, `channel_id`, `channel_key`) and measures only:
`views`, `watch_time_minutes`, `subscriber_net_change`, `likes`, `comments`, `shares`,
`thumbnail_impressions`, `thumbnail_clicks` (all additive), plus the daily `ctr` (non-additive).

Descriptive attributes such as channel name, category and title are **not** copied into the fact. They are joined in from the dimensions at query time, so a dimension change applies to all history without reprocessing the fact.

**Channel attribution**: which channel a video belongs to is a video attribute, so it lives in `dim_video`. The fact's `channel_id` and `channel_key` are *as loaded*: the incremental model looks them up when a row is first inserted and doesn't rewrite them later. If a video moved channels, rows older than the lookback window would keep the old channel. They exist for point-in-time (SCD2) analysis only. Every reporting mart attributes videos to channels through `dim_video`, so `mart_channel_summary` and `mart_video_performance` always agree on a video's channel.

**Unknown members**: `dim_channel` and `dim_category` each include a `'-1'` row. Videos whose channel or category ID has no match point to it, so joins never drop rows and totals always reconcile.

### Reporting marts

These aggregate the star schema into the shapes the Power BI model reads. They are rebuilt in full on every run.

| Model | Grain |
|---|---|
| `mart_channel_summary` | one row per channel (current name), full period |
| `mart_video_performance` | one row per video, full period |
| `mart_category_trends` | one row per category × month × video type |

---

## Incremental strategy: `fct_video_daily_metrics`

```sql
{{ config(materialized='incremental', unique_key='metric_id',
          incremental_strategy='merge', on_schema_change='append_new_columns') }}

{% if is_incremental() %}
where metrics_date >= (
    select max(date_day) - interval '{{ var("fct_lookback_days") }} days' from {{ this }}
)
{% endif %}
```

- **Lookback window**: each run re-reads the last `fct_lookback_days` (default 3) days instead of only dates after the max. Late-arriving rows and restated recent rows get merged in, and the merge on `metric_id` makes reruns idempotent.
- **Older corrections**: widen the window for one run (`dbt build --vars '{fct_lookback_days: 30}'`) or rebuild with `--full-refresh`.
- **No stale attributes**: names, categories and titles come from the dimensions, so renaming a channel or re-categorising a video needs no backfill. The fact's as-loaded `channel_id` / `channel_key` are the exception (see *Channel attribution* above); the marts don't use them.

This was verified by restating a row inside the window, restating one outside it, adding a new date and renaming a channel, then running `dbt build` without `--full-refresh`. The in-window row was updated, the new date was inserted, the out-of-window row was unchanged (as designed), and the rename was picked up.

---

## SCD Type 2: `snap_dim_channel` → `dim_channel`

The snapshot is defined in `snapshots/snapshots.yml`:

```yaml
- name: snap_dim_channel
  relation: ref('stg_dim_channel')
  config:
    schema: snapshots
    unique_key: channel_id
    strategy: check
    check_cols: ['channel_name', 'channel_published_date']
    hard_deletes: invalidate
```

`dim_channel` turns the snapshot into a conformed SCD2 dimension:

| Column | Meaning |
|---|---|
| `channel_key` | Version surrogate key (`dbt_scd_id`) |
| `channel_id` | Durable natural key shared by all versions |
| `valid_from` / `valid_to` | Validity window (`valid_to` is exclusive; `9999-12-31` = current) |
| `is_current` | `true` for the latest version |

The snapshot only starts recording on its first run, so each channel's first version is backdated to `1900-01-01`. That way every historical fact row resolves to a version.

How it is used downstream:
- **Point-in-time**: `fct_video_daily_metrics.channel_key` is the channel version in effect on `date_day`. Join on `channel_key` to see a channel as it was at the time.
- **Current**: the reporting marts take each video's channel from `dim_video` and join to `dim_channel` on `channel_id` with `is_current`, so they always show the video's current channel and its latest name.

---

## Metric definitions

| Metric | Formula |
|---|---|
| Total Views | `SUM(views)` |
| Avg Watch Time per View (min) | `SUM(watch_time_minutes) / NULLIF(SUM(views), 0)` |
| Like Rate | `SUM(likes) / NULLIF(SUM(views), 0)` |
| CTR (`avg_ctr`) | `SUM(thumbnail_clicks) / NULLIF(SUM(thumbnail_impressions), 0)` |
| Net Subscriber Gain | `SUM(subscriber_net_change)` |

**CTR is impression-weighted.** The source has only a daily CTR, so staging derives `thumbnail_clicks = thumbnail_impressions * ctr`. CTR at any grain is then total clicks divided by total impressions. A plain `AVG(ctr)` over daily rows gives a day with 100 impressions the same weight as a day with 100,000, and it changes the channel ranking:

| Channel | `AVG(ctr)` (wrong) | Weighted CTR (correct) |
|---|---|---|
| ch_010 | 5.94% (rank 1) | 3.94% (rank 5) |
| ch_002 | 3.05% | 3.78% |
| ch_004 | 4.66% | 3.76% |
| ch_008 | 2.07% | 3.47% |

Every ratio is built from summed numerators and denominators, never as an average of ratios. Each mart also exposes `total_clicks` and `total_impressions`, so BI tools can re-aggregate correctly.

---

## Tests

105 data tests: generic tests in each layer's properties file (`_staging.yml`, `_core.yml`, `_reporting.yml`) plus 2 singular tests.

| Layer | What is tested |
|---|---|
| Staging | Primary keys (`unique`, `not_null`); `(video_id, metrics_date)` uniqueness; non-negative measures; CTR within [0, 1]; `accepted_values` for video type; relationships video → channel and video → category |
| Snapshot | `dbt_scd_id` unique; required columns not null |
| Core | PKs on every dimension and the fact; **one current version per channel** (`unique` on `channel_id` where `is_current`); fact → `dim_date`, `dim_video`, `dim_channel` (on `channel_key`) relationships; dim_video → channel and category |
| Reporting | PKs and grain uniqueness; rates within [0, 1]; no null channel names |
| Singular | `assert_marts_reconcile_to_fact`: every mart's total views and impressions equal the fact's (catches dropped or fanned-out joins). `assert_ctr_is_impression_weighted`: mart CTR equals clicks / impressions recomputed from the fact |

All tests use the dbt 1.10+ `data_tests:` / `arguments:` syntax.

### Unit tests

| Unit test | Guards |
| --- | --- |
| `test_stg_fact_cleaning_rules` | Comma-formatted views parsed; negative likes clamped; negative-view rows dropped; duplicate (video, day) keeps most views; clicks = impressions × ctr |
| `test_fct_channel_key_is_point_in_time` | Facts get the channel version valid on their date (boundary inclusive), unknown channels get `'-1'` |
| `test_stg_dim_video_normalizes_channel_id` | `ch_01` → `ch_001`, `ch_0012` → `ch_012`, well-formed IDs unchanged, non-matching values pass through; raw value kept |
| `test_mart_channel_summary_ctr_is_impression_weighted` | 100/1,000 and 90/9,000 clicks give 1.9% CTR, not the 5.5% average of daily rates. The fact's `channel_id` is deliberately stale in the fixture, so the test also fails if the mart attributes channels from the fact instead of `dim_video` |

Each one was checked by reintroducing the bug it guards against and confirming the test fails.

### Other quality checks

| Check | Where |
| --- | --- |
| **Model contracts** | Enforced on every mart (`dbt_project.yml`): column names and types are checked at build time. Integer sums are cast to `bigint`; DuckDB returns `HUGEINT` for `sum()`, which the Power BI Python bridge can't load as a number |
| **Column docs** | Every column of every source, model and the snapshot is described |
| **Source freshness** | `raw_fact_daily_video_metrics`: warn after 2 days, error after 7. Dimensions are reference data and are not checked. **Demonstration pattern, not a real check.** The files have no load timestamp, so freshness uses each file's last-modified time. In CI that is the checkout time, so the check always passes; locally it only shows when the file was last copied. It shows how freshness is configured (thresholds plus `loaded_at_query`). With a real ingestion tool, point `loaded_at_field` at the tool's load timestamp (e.g. `_loaded_at`) instead. |
| **Exposure** | `models/exposures.yml` declares the Power BI dashboard and its three marts |
| **SQL linting** | `sqlfluff` with the DuckDB dialect and Jinja templater; the house style (aligned aliases) is enforced, not just tolerated |

---

## Known source data issues

| Issue | Table | Handling |
|---|---|---|
| 5 null `video_id`s | raw_dim_video | Filtered in staging |
| 3 duplicate `video_id`s | raw_dim_video | Deduplicated: earliest published record kept |
| 2 videos with malformed `channel_id` (`ch_01`, `ch_0012`) | raw_dim_video | **Decision: normalize the ID format in staging.** Every valid ID is `ch_` plus a 3-digit zero-padded number, so staging parses the number and re-pads it. `ch_01` (`vid_0222`) becomes `ch_001` and is recovered. A typo of `ch_010` would need a wrong digit as well as a wrong width, so `ch_001` is the far likelier reading. `ch_0012` becomes `ch_012`, which doesn't exist, so it stays on the `Unknown channel` member instead of being guessed. The raw value is kept in `source_channel_id`. The staging relationships test **warns** on that 1 orphan and **errors** if any new ones appear (`warn_if: ">0"`, `error_if: ">1"`) |
| 22 duplicate `(video_id, metrics_date)` pairs | raw_fact | Deduplicated: row with highest views kept |
| 5 negative `views`, 11 negative `watch_time_minutes` | raw_fact | Rows filtered out |
| 329 negative `likes` (YouTube removes fraudulent likes) | raw_fact | Clamped to 0 |
| December 2025 missing entirely | raw_fact | Documented. `dim_date` still has these days, so gaps are visible |
| Views stored as comma-formatted text (`"2,279"`) | raw_fact | Source is read as text; staging strips commas and casts |
| CTR column labelled "percentage" but holds a fraction | raw_fact | Renamed to `ctr`, documented as a fraction |

---

## Dashboard

![Dashboard](dashboard.png)

The Power BI project in `BI/` imports the three reporting marts from DuckDB through a Python source step.

- **Connection**: the database path is a model parameter, `DuckDBPath`. Set it once in *Transform data → Edit parameters* (forward slashes). Power BI needs Python with `duckdb` and `pandas`.
- **Measures divide sums**: `CTR = DIVIDE(SUM(total_clicks), SUM(total_impressions))`, and likewise for like rate and watch time per view. No measure averages a rate column, so totals and slicer selections stay correct.
- **The dashboard is generated from the data**: the HTML sections (KPIs, channel bars, category trends, long vs short form, top videos) are built in DAX from the marts. Earlier versions were static HTML with typed-in numbers, which had drifted from the data (e.g. "Avg CTR 3.6%" vs the actual 3.41%, "21.7 min/view" vs 12.2).

---

## Common commands

```bash
dbt build                                      # everything, in DAG order, with tests
dbt build --select +mart_channel_summary       # one mart and everything upstream
dbt build --select fct_video_daily_metrics --vars '{fct_lookback_days: 30}'
dbt build --full-refresh                       # rebuild incremental models from scratch
dbt docs generate && dbt docs serve            # lineage + documentation site
```
