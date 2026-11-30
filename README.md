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
pip install dbt-duckdb
cd yt_analytics
dbt deps
dbt build            # seeds → staging → snapshot → dims/fact → reporting, with all tests
```

A project-local `profiles.yml` points at `yt_analytics/dev.duckdb`, so no `~/.dbt` setup is needed.

Expected result on a fresh clone: `PASS=121 WARN=1 ERROR=0`. The one warning is deliberate (see [Known source data issues](#known-source-data-issues)).

---

## Project structure

![dbt Lineage Graph](lineage.png)

```
yt_analytics/
├── seeds/                              # Raw CSV extracts (loaded with dbt seed)
│   ├── raw_dim_category.csv
│   ├── raw_dim_channel.csv
│   ├── raw_dim_video.csv
│   └── raw_fact_daily_video_metrics.csv
│
├── snapshots/
│   └── snapshots.yml                   # snap_dim_channel: SCD Type 2 on the channel dimension
│
├── models/
│   ├── staging/                        # views: rename, cast, clean, deduplicate (1:1 with seeds)
│   │   ├── schema.yml
│   │   ├── stg_dim_category.sql
│   │   ├── stg_dim_channel.sql
│   │   ├── stg_dim_video.sql
│   │   └── stg_fact_daily_video_metrics.sql
│   │
│   └── marts/
│       ├── core/                       # star schema
│       │   ├── schema.yml
│       │   ├── dim_channel.sql         # SCD2, from the snapshot
│       │   ├── dim_video.sql
│       │   ├── dim_category.sql
│       │   ├── dim_date.sql
│       │   └── fct_video_daily_metrics.sql   # incremental
│       │
│       └── reporting/                  # aggregated tables read by Power BI
│           ├── schema.yml
│           ├── mart_channel_summary.sql
│           ├── mart_video_performance.sql
│           └── mart_category_trends.sql
│
├── tests/                              # singular tests
│   ├── assert_marts_reconcile_to_fact.sql
│   └── assert_ctr_is_impression_weighted.sql
│
├── dbt_project.yml
└── profiles.yml
```

The seeds stand in for raw tables loaded by an ingestion tool, so they are referenced with `ref()` and there is no `sources.yml`.

---

## Data flow

```
seeds (raw_*)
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
- **No stale attributes**: the fact stores keys only, so renaming a channel or re-categorising a video needs no backfill.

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
- **Current**: the reporting marts join on `channel_id` with `is_current`, so they always show the latest channel name.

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

105 data tests: generic tests in each layer's `schema.yml` plus 2 singular tests.

| Layer | What is tested |
|---|---|
| Staging | Primary keys (`unique`, `not_null`); `(video_id, metrics_date)` uniqueness; non-negative measures; CTR within [0, 1]; `accepted_values` for video type; relationships video → channel and video → category |
| Snapshot | `dbt_scd_id` unique; required columns not null |
| Core | PKs on every dimension and the fact; **one current version per channel** (`unique` on `channel_id` where `is_current`); fact → `dim_date`, `dim_video`, `dim_channel` (on `channel_key`) relationships; dim_video → channel and category |
| Reporting | PKs and grain uniqueness; rates within [0, 1]; no null channel names |
| Singular | `assert_marts_reconcile_to_fact`: every mart's total views and impressions equal the fact's (catches dropped or fanned-out joins). `assert_ctr_is_impression_weighted`: mart CTR equals clicks / impressions recomputed from the fact |

All tests use the dbt 1.10+ `data_tests:` / `arguments:` syntax.

---

## Known source data issues

| Issue | Table | Handling |
|---|---|---|
| 5 null `video_id`s | raw_dim_video | Filtered in staging |
| 3 duplicate `video_id`s | raw_dim_video | Deduplicated: earliest published record kept |
| 2 videos with malformed `channel_id` (`ch_01`, `ch_0012`) | raw_dim_video | Not remapped, because it is ambiguous whether `ch_01` means `ch_001` or `ch_010`. They roll up to the `Unknown channel` member. The staging relationships test **warns** on these 2 and **errors** if any new orphans appear (`warn_if: ">0"`, `error_if: ">2"`) |
| 22 duplicate `(video_id, metrics_date)` pairs | raw_fact | Deduplicated: row with highest views kept |
| 5 negative `views`, 11 negative `watch_time_minutes` | raw_fact | Rows filtered out |
| 329 negative `likes` (YouTube removes fraudulent likes) | raw_fact | Clamped to 0 |
| December 2025 missing entirely | raw_fact | Documented. `dim_date` still has these days, so gaps are visible |
| Views stored as comma-formatted text (`"2,279"`) | raw_fact | Seed loads as `varchar`; staging strips commas and casts |
| CTR column labelled "percentage" but holds a fraction | raw_fact | Renamed to `ctr`, documented as a fraction |

---

## Dashboard

![Dashboard](dashboard.png)

The Power BI project in `BI/` reads the three reporting marts from `dev.duckdb`.

---

## Common commands

```bash
dbt build                                      # everything, in DAG order, with tests
dbt build --select +mart_channel_summary       # one mart and everything upstream
dbt build --select fct_video_daily_metrics --vars '{fct_lookback_days: 30}'
dbt build --full-refresh                       # rebuild incremental models from scratch
dbt docs generate && dbt docs serve            # lineage + documentation site
```
