# Casper

Casper is an exact-answer layer that sits between a consumer (an AI agent, an
API or a dashboard) and existing data, and it combines three things:

First, a **fully composable OLAP cube**: every cell holds mergeable totals (counts, sums,
minima, maxima and distinct-value bitsets), so any combination of days, groups
and filters is answered by merging cells, in tens of microseconds. 

Second, the cube is **dynamic**: new rows, edits and deletes are applied in place as
reversible deltas, so it is never regenerated when data arrives (exact again
within 3.5 s of 16,500 changed rows at 10M rows, against 25 s for a rebuild).


Third, a **bitmap search**, drawing on the bitmap-index approach of
PlanetScale's TIN: when the cube cannot answer, Casper intersects bitmaps and
sorted row lists and scans only the matching rows from its own copy of the
columns, which cut the slowest questions from seconds to milliseconds (6.4 s to
37 ms at 100M rows). It sets itself up on any of the databases or file formats
it supports, with no model to write: it profiles the source and configures
itself in about 3 s on a 110M-row Postgres database, then builds in one
streaming pass (under 3 minutes at that size). Requests no tier can answer
exactly go to the source database itself, so every request is answered and
every answer is exact.

## Results at a glance

NYC taxi trips (a main table, a side table a tenth its size, and a zone lookup
table), 100 analytics questions plus 30 join questions, median of 3 warm runs,
every answer checked against gold. All numbers from one Linux machine (16
cores, 16 GB, Postgres 17).

| Benchmark | Without Casper v4 | With Casper v4 |
|---|---:|---:|
| All 130 questions, 100M rows | Postgres alone: 280.8 s | 94 ms (2,989× faster) |
| All 130 questions, 10M rows | Postgres alone: 17.4 s | 27 ms (634× faster) |
| All 130 questions, 1M rows | Postgres alone: 3.1 s | 37 ms (83× faster) |
| Hardest question at 100M rows (trips from one borough to another) | Casper v3, handed to Postgres: 6.4 s | 37 ms (170× faster) |
| Exact again after 11,000 updates and 5,500 deletes (10M rows) | Casper v3, full rebuild: 25.1 s | 3.5 s (7× faster) |
| Correct answers, every run | 130/130 | 130/130 |

![Casper vs Postgres](docs/images/1_casper_vs_postgres.png)

![Bitmap search](docs/images/2_bitmap_tier.png)

![Updates and deletes](docs/images/3_updates_deletes.png)

## Getting started

### Build & install

Requires Rust 1.88+ (`rust-toolchain.toml` pins 1.88.0).

```sh
cargo install --path .                    # installs `casper` on PATH
# or build locally without installing:
cargo build --release                     # ./target/release/casper
cargo build --release --features duckdb   # also reads DuckDB database files (a few minutes the first time)
cargo build --release --features oracle   # Oracle (needs Oracle Instant Client at run time)
cargo test --release
```

Verify the install:

```sh
casper --help
```

### Sources

Casper connects to the database itself, or reads CSV and JSON files into its
own column store; no other engine sits in between.

| Source | How |
|---|---|
| Postgres, Redshift, CockroachDB, TimescaleDB, Supabase | Postgres protocol (TLS when offered) |
| MySQL, MariaDB | MySQL protocol |
| SQLite | the file, read-only |
| ClickHouse | HTTP |
| SQL Server, Azure SQL | TDS |
| Oracle | `--features oracle` (needs Oracle Instant Client) |
| Snowflake, BigQuery, Databricks | their SQL REST interfaces |
| DuckDB database files | `--features duckdb` |
| CSV, TSV, JSON, JSON lines | Casper's column store (parsed with `csv` and `simd-json`; appends read incrementally) |

### From a database to answers

```sh
# 1. Profile the source and write casper.json (column roles chosen by rule)
casper setup --state ./state --db postgres --url 'postgresql://user:${PGPASSWORD}@host/db'
#    or, for files:
casper setup --state ./state trips.csv zones.csv

# 2. Build the cube (rows streamed out of the source once, in parallel)
casper build --config ./state/casper.json

# 3. Check the cube against the source; shapes it gets wrong are not served from it
casper selftest --config ./state/casper.json

# 4. Ask (one JSON request per stdin line, or --request)
casper ask --config ./state/casper.json --request \
  '{"kind":"trips_main","metric":"avg","field":"fare_amount","where":{"payment_type":"1"},"since":"2024-01-01","until":"2024-01-31"}'

# 5. Learn from the misses (and the database's query history), then rebuild
casper learn --config ./state/casper.json --apply

# 6. Serve to an agent over MCP (stdio): casper_describe, casper_query
casper serve --config ./state/casper.json
```

### Connecting an AI agent (MCP)

`casper serve` speaks JSON-RPC MCP over stdio and exposes two tools:
- `casper_describe` — returns the kinds, columns, filter values, sample groups, date range, and request grammar (call first).
- `casper_query` — answers one structured JSON analytics request or id lookup exactly, returning the answer along with the route (`cube`, `bitmap`, `source`) and latency.

Add Casper to any MCP client (Cursor, Claude Desktop, Claude Code, etc.) using an absolute path to `casper.json`:

```json
{
  "mcpServers": {
    "casper": {
      "command": "casper",
      "args": ["serve", "--config", "/absolute/path/to/state/casper.json"]
    }
  }
}
```

### Keeping it current

```sh
casper track  --config ./state/casper.json   # Postgres: log edits and deletes for `update` (once)
casper update --config ./state/casper.json   # apply edits, deletes and new rows (or new file bytes)
casper follow --config ./state/casper.json   # keep applying them as they arrive
```

### Options and their consequences

**The bitmap search: `casper setup --bitmap on|off`** (default `on`). This is
the main sizing choice. It can be changed later by setting `"bitmap": true` or
`false` in `casper.json`.

| | `--bitmap on` | `--bitmap off` |
|---|---|---|
| What is built | The cube, the bitmap index, and for database sources the mirror (a packed copy of the request columns) | The cube only |
| Extra disk, Postgres source | 0.46 GB at 11M rows, 4.69 GB at 110M (the 110M database is 23.9 GB) | About 2% of the database (cube only: 51 MB at 11M, 303 MB at 110M) |
| Extra disk, file source | The index only: 0.28 GB at 11M, 2.83 GB at 110M | None beyond the cube and the column store |
| Build time, 110M rows over Postgres | 166 s (145 s for the rebuild after `learn --apply`, which keeps the mirror) | 114 s |
| Questions the cube cannot answer, but conditions can narrow (for example one borough to another) | Answered by Casper in about 2–35 ms | Sent to the database: 44–600 ms at 11M rows, up to 6.4 s at 110M (as in v3) |
| Questions the cube answers | Same | Same |
| Correctness | Exact | Exact |
| Updates and deletes (`update`) | The cube, the mirror and the index are patched | Only the cube is patched |

Switching takes effect on the next `build` or `update`. Turning bitmap search off
deletes the index and the mirror. Turning it on makes the next `update` do a
full build to create them. Use `off` on machines with little spare disk, or
when most questions are answered by the cube.

**Other options:**

| Option | Default | Consequence |
|---|---|---|
| `setup --tables a,b` | all tables | Only these tables are profiled and served. Requests about other tables cannot be answered. |
| `setup --opt k=v` | none | Extra connection options passed to the source driver. |
| `setup --out PATH` | `STATE/casper.json` | Where the config is written. |
| `setup`/`build --threads N` | all cores | Parallel connections and threads while reading the source. Fewer threads put less load on the database but build more slowly. |
| `selftest --per-kind N` | 200 | Generated requests checked against the source per kind. More catches more wrong shapes but takes longer and queries the source more. |
| `selftest --llm` | off | Also checks requests written by a language model (needs a key, see `generate`). |
| `learn --apply` | off (report only) | Writes what was learned into `casper.json` and rebuilds the cube. Every learnable change alters what each cell holds, so all rows are read again, but the mirror is kept when its columns are unchanged and only newer rows are added to it. Without `--apply`, `learn` only reports. |
| `learn --min-weight W` | 2 | How often a miss must occur before Casper learns it. Lower learns more, and the cube grows. |
| `learn --no-history` | reads history | Learns only from Casper's own misses and skips the database's query history. |
| `follow --max-updates N`, `--max-seconds S` | unlimited | Stop following after N updates or S seconds. |
| `generate --n N`, `--model M`, `--env-file PATH` | 30, default model | A language model writes N likely requests from the schema. This is optional: setup and learning are rule-based and need no model. |

### All commands

| Command | What it does |
|---|---|
| `casper setup --state DIR (--db DIALECT --url URL [--opt k=v]... \| FILE...) [--tables a,b] [--threads N] [--bitmap on\|off]` | Profiles every table and writes `casper.json` by rule: kinds, date, id, group, filters, the distinct-count field, measures, joins, range buckets. `--bitmap off` skips the bitmap search (default on) |
| `casper build --config casper.json [--threads N]` | Builds the cube, the column mirror (databases) and the bitmap index from rows streamed out of the source (threads over id ranges, each its own connection) |
| `casper update --config casper.json` | Applies the change log (edits, deletes) and new rows above the id watermark |
| `casper track --config casper.json` | Installs the change log and triggers (Postgres) |
| `casper follow --config casper.json [--max-updates N] [--max-seconds S]` | Keeps the cube current |
| `casper ask --config casper.json [--request JSON]` | The router: the cube, the cube plus range edges, the bitmap search, or the source in its own SQL |
| `casper selftest --config casper.json [--per-kind N] [--llm]` | Generated requests, cube against source |
| `casper learn --config casper.json [--apply] [--min-weight W] [--no-history]` | Misses and the database's query history become new cube cells, ranges and measures |
| `casper generate --config casper.json [--n 30] [--model M] [--env-file PATH]` | A language model writes likely requests from the schema |
| `casper serve --config casper.json` | MCP tools for an agent (stdio): `casper_describe`, `casper_query` |
| `casper http` | The same tools over HTTP, and an admin API for setup, role edits, build, update, self-test and learn (below) |

Secrets stay in the environment: `${NAME}` in a URL or option is replaced by
the variable's value.

### HTTP service

`casper http` serves one state directory over HTTP for agents and admin
consoles; the image in `Dockerfile` runs it.

| Variable | Default | Meaning |
|---|---|---|
| `CASPER_API_KEY` | required | Bearer key for `GET /v1/describe` and `POST /v1/query` (agent tools) |
| `CASPER_ADMIN_API_KEY` | required, different | Bearer key for `/v1/admin/*` |
| `CASPER_STATE` | `/data` | State directory (`casper.json`, the cube, logs, job results) |
| `CASPER_INPUTS` | `$CASPER_STATE/inputs` | File sources must sit under this directory |
| `CASPER_SECRET_PREFIX` | `CASPER_SOURCE_` | A database url and its secret options may only name `${CASPER_SOURCE_*}` variables |
| `CASPER_REFRESH_SECONDS` | `0` (off) | Run `update` this often when idle |
| `CASPER_HOST`, `CASPER_PORT` | `0.0.0.0`, `8090` | Listen address |

Admin routes: `GET status`, `GET/PUT config` (kind group/date/id, filters,
measures, derived, distinct field, bitmap; columns are checked against the
profiled tables), `POST setup`, `build`, `update`, `selftest`, `learn`,
`GET jobs/current`, `GET misses` (agent requests the cube did not answer, by
shape). Jobs run one at a time and return `202`; poll `jobs/current`. Keys must
be at least 32 characters unless `ENVIRONMENT` is `development` or `test`.

---

## 1. What v4 adds

Version 4 adds two capabilities to v3:

1. **In-place updates and deletes.** Row-level changes in the source are
   captured by a change log and applied to the cube as reversible deltas, which
   removes the need for a full rebuild.
2. **A bitmap search.** A new tier between the cube and the source narrows a
   request to its candidate rows using bitmaps and sorted row lists, then scans
   only those rows from a Casper-owned columnar copy.

Headline results:

- **Correctness:** 100% on every benchmark configuration (130/130 questions per
  configuration, including after five rounds of updates and deletes).
- **Bitmap search:** questions that previously fell through to the database are
  5× to 411× faster.
- **Updates and deletes:** at 11M rows, v4 stays fully correct with an
  incremental update of about 3.5 s. v3's incremental path, which only sees
  inserts, degrades to 64–68 of 130 correct; its only correct alternative is a
  25 s full rebuild.

The performance on covered requests comes from established OLAP precomputation
techniques (data cubes and materialized aggregates). The distinguishing value is
in the combination described in [Positioning](#6-positioning).

---

## 2. Codebase overview

| Item | Detail |
|---|---|
| Language | Rust (edition 2024, MSRV 1.88) |
| Crate | `casper-router`; library `casper`; binaries `casper` (CLI) and `casper-shim` (legacy MCP shim) |
| Size | About 14,500 lines of Rust across 46 source files |
| v4 code location | `src/v3/`. v4 was implemented in place; the module was not renamed. The v4-specific files are `bitmap.rs`, `mirror.rs` and `changes.rs`, plus changes to `build.rs`, `router.rs`, `cube.rs` and `cube2.rs`. |
| Tests | 30 unit tests (29 run by default, 1 gated on `CASPER_C6=1`) plus 1 integration test (`cargo test --release`), all passing |
| Optional features | `duckdb` (reads DuckDB files) and `oracle` (needs Oracle Instant Client at run time) |

### 2.1 Module map

| Module | Responsibility |
|---|---|
| `source/` | Database drivers behind a single `Conn` trait. All result columns are cast to text, double or bigint, so each driver maps only three types. Supports Postgres-family (Postgres, Redshift, CockroachDB, TimescaleDB, Supabase), MySQL/MariaDB, SQLite, ClickHouse (HTTP), SQL Server, Oracle, Snowflake, BigQuery, Databricks and DuckDB files. |
| `dialect.rs` | Per-database SQL differences: quoting, casts, day expressions, literals, and limit/offset syntax |
| `store/` | Casper's own column store for CSV, TSV, JSON and JSONL. Ingestion is multithreaded and memory-mapped; text is dictionary-encoded and numbers are stored as f64. `scan.rs` is the exact parallel scanner. |
| `profile.rs` | Zero-configuration setup. It samples the source, assigns column roles (date, id, group, filters, measures, distinct-count field, range buckets, joins) by rule, and writes `casper.json`. |
| `build.rs` | Streams rows from the source and accumulates the cube's grains. It also writes the mirror and the bitmap index. Handles incremental update, change-log application and rebuild decisions. |
| `cube.rs`, `cube2.rs` | Cube semantics and query answering. The on-disk format (`CASPERC2`) holds sorted u128 keys and fixed-size records, is memory-mapped and is read by binary search. Delta merge and subtraction live here. |
| `bitmap.rs` (v4) | Per-kind bitmap and postings index, candidate-row selection and staleness tracking |
| `mirror.rs` (v4) | Columnar copy of a database's request-relevant columns, in the store's format, packed per column (`store/pack.rs`), patched in place from the change log |
| `changes.rs` (v4) | Change-log installation (statement-level triggers) and change-log reading |
| `sqlgen.rs` | Translates a request into the source's own SQL, for fallback and for self-test answer keys |
| `router.rs` | Single entry point; performs tiered routing and logs every request with its route and miss reason |
| `selftest.rs` | Generates requests from the cube schema, compares the cube's answers with the source's, and marks request shapes as trusted or untrusted |
| `learn.rs` | Workload learning from router misses and database query history. It proposes cube changes, and `--apply` rewrites the configuration and rebuilds. |
| `llm.rs` | Optional. An LLM proposes representative requests from the schema; they feed self-test and learning. |
| `serve.rs` | MCP server over stdio with two tools, `casper_describe` and `casper_query` |
| `http.rs` | HTTP service exposing the agent query API and admin API |
| `cli.rs` | The commands `setup`, `build`, `update`, `track`, `follow`, `ask`, `selftest`, `learn`, `generate`, `serve` and `http` |

The remaining top-level files (`policy.rs`, `arms.rs`, `digest.rs`, `exact.rs`,
`selfplay.rs` and others) belong to the earlier bandit/hint prototype (versions
C1–C6). They are retained for reproducibility but are not on the v4 request
path.

---

## 3. v4 architecture

### 3.1 System context

```mermaid
flowchart LR
    Agent["AI agent<br/>(MCP client)"]
    App["Application / API<br/>(CLI or JSON lines)"]

    subgraph Casper["Casper v4"]
        Router["Request router"]
        Cube[("Cube file<br/>memory-mapped")]
        Bitmaps[("Bitmap index")]
        Mirror[("Column mirror<br/>(databases)")]
        Store[("Column store<br/>(files)")]
    end

    DB[("Source database<br/>Postgres, MySQL, ClickHouse,<br/>SQL Server, SQLite, warehouses")]
    Files[("CSV / JSON files")]

    Agent -->|"casper_query"| Router
    App -->|"casper ask"| Router
    Router --> Cube
    Router --> Bitmaps
    Bitmaps --> Mirror
    Bitmaps --> Store
    Router -->|"fallback, in the source's own SQL"| DB
    DB -->|"rows streamed at build time"| Cube
    DB -->|"change log"| Mirror
    Files -->|"ingested"| Store
```

The source is used read-only, with one exception: `casper track` (Postgres only)
installs a change-log table and triggers.

### 3.2 Request routing (the tiers)

Each request is a JSON object, for example `{"kind": "trips_main", "metric":
"avg", "field": "fare_amount", "where": {"payment_type": "1"}, "since":
"2024-01-01", "until": "2024-01-31"}`. The router tries the tiers in order of
cost and stops at the first one that can answer exactly.

```mermaid
flowchart TD
    Start(["Request received"]) --> Parse["Parse and validate"]
    Parse --> Lookup{"Record lookup<br/>by id?"}
    Lookup -->|"Yes"| SourceTier
    Lookup -->|"No"| Trusted{"Request shape passed<br/>the self-test?"}
    Trusted -->|"No"| BitmapTier
    Trusted -->|"Yes"| CubeTier{"Tier 1: cube<br/>exact answer?"}

    CubeTier -->|"Covered"| Done
    CubeTier -->|"Partially covered<br/>(numeric range)"| Edges["Tier 2: cube + range edges<br/>whole buckets from the cube,<br/>edge rows from the source"]
    CubeTier -->|"Not covered"| BitmapTier
    Edges -->|"Merged"| Done
    Edges -->|"Failed"| BitmapTier

    BitmapTier{"Tier 3: bitmap search<br/>narrowest condition<br/>at most 50% of rows?"}
    BitmapTier -->|"Yes"| Scan["Intersect bitmaps and row lists,<br/>then scan only the candidate rows"]
    BitmapTier -->|"No"| SourceTier
    Scan --> Done

    SourceTier["Tier 4: source<br/>generated SQL (databases)<br/>or full scan (files)"] --> Done

    Done(["Exact answer returned<br/>+ route and latency logged"])
```

Every request is appended to `requests.jsonl` with its route, its latency and,
where applicable, the reason the cube did not answer. Workload learning consumes
this log.

### 3.3 Setup, build and learning lifecycle

```mermaid
flowchart LR
    Setup["casper setup<br/>profile the source,<br/>assign column roles"] --> Config[/"casper.json"/]
    Config --> Build["casper build<br/>stream rows once"]
    Build --> CubeOut[("Cube")]
    Build --> MirrorOut[("Mirror<br/>(databases)")]
    Build --> IndexOut[("Bitmap index")]
    CubeOut --> SelfTest["casper selftest<br/>cube vs source"]
    SelfTest --> Trust[/"Trusted shapes"/]
    Trust --> Serve["casper ask / serve"]
    Serve --> Log[/"requests.jsonl<br/>misses and reasons"/]
    Log --> Learn["casper learn --apply"]
    History[/"Database query history"/] --> Learn
    Learn -->|"revised configuration,<br/>rebuild"| Config
```

In the benchmark, learning corrected the profiler's initial group-column choice
(`dropoff_zone` to `pickup_zone`) and added the derived measure
`total_amount/trip_distance`. Both changes were made automatically, from
training-set misses only.

### 3.4 Cube structure

The cube stores four finest-grained groupings per *kind* (a table with a date
column):

| Grain | Purpose |
|---|---|
| day × group | Time series per group (for example, per pickup zone) |
| day × filter combination | One filter value, or two values of different filter fields |
| group × filter combination | Group breakdowns under conditions |
| id block (10,000 ids) × single value | Id-range requests |

Each cell holds `n`, plus `sum`, `min`, `max` and `has` (non-null count) per
measure, and a distinct-value bitset over one mid-cardinality field (up to 1,024
values). The cube also holds learned grains (day × group × filter) and 64 range
buckets per measure, built over the 1st–99th percentiles. A request is answered
by merging the cells it addresses. If any condition in the request is not
represented, the cube declines rather than approximating.

### 3.5 Bitmap search

```mermaid
flowchart TD
    Req["Request the cube declined<br/>(for example: group + day + filter)"] --> Conds["Map each condition to an index field"]
    Conds --> Dense["Fields with 16 or fewer values:<br/>one bitmap per value"]
    Conds --> Post["Group, day and other fields:<br/>sorted row-id lists"]
    Conds --> Range["Id range:<br/>binary search on id order"]
    Dense --> Est["Estimate the row count per condition"]
    Post --> Est
    Range --> Est
    Est --> Sel{"Narrowest condition<br/>at most 50% of rows?"}
    Sel -->|"No"| Decline["Decline, so the source answers"]
    Sel -->|"Yes"| Inter["Intersect: AND bitmaps word by word,<br/>merge-intersect sorted lists"]
    Inter --> Plus["Add rows changed or appended<br/>since the index build;<br/>remove deleted rows"]
    Plus --> Exact["Exact scan of the candidate rows<br/>(every condition re-checked)"]
    Exact --> Ans["Answer + rows_read"]
```

Design properties:

- **Exactness is preserved.** The index only selects candidate rows. Every
  condition is re-evaluated during the scan, so bitmap search cannot return a
  different answer from a full scan.
- **Row source:** for file sources, bitmap search reads Casper's column store. For
  databases, it reads the *mirror*, a columnar copy of only the
  request-relevant columns (id, group, day, filters, measures and the
  distinct-count field). The mirror is written during the cube build. Each
  column is packed into the narrowest layout that keeps every value exact:
  1- or 2-byte codes for text; for numbers, 1- or 2-byte indexes into the
  column's distinct values, or a 4-byte scaled integer (for example cents),
  falling back to 8-byte floats.
- **On or off:** `casper setup --bitmap off` (or `"bitmap": false` in
  `casper.json`) turns bitmap search off. No index or mirror is built or kept, and
  requests the cube cannot answer go to the source. Turning it back on makes
  the next `update` build it. This suits small machines, where the mirror's
  disk is not available.
- **Staleness:** rows changed after the index build are tracked in `dirty.u32`
  and always read; deleted rows are tracked in `deleted.bits` and never read.
  When more than 10% of a kind's rows are no longer described by the index, the
  next `update` rebuilds the index.
- **Constraint:** the mirror stores dates at day resolution. Requests whose
  `until` is finer than a day are sent to the database.

### 3.6 Updates and deletes

```mermaid
sequenceDiagram
    autonumber
    participant App as Application
    participant PG as Postgres source
    participant Log as casper_changes table
    participant Upd as casper update
    participant Cube as Cube
    participant Mir as Mirror and bitmap index

    Note over PG,Log: casper track installs statement-level triggers (once)
    App->>PG: UPDATE / DELETE statement
    PG->>Log: Trigger writes old row versions (-)<br/>and new row versions (+), one INSERT per statement
    Upd->>Log: Read entries after the cube's change_seq
    alt TRUNCATE logged, or a changed row holds an unseen value
        Upd->>Cube: Full rebuild
    else Normal case
        Upd->>Cube: Subtract old versions, add new versions
        Upd->>Mir: Patch rows in place, mark changed and deleted rows
    end
    Upd->>PG: Read inserts above the id watermark
    Upd->>Cube: Merge inserted rows, write the file atomically
    Note over Cube: The router hot-reloads the cube on file change
```

Delta semantics (`Cell::subtract`):

| Statistic | Behavior after rows are removed |
|---|---|
| `n`, `sum`, `has` | Reversed exactly |
| `min`, `max` | Kept if the removed rows could not have held the extreme. Otherwise marked unknown (NaN), so the request routes to the next tier until a rebuild. |
| Distinct bitset | Marked stale for the affected cells, which then route to the next tier |
| Average and ratio | Derived from exact `sum` and `n`, so they remain exact |

Inserts continue to use the per-kind id watermark introduced in v2. Change
tracking is currently implemented for Postgres only. Other databases would
require logical decoding or a CDC stream.

---

## 4. Benchmark results

### 4.1 Methodology

| Parameter | Value |
|---|---|
| Data | NYC TLC yellow-taxi trips, 2022–2024. Each dataset is a main table, a side table one tenth its size, and a zone lookup table (zone to borough). Sizes are 1.1M, 11M and 110M rows. |
| Questions | 100 test questions (ten question kinds × ten metrics: count, avg, sum, max, min, conditional count/avg, distinct count, average of a per-row ratio, ratio of sums). There are also 30 join questions and 100 separate training questions (seed 2) used only for learning. |
| Gold answers | Computed with SQLite. Every engine's answer is checked against them mechanically. |
| Timing | Median of 3 warm runs through a long-lived process |
| Protocol (v3/v4) | `setup` → `build` → run the training set through the router → `learn --apply` (misses only; database query history excluded to prevent test-set leakage) → run the test and join sets |
| Hardware | Linux, 16 cores, 16 GB; Postgres 17 in Docker. v3, v4 and Postgres alone were all run on this machine. The earlier v3 and multi-engine numbers in 4.5 were measured on a macOS workstation; **compare numbers only within the same table.** |

### 4.2 v4 against v3 (same machine, same protocol)

Times are totals in milliseconds for the full question set. Routes show the
number of questions answered by each tier (cube / bitmap / source).

| Rows | Source | Version | Setup + build | Extra disk | Test correct | Routes (test) | All 100 test (ms) | Join correct | Routes (join) | All 30 join (ms) |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1.1M | Postgres | v3 | 5.9 s | – | 100/100 | 78 / 0 / 22 | 99.6 | 30/30 | 28 / 0 / 2 | 119.3 |
| 1.1M | Postgres | **v4** | 5.7 s | 0.13 GB | 100/100 | 78 / 2 / 20 | **32.3** | 30/30 | 28 / 2 / 0 | **4.8** |
| 1.1M | CSV files | v3 | 1.5 s | – | 100/100 | 78 / 0 / 22 | 43.3 | 30/30 | 28 / 0 / 2 | 19.1 |
| 1.1M | CSV files | **v4** | 1.6 s | 0.03 GB | 100/100 | 78 / 2 / 20 | **29.1** | 30/30 | 28 / 2 / 0 | **4.5** |
| 11M | Postgres | v3 | 24.5 s | – | 100/100 | 78 / 0 / 22 | 102.7 | 30/30 | 28 / 0 / 2 | 1,048 |
| 11M | Postgres | **v4** | 28.3 s | 1.29 GB | 100/100 | 78 / 2 / 20 | **21.4** | 30/30 | 28 / 2 / 0 | **6.0** |
| 11M | Postgres | **v4, packed mirror** | 20.8 s | 0.46 GB | 100/100 | 78 / 2 / 20 | **27.0** | 30/30 | 28 / 2 / 0 | **6.6** |
| 11M | CSV files | v3 | 7.3 s | – | 100/100 | 78 / 0 / 22 | 162.5 | 30/30 | 28 / 0 / 2 | 110.7 |
| 11M | CSV files | **v4** | 8.3 s | 0.28 GB | 100/100 | 78 / 2 / 20 | **82.0** | 30/30 | 28 / 2 / 0 | **7.1** |
| 110M | Postgres | v3 | 203.9 s | – | 100/100 | 78 / 0 / 22 | 107.9 | 30/30 | 28 / 0 / 2 | 12,228 |
| 110M | Postgres | **v4** | 231.7 s | 12.95 GB | 100/100 | 78 / 2 / 20 | **32.1** | 30/30 | 28 / 2 / 0 | **61.8** |
| 110M | Postgres | **v4, packed mirror** | 170.1 s | 4.69 GB | 100/100 | 78 / 2 / 20 | **33.2** | 30/30 | 28 / 2 / 0 | **60.2** |
| 110M | Postgres | **v4, bitmap search off** | 117.4 s | – | 100/100 | 78 / 0 / 22 | **98.1** | 30/30 | 28 / 0 / 2 | **11,689** |
| 110M | CSV files | v3 | 88.1 s | – | 100/100 | 78 / 0 / 22 | 1,169 | 30/30 | 28 / 0 / 2 | 947.2 |
| 110M | CSV files | **v4** | 107.4 s | 2.83 GB | 100/100 | 78 / 2 / 20 | **431.1** | 30/30 | 28 / 2 / 0 | **67.3** |

The median per question is under 0.2 ms in every configuration. The
remaining 20 test questions answered by the source are record lookups by id,
which are deliberately left to the database's primary-key index.

**Questions moved from the database (v3) to the bitmap search (v4), in ms per
question:**

| Rows | Question | Source | v3 | v4 | Speed-up |
|---|---|---|---:|---:|---:|
| 1.1M | `borough_pair-5` | Postgres | 66.3 | 0.79 | 84× |
| 11M | `borough_pair-5` | Postgres | 595.5 | 1.5 | **411×** |
| 11M | `borough_pair-6` | Postgres | 449.0 | 2.3 | 191× |
| 110M | `borough_pair-5` | Postgres | 6,377 | 37.4 | 170× |
| 110M | `borough_pair-6` | Postgres | 5,848 | 21.3 | 275× |
| 110M | `main_day_by_zone-5` | CSV files | 431.0 | 4.7 | 92× |
| 110M | `main_day_by_zone-6` | Postgres | 45.6 | 5.7 | 8× |

Across all 24 moved questions (two per size, source and question set) the range
is 5× to 411×.

**Cost of v4:** the mirror and index need extra disk. For Postgres sources,
the packed mirror plus the index take 0.46 GB at 11M rows and 4.69 GB at 110M
(the 110M Postgres tables and indexes are 23.9 GB). Before packing they were
1.29 GB and 12.95 GB. File sources reuse the existing column store and need
only the index (0.28 GB at 11M, 2.83 GB at 110M). Builds take 166 s at 110M
over Postgres with bitmap search on and 114 s with it off, against 201 s for
v3. The build lists every field's values with parallel queries, and packs the
mirror from statistics gathered while rows arrive, several columns at once.
`--bitmap off` removes the extra disk and shortens the build.

### 4.3 Casper v4 against Postgres alone (same machine)

All 130 questions (100 test + 30 join), total time, both 130/130 correct.

| Rows | Postgres alone | Casper v4 over Postgres | Speed-up |
|---|---:|---:|---:|
| 1.1M | 3.1 s | 37 ms | 83× |
| 11M | 17.4 s | 27 ms | 634× |
| 110M | 280.8 s | 94 ms | 2,989× |

### 4.4 Updates and deletes (11M rows, Postgres)

Each round modifies a copy of the database. In `trips_main`, 10,000 rows are
updated and 5,000 deleted; in `trips_side`, 1,000 are updated and 500 deleted.
The updates change the payment type, fare, total and pickup zone. Each Casper
configuration then brings itself current and answers all 130 test and join
questions, which are checked against the same SQL on the modified database.
Nothing else ran on the machine.

| Round | v3 incremental update (inserts only) | v3 full rebuild | **v4 update (change log)** | v4 routes (cube / bitmap / source) |
|---:|---:|---:|---:|---:|
| 1 | 1.5 s, 68/130 correct | 25.5 s, 130/130 | **3.5 s, 130/130** | 96 / 13 / 21 |
| 2 | 1.5 s, 66/130 correct | 24.9 s, 130/130 | **3.4 s, 130/130** | 95 / 14 / 21 |
| 3 | 1.5 s, 64/130 correct | 24.6 s, 130/130 | **3.4 s, 130/130** | 95 / 14 / 21 |
| 4 | 1.5 s, 68/130 correct | 25.1 s, 130/130 | **3.5 s, 130/130** | 95 / 14 / 21 |
| 5 | 1.5 s, 67/130 correct | 25.3 s, 130/130 | **3.5 s, 130/130** | 94 / 15 / 21 |

- v4 is the only incremental path that remains correct under updates and
  deletes, and it is about 7× faster than the only other correct option, a full
  rebuild.
- As min/max values and distinct bitsets become unknown, about 13–15 questions
  move from the cube to the bitmap search. None fall through to the source, and
  correctness is unaffected.
- An earlier run alongside a 100M-row Postgres load took 19.9 s in round 1 and
  2.9–3.5 s afterwards; the isolated rerun above shows round 1 at 3.5 s, so the
  slowdown was the concurrent load.

### 4.5 Prior benchmarks (context for v4)

| Benchmark | Result |
|---|---|
| **Agent, synthetic data** (360 questions, 9 datasets; LLM `deepseek-v4.1-flash`) | The baseline agent (B0) scored 359/360, with a mean of 35.2K tokens and 14.2 s per question. Casper C6 (direct exact answers) scored 360/360, with a mean of 1.2K tokens and 0.44 s. 345 of 360 questions were answered with no LLM call. The exactness rules were written while looking at these question types. |
| **Agent, real taxi data** (100 questions, 11M rows) | C6 could answer only 5 of 100 directly. This result established that **coverage is the determining factor** and motivated the cube. |
| **Engine benchmark, covered questions** (macOS; median per question, 100M rows) | Casper cube 0.024 ms; Postgres + summary tables 0.20 ms; ClickHouse + summary tables 4.1 ms; DuckDB 12.0 ms; ClickHouse 17.0 ms; Postgres 96.5 ms; SQLite 105.2 ms. The cube's latency is flat with data size (growth exponent k ≈ 0). |
| **v3 end-to-end** (macOS; Postgres, ClickHouse, SQLite and CSV sources at 1.1M, 11M and 110M) | 100/100 test and 30/30 join questions correct on all 12 configurations. Median 52–93 µs per question, fallbacks included. At 110M, all 100 questions took 0.07 s through Casper over Postgres, against 122.6 s on Postgres alone. |
| **v3 multi-source functional tests** (200K synthetic rows) | Self-test 80/80 on each of 8 sources (SQLite, Postgres, MySQL, SQL Server, ClickHouse, DuckDB file, CSV, JSONL). 21/21 requests gave identical answers across all 8 sources. Inserts were answerable within 0.39–0.60 s (Postgres) and 0.2 s (CSV). |

---

## 5. Unique features

1. **Tiered exact routing.** The tiers are cube, then cube plus range edges,
   then bitmap search, then source. Each tier is tried in order of cost, every
   request is answered, and no tier approximates.
2. **Verified exactness.** The self-test compares the cube with the source per
   request shape, and shapes that fail are automatically excluded from the
   cube. The claim of exactness is therefore tested, not assumed.
3. **Zero-configuration setup.** A rule-based profiler assigns every column
   role, including join detection with guards against false joins. No semantic
   model has to be written.
4. **Self-correcting workload learning.** Learning uses router misses and the
   database's own query history (`pg_stat_statements`, `performance_schema`,
   `query_log` and equivalents). It can change the cube's primary group column,
   add derived ratio measures, and add learned grains.
5. **Reversible delta maintenance.** Updates and deletes are applied by
   subtraction. Statistics that cannot be reversed exactly are marked unknown
   and routed elsewhere, rather than served incorrectly.
6. **Bitmap search.** It covers the gap between precomputed aggregates and full
   scans, with a selectivity guard and a mirror scoped to the columns requests
   use.
7. **Partial answers with range edges.** For numeric range requests, whole
   buckets come from the cube and only the boundary rows are read from the
   source.
8. **Source-agnostic and non-invasive.** Native drivers for more than ten
   database families plus Casper's own column store for files. No intermediate
   engine is required.
9. **Low-latency freshness.** Appended rows become answerable in under a
   second. The cube file is replaced atomically and hot-reloaded by the router
   without a restart.
10. **Agent-native interface.** An MCP server exposes `casper_describe` and
    `casper_query`, and every request carries its route and latency for
    observability.
11. **Compact, memory-mapped artifact.** A single binary cube file, loaded in
    about 0.2 ms, with lookups of 2–7 µs inside the cube.

---

## 6. Positioning

Casper's speed on covered requests derives from established techniques: data
cubes, materialized views, and aggregate-aware routing, as in Druid, Kylin,
Pinot, ClickHouse projections and Cube.dev pre-aggregations. Its distinguishing
value is the combination of autonomous configuration, workload learning,
verified exactness with guaranteed fallback, incremental maintenance under
updates and deletes, and source-neutral agent access. The closest commercial
comparable is Cube.dev, which requires human-authored models and refreshes on a
schedule.

---

## 7. Known limitations and open items

| Area | Limitation |
|---|---|
| Change tracking | Postgres only. Other databases require logical decoding or CDC integration. A `TRUNCATE` forces a full rebuild. Concurrent writers during an `update` can race (as in v3). |
| Post-delete statistics | Min/max and distinct counts in affected cells route to the next tier until the next rebuild. No automatic rebuild threshold exists yet for the cube itself; one exists for the bitmap index (10% stale). |
| Bitmap search | Declines when the narrowest condition matches more than 50% of rows. The mirror keeps day resolution only. Record lookups by id are always sent to the source. The mirror and index for a database cost disk: 4.69 GB at 110M rows, against 23.9 GB for the Postgres tables and indexes. `--bitmap off` builds neither, and those requests go to the source. |
| Cube coverage | At most two filter fields per request from the cube. Filters are limited to 12 values. Per-group exact quantiles and id ranges that do not align with 10,000-id blocks are sent to lower tiers. |
| Profiling | Database sampling reads the first 20K rows of each table, so robustness on messy real-world schemas is untested. |
| Cloud warehouses | The build streams all rows out of the warehouse; pushing the aggregation down to the warehouse is not yet implemented. Snowflake, BigQuery, Databricks and Oracle drivers exist but have not been tested against live systems. |
| Governance | No authentication, access control, or business-metric definitions (semantic layer). |
| Not yet run | An end-to-end agent benchmark (LLM + `casper serve`) on v3/v4. |

---

## License

Casper is available under the [MIT License](LICENSE).
