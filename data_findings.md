# Data findings — Kloud Kart

Evidence queries live in [work/01_diagnosis.ipynb](work/01_diagnosis.ipynb) (developed on `/home/jovyan/data/dev` and verified on the full 2.1 GB `/home/jovyan/data/history` export).

## Summary

Seven data issues distort promotion numbers if ingested naively; together they can simultaneously **erase 100% of post-cutover funnel metrics**, **double-count re-exported months**, and **drop ~47% of app orders out of two-hour flash-sale windows**. After schema normalization per era, deduplication by export recency, correcting the `+1h` app clock offset (`2025-03`–`2026-04`), and merging Finance's deduplicated discount fixes (`-347,582.51 GHS` net revenue impact across `1,884` app lines), every raw row reconciles `raw = curated + rejected`.

## Reconciliation

*(Verified end-to-end on live `lake.kk` tables via `spark-submit /home/jovyan/work/pipeline.py build`: `events` `107,923,388 = 107,493,310 + 430,078` and `order_lines` `5,310,290 = 5,089,479 + 220,811` in `818.3 s`.)*

| Stage | Rows | Delta | Reason |
|---|---:|---:|---|
| `clickstream` raw (`history`) | 107,923,388 | — | 35,338,244 legacy (`30` files) + 72,585,144 platform (`9,199` files) |
| `clickstream` out-of-range (`rejected`) | 583 | -583 | Outside `[2024-10-01, 2026-10-01)`: `113` in `2024-09`, `470` in `2026-10` |
| `clickstream` duplicates (`rejected`) | 429,495 | -429,495 | Re-sent days (`2026-02-10`..`12` resent into `2026-02-16`), 0 cross-month |
| `clickstream` expected `curated` | 107,493,310 | — | `107,923,388 = 107,493,310 + 430,078` |
| `orders` raw (`history`) | 5,310,290 | — | 25 monthly `export_date=*` files (9 legacy `int64`, 16 platform `string`) |
| `orders` duplicates (`rejected`) | 220,811 | -220,811 | Re-exported `2025-11` (`export_date=2026-01-05`), `31,012` status updates |
| `orders` expected `curated` | 5,089,479 | — | `5,310,290 = 5,089,479 + 220,811` (all within `[2024-10-01, 2026-10-01)`) |
| `finance_corrections.csv` raw | 1,891 | — | Finance adjustment list (`2026-09-18`) |
| `finance_corrections.csv` duplicates | 2 | -2 | Exact duplicate rows (`KK-2978437` line 1, `KK-2978815` line 1) |
| `finance_corrections.csv` unmatched | 5 | -5 | Order IDs (`KK-91950602`..`KK-97820888`) absent from `orders` (`left_anti`) |
| `finance_corrections.csv` merged | 1,884 | — | `1,693` delivered, `116` cancelled, `75` returned (`+347,582.51 GHS` discount) |

## Findings, ranked by risk

Ranked by **distortion to Nana's promotion metrics** (conversion funnel, orders, and net revenue inside 2-hour promo windows), not raw row count alone.

### F-01: Post-cutover clickstream vocabulary, unit & schema break — Severity: Critical

- **What it is:** Starting `2025-07-14`, `clickstream` switched from `year=/month=` (`price_ghs: double`, `page_view`, `cart_add`, no `app_version`) to `ingest_date=` (`price_pesewas: int64`, `view`, `add_to_cart`, `app_version: string`, plus `22,725,749` guest `customer_id = 0` vs. legacy `NULL`).
- **How I detected it:** PyArrow footer inspection (`B2`) and `groupBy("src_format", "event_type")` (`B3`) in `work/01_diagnosis.ipynb`; reading `analyst_promo_report.py` lines 68–69 (`B8`).
- **Scale:** `72,585,144` platform rows (`9,199` small files, median `33.7 KB`), including `22,725,749` `customer_id = 0` rows.
- **Effect on the client's number:** Completely blinds funnel metrics for all promotions after `2025-07-14`. On `FS2511A`, Adwoa's script reports **0 views and 0 cart adds** instead of **`63,539` views and `8,615` cart adds** (making `view_to_buy` undefined/`None`), and treating `price_pesewas` as GHS would inflate displayed prices `100×`.
- **What I did about it:** **Repair** at ingest: read legacy and platform eras with separate explicit `StructType`s, map `view -> page_view` and `add_to_cart -> cart_add`, convert `price_pesewas / 100.0` to `Decimal(12, 2)`, and map `customer_id = 0` to `NULL` (`unionByName`).
- **Residual risk:** Future exports with renamed/typed columns are guarded by per-era `check_drift()` and post-read null-rate checks.

### F-02: `+1 hour` clock offset on `app` orders (`2025-03-01` to `2026-04-30`) — Severity: Critical

- **What it is:** Every `channel = 'app'` order placed between `2025-03-01 00:00` and `2026-04-30 23:59` UTC has `order_ts` recorded `+1 hour` ahead (`[2025-03-01 01:00, 2026-05-01 01:00)`), matching UTC+1 instead of Ghana UTC+0.
- **How I detected it:** Cross-checking `purchase` `event_ts` vs. `order_ts` by month and `channel`/`device` (`B6`), and joining `promo_code` orders against `[starts_at_local, ends_at_local)` (`B7`).
- **Scale:** `1,260,317` distinct app orders (`1,369,211` order lines); `39,189` promo-coded app lines fell past `ends_at_local` (`after_start=true, before_end=false`).
- **Effect on the client's number:** Because flash sales last only 2 hours, roughly half of all `app` promo orders over 14 months drop out of the promo window. On `FS2511A`, fixing this adds **`+472` orders (`1,828 -> 2,300`) and `+116,464.01 GHS` (`250,057.79 -> 366,521.80 GHS`, `+46.6%`)**.
- **What I did about it:** **Repair** `order_ts` (`- INTERVAL 1 HOUR`) when `channel == 'app'` and `order_ts` is in `[2025-03-01 01:00:00, 2026-05-01 01:00:00)`.
- **Residual risk:** Confirmed `1` boundary order (`KK-3180031`, `order_ts = 2026-05-01 00:00:19`, `event_ts = 2026-04-30 23:59:38`, `diff = -41s`) was genuinely placed after `2026-05-01 00:00` and is correctly excluded by the `01:00:00` upper bound.

### F-03: Re-exported / re-sent duplicate rows with stale order statuses — Severity: High

- **What it is:** `orders` (`export_date=2026-01-05`) re-exported `2025-11` alongside `2025-12-02`, creating exact key duplicates where `31,012` lines transitioned from `pending` to `delivered`/`returned`/`cancelled`. `clickstream` re-sent `2026-02-10`–`12` into `2026-02-16` (`part-*-resend.parquet`).
- **How I detected it:** `groupBy` key checks with `countDistinct(status)` and `countDistinct(month)` (`B4`). Cross-month duplicates: `0` for both sources.
- **Scale:** `220,811` extra `orders` rows (`31,012` with differing `status`); `429,495` extra `clickstream` rows.
- **Effect on the client's number:** Doubles every metric in `2025-11` (including Black Friday and `FS2511A`, inflating `FS2511A` revenue from `250,057.79` to **`500,115.58 GHS`, `+100%`**) and inflates Feb 2026 clickstream counts. Deduping by `order_ts` (which is identical on both copies) would randomly keep stale `pending` rows.
- **What I did about it:** **Reject** (`_reject_reason = 'duplicate'`): keep `rn = 1` partitioned by `(order_id, line_no)` ordered by `exported_at DESC, file_path DESC` for orders, and partitioned by `event_id` ordered by `file_path DESC` for clickstream.
- **Residual risk:** None within existing exports (`0` cross-month duplicates); future re-exports spanning months would require expanding `month` read scope.

### F-04: Unapplied & awkward Finance discount corrections — Severity: High

- **What it is:** `1,884` `app` order lines in the bug window used a `promo_code` (`FS...`) with `discount_ghs = 0.00`. Finance provided `finance_corrections.csv` (`1,891` rows), which includes `2` exact duplicate rows and `5` unmatched order IDs (`KK-91950602`..`KK-97820888`, `customer complaint refund`).
- **How I detected it:** Left anti join against deduplicated orders and `groupBy("order_id", "line_no")` on corrections (`H2`/`B7`).
- **Scale:** `1,891` rows total (`2` duplicates, `5` unmatched, `1,884` matched: `1,693` delivered, `116` cancelled, `75` returned).
- **Effect on the client's number:** Without corrections, `app` promo discounts are understated by **`347,582.51 GHS`** (overstating net revenue on those lines by that amount); naive `MERGE` fails on the `2` duplicate keys.
- **What I did about it:** Deduplicate `finance_corrections.csv` before `MERGE INTO` (`1,884` valid targets), skip/log the `5` unmatched rows, and tag `pre_corrections` / `post_corrections` snapshots for auditability.
- **Residual risk:** `5` complaint-refund rows (`1,236.00 GHS` total) cannot be linked to any exported order line without Finance's source mapping.

### F-05: Returned orders & status filtering in analyst baseline — Severity: Medium

- **What it is:** `analyst_promo_report.py` filters only `status != 'cancelled'`, counting both `returned` (`~3.7%` of lines) and `pending` orders as realized promo revenue.
- **How I detected it:** `groupBy("src_format", "channel", "status")` (`B3`) and ablation on `FS2511A` (`B9`).
- **Scale:** On `FS2511A`, excluding `returned` shifts orders from `2,300` to `2,212` (`-88` orders) and revenue from `366,521.80` to `355,507.92 GHS` (`-11,013.88 GHS`, `-3.0%`).
- **Effect on the client's number:** Including `returned` overstates net realized promotion revenue.
- **What I did about it:** Keep all valid order statuses in curated `lake.kk.order_lines` (preserving `status` for Finance/Ops), and exclude both `cancelled` and `returned` in `promo_performance` net revenue (documented in ADR 003 / memo).
- **Residual risk:** `pending` orders (~10% of lines) are included unless excluded; `export_date` lag means recent months' `pending` counts reflect status at export time.

### F-06: Order `customer_id` physical type & format change — Severity: Medium

- **What it is:** Starting `export_date=2025-08-02`, `orders.customer_id` changed from `int64` (`100001`) to zero-padded `string` (`C0100001`).
- **How I detected it:** Parquet footer comparison (`B2`) and top-customer check (`B7`).
- **Scale:** `9` legacy files (`int64`) vs. `16` platform files (`string`).
- **Effect on the client's number:** Reading all of `orders/` with one Parquet schema throws a physical type mismatch error; not normalizing `C0...` splits repeat customers and the reseller (`100001` vs. `C0100001`) into two identities.
- **What I did about it:** **Repair**: read pre-`2025-08-02` and post-`2025-08-02` with separate explicit `StructType`s, strip leading `C0*` and cast to `LongType` (matching `clickstream.customer_id`).
- **Residual risk:** Assumes all platform `customer_id` strings follow `C` + digits.

### F-07: Out-of-boundary clickstream events (`2024-09` and `2026-10`) — Severity: Low

- **What it is:** `113` legacy events fall in `2024-09` (`year=2024/month=09`) and `470` platform events fall in `2026-10-01` (`ingest_date=2026-10-01`), outside `[2024-10-01, 2026-10-01)`.
- **How I detected it:** Out-of-range timestamp filter (`B5`).
- **Scale:** `583` rows out of `107,923,388` (`0.0005%`).
- **Effect on the client's number:** Negligible on promo windows, but breaks `raw = curated + rejected` reconciliation if filtered out silently.
- **What I did about it:** **Reject** (`_reject_reason = 'out_of_range_ts'`) into `lake.kk.rejects` so every raw row is accounted for.
- **Residual risk:** None.

### Also note: Export lag for single-month reprocessing (`month YYYY-MM`)

- Legacy `clickstream` (`year=/month=`) contains up to ~1 month of late-arriving events from the prior month; platform `clickstream` (`ingest_date=`) has `0–7 days` lag; `orders` (`export_date=`) exports month `M` on the 2nd of month `M+1` (plus re-exports like `2026-01-05`).
- Therefore `build_source` must read the full era globs (or a generous folder range covering `M` through `M+1` / re-exports) before filtering by normalized `ts` for `[start, end)`.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| `11,637` order lines with `unit_price_ghs = 0.00` | Zero unit price looks like missing/corrupt pricing | Every single one has `promo_code = 'FREEGIFT'`, `quantity = 1`, `discount_ghs = 0.00` (legitimate free-gift promo lines) |
| Customer `100001` / `C0100001` (`35,637` lines, `2.25B GHS`) | Single customer accounts for `11,849` orders and huge quantities (`170–200` units/line) | Legitimate wholesale/reseller account across both eras (`delivered` orders, valid products/prices); causes task skew ([ADR-004](decisions/ADR-004-uneven-work.md)), not bad data |
| Best-selling SKUs (`10846` = `13.48%` of events; `10043` = `10.84%`) | `product_id = 10846` (`14.49M` events, `734,770` order lines, `210.32M GHS`) & `10043` (`11.65M` events) dominate traffic | Genuine runaway best-selling items (`Ankara House Accessorie N231` and `Samsung Smartphone Q52`); handled as skew via `F.broadcast(products)` and AQE ([ADR-004](decisions/ADR-004-uneven-work.md)), not corrupt exports |
| Black Friday / Nov–Dec order spikes (`2025-11-28`: `17,989` lines/day) | Daily volume jumps sharply above normal ~4,000 orders/day | Real seasonal Black Friday and holiday traffic |
| `135,519` (`dev`) / `search` events with `product_id = NULL` | Missing product foreign key in clickstream | `100%` of `search` events have `product_id = NULL` by design (search queries aren't tied to one product) |
| `11.05M` legacy & `22.73M` platform events without logged-in customer | `NULL` (legacy) or `0` (platform) `customer_id` | Anonymous/guest storefront browsing (`0` on `purchase` events); normalized `0 -> NULL` |
| Missing events on `2025-07-12`–`2025-07-13` (and orders on `2025-07-13`) | Sudden 0-row gap across 2 calendar days | Planned cutover weekend downtime between legacy storefront and new platform (`2025-07-14`) |

## Could not verify

- **True product cost / gross margin:** No cost-of-goods-sold (COGS) table exists, so net revenue after discount can be proven, but Finance's profit claim ("discounts cost more than they bring in") cannot be verified from net revenue alone.
- **Unmatched Finance corrections (`5` rows, `1,236.00 GHS`):** `KK-91950602`..`KK-97820888` do not exist in any `orders` export; cannot verify whether they are typos, legacy pre-Oct-2024 orders, or unexported manual orders without Finance confirmation.
- **Final status of `pending` orders near `2026-09-30`:** Later status transitions (`delivered` vs `returned`/`cancelled`) after `export_date=2026-10-02` have not been exported yet.
