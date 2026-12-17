# Memo to Nana

**From:** Data Engineering Lead
**Date:** 2026-12-16
**Subject:** Promotion Performance, Infrastructure Sizing, and Finance Audit Reconciliation

## What I found

Across 74 promotions from October 2024 to September 2026, **Marketing's lift claim holds up strongly on net revenue**, while **Finance's concern about unadjusted numbers and timing errors was also real**:

- **Flash sales (72 events):** Generated **179,383 orders** and **415.30M GHS** in net revenue after discounts, versus **11,379.2 orders** and **16.29M GHS** on comparable ordinary days (**+399.01M GHS** incremental net revenue against **97.85M GHS** in discounts). Excluding our largest wholesale buyer (`100001`), ordinary retail customers still drove **+257.09M GHS** in incremental net revenue (`178,590` vs `11,316.2` comparable orders), with strong positive lift across all four categories (Appliances, Fashion, Groceries, Phones and Accessories).
- **Black Friday (2 events):** Generated **16,249 orders** (`+111.2%` in 2024; `+86.4%` in 2025) and **32.42M GHS** in net revenue versus **19.26M GHS** on comparable ordinary days (**+13.15M GHS** incremental net revenue against **6.72M GHS** in discounts; **+11.78M GHS** excluding wholesale).
- **Data fixes changed historical figures materially:** Raw records contained a `+1` hour mobile clock offset across `1.37M` order lines (March 2025–April 2026)—fixing it recovered `+46.6%` (`+116,464.01 GHS`) on a single November 2025 flash sale alone—plus `429,495` duplicate browsing events and `220,811` re-exported order lines where `31,012` lines updated from `pending` to final status.
- **Finance's corrections:** Of `1,891` submitted lines, `2` were duplicates, `5` (`1,236.00 GHS`) did not match any recorded order, and **`1,884` mobile lines were updated**, preserving `5,089,479` total order lines. Total recorded discounts rose from **`113,329,123.69 GHS`** to **`113,676,706.20 GHS`** (**`+347,582.51 GHS`**), reducing active net revenue from **`5,822,710,682.59 GHS`** to **`5,822,403,556.78 GHS`** (**`-307,125.81 GHS`** on non-cancelled orders). Locked before-and-after point-in-time audit records remain intact for Finance verification.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Clean, reconciled two-year sales and browsing history | Delivered | Full rebuild (`13.6 min`, `<20 min` target); zero unaccounted raw rows |
| Single-month selective reprocessing | Delivered | `~1.8 min` per month (`<3 min` target); untouched months unchanged |
| Corrected order ledger with audit trail | Delivered | `1,884` lines updated; permanent before/after audit records preserved |
| Promotion performance & comparable-day lift table | Delivered | `74` promotions evaluated against same-weekday non-promo baselines |
| Support for daily layout and correction reason tracking | Delivered | Added without rewriting historical monthly files |

## What I recommend

1. **Fund targeted Q1 Flash Sales rather than deep blanket discounting:** Flash sales delivered **`4.08×`** incremental net revenue per discount cedi spent, compared with **`1.96×`** for Black Friday.
2. **Do you need to pay for a cluster? No today; Yes at triple volume (`3×`).**
   - **Today (`1×`):** The existing promotion script crashed at `3%` of volume on a `2 GB` laptop only because it loaded every column of `9,257` raw files into memory simultaneously. Processing only needed columns finishes full `1×` history in `105.9 s` (`1.82 GiB` peak) on that same `2 GB` machine, and a single `4`-core / `6 GB` machine meets all rebuild targets (`13.6 min` full, `~1.8 min` monthly).
   - **At `3×` volume (flip point ~`1.5×–2.0×`):** Full two-year rebuilds extrapolate linearly from `1×` and `2×` runs to `~24–41` minutes on a single `4`-core / `6 GB` machine (missing the `20`-minute SLA), and duplicate removal approaches the `2 GB` memory limit. Plan cluster provisioning only when daily volume approaches **`1.5×–2.0×`** current traffic.
3. **Require Finance cost-of-goods data** before scaling deep-discount events (`40%` Appliances / Black Friday).

## What I could not stand behind

- **True profit and gross margin:** Exported data has prices and discounts but **zero product wholesale cost, delivery fee, or payment-fee data**. Positive net revenue lift after discount does not guarantee positive contribution margin.
- **Cannibalisation across weeks:** Comparable baselines use ordinary days `±4` weeks out, which measures lift inside the promotion hours—not whether shoppers held back regular-price purchases beforehand.
- **Five unmatched refund complaints (`1,236.00 GHS`):** Refer to order numbers absent from our order exports and remain pending Finance source verification.
