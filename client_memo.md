# Memo to Nana

**From:** Data Engineering Lead
**Date:** 2026-12-17
**Subject:** Promotion Performance, System Capacity, and Finance Audit Reconciliation

## What I found

Across 74 promotions from October 2024 to September 2026, **Marketing's sales-lift claim is supported by net revenue after discounts**, while **Finance was right that unadjusted numbers and timing errors skewed earlier figures**:

- **Flash sales (72 events):** Drove **179,383 orders** and **415.30M GHS** in net revenue after discounts, versus **11,379 orders** and **16.29M GHS** on comparable ordinary days (**+399.01M GHS** extra net revenue against **97.85M GHS** in discounts—about **4.08 GHS** gained per **1 GHS** discounted). Excluding our single largest wholesale buyer, retail shoppers still generated **+257.09M GHS** in extra net revenue across all four categories.
- **Black Friday (2 events):** Drove **16,249 orders** (`+111%` in 2024; `+86%` in 2025) and **32.42M GHS** in net revenue versus **19.26M GHS** on comparable ordinary days (**+13.15M GHS** extra net revenue against **6.72M GHS** in discounts—about **1.96 GHS** gained per **1 GHS** discounted).
- **Hidden data errors fixed:** A 1-hour mobile clock offset shifted `1.37M` order lines out of two-hour windows (recovering `+47%` of revenue on one November flash sale alone). Cleaning `429,495` duplicate browsing events and `220,811` re-exported order lines removed double-counting and updated `31,012` stale order statuses.
- **Finance's corrections:** Of `1,891` adjustment rows, `2` were duplicates, `5` (`1,236.00 GHS`) matched no recorded order, and **`1,884` mobile lines were updated** (`5,089,479` total lines unchanged). Recorded discounts increased by **`+347,582.51 GHS`** (`113,329,123.69` to `113,676,706.20 GHS`), lowering active net revenue by **`307,125.81 GHS`** (`5,822,710,682.59` to `5,822,403,556.78 GHS`), with locked before-and-after snapshots saved for auditors.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Clean, reconciled two-year sales and browsing history | Delivered | Rebuilt end to end in `13.6 min` (`<20 min` target); zero missing raw rows |
| Single-month reprocessing | Delivered | `75.5 s` tuned run (`1.3 min`, `<3 min` target); untouched months stay intact |
| Corrected order ledger with audit trail | Delivered | `1,884` lines updated; permanent before/after snapshots kept |
| Promotion lift comparison table | Delivered | `74` events measured against same-weekday non-promo windows |
| Daily reporting layout and correction reason field | Delivered | Added to live tables without rewriting two years of history |

## What I recommend

1. **Prioritise targeted Flash Sales over blanket store-wide discounts** (`4.08×` vs `1.96×` incremental net return per GHS discounted) while adding product cost tracking before committing deeper budgets.
2. **Do you need to pay for a cluster? No today; unmeasured at triple volume (`3×`).**
   - **Today (`1×`):** Adwoa's old script crashed at `3%` of data because it loaded all columns of `9,257` files into memory at once—not because one machine is too small. Streamlining column reads lets the same `2 GB` laptop finish `1×` (`52.5 s` archived; `105.9 s` initial) and `2×` (`98.1 s` archived; `137.4 s` initial), and a single `4`-core / `6 GB` machine rebuilds the full two-year warehouse in `13.6 min` (`<20 min`).
   - **At `3×` volume:** Our data generator stops at `2×`, so `3×` was not directly measured. Before renting a multi-machine cluster, two cheaper steps remain open: updating only one month at a time (whose work stays tied to monthly volume rather than two-year totals) or stepping up to one larger machine if full historical rebuilds later exceed `20 min`.
3. **Send the 5 unmatched refund rows (`1,236.00 GHS`) back to Finance** to trace their original order numbers.

## What I could not stand behind

- **Profit or margin:** Exports contain prices and discounts only—no wholesale product costs, shipping, or payment fees—so Finance's profitability concern cannot be verified from revenue alone.
- **Black Friday baseline bias:** Comparing late-November Black Friday (`±4` weeks) pulls December holiday shopping into the "ordinary day" baseline, likely understating Black Friday's true lift.
- **Recent `pending` orders (`~2026-09-30`):** Orders still `pending` at the final export cut (`2026-10-02`) may later be delivered, cancelled, or returned.
