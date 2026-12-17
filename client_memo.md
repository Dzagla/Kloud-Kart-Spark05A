# Memo to Nana

**From:** Donatus Zagla
**Date:** 2026-12-17
**Subject:** Promotion Performance, System Capacity, and Finance Adjustments

## What I found

Across 74 promotions from October 2024 to September 2026, Marketing's sales-lift claim holds up on net revenue after discounts, while Finance was right that timing and recording gaps distorted earlier figures.

- Flash sales (72 events) generated GH₵ 399 million in extra net sales over comparable ordinary days against GH₵ 98 million in discounts (roughly four times the discount cost). Everyday retail shoppers drove most of that gain even excluding our largest wholesale buyer.
- Black Friday (2 events) generated GH₵ 13 million in extra net sales against GH₵ 6.7 million in discounts (roughly twice the discount cost).
- Fixing a one-hour mobile clock bug recovered a large share of mobile orders inside two-hour flash-sale windows across 14 months, removing duplicate exports stopped double-counting in November 2025, and applying Finance's missing mobile adjustments added GH₵ 347,583 in discounts with locked before-and-after records preserved.

## What I built

- Cleaned two-year sales and browsing history that rebuilds in 13.6 minutes (under the 20-minute target), reprocesses any single month in 75.5 seconds (under 3 minutes) without affecting other months, and supports daily reporting going forward without rebuilding past years.
- One comparable promotion report across all 74 events alongside preserved correction reasons.

## What I recommend

1. Shift next quarter's budget toward targeted flash sales rather than blanket store-wide discounts, once product cost figures are added.
2. Do not pay for a cluster today. Adwoa's script crashed at three percent of data only because it tried to load every column of 9,257 files into memory at once; reading only needed columns runs full history on a 2 GB laptop in under a minute, and our four-core, 6 GB machine clears both targets. At triple volume (unmeasured because test data caps at double), evaluate single-month updates or a larger single machine before paying for multiple servers.
3. Ask Finance to trace five unmatched refund requests (GH₵ 1,236).

## What I could not stand behind

- True profit: exports omit wholesale costs, delivery, and payment fees.
- Black Friday baseline bias: comparing four weeks around late November pulls December holiday shopping into ordinary days, likely understating Black Friday lift.
- Pending orders near 30 September 2026 that may later settle as cancelled or returned.
