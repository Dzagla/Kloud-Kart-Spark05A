#!/usr/bin/env python3
"""
Optimised single-machine promotion report (Stage E4: rejected alternative to Spark).

Streams Parquet files one at a time with PyArrow column projection, compact int/float
arrays, and vectorized NumPy/Pandas window aggregation so peak RAM stays well below 2 GB
even at 2.0x scale. Mirrors the cleaned promotion logic (era event_type mapping, +1h app
clock fix, status != cancelled/returned, deduplicated orders).
"""
import argparse
import glob
import os
import time

import numpy as np
import pandas as pd
import pyarrow.parquet as pq


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="/home/jovyan/data/history")
    ap.add_argument("--out", default="/home/jovyan/work/single_machine_report.csv")
    args = ap.parse_args()
    t0 = time.time()

    products = pd.read_parquet(
        os.path.join(args.data, "reference", "products.parquet"),
        columns=["product_id", "category"],
    )
    max_pid = int(products["product_id"].max()) + 1
    cats = sorted(products["category"].unique())
    cat_to_id = {c: i for i, c in enumerate(cats)}
    pid_to_cat = np.full(max_pid + 1, -1, dtype=np.int8)
    for pid, cat in zip(products["product_id"].to_numpy(), products["category"].to_numpy()):
        pid_to_cat[int(pid)] = cat_to_id[cat]

    promos = pd.read_csv(
        os.path.join(args.data, "reference", "promotions.csv"),
        parse_dates=["starts_at_local", "ends_at_local"],
    )
    n_promos = len(promos)
    p_start = promos["starts_at_local"].to_numpy(dtype="datetime64[s]").astype(np.int64)
    p_end = promos["ends_at_local"].to_numpy(dtype="datetime64[s]").astype(np.int64)
    p_cat = np.array([-1 if c == "ALL" else cat_to_id[c] for c in promos["category"]], dtype=np.int8)
    global_min_ts, global_max_ts = int(p_start.min()), int(p_end.max())

    views = np.zeros(n_promos, dtype=np.int64)
    carts = np.zeros(n_promos, dtype=np.int64)
    buys = np.zeros(n_promos, dtype=np.int64)

    # Stream clickstream files one at a time, projecting only 3 columns
    cs_files = sorted(glob.glob(os.path.join(args.data, "clickstream", "**", "*.parquet"), recursive=True))
    for f in cs_files:
        tbl = pq.read_table(f, columns=["event_ts", "event_type", "product_id"])
        ts_s = tbl["event_ts"].to_numpy(zero_copy_only=False).astype("datetime64[s]").astype(np.int64)
        in_any = (ts_s >= global_min_ts) & (ts_s < global_max_ts)
        if not in_any.any():
            continue
        ts_s = ts_s[in_any]
        et = tbl["event_type"].to_numpy(zero_copy_only=False)[in_any]
        pid = tbl["product_id"].to_pandas().to_numpy()[in_any]
        valid_pid = ~np.isnan(pid)
        ev_cat = np.full(len(ts_s), -2, dtype=np.int8)
        valid_idx = np.where(valid_pid)[0]
        pids_int = pid[valid_idx].astype(np.int32)
        in_bounds = (pids_int >= 0) & (pids_int <= max_pid)
        ev_cat[valid_idx[in_bounds]] = pid_to_cat[pids_int[in_bounds]]

        is_v = (et == "page_view") | (et == "view")
        is_c = (et == "cart_add") | (et == "add_to_cart")
        is_b = et == "purchase"

        for i in range(n_promos):
            m = (ts_s >= p_start[i]) & (ts_s < p_end[i])
            if p_cat[i] >= 0:
                m &= (ev_cat == p_cat[i])
            if m.any():
                views[i] += int((m & is_v).sum())
                carts[i] += int((m & is_c).sum())
                buys[i] += int((m & is_b).sum())

    # Stream orders files, project only needed columns, keep only rows inside promo windows, then dedupe
    od_files = sorted(glob.glob(os.path.join(args.data, "orders", "**", "*.parquet"), recursive=True))
    od_chunks = []
    t_fix_lo = np.datetime64("2025-03-01T01:00:00", "s").astype(np.int64)
    t_fix_hi = np.datetime64("2026-05-01T01:00:00", "s").astype(np.int64)
    for f in od_files:
        tbl = pq.read_table(
            f,
            columns=["order_id", "line_no", "product_id", "quantity", "unit_price_ghs",
                     "discount_ghs", "order_ts", "channel", "status", "exported_at"],
        )
        df = tbl.to_pandas()
        ts_s = df["order_ts"].to_numpy(dtype="datetime64[s]").astype(np.int64)
        fix_mask = (df["channel"].to_numpy() == "app") & (ts_s >= t_fix_lo) & (ts_s < t_fix_hi)
        ts_s = np.where(fix_mask, ts_s - 3600, ts_s)
        df["ts_s"] = ts_s
        # Keep only rows that could fall inside any promo window before deduping
        in_any = np.zeros(len(df), dtype=bool)
        for i in range(n_promos):
            in_any |= (ts_s >= p_start[i]) & (ts_s < p_end[i])
        if in_any.any():
            od_chunks.append(df.loc[in_any])

    od_all = pd.concat(od_chunks, ignore_index=True) if od_chunks else pd.DataFrame()
    if len(od_all):
        od_all = od_all.sort_values("exported_at", ascending=False).drop_duplicates(["order_id", "line_no"], keep="first")
        od_all = od_all[~od_all["status"].isin(["cancelled", "returned"])]
        o_ts = od_all["ts_s"].to_numpy()
        o_pid = od_all["product_id"].to_numpy(dtype=np.int32)
        o_cat = pid_to_cat[np.clip(o_pid, 0, max_pid)]
        o_rev = od_all["quantity"].to_numpy(dtype=np.float64) * od_all["unit_price_ghs"].astype(float).to_numpy() - od_all["discount_ghs"].astype(float).to_numpy()
        o_id = od_all["order_id"].to_numpy()
    else:
        o_ts = np.array([], dtype=np.int64)
        o_cat = np.array([], dtype=np.int8)
        o_rev = np.array([], dtype=np.float64)
        o_id = np.array([], dtype=object)

    rows = []
    for i, p in enumerate(promos.itertuples()):
        m = (o_ts >= p_start[i]) & (o_ts < p_end[i])
        if p_cat[i] >= 0:
            m &= (o_cat == p_cat[i])
        n_ord = int(pd.unique(o_id[m]).size) if m.any() else 0
        rev = round(float(o_rev[m].sum()), 2) if m.any() else 0.0
        v, c, b = int(views[i]), int(carts[i]), int(buys[i])
        rows.append({
            "promo_code": p.promo_code, "category": p.category,
            "starts_at": p.starts_at_local, "views": v, "cart_adds": c,
            "purchases": b, "orders": n_ord, "revenue_ghs": rev,
            "view_to_buy": round(b / v, 4) if v else None,
        })
    pd.DataFrame(rows).to_csv(args.out, index=False)
    print(f"single_machine wrote {len(rows)} promotions in {time.time() - t0:.1f}s")


if __name__ == "__main__":
    main()
