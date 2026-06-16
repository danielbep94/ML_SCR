#!/usr/bin/env python3
"""
explore.py - Interactive data explorer for the ML Mexico vehicle master catalog.
Usage: python explore.py [--mode MODE] [--brand BRAND] [--state STATE]
                         [--condition CONDITION] [--min-price N] [--max-price N]
                         [--min-year N] [--max-year N] [--top N]
"""
import argparse
import sys
from pathlib import Path

import numpy as np
import pandas as pd

MASTER = Path("data/silver/master_catalog.parquet")

IS_TTY = sys.stdout.isatty()
def _c(code, text):
    return f"\033[{code}m{text}\033[0m" if IS_TTY else text
BOLD    = lambda t: _c("1", t)
DIM     = lambda t: _c("2", t)
CYAN    = lambda t: _c("96", t)
GREEN   = lambda t: _c("92", t)
YELLOW  = lambda t: _c("93", t)
RED     = lambda t: _c("91", t)

def header(title, emoji=""):
    bar = "\u2500" * 72
    print(); print(CYAN(bar)); print(BOLD(f"  {emoji}  {title}")); print(CYAN(bar))

def section(title, emoji=""):
    print(); print(BOLD(YELLOW(f"  {emoji}  {title}"))); print(DIM("  " + "\u2500" * 66))

def fmt_price(n):
    return "N/A" if pd.isna(n) else f"${n:,.0f}"

def fmt_pct(n, total):
    return "  0.0%" if total == 0 else f"{n/total*100:5.1f}%"

def bar_chart(value, max_val, width=20):
    filled = int(round(value / max_val * width)) if max_val > 0 else 0
    return "\u2588" * filled + "\u2591" * (width - filled)

def print_df(df, max_rows=40):
    if df.empty:
        print(DIM("    (no data)")); return
    lines = df.head(max_rows).to_string(index=True).split("\n")
    for i, line in enumerate(lines):
        print("  " + (BOLD(line) if i == 0 else line))
    if len(df) > max_rows:
        print(DIM(f"  ... {len(df) - max_rows} more rows not shown"))

def load_data():
    if not MASTER.exists():
        print(RED("\u2717  master_catalog.parquet not found!"))
        print(f"\n  Expected location: {BOLD(str(MASTER))}")
        print(f"\n  Run the pipeline first:\n{GREEN('    python main.py')}\n")
        sys.exit(1)
    df = pd.read_parquet(MASTER)
    for col in ("marca", "modelo", "condicion", "combustible", "transmision", "ubicacion"):
        if col in df.columns:
            df[col] = df[col].astype(str).str.strip()
    if "estado" not in df.columns and "ubicacion" in df.columns:
        df["estado"] = df["ubicacion"].str.split(",").str[-1].str.strip()
    return df

def apply_filters(df, args):
    original = len(df)
    if args.brand:
        df = df[df["marca"].str.upper().str.contains(args.brand.upper(), na=False)]
    if args.state:
        df = df[df["estado"].str.upper().str.contains(args.state.upper(), na=False)]
    if args.condition:
        df = df[df["condicion"].str.upper().str.contains(args.condition.upper(), na=False)]
    if args.min_price is not None:
        df = df[df["precio"] >= args.min_price]
    if args.max_price is not None:
        df = df[df["precio"] <= args.max_price]
    if args.min_year is not None:
        df = df[df["\u00e1\u00f1o"] >= args.min_year]
    if args.max_year is not None:
        df = df[df["\u00e1\u00f1o"] <= args.max_year]
    if len(df) < original:
        print(DIM(f"  Filters applied: {len(df):,} / {original:,} listings match"))
    return df

# =====================================================================
# MODE: summary
# =====================================================================
def mode_summary(df, args):
    top_n = args.top
    header("Dataset Summary - ML Mexico Vehicle Catalog", "[S]")
    section("Overview", "[i]")
    print(f"  {'Rows':<22} {len(df):>10,}")
    print(f"  {'Columns':<22} {df.shape[1]:>10,}")
    if "scraped_at" in df.columns:
        dates = pd.to_datetime(df["scraped_at"], errors="coerce").dropna()
        if not dates.empty:
            print(f"  {'Earliest scraped':<22} {dates.min().strftime('%Y-%m-%d %H:%M'):>20}")
            print(f"  {'Latest scraped':<22} {dates.max().strftime('%Y-%m-%d %H:%M'):>20}")
    if "run_date" in df.columns:
        print(f"  {'Scrape runs':<22} {df['run_date'].nunique():>10,}")
    section("Column Fill Rates", "[%]")
    key_cols = ["precio", "a\u00f1o", "kilometraje", "condicion", "combustible", "transmision", "ubicacion", "marca", "modelo"]
    for col in key_cols:
        if col not in df.columns: continue
        n_filled = df[col].notna().sum()
        if df[col].dtype == object:
            n_filled = (df[col].notna() & (df[col] != "nan") & (df[col] != "")).sum()
        pct = n_filled / len(df) * 100 if len(df) > 0 else 0
        print(f"  {col:<14}  {bar_chart(pct, 100, width=16)}  {pct:5.1f}%  ({n_filled:,}/{len(df):,})")
    section("Price Statistics (MXN)", "[$]")
    prices = df["precio"].dropna()
    if not prices.empty:
        for k, v in [("Min", prices.min()), ("25th %", prices.quantile(0.25)),
                     ("Median", prices.median()), ("Mean", prices.mean()),
                     ("75th %", prices.quantile(0.75)), ("Max", prices.max()), ("Std Dev", prices.std())]:
            print(f"  {k:<12}  {fmt_price(v):>15}")
    section("Condition Split", "[C]")
    if "condicion" in df.columns:
        cc = df["condicion"].replace("nan", np.nan).dropna().value_counts()
        tc = cc.sum()
        for cond, cnt in cc.items():
            med_p = df[df["condicion"] == cond]["precio"].median()
            print(f"  {cond:<10}  {bar_chart(cnt,tc,width=18)}  {fmt_pct(cnt,tc)}  {cnt:>5,} listings  median {fmt_price(med_p)}")
    section(f"Top {top_n} Brands", "[B]")
    if "marca" in df.columns:
        bc = df["marca"].replace("nan", np.nan).dropna().value_counts().head(top_n)
        max_cnt = bc.max()
        for brand, cnt in bc.items():
            med_p = df[df["marca"] == brand]["precio"].median()
            print(f"  {brand:<14}  {bar_chart(cnt,max_cnt,width=18)}  {fmt_pct(cnt,len(df))}  {cnt:>5,} listings  median {fmt_price(med_p)}")
    section(f"Top {top_n} States", "[G]")
    if "estado" in df.columns:
        sc = df["estado"].replace("nan", np.nan).dropna().value_counts().head(top_n)
        max_cnt = sc.max()
        for state, cnt in sc.items():
            print(f"  {state:<26}  {bar_chart(cnt,max_cnt,width=18)}  {fmt_pct(cnt,len(df))}  {cnt:>5,} listings")
    print()

# =====================================================================
# MODE: brands
# =====================================================================
def mode_brands(df, args):
    top_n = args.top
    header("Brand Analysis", "[B]")
    if "marca" not in df.columns:
        print(RED("  Column 'marca' not found.")); return
    brands = df["marca"].replace("nan", np.nan)
    section("Brand Market Share", "[%]")
    bc = brands.dropna().value_counts().head(top_n)
    total = brands.dropna().count()
    max_cnt = bc.max()
    print(f"  {'Brand':<16}  {'Share':>7}  {'Count':>6}  Bar")
    print(DIM("  " + "\u2500" * 60))
    for brand, cnt in bc.items():
        print(f"  {brand:<16}  {fmt_pct(cnt,total)}  {cnt:>6,}  {bar_chart(cnt,max_cnt,width=22)}")
    section("Price Statistics by Brand (MXN)", "[$]")
    bp = (df[df["marca"].replace("nan",np.nan).notna()]
          .groupby("marca")["precio"]
          .agg(count="count", median="median", mean="mean", min="min", max="max", std="std")
          .sort_values("count", ascending=False).head(top_n))
    bpf = bp.copy()
    for col in ("median","mean","min","max","std"):
        bpf[col] = bp[col].apply(fmt_price)
    bpf.columns = ["Count","Median","Mean","Min","Max","Std"]
    print_df(bpf)
    section(f"Top Models per Brand (top {min(top_n,5)} brands)", "[M]")
    for brand in bc.index.tolist()[:min(top_n,5)]:
        b_df = df[df["marca"] == brand]
        mc = b_df["modelo"].replace("nan",np.nan).dropna().value_counts().head(5)
        print(f"\n  {BOLD(brand)}  ({len(b_df):,} listings)")
        for model, cnt in mc.items():
            med_p = b_df[b_df["modelo"]==model]["precio"].median()
            print(f"    {model:<28}  {cnt:>4,} listings  median {fmt_price(med_p)}")
    print()

# =====================================================================
# MODE: prices
# =====================================================================
def mode_prices(df, args):
    top_n = args.top
    header("Price Analysis", "[$]")
    prices = df["precio"].dropna()
    if prices.empty:
        print(RED("  No price data available.")); return
    section("Price Distribution (MXN)", "[~]")
    buckets = [0,100000,200000,300000,500000,750000,1000000,1500000,2000000,float("inf")]
    labels = ["<100k","100k-200k","200k-300k","300k-500k","500k-750k","750k-1M","1M-1.5M","1.5M-2M",">2M"]
    total = len(prices)
    counts = [((prices>=buckets[i])&(prices<buckets[i+1])).sum() for i in range(len(labels))]
    max_in = max(counts)
    for label, cnt in zip(labels, counts):
        print(f"  {label:<14}  {bar_chart(cnt,max_in,width=24)}  {fmt_pct(cnt,total)}  {cnt:>5,}")
    dcols = [c for c in ["marca","modelo","a\u00f1o","condicion","kilometraje","precio","estado","url"] if c in df.columns]
    section(f"Cheapest {top_n} Listings", "[v]")
    ch = df[df["precio"].notna()].sort_values("precio").head(top_n)[dcols].copy()
    ch["precio"] = ch["precio"].apply(fmt_price)
    if "kilometraje" in ch.columns:
        ch["kilometraje"] = ch["kilometraje"].apply(lambda x: f"{x:,.0f} km" if pd.notna(x) else "N/A")
    print_df(ch)
    section(f"Most Expensive {top_n} Listings", "[^]")
    ex = df[df["precio"].notna()].sort_values("precio",ascending=False).head(top_n)[dcols].copy()
    ex["precio"] = ex["precio"].apply(fmt_price)
    if "kilometraje" in ex.columns:
        ex["kilometraje"] = ex["kilometraje"].apply(lambda x: f"{x:,.0f} km" if pd.notna(x) else "N/A")
    print_df(ex)
    section(f"Median Price by Brand (Top {top_n})", "[B]")
    bm = df.groupby("marca")["precio"].agg(count="count",median="median").sort_values("median",ascending=False).head(top_n)
    max_med = bm["median"].max()
    for brand, row in bm.iterrows():
        print(f"  {brand:<16}  {bar_chart(row['median'],max_med,width=20)}  {fmt_price(row['median']):>14}  ({int(row['count']):,} listings)")
    section("Price by Condition", "[C]")
    if "condicion" in df.columns:
        cp = df[df["condicion"].replace("nan",np.nan).notna()].groupby("condicion")["precio"].agg(count="count",min="min",median="median",mean="mean",max="max")
        cf = cp.copy()
        for col in ("min","median","mean","max"): cf[col] = cp[col].apply(fmt_price)
        print_df(cf)
    print()

# =====================================================================
# MODE: geo
# =====================================================================
def mode_geo(df, args):
    top_n = args.top
    header("Geographic Analysis", "[G]")
    if "estado" not in df.columns:
        print(RED("  Column 'estado' not found.")); return
    section(f"Listings by State (Top {top_n})", "[M]")
    sc = df["estado"].replace("nan",np.nan).dropna().value_counts().head(top_n)
    max_cnt = sc.max()
    for state, cnt in sc.items():
        print(f"  {state:<26}  {bar_chart(cnt,max_cnt,width=22)}  {fmt_pct(cnt,len(df))}  {cnt:>5,}")
    section(f"Price Statistics by State (Top {top_n} by count)", "[$]")
    top_states = sc.index.tolist()
    sp = df[df["estado"].isin(top_states)].groupby("estado")["precio"].agg(count="count",median="median",mean="mean",min="min",max="max").reindex(top_states)
    spf = sp.copy()
    for col in ("median","mean","min","max"): spf[col] = sp[col].apply(fmt_price)
    spf.columns = ["Count","Median","Mean","Min","Max"]
    print_df(spf)
    if "condicion" in df.columns:
        section(f"Condition Split by State (Top {min(top_n,8)})", "[C]")
        ts = top_states[:min(top_n,8)]
        cs = (df[df["estado"].isin(ts) & df["condicion"].replace("nan",np.nan).notna()]
              .groupby(["estado","condicion"]).size().unstack(fill_value=0).reindex(ts))
        print_df(cs)
    print()

# =====================================================================
# MODE: timeline
# =====================================================================
def mode_timeline(df, args):
    header("Timeline & Run History", "[T]")
    if "run_date" in df.columns:
        section("Scrape Run History", "[R]")
        runs = (df.groupby("run_date").agg(listings=("listing_id","count"),avg_price=("precio","mean"))
                .reset_index().sort_values("run_date"))
        runs["avg_price"] = runs["avg_price"].apply(fmt_price)
        print_df(runs)
    if "first_seen" in df.columns:
        section("New Listings per Run (by first_seen)", "[*]")
        npr = df.groupby("first_seen").size().reset_index(name="new_listings").sort_values("first_seen")
        max_new = npr["new_listings"].max()
        for _, row in npr.iterrows():
            print(f"  {str(row['first_seen']):<14}  {bar_chart(row['new_listings'],max_new,width=20)}  {row['new_listings']:>5,} new listings")
    if "days_on_market" in df.columns:
        section("Days on Market Distribution", "[D]")
        dom = df["days_on_market"].dropna()
        if not dom.empty:
            for k, v in [("Min",dom.min()),("25th %",dom.quantile(0.25)),("Median",dom.median()),("75th %",dom.quantile(0.75)),("Max",dom.max())]:
                print(f"  {k:<14}  {v:.0f} days")
            section("Days on Market Buckets", "[~]")
            buckets = [0,1,3,7,14,30,60,float("inf")]
            labels = ["0d","1-2d","3-6d","7-13d","14-29d","30-59d","60d+"]
            counts = [((dom>=buckets[i])&(dom<buckets[i+1])).sum() for i in range(len(labels))]
            max_cnt = max(counts) if counts else 1
            for label, cnt in zip(labels, counts):
                print(f"  {label:<8}  {bar_chart(cnt,max_cnt,width=24)}  {fmt_pct(cnt,len(dom))}  {cnt:>5,}")
    print()

# =====================================================================
# MODE: search
# =====================================================================
def mode_search(df, args):
    header("Search Results", "[?]")
    dcols = [c for c in ["marca","modelo","a\u00f1o","condicion","kilometraje","precio","combustible","transmision","estado","url"] if c in df.columns]
    result = df[dcols].copy()
    result["precio"] = result["precio"].apply(fmt_price)
    if "kilometraje" in result.columns:
        result["kilometraje"] = result["kilometraje"].apply(lambda x: f"{x:,.0f}" if pd.notna(x) else "N/A")
    section(f"Matching Listings  ({len(df):,} results)", "[L]")
    print_df(result, max_rows=args.top*2)
    if not df.empty:
        section("Price Summary of Results", "[$]")
        prices = df["precio"].dropna()
        if not prices.empty:
            print(f"  {'Count':<12}  {len(prices):>8,}")
            for k, v in [("Min",prices.min()),("Median",prices.median()),("Mean",prices.mean()),("Max",prices.max())]:
                print(f"  {k:<12}  {fmt_price(v):>14}")
    print()

# =====================================================================
# MODE: new
# =====================================================================
def mode_new(df, args):
    header("New Arrivals - Most Recent Run", "[N]")
    if "first_seen" not in df.columns:
        print(RED("  Column 'first_seen' not found.")); return
    most_recent = df["first_seen"].max()
    new_df = df[df["first_seen"] == most_recent].copy()
    print(f"  Most recent run: {BOLD(str(most_recent))}")
    print(f"  New listings:    {BOLD(str(len(new_df)))}")
    if new_df.empty:
        print(DIM("  No new listings found.")); return
    section("New Arrivals by Brand", "[B]")
    if "marca" in new_df.columns:
        bn = new_df["marca"].replace("nan",np.nan).dropna().value_counts()
        max_cnt = bn.max()
        for brand, cnt in bn.items():
            med_p = new_df[new_df["marca"]==brand]["precio"].median()
            print(f"  {brand:<16}  {bar_chart(cnt,max_cnt,width=18)}  {cnt:>4,}  median {fmt_price(med_p)}")
    dcols = [c for c in ["marca","modelo","a\u00f1o","condicion","kilometraje","precio","estado","url"] if c in new_df.columns]
    section(f"All New Listings ({len(new_df):,})", "[L]")
    show = new_df[dcols].copy()
    show["precio"] = show["precio"].apply(fmt_price)
    if "kilometraje" in show.columns:
        show["kilometraje"] = show["kilometraje"].apply(lambda x: f"{x:,.0f}" if pd.notna(x) else "N/A")
    print_df(show, max_rows=args.top*2)
    print()

# =====================================================================
# MODE: deals
# =====================================================================
def mode_deals(df, args):
    top_n = args.top
    header("Potential Deals", "[D]")
    required = {"precio","marca","condicion","a\u00f1o"}
    if not required.issubset(df.columns):
        print(RED(f"  Missing columns: {required - set(df.columns)}")); return
    valid = df.dropna(subset=["precio","marca","condicion","a\u00f1o"]).copy()
    if valid.empty:
        print(DIM("  Not enough data.")); return
    valid["group_median"] = valid.groupby(["marca","condicion","a\u00f1o"])["precio"].transform("median")
    valid["discount_pct"] = (valid["group_median"] - valid["precio"]) / valid["group_median"] * 100
    deals = valid[valid["discount_pct"] > 0].sort_values("discount_pct",ascending=False).head(top_n)
    if deals.empty:
        print(DIM("  No deals found (all at or above group median).")); return
    section(f"Top {top_n} Potential Deals (vs. brand+condition+year median)", "[!]")
    dcols = [c for c in ["marca","modelo","a\u00f1o","condicion","kilometraje","precio","group_median","discount_pct","estado","url"] if c in deals.columns]
    show = deals[dcols].copy()
    show["precio"] = show["precio"].apply(fmt_price)
    show["group_median"] = show["group_median"].apply(fmt_price)
    show["discount_pct"] = show["discount_pct"].apply(lambda x: f"{x:.1f}%")
    if "kilometraje" in show.columns:
        show["kilometraje"] = show["kilometraje"].apply(lambda x: f"{x:,.0f}" if pd.notna(x) else "N/A")
    show.rename(columns={"group_median":"grp_median","discount_pct":"discount"}, inplace=True)
    print_df(show)
    all_deals = valid[valid["discount_pct"] > 0]
    section("Deal Quality Summary", "[S]")
    print(f"  {'Total listings below group median':<40}  {len(all_deals):>6,}")
    print(f"  {'Avg discount of those listings':<40}  {all_deals['discount_pct'].mean():>6.1f}%")
    print(f"  {'Biggest discount':<40}  {all_deals['discount_pct'].max():>6.1f}%")
    section(f"Best Deal per Brand (Top {top_n})", "[B]")
    bbd = (all_deals.sort_values("discount_pct",ascending=False).drop_duplicates(subset=["marca"])
           .head(top_n)[["marca","modelo","a\u00f1o","precio","group_median","discount_pct"]].copy())
    bbd["precio"] = bbd["precio"].apply(fmt_price)
    bbd["group_median"] = bbd["group_median"].apply(fmt_price)
    bbd["discount_pct"] = bbd["discount_pct"].apply(lambda x: f"{x:.1f}%")
    bbd.rename(columns={"group_median":"grp_median","discount_pct":"discount"}, inplace=True)
    print_df(bbd)
    print()

MODES = {"summary":mode_summary,"brands":mode_brands,"prices":mode_prices,
         "geo":mode_geo,"timeline":mode_timeline,"search":mode_search,"new":mode_new,"deals":mode_deals}

def build_parser():
    parser = argparse.ArgumentParser(
        prog="explore.py",
        description="Interactive ML Mexico vehicle catalog explorer",
        formatter_class=argparse.RawTextHelpFormatter,
        epilog="""modes:
  summary   Full dataset overview (default)
  brands    Brand market share + price stats
  prices    Price distribution + cheapest/priciest
  geo       Geographic distribution + price by state
  timeline  Scrape run history + days_on_market
  search    Filter and display matching listings
  new       New arrivals from the most recent run
  deals     Listings priced below their group median

examples:
  python explore.py
  python explore.py --mode brands
  python explore.py --mode search --brand VW --max-price 500000
  python explore.py --mode deals --condition Usado --top 20
  python explore.py --mode geo --state "Ciudad de Mexico"
""")
    parser.add_argument("--mode","-m",choices=list(MODES.keys()),default="summary",help="Analysis mode (default: summary)")
    parser.add_argument("--brand","-b",help="Filter by brand (partial match)")
    parser.add_argument("--state","-s",help="Filter by state (partial match)")
    parser.add_argument("--condition","-c",help="Filter by condition (e.g. Usado, Nuevo)")
    parser.add_argument("--min-price",type=float,metavar="N",help="Minimum price (MXN)")
    parser.add_argument("--max-price",type=float,metavar="N",help="Maximum price (MXN)")
    parser.add_argument("--min-year",type=int,metavar="N",help="Minimum year")
    parser.add_argument("--max-year",type=int,metavar="N",help="Maximum year")
    parser.add_argument("--top",type=int,default=10,metavar="N",help="Number of top items to show (default: 10)")
    return parser

def main():
    args = build_parser().parse_args()
    df = load_data()
    df = apply_filters(df, args)
    MODES.get(args.mode, mode_summary)(df, args)

if __name__ == "__main__":
    main()
