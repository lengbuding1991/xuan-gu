#!/usr/bin/env python
"""全市场分红方案批量拉取 → data/ext/ext.duckdb 的 dividend_plans

为什么必须补这张表：五关漏斗的第 2/4/5 关（派息率、股息连续支付年数、股息连续
增长年数）全部走 web/fields.py 里的 dividend_fy CTE，而那个 CTE 只读
ext.dividend_plans。这张表现在只有 5 只票 135 行 —— 意味着 5583 只票的漏斗
永远只会吐出这 5 只：后三关对其他票全是 NULL，直接淘汰。

两条路的代价差 60 倍：
  逐票 ak.stock_fhps_detail_em  2 秒/只  → 5583 只 = 3.1 小时
  按报告期 ak.stock_fhps_em     1.6 秒/期 → 2005~2026 共 88 期 ≈ 3 分钟

批量接口一次返回全市场某个报告期的全部方案，字段和逐票接口一致（少了
「业绩披露日期」和「现金分红比例描述」两个字段，置 NULL —— fields.py 不用它们）。

口径没变：报告期归属，中期+年度都归同一个财年，和年报利润严格对齐。
dividend_fy CTE 自己过滤 plan_status = '实施分配'，这里不过滤，预案也入库。

用法：
    .venv/bin/python scripts/fetch_dividend_bulk.py                 # 2005~2026 全量
    .venv/bin/python scripts/fetch_dividend_bulk.py --from 2015     # 只补近 11 年
    .venv/bin/python scripts/fetch_dividend_bulk.py --dry-run       # 只统计不入库
"""
from __future__ import annotations

import argparse
import calendar
import datetime as dt
import sys
import time
from pathlib import Path

import akshare as ak
import duckdb
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from fetch_ext import EXT_DB, to_lake_symbol  # noqa: E402

# 批量接口的列名 → 表里的列名。逐票接口的「送转股份-送股比例」在这里叫「送转比例」。
RENAME = {
    "送转股份-送转总比例": "bonus_transfer_ratio",
    "送转股份-送转比例": "bonus_ratio",
    "送转股份-转股比例": "transfer_ratio",
    "现金分红-现金分红比例": "cash_per_10",       # 10派X元 → dps = X/10
    "现金分红-股息率": "dividend_yield_em",
    "每股收益": "eps",
    "每股净资产": "bps",
    "每股公积金": "capital_reserve_ps",
    "每股未分配利润": "retained_earnings_ps",
    "净利润同比增长": "net_profit_yoy",
    "总股本": "total_shares",
    "预案公告日": "plan_announce_date",
    "股权登记日": "record_date",
    "除权除息日": "ex_date",
    "方案进度": "plan_status",
    "最新公告日期": "latest_announce_date",
}
DATE_COLS = ["plan_announce_date", "record_date", "ex_date", "latest_announce_date"]
NUM_COLS = ["bonus_transfer_ratio", "bonus_ratio", "transfer_ratio", "cash_per_10",
            "dividend_yield_em", "eps", "bps", "capital_reserve_ps",
            "retained_earnings_ps", "net_profit_yoy"]
TARGET_COLS = ["report_date", "disclose_date", "bonus_transfer_ratio", "bonus_ratio",
               "transfer_ratio", "cash_per_10", "cash_desc", "dividend_yield_em",
               "eps", "bps", "capital_reserve_ps", "retained_earnings_ps",
               "net_profit_yoy", "total_shares", "plan_announce_date", "record_date",
               "ex_date", "plan_status", "latest_announce_date", "symbol", "dps",
               "fiscal_year", "fetched_at"]

PACE = 0.5          # 批量接口本身就慢（1.6s/期），再隔 0.5s 防东财限流
RETRIES = 3


def periods(start_year: int, end_year: int) -> list[dt.date]:
    """季度报告期，掐掉还没到的（今年的 Q4 还没披露）。"""
    today = dt.date.today()
    out = []
    for y in range(start_year, end_year + 1):
        for m in (3, 6, 9, 12):
            d = dt.date(y, m, calendar.monthrange(y, m)[1])
            if d <= today:
                out.append(d)
    return out


def fetch_one(period: dt.date) -> pd.DataFrame:
    tag = period.strftime("%Y%m%d")
    for attempt in range(1, RETRIES + 1):
        try:
            return ak.stock_fhps_em(date=tag)
        except Exception as e:
            wait = 2 ** attempt
            print(f"    ⚠️  {tag} 第 {attempt} 次失败: {type(e).__name__} {str(e)[:70]} → {wait}s 后重试")
            time.sleep(wait)
    return pd.DataFrame()


def shape(df: pd.DataFrame, period: dt.date) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame(columns=TARGET_COLS)
    df = df.rename(columns=RENAME)
    out = pd.DataFrame(index=df.index)
    out["report_date"] = period
    out["disclose_date"] = pd.NaT          # 批量接口没有这个字段
    for c in RENAME.values():
        out[c] = df[c] if c in df.columns else None
    out["cash_desc"] = None                # 批量接口没有这个字段
    out["symbol"] = df["代码"].map(to_lake_symbol)
    for c in NUM_COLS:
        out[c] = pd.to_numeric(out[c], errors="coerce")
    for c in DATE_COLS:
        out[c] = pd.to_datetime(out[c], errors="coerce").dt.date
    out["total_shares"] = pd.to_numeric(out["total_shares"], errors="coerce").astype("Int64")
    out["dps"] = out["cash_per_10"] / 10.0
    out["fiscal_year"] = period.year       # 中期+年度都归同一个财年
    out["fetched_at"] = dt.datetime.now()
    out = out[TARGET_COLS]
    return out.dropna(subset=["symbol"])


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="start", type=int, default=2005)
    ap.add_argument("--to", dest="end", type=int, default=dt.date.today().year)
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()

    ps = periods(a.start, a.end)
    print(f"报告期 {len(ps)} 个：{ps[0]} … {ps[-1]}")
    frames, t0 = [], time.time()
    for i, p in enumerate(ps, 1):
        df = shape(fetch_one(p), p)
        frames.append(df)
        print(f"  [{i:>2}/{len(ps)}] {p}  {len(df):>5} 行  累计 {sum(len(f) for f in frames):>7}  {time.time()-t0:>5.0f}s")
        time.sleep(PACE)

    allrows = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=TARGET_COLS)
    print(f"\n抓完：{len(allrows)} 行 / {allrows['symbol'].nunique()} 只票 / "
          f"{allrows['fiscal_year'].min()}~{allrows['fiscal_year'].max()} 财年 / {time.time()-t0:.0f}s")
    print("方案进度分布：", allrows["plan_status"].value_counts().to_dict())
    if a.dry_run:
        print("（dry-run，未入库）")
        return 0

    con = duckdb.connect(str(EXT_DB))
    # register 必须排在所有 execute 之前：fetchone() 不会把结果集抽干，
    # 留着未完成的 result 再 register 会报 ResourceInUseError。
    con.register("staged", allrows)
    before = con.execute("SELECT count(*) FROM dividend_plans").fetchall()[0][0]
    con.execute("BEGIN TRANSACTION")
    try:
        # 只删本次覆盖的报告期，保留更早的历史行（比如逐票接口抓到的 1990~2004）
        con.execute("DELETE FROM dividend_plans WHERE report_date >= ?", [ps[0]]).fetchall()
        kept = con.execute("SELECT count(*) FROM dividend_plans").fetchall()[0][0]
        con.execute(f"INSERT INTO dividend_plans ({','.join(TARGET_COLS)}) "
                    f"SELECT {','.join(TARGET_COLS)} FROM staged").fetchall()
        con.execute("COMMIT").fetchall()
    except Exception:
        # 删完插不进去就是数据丢失，必须回滚
        con.execute("ROLLBACK").fetchall()
        con.close()
        raise
    after = con.execute("SELECT count(*) FROM dividend_plans").fetchall()[0][0]
    con.close()
    print(f"入库：原 {before} 行 → 删掉 {before-kept} 行（报告期 ≥ {ps[0]}）→ 插入 {len(allrows)} 行 → 现 {after} 行")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
