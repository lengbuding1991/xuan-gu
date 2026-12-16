#!/usr/bin/env python
"""AKShare 扩展数据抓取 → data/ext/ext.duckdb

为什么单独一个库：CNEquity 湖是 catalog.sqlite + lake/data + duckdb 视图三层结构，
直接往里塞 parquet 会破坏 `cne verify`（现在 0 gaps）。所以 AKShare 的数据落在
独立的扩展库里，网页 snapshot 同时 ATTACH 两个库做 join。

CNEquity 把 29 个数据集的 primary source 写死成 tushare（本机没有 token），
这里用开源免费的 AKShare 补其中选股相关的那几个。

用法：
    .venv/bin/python scripts/fetch_ext.py --only business_segments,holder_trades
    .venv/bin/python scripts/fetch_ext.py            # 全跑
"""
from __future__ import annotations

import argparse
import datetime as dt
import sys
import time
from pathlib import Path

import akshare as ak
import duckdb
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
EXT_DB = ROOT / "data" / "ext" / "ext.duckdb"

# 目标股票（按股票限定的接口只抓这 5 只）
SYMBOLS = ["000858.SZ", "000001.SZ", "300750.SZ", "600519.SH", "601318.SH"]

# 东财限流保护：连续请求之间的间隔（秒）
PACE = 2.0


def to_lake_symbol(code: str) -> str | None:
    """akshare 的 6 位代码 → 湖里的带交易所后缀代码。"""
    c = str(code).strip().zfill(6)
    if not c.isdigit():
        return None
    if c.startswith(("60", "68", "51", "58", "11")):
        return f"{c}.SH"
    if c.startswith(("00", "30", "12", "15", "16")):
        return f"{c}.SZ"
    if c.startswith(("43", "83", "87", "88", "92")):
        return f"{c}.BJ"
    return None


def ak_symbol(lake_symbol: str) -> str:
    """湖里代码 → akshare 用的 6 位代码。"""
    return lake_symbol.split(".")[0]


def ak_prefixed(lake_symbol: str) -> str:
    """akshare 部分接口要 SZ000858 / SH600519 这种前缀格式。"""
    code, ex = lake_symbol.split(".")
    return f"{ex}{code}"


def write_table(con: duckdb.DuckDBPyConnection, name: str, df: pd.DataFrame) -> int:
    """整表替换写入。空 DataFrame 直接跳过。"""
    if df is None or df.empty:
        print(f"  ⚠️  {name}: 空，跳过")
        return 0
    df = df.copy()
    df["fetched_at"] = dt.datetime.now()
    con.execute(f"DROP TABLE IF EXISTS {name}")
    con.register("_tmp_df", df)
    con.execute(f"CREATE TABLE {name} AS SELECT * FROM _tmp_df")
    con.unregister("_tmp_df")
    n = con.execute(f"SELECT COUNT(*) FROM {name}").fetchall()[0][0]
    print(f"  ✅ {name}: {n:,} 行")
    return n


# ── 按股票限定的接口 ────────────────────────────────────────────────────

def fetch_business_segments() -> pd.DataFrame:
    """主营构成：按行业/产品/地区拆分的主营收入、成本、利润、毛利率。"""
    rows = []
    for s in SYMBOLS:
        try:
            df = ak.stock_zygc_em(symbol=ak_prefixed(s))
        except Exception as e:
            print(f"  ⚠️  business_segments {s}: {type(e).__name__} {str(e)[:80]}")
            continue
        if df is None or df.empty:
            continue
        df = df.rename(columns={
            "股票代码": "code", "报告日期": "report_date", "分类类型": "category_type",
            "主营构成": "segment", "主营收入": "revenue", "收入比例": "revenue_ratio",
            "主营成本": "cost", "成本比例": "cost_ratio",
            "主营利润": "profit", "利润比例": "profit_ratio", "毛利率": "gross_margin",
        })
        df["symbol"] = to_lake_symbol(ak_symbol(s))
        rows.append(df)
        time.sleep(PACE)
    return pd.concat(rows, ignore_index=True) if rows else pd.DataFrame()


def fetch_holder_trades() -> pd.DataFrame:
    """股东增减持：公告日期、变动股东、变动数量、均价、剩余股份、变动期间、途径。"""
    rows = []
    for s in SYMBOLS:
        try:
            df = ak.stock_shareholder_change_ths(symbol=ak_symbol(s))
        except Exception as e:
            print(f"  ⚠️  holder_trades {s}: {type(e).__name__} {str(e)[:80]}")
            continue
        if df is None or df.empty:
            continue
        df = df.rename(columns={
            "公告日期": "announce_date", "变动股东": "holder",
            "变动数量": "change_shares", "交易均价": "avg_price",
            "剩余股份总数": "remaining_shares", "变动期间": "change_period",
            "变动途径": "change_way",
        })
        df["symbol"] = to_lake_symbol(ak_symbol(s))
        rows.append(df)
        time.sleep(PACE)
    return pd.concat(rows, ignore_index=True) if rows else pd.DataFrame()


def fetch_dividend_plans() -> pd.DataFrame:
    """分红送配方案：**带报告期**的分红，这是算「年度派息率」的关键。

    湖里的 corporate_actions 只有除权日，没有报告期；FY2024 的分红通常在 2025 年
    除权，按除权日历年配对会把 FY2024 的分红算到 2025 年利润头上。这里按报告期
    归属，中期+年度都归到同一个财年，和年报利润严格对齐。
    """
    rows = []
    for s in SYMBOLS:
        try:
            df = ak.stock_fhps_detail_em(symbol=ak_symbol(s))
        except Exception as e:
            print(f"  ⚠️  dividend_plans {s}: {type(e).__name__} {str(e)[:80]}")
            continue
        if df is None or df.empty:
            continue
        df = df.rename(columns={
            "报告期": "report_date", "业绩披露日期": "disclose_date",
            "送转股份-送转总比例": "bonus_transfer_ratio",
            "送转股份-送股比例": "bonus_ratio", "送转股份-转股比例": "transfer_ratio",
            "现金分红-现金分红比例": "cash_per_10",          # 10派X元 → dps = X/10
            "现金分红-现金分红比例描述": "cash_desc",
            "现金分红-股息率": "dividend_yield_em",
            "每股收益": "eps", "每股净资产": "bps",
            "每股公积金": "capital_reserve_ps",
            "每股未分配利润": "retained_earnings_ps",
            "净利润同比增长": "net_profit_yoy", "总股本": "total_shares",
            "预案公告日": "plan_announce_date", "股权登记日": "record_date",
            "除权除息日": "ex_date", "方案进度": "plan_status",
            "最新公告日期": "latest_announce_date",
        })
        df["symbol"] = to_lake_symbol(ak_symbol(s))
        df["dps"] = pd.to_numeric(df["cash_per_10"], errors="coerce") / 10.0
        # 报告期 → 财年标签，"2025-12-31" / "2025-09-30" 都归 FY2025
        df["fiscal_year"] = pd.to_datetime(df["report_date"], errors="coerce").dt.year
        rows.append(df.dropna(subset=["symbol", "fiscal_year"]))
        time.sleep(PACE)
    return pd.concat(rows, ignore_index=True) if rows else pd.DataFrame()


def fetch_chip_distribution() -> pd.DataFrame:
    """筹码分布：获利比例、平均成本、成本分位。"""
    rows = []
    for s in SYMBOLS:
        try:
            df = ak.stock_cyq_em(symbol=ak_symbol(s), adjust="qfq")
        except Exception as e:
            print(f"  ⚠️  chip_distribution {s}: {type(e).__name__} {str(e)[:90]}")
            continue
        if df is None or df.empty:
            continue
        df = df.rename(columns={
            "日期": "trade_date", "获利比例": "profit_ratio",
            "平均成本": "avg_cost", "90成本-低": "cost90_low", "90成本-高": "cost90_high",
            "90集中度": "concentration90", "70成本-低": "cost70_low",
            "70成本-高": "cost70_high", "70集中度": "concentration70",
        })
        df["symbol"] = to_lake_symbol(ak_symbol(s))
        rows.append(df)
        time.sleep(PACE)
    return pd.concat(rows, ignore_index=True) if rows else pd.DataFrame()


# ── 只能全市场的接口 ────────────────────────────────────────────────────

def fetch_earnings_forecasts(years: int = 6) -> pd.DataFrame:
    """业绩预告：按报告期拉全市场。"""
    rows = []
    today = dt.date.today()
    for y in range(today.year - years + 1, today.year + 1):
        for md in ("0331", "0630", "0930", "1231"):
            date = f"{y}{md}"
            if dt.date(int(date[:4]), int(date[4:6]), int(date[6:8])) > today:
                continue
            try:
                df = ak.stock_yjyg_em(date=date)
            except Exception as e:
                print(f"  ⚠️  earnings_forecasts {date}: {type(e).__name__} {str(e)[:70]}")
                continue
            if df is None or df.empty:
                continue
            df = df.rename(columns={
                "股票代码": "code", "股票简称": "name", "预测指标": "forecast_item",
                "业绩变动": "change_desc", "预测数值": "forecast_value",
                "业绩变动幅度": "change_pct", "业绩变动原因": "change_reason",
                "预告类型": "forecast_type", "上年同期值": "prior_year_value",
                "公告日期": "announce_date",
            })
            df["report_period"] = f"{date[:4]}Q{(int(date[4:6]) + 2) // 3}"
            df["symbol"] = df["code"].map(to_lake_symbol)
            rows.append(df.dropna(subset=["symbol"]))
            time.sleep(PACE)
    return pd.concat(rows, ignore_index=True) if rows else pd.DataFrame()


def fetch_share_repurchases() -> pd.DataFrame:
    """回购：一次拉全市场。"""
    try:
        df = ak.stock_repurchase_em()
    except Exception as e:
        print(f"  ⚠️  share_repurchases: {type(e).__name__} {str(e)[:80]}")
        return pd.DataFrame()
    if df is None or df.empty:
        return pd.DataFrame()
    df = df.rename(columns={
        "股票代码": "code", "股票简称": "name", "最新价": "close",
        "计划回购价格区间": "plan_price", "计划回购数量区间-下限": "plan_shares_low",
        "计划回购数量区间-上限": "plan_shares_high",
        "占公告前一日总股本比例-下限": "plan_ratio_low",
        "占公告前一日总股本比例-上限": "plan_ratio_high",
        "计划回购金额区间-下限": "plan_amount_low",
        "计划回购金额区间-上限": "plan_amount_high",
        "回购起始时间": "start_date", "实施进度": "progress",
        "已回购股份价格区间-下限": "done_price_low",
        "已回购股份价格区间-上限": "done_price_high",
        "已回购股份数量": "done_shares", "已回购金额": "done_amount",
        "最新公告日期": "announce_date",
    })
    df["symbol"] = df["code"].map(to_lake_symbol)
    return df.dropna(subset=["symbol"])


def fetch_pledge_stats(days: int = 730, step: int = 30) -> pd.DataFrame:
    """股权质押比例：按日期拉全市场，step 天一个快照。"""
    rows = []
    today = dt.date.today()
    for back in range(0, days, step):
        d = today - dt.timedelta(days=back)
        date = d.strftime("%Y%m%d")
        try:
            df = ak.stock_gpzy_pledge_ratio_em(date=date)
        except Exception as e:
            print(f"  ⚠️  pledge_stats {date}: {type(e).__name__} {str(e)[:70]}")
            continue
        if df is None or df.empty:
            continue
        df = df.rename(columns={
            "股票代码": "code", "股票简称": "name", "交易日期": "trade_date",
            "所属行业": "industry", "质押比例": "pledge_ratio",
            "质押股数": "pledge_shares", "质押市值": "pledge_mv",
            "质押笔数": "pledge_count", "无限售股份质押数": "unrestricted_pledge",
            "有限售股份质押数": "restricted_pledge", "质押总市值": "total_pledge_mv",
            "公告日期": "announce_date",
        })
        df["symbol"] = df["code"].map(to_lake_symbol)
        rows.append(df.dropna(subset=["symbol"]))
        time.sleep(PACE)
    return pd.concat(rows, ignore_index=True) if rows else pd.DataFrame()


def fetch_rating_forecasts(days: int = 365) -> pd.DataFrame:
    """券商评级：按发布日期拉全市场。"""
    rows = []
    today = dt.date.today()
    for back in range(days):
        d = today - dt.timedelta(days=back)
        if d.weekday() >= 5:      # 周末没研报
            continue
        date = d.strftime("%Y%m%d")
        try:
            df = ak.stock_rating_forecast_cninfo(date=date)
        except Exception as e:
            print(f"  ⚠️  rating_forecasts {date}: {type(e).__name__} {str(e)[:70]}")
            continue
        if df is None or df.empty:
            continue
        df = df.rename(columns={
            "证券代码": "code", "证券简称": "name", "发布日期": "publish_date",
            "研究机构简称": "institution", "研究员名称": "analyst",
            "投资评级": "rating", "是否首次评级": "is_first",
            "评级变化": "rating_change", "前一次投资评级": "prev_rating",
            "目标价格-下限": "target_low", "目标价格-上限": "target_high",
        })
        df["symbol"] = df["code"].map(to_lake_symbol)
        rows.append(df.dropna(subset=["symbol"]))
        time.sleep(PACE)
    return pd.concat(rows, ignore_index=True) if rows else pd.DataFrame()


def fetch_investor_visits(days: int = 365) -> pd.DataFrame:
    """机构调研：按调研日期拉全市场。"""
    rows = []
    today = dt.date.today()
    for back in range(days):
        d = today - dt.timedelta(days=back)
        if d.weekday() >= 5:
            continue
        date = d.strftime("%Y%m%d")
        try:
            df = ak.stock_jgdy_detail_em(date=date)
        except Exception as e:
            print(f"  ⚠️  investor_visits {date}: {type(e).__name__} {str(e)[:70]}")
            continue
        if df is None or df.empty:
            continue
        df = df.rename(columns={
            "代码": "code", "名称": "name", "最新价": "close", "涨跌幅": "pct_chg",
            "调研机构": "institution", "机构类型": "institution_type",
            "调研人员": "visitors", "接待方式": "reception_way",
            "接待人员": "reception_staff", "接待地点": "location",
            "调研日期": "visit_date", "公告日期": "announce_date",
        })
        df["symbol"] = df["code"].map(to_lake_symbol)
        rows.append(df.dropna(subset=["symbol"]))
        time.sleep(PACE)
    return pd.concat(rows, ignore_index=True) if rows else pd.DataFrame()


TASKS = {
    "business_segments": fetch_business_segments,
    "holder_trades": fetch_holder_trades,
    "dividend_plans": fetch_dividend_plans,
    "chip_distribution": fetch_chip_distribution,
    "share_repurchases": fetch_share_repurchases,
    "earnings_forecasts": fetch_earnings_forecasts,
    "pledge_stats": fetch_pledge_stats,
    "rating_forecasts": fetch_rating_forecasts,
    "investor_visits": fetch_investor_visits,
}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default="", help="逗号分隔的数据集名；留空=全跑")
    args = ap.parse_args()

    names = [n.strip() for n in args.only.split(",") if n.strip()] or list(TASKS)
    unknown = [n for n in names if n not in TASKS]
    if unknown:
        print(f"未知数据集: {unknown}；可选: {list(TASKS)}")
        return 2

    EXT_DB.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(EXT_DB))
    total = 0
    for name in names:
        print(f"\n=== {name} ===")
        t0 = time.time()
        try:
            df = TASKS[name]()
        except Exception as e:
            print(f"  ❌ {name} 抓取异常: {type(e).__name__} {str(e)[:120]}")
            continue
        n = write_table(con, name, df)
        total += n
        print(f"  耗时 {time.time() - t0:.1f}s")
    con.close()
    print(f"\n完成，共写入 {total:,} 行 → {EXT_DB}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
