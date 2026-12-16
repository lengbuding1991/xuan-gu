#!/usr/bin/env python3
"""抓全市场股份回购，落 ext.repurchase。

为什么需要它 —— 2026-12-10 核实 600655 豫园股份时发现：
  该公司 2025 年度归母净利润 -48.97 亿元，董事会决议**不进行利润分配**，
  但当年通过集中竞价回购股份支付 1.77 亿元。按《上市公司监管指引第 3 号
  ——上市公司现金分红》和沪深交易所自律监管指引，**以现金为对价、采用集中
  竞价或要约方式回购股份的，当年已实施的回购金额视同现金分红金额**，纳入
  该年度现金分红的相关比例计算。

  湖里 corporate_actions 只有 cash_dividend / bonus / allotment 三种 action_type，
  **没有回购记录**。所以「停分红 3-11 年」的那 768 只票里，靠回购回报股东的
  会被误判成「没分红」。

数据源：akshare `stock_repurchase_em()`（东财 沪深京 A 股回购），实测
  一次调用 4.5 秒拿全市场 6030 行 / 3073 只票，历史跨度 2005-06-16 ~ 2026-12-09。

⚠️ 硬限制：**拿不到分年回购金额**。
  接口只给方案的「回购起始时间」和**总**已回购金额，不给逐日/分年明细。
  实测 52.7% 的方案跨年（占 58% 的金额），`最新公告日期` 也不能用来归属年份
  —— 它几乎全是接口刷新日（确成股份起始 2024-02-05 却标 2026-12-10）。
  所以本表只存 `start_date` / `start_year`，**年份归属一律按方案起始日**，
  跨年方案的金额会全部归到起始年。fields.py 里的字段描述写明了这一点。

  另一个接口 `stock_share_change_cninfo` 有精确的变动日期 + 变动原因「股份回购」，
  但只给股数不给金额，且要逐票调用（全市场 5582 次），本脚本不用。

口径：只把 `实施进度` 为「完成实施」或「实施中」的算作有效回购 —— 董事会预案 /
  股东大会通过还没真金白银买，停止实施 / 股东大会否决的更不算。筛选在
  fields.py 的 repurchase CTE 里做，本表存全量原始数据。

用法：
  scripts/fetch_repurchase.py              # 全量抓取并落库
  scripts/fetch_repurchase.py --dry-run    # 只打印统计不落库
"""
from __future__ import annotations

import argparse
import datetime as _dt
import sys
import time
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
EXT_DB = ROOT / "data/ext/ext.duckdb"
TABLE = "repurchase"
SOURCE = "eastmoney"
DATA_VERSION = "v1"

# 东财返回的中文列名 → 本表列名。顺序即建表顺序。
COLMAP: tuple[tuple[str, str], ...] = (
    ("股票代码", "code"),
    ("股票简称", "name"),
    ("最新价", "latest_price"),
    ("计划回购价格区间", "plan_price"),
    ("计划回购数量区间-下限", "plan_qty_low"),
    ("计划回购数量区间-上限", "plan_qty_high"),
    ("占公告前一日总股本比例-下限", "plan_pct_low"),
    ("占公告前一日总股本比例-上限", "plan_pct_high"),
    ("计划回购金额区间-下限", "plan_amt_low"),
    ("计划回购金额区间-上限", "plan_amt_high"),
    ("回购起始时间", "start_date"),
    ("实施进度", "progress"),
    ("已回购股份价格区间-下限", "done_price_low"),
    ("已回购股份价格区间-上限", "done_price_high"),
    ("已回购股份数量", "done_qty"),
    ("已回购金额", "done_amount"),
    ("最新公告日期", "announce_date"),
)
NUMERIC_COLS = {
    "latest_price", "plan_price", "plan_qty_low", "plan_qty_high",
    "plan_pct_low", "plan_pct_high", "plan_amt_low", "plan_amt_high",
    "done_price_low", "done_price_high", "done_qty", "done_amount",
}
DATE_COLS = {"start_date", "announce_date"}

# 有效回购：真金白银买过的。fields.py 的 CTE 用同一个判定。
VALID_PROGRESS = ("完成实施", "实施中")


def code_to_lake_symbol(code: object) -> str | None:
    """东财的 600655 / 000001 / 830799 → 湖里的 600655.SH / 000001.SZ / 830799.BJ。"""
    if code is None:
        return None
    s = str(code).strip()
    if not s or not s.isdigit():
        return None
    s = s.zfill(6)
    if s[0] == "6":
        return f"{s}.SH"
    if s[0] in "03":
        return f"{s}.SZ"
    if s[0] in "489":
        return f"{s}.BJ"
    return None


def _num(v: object) -> float | None:
    """东财的空值是 NaN / 空串 / '-'，统一成 None。"""
    if v is None:
        return None
    if isinstance(v, str):
        v = v.strip().replace(",", "")
        if not v or v in ("-", "--", "None", "nan"):
            return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if f != f else f  # NaN → None


def _date(v: object) -> _dt.date | None:
    if v is None:
        return None
    if isinstance(v, _dt.datetime):
        return v.date()
    if isinstance(v, _dt.date):
        return v
    s = str(v).strip()
    if not s or s in ("-", "--", "None", "nan"):
        return None
    for fmt in ("%Y-%m-%d", "%Y%m%d", "%Y/%m/%d"):
        try:
            return _dt.datetime.strptime(s[:10] if fmt == "%Y-%m-%d" else s, fmt).date()
        except ValueError:
            continue
    return None


def fetch() -> list[tuple]:
    """调 akshare 拿全市场回购，返回可直接 executemany 的行。"""
    import akshare as ak

    t0 = time.time()
    df = ak.stock_repurchase_em()
    print(f"  akshare stock_repurchase_em(): {len(df)} 行，{time.time() - t0:.1f}s")

    missing = [cn for cn, _ in COLMAP if cn not in df.columns]
    if missing:
        raise SystemExit(f"东财返回的列和预期不一致，缺：{missing}\n实际列：{list(df.columns)}")

    now = _dt.datetime.now()
    rows: list[tuple] = []
    bad_symbol = 0
    for rec in df.to_dict("records"):
        sym = code_to_lake_symbol(rec.get("股票代码"))
        if sym is None:
            bad_symbol += 1
            continue
        sd = _date(rec.get("回购起始时间"))
        vals: list[object] = [sym]
        for cn, en in COLMAP:
            raw = rec.get(cn)
            if en in NUMERIC_COLS:
                vals.append(_num(raw))
            elif en in DATE_COLS:
                vals.append(_date(raw))
            else:
                vals.append(None if raw is None or (isinstance(raw, float) and raw != raw)
                             else str(raw).strip() or None)
        vals.append(sd.year if sd else None)   # start_year
        vals.append(SOURCE)
        vals.append(DATA_VERSION)
        vals.append(now)
        rows.append(tuple(vals))
    if bad_symbol:
        print(f"  ⚠️ {bad_symbol} 行股票代码无法映射成湖里符号，已跳过")
    return rows


def main() -> int:
    ap = argparse.ArgumentParser(description="抓全市场股份回购 → ext.repurchase")
    ap.add_argument("--dry-run", action="store_true", help="只打印统计，不落库")
    args = ap.parse_args()

    if not EXT_DB.exists():
        print(f"✗ 扩展库不存在：{EXT_DB}", file=sys.stderr)
        return 1

    print("═══ 抓取 ═══")
    rows = fetch()

    cols = ["symbol"] + [en for _, en in COLMAP] + ["start_year", "source", "data_version", "fetched_at"]
    idx = {c: i for i, c in enumerate(cols)}
    valid = [r for r in rows if r[idx["progress"]] in VALID_PROGRESS and (r[idx["done_amount"]] or 0) > 0]
    print()
    print("═══ 统计 ═══")
    print(f"  总行数            {len(rows)}")
    print(f"  覆盖股票          {len({r[idx['symbol']] for r in rows})} 只")
    print(f"  有效回购（{('/'.join(VALID_PROGRESS))} 且有金额）  {len(valid)} 行 / "
          f"{len({r[idx['symbol']] for r in valid})} 只")
    print(f"  金额合计          {sum(r[idx['done_amount']] for r in valid) / 1e8:,.0f} 亿元")
    years = sorted({r[idx["start_year"]] for r in valid if r[idx["start_year"]]})
    if years:
        print(f"  起始年份跨度      {years[0]} ~ {years[-1]}")
    print(f"  有起始日期的行    {sum(1 for r in rows if r[idx['start_date']])}")
    print(f"  缺起始日期的行    {sum(1 for r in rows if not r[idx['start_date']])}")

    if args.dry_run:
        print("\n（--dry-run，未落库）")
        return 0

    print()
    print("═══ 落库 ═══")
    con = duckdb.connect(str(EXT_DB))
    try:
        con.execute(f"DROP TABLE IF EXISTS {TABLE}")
        ddl = ", ".join(
            f"{c} {'DOUBLE' if c in NUMERIC_COLS else 'DATE' if c in DATE_COLS else 'VARCHAR' if c in ('symbol', 'code', 'name', 'progress', 'source', 'data_version') else 'INTEGER' if c == 'start_year' else 'TIMESTAMP'}"
            for c in cols
        )
        con.execute(f"CREATE TABLE {TABLE} ({ddl})")
        con.executemany(
            f"INSERT INTO {TABLE} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
            rows,
        )
        n, nsym = con.execute(
            f"SELECT count(*), count(DISTINCT symbol) FROM {TABLE}"
        ).fetchone()
        print(f"  ✓ ext.{TABLE}  {n} 行 / {nsym} 只")
    finally:
        con.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
