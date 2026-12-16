#!/usr/bin/env python3
"""用腾讯批量行情给 valuation_metrics 补 pe_ttm / pb / total_mv / float_mv。

为什么不用 cne backfill（baostock）了 —— 2026-12-10 实测：
  · baostock 那个 socket 没有超时，源端不回包就永久挂着。进程 CPU 时间冻结在
    29.11s、TCP 挂在 114.94.20.42:10030 不动，45 分钟后死掉，一行没落库。
  · 29.3 秒/只 × 5224 只 = 42.5 小时。
  · 详情页的 PE/PB 早就走腾讯实时接口了（web/detail.py:55,59），
    这张表只剩筛选器里 6 个字段在用（web/fields.py:722-732）。

腾讯给得了其中 4 个（实测全市场 5582 只 3.2 秒、0 失败）：
  [39] PE(TTM)   [46] PB   [45] 总市值(亿)   [44] 流通市值(亿)
给不了 2 个：ps_ttm、pe_dynamic —— 这两个字段在 fields.py 里标成不可用。

口径说明：
  · trade_date 取行情时间戳（[30] YYYYMMDDHHMMSS）里的日期，不是「今天」——
    停牌的票时间戳是上次交易日，落「今天」会造出假的当日估值。
  · total_mv / float_mv 腾讯单位是「亿」，湖里存「元」，×1e8。
  · 腾讯的 PE/PB 只给 2 位小数，baostock 给 6 位。精度降了，但及时性换来的
    价值大得多（baostock 那条路根本跑不完）。

用法：
  scripts/fetch_valuation_tencent.py                 # 全市场
  scripts/fetch_valuation_tencent.py --dry-run       # 只打印不落库
  scripts/fetch_valuation_tencent.py --symbols 600519.SH,000001.SZ
  scripts/fetch_valuation_tencent.py --batch 300     # 调批大小
"""
from __future__ import annotations

import argparse
import csv
import datetime as _dt
import os
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
LAKE_DB = ROOT / "data/cnequity-demo/duckdb/cnequity.duckdb"
EXT_DB = ROOT / "data/ext/ext.duckdb"

# ⚠️ 不能往湖里写：湖里所有「表」都是 read_parquet 的视图（实测
# duckdb_views() 里 valuation_metrics 是 VIEW，底下是
# lake/data/main/valuation_metrics/2026-10/part-merged.<hash>.parquet）。
# 那是 cne 自己的存储格式（按月分区 + part-merged 合并），我往里塞文件会
# 把它的合并逻辑搞坏。所以落 ext.duckdb，字段用 ext.valuation_quotes 读。
TABLE = "valuation_quotes"

URL = "https://qt.gtimg.cn/q={syms}"
# 腾讯行情字段下标（实测确认，见 web/detail.py:55,59）
IDX_NAME, IDX_PRICE, IDX_PE_TTM, IDX_PB = 1, 3, 39, 46
IDX_TS, IDX_FLOAT_MV, IDX_TOTAL_MV = 30, 44, 45
# 批量行情白拿的 OHLCV —— 有了它，缺的那一天日 K 线就不用再单独去新浪要
IDX_PRE_CLOSE, IDX_OPEN, IDX_HIGH, IDX_LOW, IDX_VOL_HAND = 4, 5, 33, 34, 36
MIN_FIELDS = 47

BATCH = 500
PAUSE = 0.15          # 批间歇一下，别把对方打疼
RETRY = 3
TIMEOUT = 20
SOURCE = "tencent"
DATA_VERSION = "v2"


def lake_symbol_to_api(sym: str) -> str | None:
    """湖里的 600519.SH → 接口要的 sh600519。"""
    if "." not in sym:
        return None
    code, mkt = sym.rsplit(".", 1)
    mkt = mkt.upper()
    if mkt == "SH":
        return "sh" + code
    if mkt == "SZ":
        return "sz" + code
    if mkt == "BJ":
        return "bj" + code
    return None


def api_symbol_to_lake(api: str) -> str:
    """sh600519 → 600519.SH"""
    return api[2:] + "." + api[:2].upper()


def _f(fields: list[str], i: int) -> float | None:
    try:
        v = float(fields[i])
    except (ValueError, IndexError):
        return None
    # 腾讯用 0 / 空串表示「没有」，0 市盈率和 0 市净率对真股票没意义
    return v if v != 0 else None


def fetch_batch(api_syms: list[str]) -> tuple[list[dict], int]:
    """拉一批。返回 (解析出来的行, 失败条数)。"""
    url = URL.format(syms=",".join(api_syms))
    raw = None
    for attempt in range(RETRY):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
                raw = r.read()
            break
        except Exception as e:
            if attempt == RETRY - 1:
                print(f"  批次失败（{len(api_syms)} 只）: {type(e).__name__}: {e}", file=sys.stderr)
                return [], len(api_syms)
            time.sleep(1.5 * (attempt + 1))
    if raw is None:
        return [], len(api_syms)

    try:
        txt = raw.decode("gbk", "replace")
    except Exception:
        txt = raw.decode("utf-8", "replace")

    out: list[dict] = []
    failed = 0
    for line in txt.splitlines():
        if '="' not in line:
            continue
        body = line.split('="', 1)[1].rstrip('";')
        f = body.split("~")
        if len(f) < MIN_FIELDS or not f[IDX_PRICE]:
            failed += 1
            continue
        ts = f[IDX_TS]
        if len(ts) < 8 or not ts[:8].isdigit():
            failed += 1
            continue
        try:
            trade_date = _dt.date(int(ts[0:4]), int(ts[4:6]), int(ts[6:8]))
        except ValueError:
            failed += 1
            continue

        total_mv = _f(f, IDX_TOTAL_MV)
        float_mv = _f(f, IDX_FLOAT_MV)
        # 行首是 v_sh600519="1~贵州茅台~600519~…"，取等号左边就是接口代码
        api_sym = line.split("=", 1)[0].strip()
        if api_sym.startswith("v_"):
            api_sym = api_sym[2:]
        out.append({
            "symbol": api_symbol_to_lake(api_sym),
            "name": f[IDX_NAME],
            "trade_date": trade_date,
            "close": _f(f, IDX_PRICE),
            "pre_close": _f(f, IDX_PRE_CLOSE),
            "open": _f(f, IDX_OPEN),
            "high": _f(f, IDX_HIGH),
            "low": _f(f, IDX_LOW),
            # 腾讯单位是「手」，湖里存「股」
            "volume": (lambda v: v * 100.0 if v is not None else None)(_f(f, IDX_VOL_HAND)),
            "pe_ttm": _f(f, IDX_PE_TTM),
            "pb": _f(f, IDX_PB),
            # 腾讯单位是「亿」，湖里存「元」
            "total_mv": total_mv * 1e8 if total_mv is not None else None,
            "float_mv": float_mv * 1e8 if float_mv is not None else None,
        })
    return out, failed


_VQ_COLS = (
    "{'symbol':'VARCHAR','trade_date':'DATE','name':'VARCHAR','close':'DOUBLE',"
    "'pre_close':'DOUBLE','open':'DOUBLE','high':'DOUBLE','low':'DOUBLE',"
    "'volume':'DOUBLE','pe_ttm':'DOUBLE','pb':'DOUBLE','total_mv':'DOUBLE',"
    "'float_mv':'DOUBLE','source':'VARCHAR','fetched_at':'TIMESTAMP WITH TIME ZONE'}"
)
_VQ_INSERT_COLS = (
    "symbol, trade_date, name, close, pre_close, open, high, low, volume,"
    " pe_ttm, pb, total_mv, float_mv, source, fetched_at"
)


def _sync_table(con: duckdb.DuckDBPyConnection, payload: list[tuple]) -> None:
    """按精确 (symbol, trade_date) 对替换，整段一个事务。

    ⚠️ 这里原来写的是「先 DELETE（自动提交）再 executemany 逐行插」。两个问题：
      1. DELETE 的条件是 `trade_date IN (dates) AND symbol IN (sym_list)`，删的是
         两个集合的**笛卡尔积**，而插入只补回本次真抓到的对 —— 某只票本次抓到的日期
         和库里旧行不同，旧行就被删掉不补。
      2. DuckDB 的 executemany **每行各自提交**。实测插 [(1,),(2,),('x',)]，第三行抛
         ConversionException 后前两行已经落库。脚本被 kill / 内存打满 / 某行 float()
         失败 → 留下「删完了、只插了一半」的半成品，快照里这批票的 close/pe_ttm/pb/
         total_mv 全变 NULL，筛选页整行空掉，直到下次成功跑完。
    走临时 CSV + read_csv：单条语句，天然原子，而且比 executemany 快一个量级。
    """
    with tempfile.NamedTemporaryFile(
        "w", suffix=".csv", newline="", delete=False, encoding="utf-8"
    ) as f:
        tmp = f.name
        csv.writer(f).writerows(payload)
    try:
        con.execute("BEGIN")
        try:
            con.execute(
                "CREATE OR REPLACE TEMP TABLE _pairs AS SELECT symbol, trade_date "
                f"FROM read_csv(?, header=false, columns={_VQ_COLS})",
                [tmp],
            )
            con.execute(
                f"DELETE FROM {TABLE} USING _pairs p "
                f"WHERE {TABLE}.symbol = p.symbol AND {TABLE}.trade_date = p.trade_date"
            )
            con.execute(
                f"INSERT INTO {TABLE} ({_VQ_INSERT_COLS}) "
                f"SELECT * FROM read_csv(?, header=false, columns={_VQ_COLS})",
                [tmp],
            )
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
    finally:
        try:
            os.unlink(tmp)
        except OSError:
            pass


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--symbols", default="", help="逗号分隔，默认全市场")
    ap.add_argument("--batch", type=int, default=BATCH)
    args = ap.parse_args()

    if not LAKE_DB.exists():
        print(f"湖不在: {LAKE_DB}", file=sys.stderr)
        return 1

    con = duckdb.connect(str(LAKE_DB), read_only=True)
    if args.symbols:
        syms = [s.strip() for s in args.symbols.split(",") if s.strip()]
    else:
        syms = [r[0] for r in con.execute(
            "SELECT symbol FROM instruments WHERE asset_type='stock' ORDER BY symbol"
        ).fetchall()]
    con.close()
    print(f"目标 {len(syms)} 只  批大小 {args.batch}")

    pairs = [(s, lake_symbol_to_api(s)) for s in syms]
    pairs = [(s, a) for s, a in pairs if a]
    if len(pairs) < len(syms):
        print(f"  {len(syms) - len(pairs)} 只代码格式不认识，跳过")

    rows: list[dict] = []
    failed_total = 0
    t0 = time.time()
    for i in range(0, len(pairs), args.batch):
        chunk = pairs[i:i + args.batch]
        got, bad = fetch_batch([a for _s, a in chunk])
        rows.extend(got)
        failed_total += bad
        done = min(i + args.batch, len(pairs))
        print(f"  {done}/{len(pairs)}  累计 {len(rows)} 行  失败 {failed_total}  {time.time() - t0:.1f}s")
        if i + args.batch < len(pairs):
            time.sleep(PAUSE)

    # 用映射表把 symbol 修正回湖里的写法
    api_to_lake = {a: s for s, a in pairs}
    for r in rows:
        r["symbol"] = api_to_lake.get(r["symbol"], r["symbol"])

    print(f"\n抓到 {len(rows)} 行，失败 {failed_total}，用时 {time.time() - t0:.1f}s")
    if not rows:
        print("没有数据，不落库", file=sys.stderr)
        return 1

    # 统计缺字段
    for col in ("pe_ttm", "pb", "total_mv", "float_mv"):
        miss = sum(1 for r in rows if r[col] is None)
        print(f"  {col:<9} 缺 {miss:>5} 行（{miss / len(rows) * 100:.1f}%）")

    if args.dry_run:
        print("\n--dry-run，不落库。前 5 行：")
        for r in rows[:5]:
            print(f"  {r['symbol']:<12} {r['name']:<8} {r['trade_date']}  "
                  f"PE {r['pe_ttm']}  PB {r['pb']}  总市值 "
                  f"{r['total_mv'] / 1e8:.2f}亿" if r['total_mv'] else f"  {r['symbol']} 缺市值")
        return 0

    # 落库到 ext.duckdb：先删同 (symbol, trade_date) 的旧行，再插
    EXT_DB.parent.mkdir(parents=True, exist_ok=True)
    w = duckdb.connect(str(EXT_DB))
    try:
        w.execute("SET threads=2")
        w.execute(
            f"CREATE TABLE IF NOT EXISTS {TABLE} ("
            " symbol VARCHAR, trade_date DATE, name VARCHAR, close DOUBLE,"
            " pre_close DOUBLE, open DOUBLE, high DOUBLE, low DOUBLE, volume DOUBLE,"
            " pe_ttm DOUBLE, pb DOUBLE, total_mv DOUBLE, float_mv DOUBLE,"
            " source VARCHAR, fetched_at TIMESTAMP WITH TIME ZONE)"
        )
        # 老表没有 OHLCV 这五列，补上（IF NOT EXISTS 让重跑不报错）
        for col, typ in (("pre_close", "DOUBLE"), ("open", "DOUBLE"),
                         ("high", "DOUBLE"), ("low", "DOUBLE"), ("volume", "DOUBLE")):
            w.execute(f"ALTER TABLE {TABLE} ADD COLUMN IF NOT EXISTS {col} {typ}")
        now = _dt.datetime.now(_dt.timezone.utc)
        _sync_table(w, [
            (r["symbol"], r["trade_date"], r["name"], r["close"],
             r["pre_close"], r["open"], r["high"], r["low"], r["volume"],
             r["pe_ttm"], r["pb"], r["total_mv"], r["float_mv"], SOURCE, now)
            for r in rows
        ])
        print(f"\n落库 {len(rows)} 行 → {EXT_DB.name} 的 {TABLE}")
    finally:
        w.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
