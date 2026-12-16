#!/usr/bin/env python3
"""补「湖里没有的那几天」日 K 线，写 ext.daily_tail。

为什么需要它
------------
湖的 `daily_bars_adj`（10 年、5582 只、带 qfq_*）停在 cne 回填那天。用户点
「更新股价」时，实时行情只给**当天**一根；中间要是隔了几天，那几天的
OHLC 就得另外补 —— 不补的话 MA5/MA20/涨跌幅 会按少的交易日算，不准。

口径
----
* **历史用湖的 `daily_bars_adj.qfq_*`**（cne 用 TDX 算的，自洽，10 年）。
* **尾巴存未复权**，因为前复权「最新一根 = 未复权」，湖最后一根的
  qfq/close 实测恒为 1.000000，所以尾巴的未复权价**就是** qfq 价。
* 唯一会破坏这个等式的是「缺口期间除权」。脚本会查 `corporate_actions`，
  命中就把那只票标出来并打印告警 —— 那种情况要等湖回填跟上才准。

数据源
------
1. `ext.valuation_quotes`（腾讯批量行情，点「更新股价」时顺手拿的 OHLCV）
   —— 只要缺口里的日子它有，就不用再发请求。**天天点的话这一步 0 请求。**
2. 新浪 `CN_MarketDataService.getKLineData`（未复权，最多 1900 根 ≈ 7.4 年）
   —— 缺口里有 quotes 没有的日子才用。单票一个请求。

⚠️ 腾讯的 K 线接口（`proxy.finance.qq.com/.../fqkline/get`）2026-12-10 起
被 WAF 拦成 501，**不要用**。新浪这个接口实测 1900 根 OK、1999 根返回 null。

用法
----
    .venv/bin/python scripts/build_tail.py              # 全市场
    .venv/bin/python scripts/build_tail.py --dry-run
    .venv/bin/python scripts/build_tail.py --symbols 600519.SH,000001.SZ
"""
from __future__ import annotations

import argparse
import csv
import datetime as _dt
import json
import os
import re
import sys
import tempfile
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
LAKE_DB = ROOT / "data/cnequity-demo/duckdb/cnequity.duckdb"
EXT_DB = ROOT / "data/ext/ext.duckdb"
PROGRESS = ROOT / "data/ext/logs/tail-sync.json"
TABLE = "daily_tail"
SOURCE_QUOTES, SOURCE_SINA = "tencent_quote", "sina_kline"
DATA_VERSION = "v1"
SINA_MAX_BARS = 1900          # 1999 实测返回 null，1900 OK
WORKERS = 8
TIMEOUT = 20
RETRY = 3

UA = {
    "User-Agent": ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/126.0 Safari/537.36"),
    "Referer": "https://finance.sina.com.cn/",
    "Accept": "*/*",
}


def lake_symbol_to_api(sym: str) -> str | None:
    """600519.SH → sh600519；000001.SZ → sz000001；BJ 也走 bj。"""
    if "." not in sym:
        return None
    code, ex = sym.split(".", 1)
    pre = {"SH": "sh", "SZ": "sz", "BJ": "bj"}.get(ex.upper())
    if not pre or not code.isdigit():
        return None
    return pre + code


def _write_progress(**kw) -> None:
    try:
        PROGRESS.parent.mkdir(parents=True, exist_ok=True)
        cur: dict = {}
        if PROGRESS.exists():
            try:
                cur = json.loads(PROGRESS.read_text("utf-8"))
            except Exception:
                cur = {}
        cur.update(kw)
        tmp = PROGRESS.with_suffix(".tmp")
        tmp.write_text(json.dumps(cur, ensure_ascii=False, indent=2), "utf-8")
        tmp.replace(PROGRESS)
    except Exception:
        pass


def sina_kline(api: str, bars: int) -> list[dict]:
    """新浪未复权日 K 线。返回 [{"day","open","high","low","close","volume"}, ...]"""
    url = ("https://quotes.sina.cn/cn/api/jsonp_v2.php/var%20_x=/"
           "CN_MarketDataService.getKLineData"
           f"?symbol={api}&scale=240&ma=no&datalen={bars}")
    for attempt in range(RETRY):
        try:
            with urllib.request.urlopen(
                urllib.request.Request(url, headers=UA), timeout=TIMEOUT
            ) as r:
                body = r.read().decode("utf-8", "replace")
            m = re.search(r"var _x=\((\[.*\])\)", body, re.S)
            return json.loads(m.group(1)) if m else []
        except Exception:
            if attempt == RETRY - 1:
                return []
            time.sleep(1.0 * (attempt + 1))
    return []


_CSV_COLS = (
    "{'symbol':'VARCHAR','trade_date':'DATE','open':'DOUBLE','high':'DOUBLE',"
    "'low':'DOUBLE','close':'DOUBLE','volume':'DOUBLE','source':'VARCHAR',"
    "'data_version':'VARCHAR','fetched_at':'TIMESTAMP WITH TIME ZONE'}"
)
# ⚠️ INSERT 必须显式列名，不能 `SELECT *`。实测踩过：valuation_quotes 的 OHLCV 五列是
# 后来用 ALTER TABLE ADD COLUMN 补的，物理列序变成了
# symbol,trade_date,name,close,pe_ttm,pb,total_mv,float_mv,source,fetched_at,pre_close,open,high,low,volume
# 和 CSV 的列序对不上，`SELECT *` 按位置映射 → 报「source 被当成 DOUBLE」；
# 就算类型碰巧全对也会静默串列（pre_close 落进 pe_ttm）。
_INSERT_COLS = (
    "symbol, trade_date, open, high, low, close, volume, source, data_version, fetched_at"
)


def _sync_table(con: duckdb.DuckDBPyConnection, payload: list[tuple]) -> None:
    """按精确 (symbol, trade_date) 对替换，整段一个事务。

    ⚠️ 这里原来写的是
        DELETE FROM t WHERE trade_date IN (dates) AND symbol IN (sym_list)
    删的是两个集合的**笛卡尔积**，而插入只补回 payload 里实际存在的对。只要有一只票的
    miss 是真子集（上次没抓全、或那天停牌被跳过），别的票贡献的日期就会把它**已经有的
    真实行情删掉且不补回** —— 静默丢数据，而且下次同步不会再补（last 已经是最新的，
    miss 算出来是空）。2026-12-16 核验：目前全市场都同步到最新、还没丢，但那 3 只真停牌
    的票（000972.SZ 缺 12-11、002305.SZ / 688130.SH 缺 12-14）说明这个形状随时会出现。

    走临时 CSV + read_csv 而不是 executemany：实测 16 万行 executemany 21.02s、这个
    0.32s（65 倍），而且 executemany 在 DuckDB 里逐行提交，中途抛异常会留半成品。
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
                f"FROM read_csv(?, header=false, columns={_CSV_COLS})",
                [tmp],
            )
            con.execute(
                f"DELETE FROM {TABLE} USING _pairs p "
                f"WHERE {TABLE}.symbol = p.symbol AND {TABLE}.trade_date = p.trade_date"
            )
            con.execute(
                f"INSERT INTO {TABLE} ({_INSERT_COLS}) "
                f"SELECT * FROM read_csv(?, header=false, columns={_CSV_COLS})",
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
    ap.add_argument("--symbols", default="", help="逗号分隔，默认全市场")
    ap.add_argument("--workers", type=int, default=WORKERS)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    today = _dt.date.today()
    lake = duckdb.connect(str(LAKE_DB), read_only=True)
    lake_max = lake.execute("SELECT max(trade_date) FROM daily_bars_adj").fetchone()[0]
    # 湖的交易日历能查到未来（实测到 2027-12-09），所以缺口日期是确定的
    need_dates = [r[0] for r in lake.execute(
        "SELECT trade_date FROM trading_calendar "
        "WHERE trade_date > ? AND trade_date <= ? AND is_trading "
        "ORDER BY trade_date", [lake_max, today]).fetchall()]
    if args.symbols:
        syms = [s.strip() for s in args.symbols.split(",") if s.strip()]
    else:
        syms = [r[0] for r in lake.execute(
            "SELECT symbol FROM instruments WHERE asset_type='stock' ORDER BY symbol"
        ).fetchall()]
    # 每只票在湖里有多少根 —— 新股历史短，尾巴要多要一点才够算 MA60
    lake_rows = dict(lake.execute(
        "SELECT symbol, count(*) FROM daily_bars_adj GROUP BY symbol").fetchall())
    # 缺口期间除权的票：尾巴的未复权价 ≠ qfq 价，标出来
    ex_syms = {r[0] for r in lake.execute(
        "SELECT DISTINCT symbol FROM corporate_actions "
        "WHERE ex_date > ? AND ex_date <= ?", [lake_max, today]).fetchall()}
    lake.close()

    print(f"湖最后一根 {lake_max}  今天 {today}  缺口 {len(need_dates)} 个交易日"
          f"：{', '.join(str(d) for d in need_dates) or '（无）'}")
    print(f"目标 {len(syms)} 只  workers={args.workers}")

    if not need_dates:
        print("没有缺口要补，什么都不用做")
        _write_progress(state="done", total=0, done=0, failed=0, rows=0,
                        from_quotes=0, from_sina=0, gap=[],
                        message="没有缺口", finished_at=_dt.datetime.now(_dt.timezone.utc).isoformat())
        return 0

    # 只读连接：先建表（DDL 在只读连接上会失败，所以用读写连接建完再读）
    if not EXT_DB.exists():
        EXT_DB.parent.mkdir(parents=True, exist_ok=True)
    w0 = duckdb.connect(str(EXT_DB))
    w0.execute(
        f"CREATE TABLE IF NOT EXISTS {TABLE} ("
        " symbol VARCHAR, trade_date DATE, open DOUBLE, high DOUBLE, low DOUBLE,"
        " close DOUBLE, volume DOUBLE, source VARCHAR, data_version VARCHAR,"
        " fetched_at TIMESTAMP WITH TIME ZONE)"
    )
    w0.close()

    ext = duckdb.connect(str(EXT_DB), read_only=True)
    have = dict(ext.execute(
        f"SELECT symbol, max(trade_date) FROM {TABLE} GROUP BY symbol").fetchall())
    quotes: dict[tuple[str, _dt.date], tuple] = {}
    # 停牌：行情里这一天有行（close 沿用昨收）但 OHLCV 全空。
    # 这种日子本来就没有 K 线，别白发给新浪（实测每次白跑 3 个请求）。
    halted: set[tuple[str, _dt.date]] = set()
    for r in ext.execute(
        "SELECT symbol, trade_date, open, high, low, close, volume FROM valuation_quotes"
    ).fetchall():
        if r[2] is not None and r[3] is not None and r[4] is not None and r[5] is not None:
            quotes[(r[0], r[1])] = (r[2], r[3], r[4], r[5], r[6])
        else:
            halted.add((r[0], r[1]))
    ext.close()

    gap_set = set(need_dates)
    t0 = time.time()
    payload: list[tuple] = []
    from_quotes = from_sina = failed = 0
    todo = []
    halted_syms: list[str] = []
    for sym in syms:
        last = have.get(sym)
        miss = [d for d in need_dates
                if (last is None or d > last) and (sym, d) not in halted]
        if not miss:
            # 区分「已经是最新」和「停牌没数据」，前者不该再报一次
            if any((sym, d) in halted for d in need_dates):
                halted_syms.append(sym)
            continue
        todo.append((sym, miss))

    print(f"要补 {len(todo)} 只（其余尾巴已是最新）"
          + (f"，停牌跳过 {len(halted_syms)} 只" if halted_syms else ""))

    def work(item: tuple[str, list]) -> tuple[str, list[tuple], str]:
        sym, miss = item
        rows: list[tuple] = []
        still = [d for d in miss if (sym, d) not in quotes]
        for d in miss:
            if (sym, d) in quotes:
                o, h, lo, c, v = quotes[(sym, d)]
                rows.append((sym, d, o, h, lo, c, v, SOURCE_QUOTES))
        if still:
            api = lake_symbol_to_api(sym)
            if not api:
                return sym, rows, "代码格式不认识"
            bars = SINA_MAX_BARS if lake_rows.get(sym, 0) < 60 else min(
                SINA_MAX_BARS, len(miss) * 3 + 30)
            got = sina_kline(api, bars)
            if not got:
                return sym, rows, "新浪没数据"
            by_day = {r["day"]: r for r in got}
            for d in still:
                r = by_day.get(str(d))
                if not r:
                    continue
                rows.append((sym, d, float(r["open"]), float(r["high"]),
                             float(r["low"]), float(r["close"]),
                             float(r["volume"]), SOURCE_SINA))
        return sym, rows, ""

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        for i, (sym, rows, err) in enumerate(pool.map(work, todo), 1):
            if err:
                failed += 1
            for r in rows:
                src = r[7]
                if src == SOURCE_QUOTES:
                    from_quotes += 1
                else:
                    from_sina += 1
                payload.append(r + (DATA_VERSION, _dt.datetime.now(_dt.timezone.utc)))
            if i % 500 == 0 or i == len(todo):
                el = time.time() - t0
                _write_progress(state="running", total=len(todo), done=i, failed=failed,
                                rows=len(payload), from_quotes=from_quotes,
                                from_sina=from_sina, elapsed_s=round(el, 1),
                                eta_s=round(el / i * (len(todo) - i), 1) if i else 0,
                                last_symbol=sym, gap=[str(d) for d in need_dates],
                                message=f"{i}/{len(todo)}")

    print(f"\n补到 {len(payload)} 行（行情 {from_quotes} + 新浪 {from_sina}），"
          f"失败 {failed}，用时 {time.time() - t0:.1f}s")
    if ex_syms:
        hit = sorted(ex_syms & {r[0] for r in payload})
        if hit:
            # 只有当湖最后一根的 qfq/未复权 ≠ 1.0 时才真会断档 —— 那说明湖已经
            # 知道缺口期间的除权、把它折进历史了，尾巴的未复权价接不上。
            # 实测现在全市场 5582 只在湖最后一根的比值都是 1.000000，
            # 所以尾巴（未复权）和湖（qfq）是连续的，MA/涨跌幅不会跳。
            lk = duckdb.connect(str(LAKE_DB), read_only=True)
            try:
                bad = [r[0] for r in lk.execute(
                    "SELECT a.symbol FROM daily_bars_adj a JOIN daily_bars b"
                    " ON a.symbol=b.symbol AND a.trade_date=b.trade_date"
                    " WHERE a.symbol IN (SELECT unnest(?))"
                    "   AND a.trade_date = (SELECT max(trade_date) FROM daily_bars_adj)"
                    "   AND abs(a.qfq_close / NULLIF(b.close,0) - 1) > 1e-9",
                    [hit]).fetchall()]
            finally:
                lk.close()
            if bad:
                print(f"⚠️  {len(bad)} 只湖最后一根的 qfq/未复权 ≠ 1，尾巴接不上："
                      f"{', '.join(bad[:8])}{' …' if len(bad) > 8 else ''}")
                print("    这些票的 MA/涨跌幅 要等湖回填跟上才准")
            else:
                print(f"  缺口期间除权 {len(hit)} 只（{'、'.join(hit[:5])}"
                      f"{' …' if len(hit) > 5 else ''}），"
                      f"但湖最后一根 qfq/未复权 = 1.000000，尾巴连续，不影响 MA")

    if args.dry_run:
        print("\n--dry-run，不落库。前 5 行：")
        for r in payload[:5]:
            print("  ", r)
        return 0
    if not payload:
        # 也要写 done：否则 tail-sync.json 停在上一轮的 running，
        # 页面会一直显示「补齐缺口」在转圈。
        print("没有数据可落")
        _write_progress(state="done", total=len(todo), done=len(todo), failed=failed,
                        rows=0, from_quotes=0, from_sina=0, halted=len(halted_syms),
                        gap=[str(d) for d in need_dates],
                        finished_at=_dt.datetime.now(_dt.timezone.utc).isoformat(),
                        message="没有新数据要补"
                                + (f"（停牌跳过 {len(halted_syms)} 只）" if halted_syms else ""))
        return 0

    EXT_DB.parent.mkdir(parents=True, exist_ok=True)
    w = duckdb.connect(str(EXT_DB))
    try:
        w.execute("SET threads=2")
        w.execute(
            f"CREATE TABLE IF NOT EXISTS {TABLE} ("
            " symbol VARCHAR, trade_date DATE, open DOUBLE, high DOUBLE, low DOUBLE,"
            " close DOUBLE, volume DOUBLE, source VARCHAR, data_version VARCHAR,"
            " fetched_at TIMESTAMP WITH TIME ZONE)"
        )
        _sync_table(w, payload)
        print(f"落库 {len(payload)} 行 → {TABLE}")
    finally:
        w.close()

    _write_progress(state="done", total=len(todo), done=len(todo), failed=failed,
                    rows=len(payload), from_quotes=from_quotes, from_sina=from_sina,
                    halted=len(halted_syms), gap=[str(d) for d in need_dates],
                    finished_at=_dt.datetime.now(_dt.timezone.utc).isoformat(),
                    message=f"补了 {len(payload)} 行"
                            + (f"，停牌跳过 {len(halted_syms)} 只" if halted_syms else ""))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
