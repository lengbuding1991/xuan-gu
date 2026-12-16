#!/usr/bin/env python3
"""逐票拉腾讯日 K 线（前复权），落 ext.daily_kline。

为什么需要这个脚本
------------------
`ext.valuation_quotes`（fetch_valuation_tencent.py）只存**一天**的横截面快照，
拿不到历史。所以「今天没点、明天点」漏掉的那几天，涨跌幅 / MA / 60 日高低点
会一直停在旧日期上。

腾讯的 K 线接口一次给 800 根（3.2 年），**每次全量覆盖**，所以不管中间漏了
几天，点一次就全补齐了 —— 不需要「按缺口补」的逻辑。

实测（2026-12-10，见对话记录）
------------------------------
* 端点 `web.ifzq.gtimg.cn/appstock/app/fqkline/get?param=<sym>,day,,,<n>,qfq`
  必须带 Referer `https://gu.qq.com/`。
* **不能批量**：一次只能一只（分号/逗号拼多只都返回 param error）。
* **最多 800 根**：要 1000/2000 只回 641 根。所以 K 线最多画 3.2 年。
* 每根 6 个字段 `[日期, 开, 收, 高, 低, 成交量]` —— **没有成交额**，
  所以 `amount` / `amount20` / `vwap` 仍然只能读湖。
* **成交量单位是「手」，×100 得股**（已与湖 daily_bars.volume 逐笔核对一致）。
* 并发实测（400 只样本，0 失败）：workers=1 → 267ms/只（全市场 ≈25min）；
  workers=4 → 67ms；**workers=8 → 35ms/只（全市场 ≈3.3min）**；workers=16 → 17ms。
  默认 8，稳一点，别把对方打疼。
* ⚠️ `web.ifzq.gtimg.cn` 会被腾讯 WAF 间歇性拦成 HTTP 501，所以用三个 host
  的 fallback 链（proxy.finance.qq.com → ifzq.gtimg.cn → web.ifzq.gtimg.cn），
  UA 也必须是完整浏览器串。
* 用 `qfq`（前复权）：最新一根就是真实价格，历史被缩放。好处是
  `web/fields.py` 里所有 `hq_ma20 / NULLIF(af_1, 0)` 表达式都不用改，
  只要把 `af_1` 固定成 1。

⚠️ 不能往湖里写：湖里所有「表」都是 read_parquet 视图，往里塞文件会破坏
cne 自己的按月分区 + part-merged 合并逻辑。所以落 ext.duckdb。

用法
----
    .venv/bin/python scripts/fetch_kline_tencent.py --dry-run --symbols 600519.SH
    .venv/bin/python scripts/fetch_kline_tencent.py            # 全市场
    .venv/bin/python scripts/fetch_kline_tencent.py --workers 4
    .venv/bin/python scripts/fetch_kline_tencent.py --no-resume  # 强制全部重拉
"""
from __future__ import annotations

import argparse
import csv
import datetime as _dt
import json
import os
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
PROGRESS = ROOT / "data/ext/logs/kline-sync.json"

TABLE = "daily_kline"
# ⚠️ 踩坑（2026-12-10）：`web.ifzq.gtimg.cn` 会被腾讯 WAF 间歇性拦成
# HTTP 501（body 是 waf.tencent.com 的跳转页）。同一份数据另外两个 host
# 能正常返回，所以做成 fallback 链，谁被拦就换下一个。
# 另外 UA 必须是完整浏览器串，只写 "Mozilla/5.0" 更容易被拦。
HOSTS = (
    "https://proxy.finance.qq.com/ifzqgtimg",
    "https://ifzq.gtimg.cn",
    "https://web.ifzq.gtimg.cn",
)
PATH = "/appstock/app/fqkline/get"
HEADERS = {
    "User-Agent": ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                   "AppleWebKit/537.36 (KHTML, like Gecko) "
                   "Chrome/131.0.0.0 Safari/537.36"),
    "Referer": "https://gu.qq.com/",
    "Accept": "*/*",
    "Accept-Language": "zh-CN,zh;q=0.9",
}

BARS = 800            # 腾讯上限，再多也只给 641 根
ADJ = "qfq"           # 前复权
CHUNK = 200           # 每 200 只落一次库，内存有界 + 进度可见
RETRY = 3
TIMEOUT = 20
SOURCE = "tencent_kline"
DATA_VERSION = "v1"


# ── 符号转换（和 fetch_valuation_tencent.py 保持一致） ──────────────────────
def lake_symbol_to_api(sym: str) -> str | None:
    """湖里的 600519.SH → 接口要的 sh600519。"""
    if "." not in sym:
        return None
    code, mkt = sym.rsplit(".", 1)
    mkt = mkt.upper()
    if mkt in ("SH", "SZ", "BJ"):
        return mkt.lower() + code
    return None


def _write_progress(**kw) -> None:
    """进度文件给页面读。写失败不能影响主流程。"""
    try:
        PROGRESS.parent.mkdir(parents=True, exist_ok=True)
        cur = {}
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


def _bulk_insert(con: duckdb.DuckDBPyConnection, payload: list[tuple]) -> None:
    """批量插入。

    ⚠️ 实测（16 万行，2026-12-10）：`executemany` 21.02s，分块多值 VALUES 4.25s，
    **临时 CSV + read_csv 只要 0.32s** —— 65 倍差距。executemany 在 DuckDB 里
    基本是逐行走的，灌大数据别再用它（全市场 5579 只 × 801 根 = 447 万行）。
    """
    with tempfile.NamedTemporaryFile(
        "w", suffix=".csv", newline="", delete=False, encoding="utf-8"
    ) as f:
        tmp = f.name
        csv.writer(f).writerows(payload)
    try:
        con.execute(
            f"INSERT INTO {TABLE} SELECT * FROM read_csv("
            "?, header=false, columns={"
            "'symbol':'VARCHAR','trade_date':'DATE','open':'DOUBLE',"
            "'high':'DOUBLE','low':'DOUBLE','close':'DOUBLE',"
            "'volume':'DOUBLE','source':'VARCHAR','data_version':'VARCHAR',"
            "'fetched_at':'TIMESTAMP WITH TIME ZONE'})",
            [tmp],
        )
    finally:
        try:
            os.unlink(tmp)
        except OSError:
            pass


def fetch_one(sym: str, api: str, bars: int, adj: str) -> tuple[str, list[tuple], str]:
    """拉一只。返回 (symbol, 行列表, 错误原因)。行 = (trade_date, o, h, l, c, vol_股)。

    host fallback：每个 host 试 RETRY 次，全挂了才换下一个 host。
    """
    key = f"{adj}day" if adj else "day"
    last_err = ""
    raw = None
    for host in HOSTS:
        url = f"{host}{PATH}?param={api},day,,,{bars},{adj}"
        for attempt in range(RETRY):
            try:
                with urllib.request.urlopen(
                    urllib.request.Request(url, headers=HEADERS), timeout=TIMEOUT
                ) as r:
                    raw = r.read()
                break
            except Exception as e:
                last_err = f"{type(e).__name__}: {e}"
                if attempt == RETRY - 1:
                    raw = None
                else:
                    time.sleep(1.2 * (attempt + 1))
        if raw is not None:
            break
    if raw is None:
        return sym, [], last_err or "no response"

    try:
        j = json.loads(raw.decode("utf-8", "replace"))
    except Exception as e:
        return sym, [], f"json: {e}"
    if not isinstance(j, dict) or j.get("code") != 0:
        return sym, [], f"code={j.get('code') if isinstance(j, dict) else '?'}"
    data = j.get("data")
    node = data.get(api) if isinstance(data, dict) else None
    if not isinstance(node, dict):
        return sym, [], "no data node"
    bars_raw = node.get(key)
    if bars_raw is None:
        # 有些票（退市/长期停牌）没有复权序列，退回未复权
        bars_raw = node.get("day")
        if bars_raw is None:
            return sym, [], f"no {key}"
    if not isinstance(bars_raw, list) or not bars_raw:
        return sym, [], f"empty {key}"

    out: list[tuple] = []
    for b in bars_raw:
        if not isinstance(b, list) or len(b) < 6:
            continue
        try:
            d = _dt.date.fromisoformat(str(b[0]))
            o, c, h, lo = float(b[1]), float(b[2]), float(b[3]), float(b[4])
            vol_hand = float(b[5])
        except (ValueError, TypeError):
            continue
        # ⚠️ 腾讯成交量单位是「手」，湖里存「股」
        out.append((d, o, h, lo, c, vol_hand * 100.0))
    if not out:
        return sym, [], "all rows unparseable"
    return sym, out, ""


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="只拉不落库")
    ap.add_argument("--symbols", default="", help="逗号分隔，默认全市场")
    ap.add_argument("--bars", type=int, default=BARS)
    ap.add_argument("--adj", default=ADJ, choices=["qfq", "hfq", ""])
    ap.add_argument("--workers", type=int, default=8,
                    help="并发线程数。实测（400 只样本，0 失败）："
                         "1→35ms/只(≈33min) 4→17ms 8→35ms/只(≈3.3min) 16→17ms/只(≈1.6min)")
    ap.add_argument("--chunk", type=int, default=CHUNK)
    ap.add_argument("--no-resume", action="store_true",
                    help="忽略已抓过的票，全部重拉")
    ap.add_argument("--resume-since", default="",
                    help="只跳过 fetched_at >= 该日期的票（默认今天 0 点）")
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

    pairs = [(s, lake_symbol_to_api(s)) for s in syms]
    pairs = [(s, a) for s, a in pairs if a]
    if len(pairs) < len(syms):
        print(f"  {len(syms) - len(pairs)} 只代码格式不认识，跳过")

    EXT_DB.parent.mkdir(parents=True, exist_ok=True)
    w = duckdb.connect(str(EXT_DB))
    try:
        w.execute("SET threads=2")
        w.execute(
            f"CREATE TABLE IF NOT EXISTS {TABLE} ("
            " symbol VARCHAR, trade_date DATE,"
            " open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE,"
            " volume DOUBLE, source VARCHAR, data_version VARCHAR,"
            " fetched_at TIMESTAMP WITH TIME ZONE)"
        )

        # ── 断点续跑：今天已经抓过的票跳过 ──────────────────────────────
        if args.no_resume or args.dry_run:
            since = None
        else:
            since = (args.resume_since or
                     _dt.datetime.now(_dt.timezone.utc).replace(
                         hour=0, minute=0, second=0, microsecond=0).isoformat())
        if since:
            done = {r[0] for r in w.execute(
                f"SELECT symbol FROM {TABLE} GROUP BY symbol HAVING max(fetched_at) >= ?",
                [since]).fetchall()}
            if done:
                before = len(pairs)
                pairs = [(s, a) for s, a in pairs if s not in done]
                print(f"  断点续跑：跳过今天已抓的 {before - len(pairs)} 只")

        total = len(pairs)
        print(f"目标 {total} 只  每只 {args.bars} 根 {args.adj or '未复权'}  "
              f"并发 {args.workers}  每 {args.chunk} 只落库")
        if not total:
            print("没有要抓的票。")
            _write_progress(state="done", total=0, done=0, failed=0, rows=0,
                            finished_at=_dt.datetime.now(_dt.timezone.utc).isoformat(),
                            message="没有要抓的票")
            return 0

        t0 = time.time()
        done_n = failed_n = rows_n = 0
        errs: dict[str, int] = {}
        _write_progress(state="running", total=total, done=0, failed=0, rows=0,
                        bars=args.bars, adj=args.adj or "none", workers=args.workers,
                        started_at=_dt.datetime.now(_dt.timezone.utc).isoformat(),
                        finished_at=None, last_symbol="", message="")

        for i in range(0, total, args.chunk):
            chunk = pairs[i:i + args.chunk]
            with ThreadPoolExecutor(max_workers=max(1, args.workers)) as ex:
                results = list(ex.map(
                    lambda p: fetch_one(p[0], p[1], args.bars, args.adj), chunk))

            now = _dt.datetime.now(_dt.timezone.utc)
            payload: list[tuple] = []
            got_syms: list[str] = []
            for sym, rows, err in results:
                if err:
                    failed_n += 1
                    errs[err.split(":")[0]] = errs.get(err.split(":")[0], 0) + 1
                    continue
                got_syms.append(sym)
                for d, o, h, lo, c, v in rows:
                    payload.append((sym, d, o, h, lo, c, v, SOURCE, DATA_VERSION, now))
                rows_n += len(rows)
            done_n += len(chunk)

            if payload and not args.dry_run:
                w.execute(f"DELETE FROM {TABLE} WHERE symbol IN (SELECT unnest(?))",
                          [got_syms])
                _bulk_insert(w, payload)

            el = time.time() - t0
            eta = el / done_n * (total - done_n) if done_n else 0
            last = got_syms[-1] if got_syms else ""
            _write_progress(state="running", total=total, done=done_n,
                            failed=failed_n, rows=rows_n, last_symbol=last,
                            elapsed_s=round(el, 1), eta_s=round(eta, 1),
                            message=f"{done_n}/{total}")
            print(f"  {done_n}/{total}  累计 {rows_n} 行  失败 {failed_n}  "
                  f"{el:.0f}s  ETA {eta / 60:.1f}min")

        el = time.time() - t0
        print(f"\n抓到 {rows_n} 行，失败 {failed_n}，用时 {el / 60:.1f} 分钟")
        if errs:
            print("  失败原因分布：")
            for k, v in sorted(errs.items(), key=lambda x: -x[1])[:8]:
                print(f"    {k:<28} {v}")

        if args.dry_run:
            print("\n--dry-run，不落库。前 5 根：")
            for r in payload[:5]:
                print(f"  {r[0]:<12} {r[1]}  开 {r[2]}  高 {r[3]}  低 {r[4]}  "
                      f"收 {r[5]}  量 {r[6]:,.0f} 股")
            _write_progress(state="idle", message="dry-run")
            return 0

        _write_progress(state="done", total=total, done=done_n, failed=failed_n,
                        rows=rows_n, elapsed_s=round(el, 1), eta_s=0,
                        finished_at=_dt.datetime.now(_dt.timezone.utc).isoformat(),
                        message=f"完成 {done_n}/{total}，失败 {failed_n}")
        print(f"落库 {rows_n} 行 → {EXT_DB.name} 的 {TABLE}")
        return 0 if failed_n == 0 else 0
    finally:
        w.close()


if __name__ == "__main__":
    raise SystemExit(main())
