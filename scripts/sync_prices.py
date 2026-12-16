#!/usr/bin/env python3
"""一键同步股价：实时快照 → 补尾巴 → 重建快照。

页面上「更新股价」按钮打的就是这个脚本（web/app.py 的 POST /api/sync-quotes
用 subprocess 拉起它，HTTP 立刻返回，进度由 GET /api/sync-status 轮询）。

为什么分三步
------------
1. **实时快照**（`fetch_valuation_tencent.py`，约 27 秒）
   腾讯 qt.gtimg.cn 批量行情，500 只一批。写 `ext.valuation_quotes`
   （含 OHLCV）。快照的 `close` / `pe_ttm` / `pb` / `total_mv` / `float_mv` 读它 ——
   **第 1 关股息率 = dps_ttm / close 就靠这一步**，所以它必须最快。

2. **补尾巴**（`build_tail.py`，通常 0.2 秒，最坏几分钟）
   湖的 `daily_bars_adj` 停在 cne 回填那天。`build_tail.py` 用
   `trading_calendar` 算出「湖最后一根 ~ 今天」缺了哪些交易日，
   再把 `ext.valuation_quotes` 里已有的 OHLCV 直接搬进 `ext.daily_tail`
   （**0 个网络请求**）；行情里没有的日子才逐票发新浪 K 线补。
   → **「今天没点、明天点」漏掉的那几天点一次就全补齐**，因为缺口是按
   交易日算出来的，不是按「上次点的时间」。

3. **重建快照**（`SnapshotStore.build()`，几十秒）
   基准日取 `max(湖 daily_bars_adj, ext.daily_tail)` 的 max(trade_date) ——
   **不能只取湖的**：湖停在回填那天，用它的日期会把刚补进来的尾巴过滤掉
   （`build_snapshot_sql` 里 raw group 有 `"{asof}" <= DATE '{D}'`）。

为什么不抓腾讯日 K 线
--------------------
腾讯三个 K 线 host（proxy.finance.qq.com / ifzq.gtimg.cn / web.ifzq.gtimg.cn）
全被 WAF 拦成 `501 Not Implemented`（body 是 waf.tencent.com/501page.html），
换 UA / Referer 无效；只有批量行情 `qt.gtimg.cn` 还通。
而且**腾讯 qfq 与湖的 qfq 是两套口径**（茅台 2.119% / 平安 8.247% /
宁德 8.557% 的最大相对差），混用会让 MA 和涨跌幅在回填前后跳变。
所以历史一律用湖的 `daily_bars_adj.qfq_*`，尾巴用未复权 OHLCV ——
湖最后一根的 qfq/close 恒为 1.000000，尾巴存未复权就等于 qfq。

用法
----
    .venv/bin/python scripts/sync_prices.py                # 三步全跑
    .venv/bin/python scripts/sync_prices.py --skip-tail    # 只刷实时价（27 秒）
    .venv/bin/python scripts/sync_prices.py --dry-run      # 只看要跑什么
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PY = sys.executable
LAKE_DB = ROOT / "data/cnequity-demo/duckdb/cnequity.duckdb"
EXT_DB = ROOT / "data/ext/ext.duckdb"
OUT_DIR = ROOT / "data/screener"
STATE = ROOT / "data/ext/logs/price-sync.json"

STAGES = ("quotes", "tail", "snapshot")


def _write(**kw) -> None:
    """统一进度文件，给 GET /api/sync-status 读。写失败不能影响主流程。"""
    try:
        STATE.parent.mkdir(parents=True, exist_ok=True)
        cur: dict = {}
        if STATE.exists():
            try:
                cur = json.loads(STATE.read_text("utf-8"))
            except Exception:
                cur = {}
        cur.update(kw)
        tmp = STATE.with_suffix(".tmp")
        tmp.write_text(json.dumps(cur, ensure_ascii=False, indent=2), "utf-8")
        tmp.replace(STATE)
    except Exception:
        pass


def _run(cmd: list[str], label: str) -> tuple[int, str]:
    """跑一个子进程，实时透传输出。返回 (exit_code, 最后几行)。"""
    print(f"\n── {label} ──", flush=True)
    p = subprocess.Popen(cmd, cwd=str(ROOT), stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT, text=True, bufsize=1)
    tail: list[str] = []
    assert p.stdout is not None
    for line in p.stdout:
        print("   " + line.rstrip(), flush=True)
        tail.append(line.rstrip())
        tail = tail[-6:]
    return p.wait(), "\n".join(tail)


def _base_date() -> tuple[str | None, str]:
    """快照基准日 = max(湖 daily_bars_adj, ext.daily_tail)。返回 (日期, 来源说明)。

    只取湖会让尾巴被 `"{asof}" <= DATE '{D}'` 过滤掉；只取尾巴会在湖回填
    追上来的那天反而变旧。两边取 max 才对。
    """
    import duckdb

    lake_max = tail_max = None
    try:
        con = duckdb.connect(str(LAKE_DB), read_only=True)
        try:
            row = con.execute("SELECT max(trade_date) FROM daily_bars_adj").fetchone()
            lake_max = str(row[0]) if row and row[0] else None
        finally:
            con.close()
    except Exception:
        pass
    try:
        con = duckdb.connect(str(EXT_DB), read_only=True)
        try:
            row = con.execute("SELECT max(trade_date) FROM daily_tail").fetchone()
            tail_max = str(row[0]) if row and row[0] else None
        finally:
            con.close()
    except Exception:
        pass

    if lake_max and tail_max:
        if tail_max > lake_max:
            return tail_max, f"尾巴 {tail_max} > 湖 {lake_max}"
        return lake_max, f"湖 {lake_max} ≥ 尾巴 {tail_max}"
    if tail_max:
        return tail_max, f"只有尾巴 {tail_max}（湖读不到）"
    if lake_max:
        return lake_max, f"只有湖 {lake_max}（尾巴是空的）"
    return None, "湖和尾巴都读不到"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--skip-tail", "--skip-kline", dest="skip_tail",
                    action="store_true",
                    help="只刷实时价（27 秒），不补尾巴")
    ap.add_argument("--skip-quotes", action="store_true")
    ap.add_argument("--skip-snapshot", action="store_true")
    ap.add_argument("--workers", type=int, default=8,
                    help="补尾巴时新浪 K 线的并发数")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    plan = []
    if not args.skip_quotes:
        plan.append(("quotes", [PY, "scripts/fetch_valuation_tencent.py"]))
    if not args.skip_tail:
        plan.append(("tail", [PY, "scripts/build_tail.py",
                              "--workers", str(args.workers)]))
    if not args.skip_snapshot:
        plan.append(("snapshot", None))  # 进程内跑

    if args.dry_run:
        print("要跑的步骤：")
        for name, cmd in plan:
            print(f"  {name:<9} {' '.join(cmd) if cmd else '（进程内重建快照）'}")
        date, why = _base_date()
        print(f"  基准日    {date}（{why}）")
        return 0

    t0 = time.time()
    started = _dt.datetime.now(_dt.timezone.utc).isoformat()
    _write(state="running", stage=plan[0][0] if plan else "idle",
           stage_index=0, stages=[n for n, _ in plan], started_at=started,
           finished_at=None, elapsed_s=0, message="开始同步", error=None)

    for idx, (name, cmd) in enumerate(plan):
        _write(state="running", stage=name, stage_index=idx,
               elapsed_s=round(time.time() - t0, 1),
               message=f"正在跑第 {idx + 1}/{len(plan)} 步：{name}")
        try:
            if name == "snapshot":
                date, why = _base_date()
                if not date:
                    raise RuntimeError(
                        "湖的 daily_bars_adj 和 ext.daily_tail 都读不到，"
                        "先跑一次同步")
                print(f"\n── 重建快照（基准日 {date}；{why}）──", flush=True)
                sys.path.insert(0, str(ROOT / "web"))
                from snapshot import SnapshotStore  # noqa: E402

                snap = SnapshotStore(LAKE_DB, OUT_DIR)
                res = snap.build(date)
                print(f"   {res.get('rows')} 行 × {len(res.get('fields', []))} 字段"
                      f" → {snap.parquet}", flush=True)
                _write(snapshot_date=date, snapshot_rows=res.get("rows"))
            else:
                code, tail = _run(cmd, f"{name}（{idx + 1}/{len(plan)}）")
                if code != 0:
                    raise RuntimeError(f"{name} 退出码 {code}：{tail}")
        except Exception as e:
            _write(state="failed", stage=name, stage_index=idx,
                   finished_at=_dt.datetime.now(_dt.timezone.utc).isoformat(),
                   elapsed_s=round(time.time() - t0, 1),
                   message=f"{name} 失败：{e}", error=str(e))
            print(f"\n❌ {name} 失败：{e}", file=sys.stderr)
            return 1

    el = time.time() - t0
    _write(state="done", stage="idle", stage_index=len(plan),
           finished_at=_dt.datetime.now(_dt.timezone.utc).isoformat(),
           elapsed_s=round(el, 1), message=f"同步完成，用时 {el / 60:.1f} 分钟",
           error=None)
    print(f"\n✅ 全部完成，用时 {el / 60:.1f} 分钟")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
