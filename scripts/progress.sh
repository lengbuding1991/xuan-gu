#!/usr/bin/env bash
# 终端里看回填进度。网页版更直观：http://127.0.0.1:8765/progress
set -u
cd "$(dirname "$0")/.."
TMP=$(mktemp -t screener-progress.XXXXXX)
trap 'rm -f "$TMP"' EXIT
curl -s http://127.0.0.1:8765/api/progress > "$TMP" || { echo "读不到进度接口，服务没起？"; exit 1; }
.venv/bin/python - "$TMP" <<'PY'
import json, sys
d = json.load(open(sys.argv[1], encoding="utf-8"))
lg = d.get("log") or {}
print(f"目标 {d['target_symbols']} 只 A 股    读取于 {d['generated_at']}")
if lg.get("running"):
    print(f"正在跑 {lg['running']}    日志 {lg.get('path', '')}")
if lg.get("stuck"):
    print(f"卡在 {lg['stuck']}（进程已停，这一步没跑完）    日志 {lg.get('path', '')}")
if lg.get("age_seconds") is not None:
    a = lg["age_seconds"]
    print(f"日志最后写入 {a:.0f} 秒前" + ("   ← 5 分钟没动了，可能卡住" if a > 300 else ""))
print()
for r in d["datasets"]:
    pct = f"{r['pct']:>5}%" if r["pct"] is not None else "    -"
    lp = r.get("log_progress")
    if lp:
        # 两种口径：财报类按报告期走 RPT_ 分页，日线/估值按股票数走。
        # 2026-12-10 踩过：把股票数当报告期渲染，页面会显示「47/48 个报告期」
        # 而实际只跑了 50/5224 只。
        if lp.get("mode") == "symbols":
            unit, cur = "只", lp.get("current_period") or ""
        else:
            unit, cur = "个报告期", f"正在抓 {lp.get('current_period') or ''}"
        print(f"  {r['label']:<14} {r['status']:<8} {pct}  "
              f"{lp['periods_done']}/{lp['periods_total']} {unit}  "
              f"{lp['rows_fetched']:>9} 行已抓  {cur}")
        print(f"  {'':<14} {'':<8} {'':>6}  （落库要等这步跑完，湖里还是旧的 "
              f"{r['symbols']} 只 / {r['rows']} 行）")
    else:
        print(f"  {r['label']:<14} {r['status']:<8} {pct}  {r['symbols']:>5} 只  "
              f"{r['rows']:>9} 行  {r['detail']}")
print()
print("末行:", (lg.get("last_line") or "")[:150])
PY
