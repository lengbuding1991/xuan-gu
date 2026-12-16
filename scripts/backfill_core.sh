#!/usr/bin/env bash
# 全市场「漏斗核心」回填：只拉快照真正用得到的窗口，不拉 10 年日线。
#
# 为什么不是 10 年：
#   web/fields.py:199  hist CTE 窗口 = 基准日 - 400 天，最多用到 rn=61
#   web/detail.py      涨跌幅最多 ago(250)，52 周高低 LIMIT 250
#   → 400 日历年 ≈ 270 交易日，已经全覆盖。10 年是 9.3 倍浪费。
#
# 股价怎么办：漏斗只要「最新收盘价」，腾讯批量行情 500 只/批、
# 全市场 5582 只 3.2 秒；详情页 K 线按需调腾讯（10 年 0.3s/票）。
#
# 用法：scripts/backfill_core.sh [日线起始日]
set -u
cd "$(dirname "$0")/.."
export CNE_CONFIG=configs/cnequity.demo.toml   # workers=1，实测比 workers=4 快（并发会被源限流拖慢）

DAILY_START="${1:-2025-10-01}"     # 400 天窗口，默认够用
LOGDIR=data/cnequity-demo/logs
mkdir -p "$LOGDIR"
LOG="$LOGDIR/backfill-core-$(date +%Y%m%d-%H%M%S).log"
echo "LOG=$LOG" | tee -a "$LOG"

CHUNK=400
.venv/bin/python - > "$LOGDIR/stock-symbols.txt" <<'PY'
import duckdb
con = duckdb.connect("data/cnequity-demo/duckdb/cnequity.duckdb", read_only=True)
rows = con.execute("SELECT symbol FROM instruments WHERE asset_type='stock' ORDER BY symbol").fetchall()
print("\n".join(r[0] for r in rows))
PY
TOTAL=$(wc -l < "$LOGDIR/stock-symbols.txt" | tr -d ' ')
NCHUNK=$(( (TOTAL + CHUNK - 1) / CHUNK ))
echo "股票总数=$TOTAL  每批=$CHUNK  批次数=$NCHUNK  日线起始=$DAILY_START" | tee -a "$LOG"

run_ds() {   # $1=数据集  $2=起始日期(可空)  $3=symbols(可空)
  local ds="$1" start="${2:-}" syms="${3:-}"
  echo "=========== $ds  start=${start:-水位线}  symbols=${syms:-全市场}  $(date +%H:%M:%S) ===========" | tee -a "$LOG"
  if [ -n "$syms" ]; then
    timeout 7200 .venv/bin/cne backfill "$ds" --symbols "$syms" --start "$start" >>"$LOG" 2>&1
  elif [ -n "$start" ]; then
    timeout 7200 .venv/bin/cne backfill "$ds" --start "$start" >>"$LOG" 2>&1
  else
    timeout 7200 .venv/bin/cne backfill "$ds" >>"$LOG" 2>&1
  fi
  echo ">>> $ds exit=$?  $(date +%H:%M:%S)" | tee -a "$LOG"
}

# 1) 先补漏斗第 2/3 关要的：财报、股本、分红。股价走腾讯，不等日线。
run_ds financial_statement_items 2015-01-01
run_ds share_structure           2015-01-01
run_ds corporate_actions         2015-01-01

# 2) 日线只拉 400 天窗口（每票 1 个请求量级，不是 10 年）
for ((i=0; i<NCHUNK; i++)); do
  syms=$(sed -n "$((i*CHUNK+1)),$(( (i+1)*CHUNK ))p" "$LOGDIR/stock-symbols.txt" | paste -sd, -)
  [ -z "$syms" ] && continue
  echo "########## daily_bars 批次 $i/$NCHUNK  $(date +%H:%M:%S) ##########" | tee -a "$LOG"
  run_ds daily_bars "$DAILY_START" "$syms"
done

# 3) 股东户数：详情页用
#
# valuation_metrics 不在这里跑了 —— 2026-12-10 停掉，原因：
#   · baostock 那个 socket 没有超时，源端不回包就永久挂着。实测进程 CPU 时间
#     冻结在 29.11s、TCP 挂在 114.94.20.42:10030 不动，45 分钟后死掉，一行没落库。
#   · 29.3 秒/只 × 5224 只 = 42.5 小时。
#   · 详情页的 PE/PB 早就走腾讯实时接口了（web/detail.py:55,59），
#     这张表只剩筛选器里 6 个字段在用（web/fields.py:722-732）。
#   改用 scripts/fetch_valuation_tencent.py：全市场 3.2 秒补 pe_ttm/pb/total_mv/float_mv。
run_ds shareholder_counts ""

echo "ALL DONE  $(date +%Y-%m-%d %H:%M:%S)  log=$LOG" | tee -a "$LOG"
