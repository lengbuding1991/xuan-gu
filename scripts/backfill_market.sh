#!/usr/bin/env bash
# 全量 A 股回填：日线 10 年 + 财报 + 分红 + 股本 + 估值。
# 按 CHUNK 只一批批跑，单批失败不影响后面的；已回填的会被 backfill 的 resume 跳过。
# 用法：scripts/backfill_market.sh [起始批次号] [结束批次号]
set -u
cd "$(dirname "$0")/.."
export CNE_CONFIG=configs/cnequity.demo.toml   # workers=1，实测比 workers=4 快（并发会被源限流拖慢）

CHUNK=400
FROM="${1:-0}"
TO="${2:-999999}"
LOGDIR=data/cnequity-demo/logs
mkdir -p "$LOGDIR"
LOG="$LOGDIR/backfill-market-$(date +%Y%m%d-%H%M%S).log"
echo "LOG=$LOG" | tee -a "$LOG"

# 1) 生成全市场股票清单（排除 ETF/CDR，只要 stock）
.venv/bin/python - > "$LOGDIR/stock-symbols.txt" <<'PY'
import duckdb
con = duckdb.connect("data/cnequity-demo/duckdb/cnequity.duckdb", read_only=True)
rows = con.execute("SELECT symbol FROM instruments WHERE asset_type='stock' ORDER BY symbol").fetchall()
print("\n".join(r[0] for r in rows))
PY
TOTAL=$(wc -l < "$LOGDIR/stock-symbols.txt" | tr -d ' ')
NCHUNK=$(( (TOTAL + CHUNK - 1) / CHUNK ))
echo "股票总数=$TOTAL  每批=$CHUNK  批次数=$NCHUNK" | tee -a "$LOG"

run_ds() {   # $1=数据集  $2=起始日期  $3=symbols(可空)
  local ds="$1" start="$2" syms="${3:-}"
  echo "=========== $ds  start=$start  symbols=${syms:-全市场}  $(date +%H:%M:%S) ===========" | tee -a "$LOG"
  if [ -n "$syms" ]; then
    timeout 7200 .venv/bin/cne backfill "$ds" --symbols "$syms" --start "$start" >>"$LOG" 2>&1
  elif [ -n "$start" ]; then
    timeout 7200 .venv/bin/cne backfill "$ds" --start "$start" >>"$LOG" 2>&1
  else
    timeout 7200 .venv/bin/cne backfill "$ds" >>"$LOG" 2>&1
  fi
  echo ">>> $ds exit=$?  $(date +%H:%M:%S)" | tee -a "$LOG"
}

# 2) 日线：按批跑，10 年
for ((i=FROM; i<TO && i<NCHUNK; i++)); do
  syms=$(sed -n "$((i*CHUNK+1)),$(( (i+1)*CHUNK ))p" "$LOGDIR/stock-symbols.txt" | paste -sd, -)
  [ -z "$syms" ] && continue
  echo "########## daily_bars 批次 $i/$NCHUNK  $(date +%H:%M:%S) ##########" | tee -a "$LOG"
  run_ds daily_bars 2015-01-01 "$syms"
done

# 3) 财报 / 分红 / 股本 / 估值：这些数据集按日期扫全市场，不需要 --symbols
run_ds financial_statement_items 2015-01-01
run_ds corporate_actions 2015-01-01
run_ds share_structure 2015-01-01
run_ds valuation_metrics 2015-01-01
run_ds shareholder_counts ""

echo "ALL DONE  $(date +%Y-%m-%d %H:%M:%S)  log=$LOG" | tee -a "$LOG"
