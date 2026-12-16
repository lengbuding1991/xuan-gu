#!/usr/bin/env bash
# 启动选股网页服务。
#   用法：./run.sh
#   端口：环境变量 SCREENER_PORT（默认 8765），和 web/app.py:649 读的是同一个变量。
#
# 这个脚本只做三件事：检查环境、检查快照、启动服务。它不会替你建 venv，
# 也不会替你跑同步脚本 —— 那两步会动数据、耗时几十秒，得你自己决定什么时候跑。
set -euo pipefail

cd "$(dirname "$0")"

PY=".venv/bin/python"
SNAPSHOT="data/screener/snapshot.parquet"

if [ ! -x "$PY" ]; then
  echo "✗ 找不到 $PY（必须用项目自己的虚拟环境，系统 python 里没有 duckdb/fastapi）" >&2
  echo "  先建环境并装依赖：" >&2
  echo "    python3 -m venv .venv && .venv/bin/pip install -r requirements.txt" >&2
  exit 1
fi

if [ ! -f "$SNAPSHOT" ]; then
  echo "✗ 找不到 $SNAPSHOT，首页和漏斗页会直接报错" >&2
  echo "  先跑一次同步建快照（约 30 秒以上，会写 data/ 下的库和快照）：" >&2
  echo "    .venv/bin/python scripts/sync_prices.py" >&2
  exit 1
fi

PORT="${SCREENER_PORT:-8765}"

echo "▶ 启动 http://127.0.0.1:${PORT}/ （Ctrl+C 停止）"
# exec：让信号直接打到 uvicorn 上，Ctrl+C 能干净退出
exec "$PY" -m uvicorn web.app:app --host 127.0.0.1 --port "$PORT" --log-level warning
