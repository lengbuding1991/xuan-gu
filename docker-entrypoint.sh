#!/usr/bin/env bash
# 容器启动前把湖视图的绝对路径改成本机实际位置，然后才起 uvicorn。
#
# 为什么必须有这一步
# ------------------
# cnequity.duckdb 里 10 个 read_parquet 视图写死了生成它的机器上的路径
# （1673 个 parquet 引用，前缀形如 /Users/<某人>/…/data/cnequity-demo/lake）。
# 拷到 NAS 后前缀失效 → 视图读不到数据 → 页面安静地显示空表，不报错。
# relocate_lake.py 把它改成 /app/data/cnequity-demo/lake。
#
# 幂等：relocate_lake.py 先只读检查，路径已经对就直接退出、不开写锁。
# 所以放在这里每次启动都跑是安全的 —— 平时是纯只读检查。
#
# 注意：这个脚本**不会**替你同步股价。页面上的「更新股价」按钮
# （POST /api/sync-quotes）才是同步入口。
set -euo pipefail

cd /app

echo "▶ 检查湖视图路径…"
python scripts/relocate_lake.py || {
  echo "✗ 湖路径重定位失败，页面会读不到数据。" >&2
  echo "  多半是 data/ 没挂载进来，或者 data/cnequity-demo/lake 拷漏了。" >&2
  exit 1
}

# 快照是首页和漏斗页的数据源。data/screener/ 跟着数据一起拷过来时是有的；
# 万一漏了，这里补建一次（约 30 秒起，需要联网拉腾讯行情）。
if [ ! -f data/screener/snapshot.parquet ]; then
  echo "▶ 找不到 data/screener/snapshot.parquet，先建一次快照（首次启动会慢）…"
  python scripts/sync_prices.py || {
    echo "✗ 首次同步失败。容器里网络不通的话，先把 Mac 上的 data/ 完整拷过来。" >&2
    exit 1
  }
fi

echo "▶ 启动服务 http://0.0.0.0:${SCREENER_PORT:-8765}/"
# exec：让信号直接打到 uvicorn 上，docker stop 能干净退出
exec "$@"
