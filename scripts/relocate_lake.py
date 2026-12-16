#!/usr/bin/env python3
"""把湖 duckdb 里 read_parquet 视图的绝对路径改成本机（或容器）里的实际路径。

为什么需要它
------------
`data/cnequity-demo/duckdb/cnequity.duckdb` 只有 1.5 MB，但它里面 10 个视图
（`instruments` / `daily_bars_including_otc` / `corporate_actions` /
`financial_statement_items` / `shareholder_counts` / `share_structure` /
`trading_calendar` / `trading_status` / `valuation_metrics` /
`adj_factors_including_otc`）是 `read_parquet(list_value('...', '...'))` 写死的
**绝对路径**，合计 1673 个 parquet 引用，前缀全是生成这份湖的那台机器上的路径
（本机是 `/Users/hina/Documents/deepseek-harness/选股系统/data/cnequity-demo/lake`）。

把 `data/` 拷到 NAS 后前缀失效 → 10 个视图全部读不到数据，页面会安静地显示空表，
不报错。所以拷完数据必须跑一次这个脚本，把前缀改成新位置。

`daily_bars` / `daily_bars_adj` 是引用上面这些视图的二级视图，不用管。

幂等
----
先只读打开检查一遍：所有视图的前缀都已经是目标路径就直接退出，**不开写锁**。
所以放在容器 entrypoint 里每次启动都跑是安全的 —— 平时是纯只读检查，
只有真的换过数据位置时才写一次。

用法
----
    python scripts/relocate_lake.py              # 改到本项目默认位置
    python scripts/relocate_lake.py --check      # 只检查不改，路径不对时退出码 1
    python scripts/relocate_lake.py --lake-dir /somewhere/lake
    SCREENER_LAKE_DB=/app/data/.../cnequity.duckdb python scripts/relocate_lake.py
"""
from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent

# 和 web/app.py:54 读的是同一个环境变量，保证「网页看到的湖」和「这里改的湖」是同一个。
LAKE_DB = Path(
    os.environ.get(
        "SCREENER_LAKE_DB",
        ROOT / "data/cnequity-demo/duckdb/cnequity.duckdb",
    )
)

# 视图 SQL 里路径的形状：'<前缀>/data/main/<数据集>/<分区>/part-merged.<hash>.parquet'
# 只认 '/data/main/' 这个锚点，前缀本身可以含中文、空格、任意层级。
_PATH_RE = re.compile(r"'(?P<prefix>[^']*?)/data/main/")
# duckdb_views() 的 sql 列是完整 DDL：CREATE VIEW <名字> AS SELECT ...
_VIEW_DDL_RE = re.compile(
    r"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?VIEW\s+.*?\s+AS\s+(?P<body>.*)$",
    re.I | re.S,
)


def _views(con: duckdb.DuckDBPyConnection) -> list[tuple[str, str]]:
    return con.execute(
        "SELECT view_name, sql FROM duckdb_views() "
        "WHERE sql ILIKE '%read_parquet%' ORDER BY view_name"
    ).fetchall()


def _prefixes(sql: str) -> set[str]:
    return {m.group("prefix") for m in _PATH_RE.finditer(sql or "")}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument(
        "--lake-dir",
        default=None,
        help="湖 parquet 根目录（默认 <lake_db>/../../lake，即 data/cnequity-demo/lake）",
    )
    ap.add_argument(
        "--check",
        action="store_true",
        help="只检查不改。路径已经对就退出 0，不对退出 1（给 CI / 健康检查用）",
    )
    args = ap.parse_args()

    if not LAKE_DB.exists():
        print(f"✗ 找不到湖库文件：{LAKE_DB}", file=sys.stderr)
        print("  确认 data/ 已经拷过来，或者用 SCREENER_LAKE_DB 指到实际位置。", file=sys.stderr)
        return 2

    # 用 abspath 不用 resolve()：resolve() 会把符号链接解成真实路径，
    # 而视图里存的必须是我们实际要用的那个路径（软链和真身都能读，
    # 但写成真身会让「换回软链指向别处」失去意义）。
    lake_dir = (
        Path(os.path.abspath(args.lake_dir))
        if args.lake_dir
        else Path(os.path.abspath(LAKE_DB.parent.parent / "lake"))
    )
    if not (lake_dir / "data" / "main").is_dir():
        print(f"✗ 湖数据目录不存在：{lake_dir / 'data' / 'main'}", file=sys.stderr)
        print("  parquet 没拷过来，或者 --lake-dir 指错了。", file=sys.stderr)
        return 2

    target = lake_dir.as_posix()

    # ── 第一遍：只读检查，不拿写锁 ──────────────────────────────
    con = duckdb.connect(str(LAKE_DB), read_only=True)
    try:
        rows = _views(con)
        if not rows:
            print(f"✗ {LAKE_DB.name} 里一个 read_parquet 视图都没有 —— 这不是预期的湖库。",
                  file=sys.stderr)
            return 2
        stale: list[tuple[str, set[str]]] = []
        for name, sql in rows:
            pf = _prefixes(sql)
            if pf and pf != {target}:
                stale.append((name, pf))
        total_refs = sum(len(_PATH_RE.findall(sql or "")) for _, sql in rows)
    finally:
        con.close()

    if not stale:
        print(f"✓ {len(rows)} 个视图的路径已经是 {target}（{total_refs} 个 parquet 引用），无需改动")
        return 0

    print(f"发现 {len(stale)}/{len(rows)} 个视图的路径不是 {target}：")
    for name, pf in stale[:5]:
        print(f"  {name:32} 现在指向 {sorted(pf)}")
    if len(stale) > 5:
        print(f"  … 另有 {len(stale) - 5} 个")

    if args.check:
        print("✗ 需要重定位（去掉 --check 才会改）", file=sys.stderr)
        return 1

    # ── 第二遍：真的改 ─────────────────────────────────────────
    con = duckdb.connect(str(LAKE_DB))
    try:
        changed = 0
        for name, sql in rows:
            if not any(name == n for n, _ in stale):
                continue
            m = _VIEW_DDL_RE.match(sql)
            if not m:
                print(f"✗ 解析不出 {name} 的 DDL，放弃（库没被改动）", file=sys.stderr)
                return 2
            body = _PATH_RE.sub(f"'{target}/data/main/", m.group("body"))
            con.execute(f'CREATE OR REPLACE VIEW "{name}" AS {body}')
            changed += 1
        left = con.execute(
            "SELECT count(*) FROM duckdb_views() WHERE sql LIKE '%/data/main/%' "
            "AND sql NOT LIKE ?", [f"%{target}/data/main/%"]
        ).fetchone()[0]
    finally:
        con.close()

    if left:
        print(f"✗ 改完还有 {left} 个视图指向别处", file=sys.stderr)
        return 2

    # ── 第三遍：验证真的读得到数据（不是「没报错」就算成功）────────
    con = duckdb.connect(str(LAKE_DB), read_only=True)
    try:
        n_inst = con.execute("SELECT count(*) FROM instruments").fetchone()[0]
        n_bars, last = con.execute(
            "SELECT count(*), max(trade_date) FROM daily_bars_adj"
        ).fetchone()
        n_act = con.execute("SELECT count(*) FROM corporate_actions").fetchone()[0]
    finally:
        con.close()

    print(f"✓ 已重定位 {changed} 个视图 → {target}")
    print(f"  instruments        {n_inst} 行")
    print(f"  daily_bars_adj     {n_bars} 行，最后一根 {last}")
    print(f"  corporate_actions  {n_act} 行")
    if n_inst == 0 or n_bars == 0:
        print("✗ 视图改完了但读不到数据 —— parquet 目录和视图对不上。", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
