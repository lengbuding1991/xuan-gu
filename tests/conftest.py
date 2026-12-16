"""tests/ 的公共设置 + 造临时数据的小工具。

为什么需要这个文件：

1. **web/ 里是平铺 import**（web/app.py 写的是 `import fields as F`、`from detail import ...`），
   不把 web/ 放进 sys.path 就 ModuleNotFoundError。
2. **import app 有副作用**：web/app.py 在模块级就 `store = SnapshotStore(LAKE_DB, OUT_DIR)`，
   而 SnapshotStore.__init__ 会 `out_dir.mkdir(parents=True, exist_ok=True)`。
   不先把 SCREENER_OUT_DIR 指到临时目录，跑一次测试就会在真实的 data/screener/ 下建目录 ——
   测试不允许碰真实数据目录，所以这些环境变量必须在 `import app` **之前**设好。
3. 造快照 / 造迷你湖的 fixture 统一放这里，测试文件里只写「防哪个坑」的断言。

跑法（在项目根目录）：

    .venv/bin/python -m unittest discover -s tests -v

.venv 里没有 pytest，也不装：全部用标准库 unittest（`python -m unittest discover` 会把
tests/ 插进 sys.path，所以每个测试模块 `import conftest` 就能触发这里的设置）。
"""

from __future__ import annotations

import atexit
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
WEB = ROOT / "web"

for _p in (str(WEB), str(ROOT)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

# ── 把所有会碰真实数据的路径指到临时目录（必须在 import app / snapshot 之前）──────
# 故意覆盖外部环境变量：哪怕 shell 里 export 过 SCREENER_OUT_DIR 指向真实 data/，
# 测试也一律写临时目录。
_TMP_ROOT = Path(tempfile.mkdtemp(prefix="screener-tests-"))
atexit.register(shutil.rmtree, _TMP_ROOT, ignore_errors=True)

os.environ["SCREENER_OUT_DIR"] = str(_TMP_ROOT / "screener")
os.environ["SCREENER_LAKE_DB"] = str(_TMP_ROOT / "lake-does-not-exist.duckdb")
# ext 库故意指向一个不存在的文件：SnapshotStore._attach_ext 挂不上就返回 False，
# 依赖 ext.* 的字段被 plan_build 跳过 —— 测试因此完全不依赖 data/ext/ext.duckdb。
os.environ["SCREENER_EXT_DB"] = str(_TMP_ROOT / "ext-does-not-exist.duckdb")

TMP_ROOT = _TMP_ROOT


# ── fixture 小工具 ────────────────────────────────────────────────────────────
def new_tmp_dir(name: str) -> Path:
    """建一个干净的临时目录（同名先删）。"""
    d = TMP_ROOT / name
    if d.exists():
        shutil.rmtree(d)
    d.mkdir(parents=True)
    return d


def write_parquet(path: Path, columns: list[tuple[str, str]], rows: list[tuple]) -> Path:
    """按显式类型写一个小 parquet。

    columns: [(列名, DuckDB 类型)]，rows: [tuple]。类型写死是为了不让 DuckDB 推断出
    和真实快照不一样的类型（比如把代码推断成 BIGINT）。
    """
    import duckdb

    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            "CREATE TABLE t ("
            + ", ".join(f'"{name}" {ty}' for name, ty in columns)
            + ")"
        )
        if rows:
            marks = ", ".join("?" * len(columns))
            con.executemany(f"INSERT INTO t VALUES ({marks})", rows)
        con.execute(f"COPY t TO '{path.as_posix()}' (FORMAT PARQUET)")
    finally:
        con.close()
    return path


def make_snapshot(
    out_dir: Path,
    columns: list[tuple[str, str]],
    rows: list[tuple],
    *,
    meta_fields: list[str] | None = None,
    built_at: str = "2026-01-05T00:00:00",
):
    """在 out_dir 里造一份 snapshot.parquet + snapshot.json，返回 SnapshotStore。

    meta_fields 故意可以和 parquet 的实际列不一致 —— 那正是「重建期间读到旧 meta +
    新 parquet」的真实场景，actual_cols() 那组测试靠它。
    """
    from snapshot import SnapshotStore

    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    write_parquet(out_dir / "snapshot.parquet", columns, rows)
    cols = [name for name, _ in columns]
    meta = {
        "date": "2026-01-05",
        "built_at": built_at,
        "rows": len(rows),
        "fields": list(meta_fields if meta_fields is not None else cols),
        "skipped": {},
        "warnings": [],
        "cte_errors": {},
        "build_seconds": 0.0,
        "sql": "",
    }
    (out_dir / "snapshot.json").write_text(
        json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return SnapshotStore(
        TMP_ROOT / "lake-does-not-exist.duckdb",
        out_dir,
        TMP_ROOT / "ext-does-not-exist.duckdb",
    )


def make_lake(path: Path, instruments_rows: list[tuple]) -> Path:
    """造一个只有 instruments 表的迷你湖。

    build() 只需要 instruments（symbol / name / asset_type / delist_date）就能建出
    只有 symbol+name 的快照；其余数据集缺失时 plan_build 会把对应字段记进 skipped。
    写完必须关连接 —— build() 是 read_only 打开的，同一文件上不能再有写连接。
    """
    import duckdb

    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    try:
        con.execute(
            "CREATE TABLE instruments ("
            "symbol VARCHAR, name VARCHAR, asset_type VARCHAR, delist_date DATE)"
        )
        if instruments_rows:
            con.executemany(
                "INSERT INTO instruments VALUES (?, ?, ?, ?)", instruments_rows
            )
    finally:
        con.close()
    return path
