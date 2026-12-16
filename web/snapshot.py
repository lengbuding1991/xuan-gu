"""快照：把 long 格式的湖压成「一只股票一行」的 wide 表，物化成 parquet，再查询。

为什么要物化
------------
CNEquity 的 90 个数据集都是 symbol × 日期。选股要的是 wide 快照，而算这张快照
要扫全量历史（财务表尤其大）。如果每次筛选都现算，点一下条件就要等几秒到几十秒。
所以分两步：

  1. build(date)  —— 按基准日算出全部字段的 wide 快照，COPY 成一个 parquet。
                     全市场 5900 只 × 110 列也就几 MB，算一次几十秒。
  2. query(...)   —— 在 parquet 上做筛选/排序/分页，毫秒级。

parquet 放在 data/screener/ 下，和湖完全隔离：查询用内存 DuckDB 读 parquet，
不碰湖的锁，也不会和 cne 的写操作打架。

安全约定（别改）
----------------
  * 表名/列名/别名全部来自 fields.py，不接受客户端输入；
  * 客户端只能传 field key，query() 会用 FIELD_BY_KEY 白名单校验；
  * 筛选值一律走 DuckDB 参数绑定（?），不拼进 SQL；
  * 基准日先过正则 + datetime 校验，再拼进 DATE '...' 字面量。
"""

from __future__ import annotations

import datetime as _dt
import json
import os
import re
import threading
import time
from dataclasses import dataclass, field as _dc_field
from pathlib import Path
from typing import Any

import duckdb

from fields import (
    CTES,
    DEFAULT_KEYS,
    FIELD_BY_KEY,
    FIELDS,
    FIN_HELPER_CTES,
    FUNNEL_FIELDS,
    FUNNEL_ROUNDS,
    Field,
    funnel_fields,
)

# ──────────────────────────────────────────────────────────────────────────
# 校验工具
# ──────────────────────────────────────────────────────────────────────────
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_IDENT_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_STRING_LIT_RE = re.compile(r"'[^']*'")

# 表达式里会出现但不是列名的词
_SQL_WORDS = frozenset(
    """NULLIF NULL CASE WHEN THEN ELSE END DATE INTERVAL CAST AS AND OR NOT IS
    TRUE FALSE IN LIKE ILIKE BETWEEN DISTINCT FROM datediff day year month
    abs coalesce greatest least round floor ceil sign sqrt pow log exp
    ifnull try_cast typeof epoch ms""".split()
)

MAX_LIMIT = 2000
DEFAULT_LIMIT = 200

# 各数据类型允许的运算符
OPS_BY_DTYPE: dict[str, tuple[str, ...]] = {
    "num": ("gt", "gte", "lt", "lte", "eq", "ne", "between", "is_null", "not_null"),
    "str": ("eq", "ne", "contains", "not_contains", "starts_with", "in", "is_null", "not_null"),
    "date": ("gt", "gte", "lt", "lte", "eq", "between", "is_null", "not_null"),
    "bool": ("eq", "ne", "is_null", "not_null"),
}

# 漏斗拼 SQL 用：运算符 → SQL 片段。和 _where() 里的分支保持一致，
# 漏斗只用到大小比较四种。
OP_SQL: dict[str, str] = {
    "gt": ">",
    "gte": ">=",
    "lt": "<",
    "lte": "<=",
}

def _like_escape(s: Any) -> str:
    """转义 LIKE/ILIKE 模式里的 `%` `_` `\\`，配合 SQL 里的 `ESCAPE '\\'` 用。

    不转义的话用户输 `50%` 会匹配任何含「50」的票，输 `_` 匹配任意单字符 ——
    搜索框直接变成模糊匹配，页面上看不出为什么结果这么多。
    """
    return (
        str(s)
        .replace("\\", "\\\\")
        .replace("%", "\\%")
        .replace("_", "\\_")
    )


OP_LABELS: dict[str, str] = {
    "gt": "大于",
    "gte": "大于等于",
    "lt": "小于",
    "lte": "小于等于",
    "eq": "等于",
    "ne": "不等于",
    "between": "介于",
    "in": "属于",
    "contains": "包含",
    "not_contains": "不包含",
    "starts_with": "开头是",
    "is_null": "为空",
    "not_null": "不为空",
}


class ScreenError(Exception):
    """客户端输入有问题（400），不是服务端故障（500）。"""


def check_date(value: Any) -> str:
    """校验并规范化 YYYY-MM-DD。不合法就抛 ScreenError。"""
    if not isinstance(value, str) or not _DATE_RE.match(value):
        raise ScreenError(f"基准日必须是 YYYY-MM-DD 格式，收到：{value!r}")
    try:
        _dt.date.fromisoformat(value)
    except ValueError as exc:
        raise ScreenError(f"基准日不是有效日期：{value!r}（{exc}）") from exc
    return value


def check_keys(keys: Any, *, allow_empty: bool = False) -> list[str]:
    """白名单校验字段 key 列表。"""
    if not isinstance(keys, list):
        raise ScreenError("fields 必须是数组")
    out: list[str] = []
    for k in keys:
        if not isinstance(k, str) or k not in FIELD_BY_KEY:
            raise ScreenError(f"未知字段：{k!r}")
        if k not in out:
            out.append(k)
    if not out and not allow_empty:
        raise ScreenError("至少要选一个字段")
    return out


def expr_idents(expr: str) -> list[str]:
    """抽表达式里引用的列名（去掉字符串字面量和 SQL 关键字）。"""
    stripped = _STRING_LIT_RE.sub(" ", expr)
    out: list[str] = []
    for m in _IDENT_RE.finditer(stripped):
        tok = m.group(0)
        if tok.lower() in _SQL_WORDS or tok in _SQL_WORDS:
            continue
        if tok not in out:
            out.append(tok)
    return out


# ──────────────────────────────────────────────────────────────────────────
# 快照 SQL 生成
# ──────────────────────────────────────────────────────────────────────────
@dataclass
class BuildPlan:
    """一次快照构建需要的全部 SQL 片段。"""

    dim_cols: list[str] = _dc_field(default_factory=list)          # instruments 列
    # (数据集, asof 列, where) -> [(字段 key, 数据集里的列名), ...]
    # 注意必须存 key：字段 key 和源列名不一定同名（bar_date <- trade_date 等）
    raw_groups: dict[tuple[str, str, str], list[tuple[str, str]]] = _dc_field(
        default_factory=dict
    )
    ctes: list[str] = _dc_field(default_factory=list)              # CTES 键名（含 helper）
    cte_cols: dict[str, list[str]] = _dc_field(default_factory=dict)
    exprs: list[tuple[str, str]] = _dc_field(default_factory=list)  # (key, sql)
    skipped: dict[str, str] = _dc_field(default_factory=dict)       # key -> 原因
    warnings: list[str] = _dc_field(default_factory=list)


def _raw_alias(idx: int) -> str:
    return f"r{idx}"


def _cte_alias(name: str) -> str:
    return f"c_{name}"


def _cte_sql(name: str) -> str:
    """CTE 正文（helper 优先）。fields.py 里 CTE 之间的引用写的是 c_<名字> 别名。"""
    return FIN_HELPER_CTES.get(name) or CTES.get(name, "")


def _cte_deps(name: str) -> list[str]:
    """name 这个 CTE 依赖哪些 helper（按依赖顺序）。"""
    sql = _cte_sql(name)
    return [h for h in FIN_HELPER_CTES if _cte_alias(h) in sql]


def _cte_chain(name: str) -> list[str]:
    """把 name 及其（递归）helper 依赖展平成可执行的 WITH 顺序。"""
    out: list[str] = []
    for dep in _cte_deps(name):
        for x in _cte_chain(dep):
            if x not in out:
                out.append(x)
    if name not in out:
        out.append(name)
    return out


def plan_build(
    *,
    available_tables: set[str],
    instruments_cols: set[str],
    cte_columns: dict[str, list[str]],
    field_keys: list[str] | None = None,
) -> BuildPlan:
    """根据可用表/CTE 列，决定哪些字段能算、怎么算。

    field_keys=None 表示全量（构建物化快照时用）。
    """
    plan = BuildPlan()
    col_owner: dict[str, str] = {}
    for cte, cols in cte_columns.items():
        for c in cols:
            if c == "symbol":
                continue
            col_owner[c] = cte

    visited: set[str] = set()
    raw_index: dict[tuple[str, str, str], int] = {}

    def add_cte(name: str) -> bool:
        if name in plan.ctes:
            return True
        if name not in cte_columns:
            plan.warnings.append(f"CTE {name} 不可用（依赖的数据集缺失或查询失败）")
            return False
        for helper in _cte_deps(name):
            if helper not in plan.ctes and helper in cte_columns:
                plan.ctes.insert(0, helper)
        plan.ctes.append(name)
        return True

    def add_field(key: str) -> bool:
        if key in visited:
            return key not in plan.skipped
        visited.add(key)
        # 未知字段名要报 400，不能让它冒成 KeyError → 500
        f = FIELD_BY_KEY.get(key)
        if f is None:
            raise ScreenError(f"未知字段：{key!r}")

        if f.kind == "dim":
            if f.col not in instruments_cols:
                plan.skipped[key] = f"instruments 缺少列 {f.col}"
                return False
            if f.col not in plan.dim_cols:
                plan.dim_cols.append(f.col)
            return True

        if f.kind == "raw":
            if f.src not in available_tables:
                plan.skipped[key] = f"数据集 {f.src} 不在湖里"
                return False
            gkey = (f.src, f.asof, f.where)
            if gkey not in plan.raw_groups:
                raw_index[gkey] = len(raw_index)
                plan.raw_groups[gkey] = []
            if not any(k == key for k, _ in plan.raw_groups[gkey]):
                plan.raw_groups[gkey].append((key, f.col))
            return True

        if f.kind == "cte":
            if not add_cte(f.cte):
                plan.skipped[key] = f"CTE {f.cte} 不可用"
                return False
            if f.col not in cte_columns.get(f.cte, []):
                plan.skipped[key] = f"CTE {f.cte} 没有列 {f.col}"
                return False
            cols = plan.cte_cols.setdefault(f.cte, [])
            if f.col not in cols:
                cols.append(f.col)
            return True

        if f.kind == "expr":
            # 先把依赖拉进来
            for ident in expr_idents(f.expr):
                if ident in FIELD_BY_KEY:
                    if not add_field(ident):
                        plan.skipped[key] = f"依赖字段 {ident} 不可用"
                        return False
                elif ident in col_owner:
                    cte = col_owner[ident]
                    if not add_cte(cte):
                        plan.skipped[key] = f"依赖 CTE {cte} 不可用"
                        return False
                    cols = plan.cte_cols.setdefault(cte, [])
                    if ident not in cols:
                        cols.append(ident)
                else:
                    plan.skipped[key] = f"表达式引用了未知列 {ident}"
                    plan.warnings.append(f"字段 {key} 的表达式引用了未知列 {ident}，已跳过")
                    return False
            plan.exprs.append((key, f.expr))
            return True

        plan.skipped[key] = f"未知字段类型 {f.kind}"
        return False

    keys = field_keys if field_keys is not None else [f.key for f in FIELDS]
    for k in keys:
        add_field(k)

    # CTE 之间有依赖：fin 依赖 fin_dedup / fin_cur，必须排在后面
    order = {"fin_dedup": 0, "fin_cur": 1}
    plan.ctes.sort(key=lambda n: order.get(n, 5))
    return plan


def build_snapshot_sql(plan: BuildPlan, date: str, *, field_keys: list[str]) -> str:
    """生成 wide 快照 SQL（不含筛选/排序）。{D} 已在 date 校验后替换。"""
    D = date
    parts: list[str] = []

    for name in plan.ctes:
        parts.append(f"{_cte_alias(name)} AS ({_cte_sql(name).format(D=D)})")

    for gkey, cols in plan.raw_groups.items():
        src, asof, where = gkey
        alias = _raw_alias(list(plan.raw_groups).index(gkey))
        sel = ", ".join(f'arg_max("{col}", "{asof}") AS "{key}"' for key, col in cols)
        cond = f'"{asof}" <= DATE \'{D}\''
        if where:
            cond += f" AND {where.format(D=D)}"
        parts.append(
            f"{alias} AS (SELECT symbol, {sel} FROM {src} WHERE {cond} GROUP BY symbol)"
        )

    base_cols: list[str] = [f'i."{c}" AS "{c}"' for c in plan.dim_cols]
    joins: list[str] = []
    for gkey, cols in plan.raw_groups.items():
        alias = _raw_alias(list(plan.raw_groups).index(gkey))
        joins.append(f"LEFT JOIN {alias} ON {alias}.symbol = i.symbol")
        base_cols += [f'{alias}."{key}" AS "{key}"' for key, _ in cols]
    for name in plan.ctes:
        if name in FIN_HELPER_CTES:
            continue
        alias = _cte_alias(name)
        joins.append(f"LEFT JOIN {alias} ON {alias}.symbol = i.symbol")
        base_cols += [f'{alias}."{c}" AS "{c}"' for c in plan.cte_cols.get(name, [])]

    parts.append(
        "base AS (\n    SELECT "
        + ",\n           ".join(base_cols)
        + "\n    FROM instruments i\n    "
        + "\n    ".join(joins)
        + f"\n    WHERE i.asset_type = 'stock'"
        + f"\n      AND (i.delist_date IS NULL OR i.delist_date > DATE '{D}')"
        + "\n)"
    )

    if plan.exprs:
        expr_sql = ",\n           ".join(
            f'({e.format(D=D)}) AS "{k}"' for k, e in plan.exprs
        )
        parts.append(f"enriched AS (\n    SELECT *,\n           {expr_sql}\n    FROM base\n)")
        final_from = "enriched"
    else:
        final_from = "base"

    out_cols = ", ".join(f'"{k}"' for k in field_keys)
    return (
        "WITH " + ",\n".join(parts)
        + f"\nSELECT {out_cols}\nFROM {final_from}\n"
    )


# ──────────────────────────────────────────────────────────────────────────
# 物化快照存储
# ──────────────────────────────────────────────────────────────────────────
class SnapshotStore:
    """物化快照（parquet）+ 查询。"""

    def __init__(self, lake_db: Path, out_dir: Path, ext_db: Path | None = None) -> None:
        self.lake_db = Path(lake_db)
        self.out_dir = Path(out_dir)
        self.out_dir.mkdir(parents=True, exist_ok=True)
        self.parquet = self.out_dir / "snapshot.parquet"
        self.meta_path = self.out_dir / "snapshot.json"
        # AKShare 扩展库（可选）。默认按湖的同级目录推：
        #   data/cnequity-demo/duckdb/cnequity.duckdb → data/ext/ext.duckdb
        # 挂不上不算错 —— 依赖 ext.* 的 CTE 会在 probe_ctes 里被记成失败，
        # 对应字段由 plan_build 自动跳过，前端显示成「这个字段当前没数据」。
        self.ext_db = Path(ext_db) if ext_db is not None else Path(
            os.environ.get(
                "SCREENER_EXT_DB",
                self.lake_db.parent.parent.parent / "ext" / "ext.duckdb",
            )
        )

    def _attach_ext(self, con: duckdb.DuckDBPyConnection) -> bool:
        """把扩展库挂成 ext schema。挂不上返回 False，不抛。"""
        if not self.ext_db.exists():
            return False
        try:
            con.execute(f"ATTACH '{self.ext_db.as_posix()}' AS ext (READ_ONLY)")
            return True
        except duckdb.Error:
            return False

    # ── 元信息 ──────────────────────────────────────────────────────
    def load_meta(self) -> dict | None:
        if not self.meta_path.exists() or not self.parquet.exists():
            return None
        try:
            return json.loads(self.meta_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            return None

    # ── 构建 ────────────────────────────────────────────────────────
    def probe_lake(self, con: duckdb.DuckDBPyConnection) -> tuple[set[str], set[str]]:
        tables = {
            r[0]
            for r in con.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema='main'"
            ).fetchall()
        }
        # ext 库（分红方案、腾讯估值）里的表也算可用，字段里写 ext.<表名> 就能引用。
        # 2026-12-10：估值指标从湖里搬到 ext.valuation_quotes，这一步不加就整个字段被跳过。
        # 注意：information_schema 只覆盖当前库，ATTACH 进来的 ext 查不到；
        # ext 的表在 database_name='ext' / schema_name='main' 下，得用 SHOW ALL TABLES。
        try:
            tables |= {
                f"ext.{r[0]}"
                for r in con.execute(
                    "SELECT name FROM (SHOW ALL TABLES) WHERE database = 'ext'"
                ).fetchall()
            }
        except duckdb.Error:
            pass  # ext 没挂上就当没有，字段会被跳过而不是让构建失败
        inst_cols = set()
        if "instruments" in tables:
            inst_cols = {
                r[0]
                for r in con.execute(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema='main' AND table_name='instruments'"
                ).fetchall()
            }
        return tables, inst_cols

    def probe_ctes(
        self, con: duckdb.DuckDBPyConnection, date: str
    ) -> tuple[dict[str, list[str]], dict[str, str]]:
        """逐个试跑 CTE，拿输出列名。失败的记下来，不让整次构建挂掉。"""
        ok: dict[str, list[str]] = {}
        err: dict[str, str] = {}
        # fin / fin_ttm / fin_cur 依赖 helper，要连同依赖一起试
        for name in list(CTES) + list(FIN_HELPER_CTES):
            chain = _cte_chain(name)
            try:
                withs = [
                    f"{_cte_alias(c)} AS ({_cte_sql(c).format(D=date)})" for c in chain
                ]
                q = (
                    "WITH " + ", ".join(withs)
                    + f" SELECT * FROM {_cte_alias(name)} LIMIT 0"
                )
                cur = con.execute(q)
                ok[name] = [d[0] for d in cur.description]
            except duckdb.Error as exc:
                err[name] = str(exc).split("\n")[0][:240]
        return ok, err

    def build(self, date: str, *, field_keys: list[str] | None = None) -> dict:
        """按基准日物化快照。返回构建报告。"""
        date = check_date(date)
        t0 = time.time()
        if field_keys is None:
            keys = [f.key for f in FIELDS]
        else:
            # ⚠️ 必须强制带 symbol/name。build_snapshot_sql 拼的 out_cols 完全跟着
            # field_keys 走，传一个子集（比如 POST /api/refresh {"fields":["pe_ttm"]}）
            # 就会建出只有一列的 parquet，之后 /api/screen、/api/funnel、/api/export.csv、
            # /api/stock/* 全部 Binder Error 500，直到有人跑一次完整重建。
            # 当前 UI 永远发 {}，只有直接打 API 才中招。
            keys = ["symbol", "name"] + [
                k for k in field_keys if k not in ("symbol", "name")
            ]

        con = duckdb.connect(str(self.lake_db), read_only=True)
        try:
            self._attach_ext(con)
            tables, inst_cols = self.probe_lake(con)
            cte_cols, cte_err = self.probe_ctes(con, date)
            plan = plan_build(
                available_tables=tables,
                instruments_cols=inst_cols,
                cte_columns=cte_cols,
                field_keys=keys,
            )
            usable = [k for k in keys if k not in plan.skipped]
            if not usable:
                raise ScreenError(
                    "没有任何字段可用：湖里缺数据集。详情：" + "；".join(plan.warnings[:5])
                )
            sql = build_snapshot_sql(plan, date, field_keys=usable)

            # ⚠️ 临时文件名必须带 PID。`_refresh_lock` 只管得住同一个进程里的并发，
            # 「更新股价」是另一个进程（sync_prices.py 的第三步也调 build()）——
            # 两边都用固定的 snapshot.parquet.tmp 时，一个写完 replace 走，另一个
            # 正在 COPY 的同名文件就被换掉了，接着 _count_rows(tmp) 报
            # "No files found that match the pattern"。2026-12-16 实测撞到过一次。
            _pid = os.getpid()
            tmp = self.parquet.with_suffix(f".parquet.{_pid}.tmp")
            con.execute(
                f"COPY ({sql.rstrip().rstrip(';')}) TO '{tmp.as_posix()}' "
                "(FORMAT PARQUET, COMPRESSION ZSTD)"
            )
            # 源数据里「五 粮 液」这种带空格的名称会一路带到漏斗、表格和 CSV 导出里，
            # 看着像坏了。A 股简称不该有空白，这里统一清掉。
            if "name" in usable:
                tmp2 = self.parquet.with_suffix(f".parquet.{_pid}.tmp2")
                con.execute(
                    f"COPY (SELECT * REPLACE (regexp_replace(name, '\\s+', '', 'g') AS name) "
                    f"FROM read_parquet('{tmp.as_posix()}')) TO '{tmp2.as_posix()}' "
                    "(FORMAT PARQUET, COMPRESSION ZSTD)"
                )
                tmp2.replace(tmp)
        finally:
            con.close()

        # 先从 tmp 数行数 —— 此刻 self.parquet 还是旧的，别去读一个正在被替换的文件。
        rows = self._count_rows(tmp)

        meta = {
            "date": date,
            "built_at": _dt.datetime.now().isoformat(timespec="seconds"),
            "rows": rows,
            "fields": usable,
            "skipped": plan.skipped,
            "warnings": plan.warnings,
            "cte_errors": cte_err,
            "build_seconds": round(time.time() - t0, 2),
            "sql": sql,
        }
        # ⚠️ meta 必须走「临时文件 + os.replace」，不能用 write_text 直接 truncate 写。
        # /api/refresh 跑在 FastAPI 线程池里，别的请求照常在读：write_text 是
        # truncate + 多次 write，并发读会拿到半截 JSON → load_meta() 捕 JSONDecodeError
        # 返 None → 页面报「还没有快照」，而 parquet 其实好好的。
        meta_tmp = self.meta_path.with_suffix(f".json.{os.getpid()}.tmp")
        meta_tmp.write_text(
            json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        os.replace(meta_tmp, self.meta_path)
        # meta 先落、parquet 后换。这两步之间有个极短的窗口，读者可能看到「新 meta +
        # 旧 parquet」；query()/funnel() 现在按 parquet 的实际列校验（actual_cols），
        # 这种情况只会得到一句干净的 400「请重新刷新快照」，不会冒成 Binder Error 500。
        tmp.replace(self.parquet)
        return meta

    def _count_rows(self, path: Path | None = None) -> int:
        target = path if path is not None else self.parquet
        con = duckdb.connect(":memory:")
        try:
            return con.execute(
                f"SELECT count(*) FROM read_parquet('{target.as_posix()}')"
            ).fetchone()[0]
        finally:
            con.close()

    # ── 查询 ────────────────────────────────────────────────────────
    def _open(self) -> duckdb.DuckDBPyConnection:
        con = duckdb.connect(":memory:")
        con.execute(
            f"CREATE VIEW snapshot AS SELECT * FROM read_parquet('{self.parquet.as_posix()}')"
        )
        return con

    def available_fields(self) -> list[str]:
        meta = self.load_meta()
        return list(meta["fields"]) if meta else []

    _empty_cache: tuple[str, list[str]] | None = None
    _empty_lock = threading.Lock()

    def empty_fields(self) -> list[str]:
        """整列全为 NULL 的快照列。

        前端拿它把「这个字段当前没数据」标出来 —— 在全 NULL 的列上做筛选会把
        结果**静默清零**，用户分不清是「没一只股票符合」还是「数据源没接」。
        这类静默失败比界面难看严重得多，所以宁可显式报出来。

        ⚠️ 探测失败**不能**吞成 `[]`。吞掉的话「这一列没有数据」的告警会静默消失，
        用户随后按这一列筛选拿到 0 行、没有任何提示 —— 比报错难查得多。调用方
        （app.py 的 /api/fields）捕住后把错误一起返回，页面出红字。

        ⚠️ 结果按快照的 built_at 缓存。这一句要扫全部 178 列（实测 34.6 ms，比
        /api/overview 的 12.3 ms 还贵），而结果只随快照重建变。原来的写法每次
        /api/fields 都重扫一遍 —— 页面初始化、每次加筛选条件、切口径都会打这个端点。
        """
        meta = self.load_meta()
        if meta is None:
            return []
        stamp = str(meta.get("built_at") or "")
        with self._empty_lock:
            if self._empty_cache and self._empty_cache[0] == stamp:
                return self._empty_cache[1]
        con = self._open()
        try:
            names = [r[0] for r in con.execute("DESCRIBE snapshot").fetchall()]
            if not names:
                return []
            # 列名来自本项目的字段注册表，不是客户端输入；仍按标识符规范转义。
            expr = ", ".join('count("' + n.replace('"', '""') + '")' for n in names)
            row = con.execute(f"SELECT {expr} FROM snapshot").fetchone()
        finally:
            con.close()
        out = [n for n, c in zip(names, row or []) if not c]
        with self._empty_lock:
            self._empty_cache = (stamp, out)
        return out

    def actual_cols(self) -> set[str]:
        """parquet 里**实际**有的列。

        ⚠️ 不能用 meta["fields"] 代替。meta 和 parquet 是两个文件、两次替换，中间有
        窗口：重建期间读到「旧 meta + 新 parquet」时，用 meta 校验会通过、SQL 里引用的
        列在新 parquet 里却不存在 → DuckDB Binder Error 直接冒成 500（app.py 只捕
        ScreenError）。按实际列校验只会得到一句干净的 400「请重新刷新快照」。
        """
        con = self._open()
        try:
            return {r[0] for r in con.execute("DESCRIBE snapshot").fetchall()}
        except duckdb.Error as exc:
            raise ScreenError(f"快照读不出来，请重新刷新快照（{exc}）") from exc
        finally:
            con.close()

    def query(
        self,
        *,
        fields: list[str],
        filters: list[dict],
        sort: dict | None = None,
        search: str = "",
        limit: int = DEFAULT_LIMIT,
        offset: int = 0,
        count_only: bool = False,
    ) -> dict:
        meta = self.load_meta()
        if meta is None:
            raise ScreenError("还没有快照，请先点「刷新快照」")

        avail = self.actual_cols()
        cols = check_keys(fields)
        missing = [k for k in cols if k not in avail]
        if missing:
            raise ScreenError(f"快照里没有这些字段：{', '.join(missing)}，请重新刷新快照")
        # 筛选/排序引用的字段必须在快照里（可能没被选成显示列）
        for flt in filters or []:
            k = flt.get("field")
            if k not in avail:
                raise ScreenError(f"筛选字段 {k!r} 不在快照里，请重新刷新快照")
        if sort and sort.get("field") and sort["field"] not in avail:
            raise ScreenError(f"排序字段 {sort['field']!r} 不在快照里")

        limit = max(1, min(int(limit), MAX_LIMIT))
        offset = max(0, int(offset))

        where, params = self._where(filters, search, avail)
        order = self._order(sort)

        if count_only:
            sql = f"SELECT count(*) FROM snapshot WHERE {where}"
        else:
            sel = ", ".join(f'"{c}"' for c in cols)
            sql = (
                f"SELECT {sel}, count(*) OVER () AS __total FROM snapshot "
                f"WHERE {where} ORDER BY {order} LIMIT ? OFFSET ?"
            )
            params = params + [limit, offset]

        t0 = time.time()
        con = self._open()
        try:
            cur = con.execute(sql, params)
            rows = cur.fetchall()
            names = [d[0] for d in cur.description]
        finally:
            con.close()
        elapsed = round((time.time() - t0) * 1000, 1)

        if count_only:
            return {"total": rows[0][0] if rows else 0, "ms": elapsed, "sql": sql}

        total = rows[0][-1] if rows else 0
        data = [dict(zip(names[:-1], r[:-1])) for r in rows]
        return {
            "columns": cols,
            "rows": data,
            "total": total,
            "offset": offset,
            "limit": limit,
            "ms": elapsed,
            "sql": sql,
        }

    def funnel(
        self,
        thresholds: dict[str, float] | None = None,
        variants: dict[str, str] | None = None,
        counts_only: bool = False,
    ) -> dict:
        """五关漏斗：每关的进来/留下/淘汰，淘汰的要带原因。

        每关跑三条查询（进来数、留下数、淘汰名单），不用把整张快照拉进内存。
        淘汰名单只取前 200 只 —— 全市场漏斗下某一关淘汰上千只是常态，
        列表是给人看的，不是给机器算的。

        variants：{关卡 key: 实际用的字段 key}，给有多个口径的关切换用。
        阈值仍然按关卡 key 存（两个口径都是百分比，切口径不该把阈值清掉）。

        counts_only：只回计数，不回淘汰名单和最终名单。列表页顶部那六张
        漏斗卡片只要六个数字，却要为了它们把 5×200 行淘汰名单 + 200 行
        幸存者一起传到前端（实测 100KB+ JSON），纯浪费。默认 False，
        详情页和漏斗页的行为不变。
        """
        meta = self.load_meta()
        if meta is None:
            raise ScreenError("还没有快照，请先点「刷新快照」")

        avail = self.actual_cols()
        rounds = FUNNEL_ROUNDS

        # 先把每关实际用哪个字段定下来：默认用 r["key"]，有 variants 就按选择来。
        # 选中的口径必须在 variants 白名单里 —— 不接受任意字段，否则前端传个
        # 「市盈率」当派息率关，筛出来的东西完全不是这个意思。
        sel: dict[str, str] = {}
        for r in rounds:
            allowed = r.get("variants") or {}
            want = (variants or {}).get(r["key"], r["key"])
            if want != r["key"] and want not in allowed:
                ok = list(dict.fromkeys([r["key"], *allowed]))
                raise ScreenError(
                    f"第「{r['title']}」关不支持口径 {want!r}，可用：{', '.join(ok)}"
                )
            sel[r["key"]] = want

        missing = [k for k in set(sel.values()) if k not in avail]
        if missing:
            raise ScreenError(
                f"快照里没有漏斗要用的字段：{', '.join(sorted(missing))}，请重新刷新快照"
            )

        # 阈值：前端没传就用默认。传了但漏了某一关，也用默认补齐。
        thr: dict[str, float] = {}
        for r in rounds:
            raw = (thresholds or {}).get(r["key"], r["default"])
            try:
                thr[r["key"]] = float(raw)
            except (TypeError, ValueError):
                raise ScreenError(
                    f"第「{r['title']}」关的阈值 {raw!r} 不是数字"
                ) from None

        # 结果表和淘汰名单要显示的列，跟着选中的口径走
        table_cols = funnel_fields(sel)

        con = self._open()
        try:
            # ── 第一遍：只算条件，不查库 ──────────────────────────────
            # 每关的进来条件是「前面所有关的累积」，留下条件是「再加上本关」。
            # 原来这里是每关两条 count(*)，5 关 = 10 次全表扫描；快照列数一多就
            # 线性变慢。改成先把这 10 个条件拼好，用一条
            # `SELECT count(*) FILTER (WHERE …), … FROM snapshot` 一次扫完。
            plan: list[dict] = []
            cum: list[dict] = []          # 到第 k 关为止累积的筛选条件
            for r in rounds:
                key, op, val = sel[r["key"]], r["op"], thr[r["key"]]
                f = FIELD_BY_KEY[key]
                before = list(cum)
                # 本关条件。字段是 NULL 的股票按「没通过」算 —— 不能让一只没数据的
                # 股票靠 NULL 蒙混过关，NULL 在 SQL 比较里本来就返回 NULL（不成立）。
                clause = f'"{key}" {OP_SQL[op]} ?'
                tail = [val]
                # 这一关的额外下界（比如派息率不能为负）。见 fields.py 里 payout_ratio_fy
                # 的 floor 注释：不加的话亏损股靠负派息率就能过 `<= 70`。
                floor = r.get("floor")
                if floor is not None:
                    clause += f' AND "{key}" >= ?'
                    tail.append(float(floor))
                cum = before + [{"field": key, "op": op, "value": val}]
                if floor is not None:
                    cum.append({"field": key, "op": "gte", "value": float(floor)})

                w_in, p_in = self._where(before, "", avail)
                w_out, p_out = self._where(cum, "", avail)
                plan.append(
                    {
                        "r": r, "key": key, "op": op, "val": val, "f": f,
                        "clause": clause, "tail": tail, "floor": floor,
                        "w_in": w_in, "p_in": p_in,
                        "w_out": w_out, "p_out": p_out,
                    }
                )

            # ── 一条 SQL 把 5 关 × 2 个计数全拿回来 ──────────────────
            # ⚠️ 空条件（第一关的 w_in）不能写 `FILTER (WHERE )`，那样是语法错。
            # 第一关的进来数就是全表行数，用 `count(*)` 直接顶。
            selects: list[str] = []
            params: list = []
            for pl in plan:
                if pl["w_in"]:
                    selects.append(f"count(*) FILTER (WHERE {pl['w_in']})")
                    params += pl["p_in"]
                else:
                    selects.append("count(*)")
                selects.append(f"count(*) FILTER (WHERE {pl['w_out']})")
                params += pl["p_out"]
            row = con.execute(
                f"SELECT {', '.join(selects)} FROM snapshot", params
            ).fetchone()
            if row is None:
                raise ScreenError("快照是空的，请先点「刷新快照」")
            counts = [int(v or 0) for v in row]

            out: list[dict] = []
            for i, pl in enumerate(plan):
                r, key, op, val, f = pl["r"], pl["key"], pl["op"], pl["val"], pl["f"]
                w_in, p_in, clause, tail, floor = (
                    pl["w_in"], pl["p_in"], pl["clause"], pl["tail"], pl["floor"]
                )
                n_in, n_out = counts[2 * i], counts[2 * i + 1]

                # 淘汰名单：过了前面所有关、但这一关没过
                elim: list[dict] = []
                if n_in > n_out and not counts_only:
                    # NOT (字段 op 值) 要写成 IS NULL OR NOT(...)，否则 NULL 会被漏掉
                    w_elim = f"({w_in}) AND (\"{key}\" IS NULL OR NOT ({clause}))"
                    cols = ', '.join(f'"{c}"' for c in table_cols if c in avail)
                    sql = (
                        f"SELECT {cols} FROM snapshot WHERE {w_elim} "
                        f'ORDER BY "{key}" DESC NULLS LAST LIMIT 200'
                    )
                    cur = con.execute(sql, p_in + tail)
                    names = [d[0] for d in cur.description]
                    for row in cur.fetchall():
                        d = dict(zip(names, row))
                        d["_reason"] = self._funnel_reason(
                            f, op, val, d.get(key), floor
                        )
                        elim.append(d)

                out.append(
                    {
                        # key 是这一关当前实际用的字段，切口径后会变
                        "key": key,
                        # round_key 是这一关的固定标识，阈值和口径选择都按它存 ——
                        # 切口径不该把阈值清掉，也不该让前端把阈值写到另一个字段名上
                        "round_key": r["key"],
                        # variants 给前端画切换控件用；没有就是这一关只有一个口径
                        "variants": r.get("variants") or {},
                        "title": r["title"],
                        "tagline": r["tagline"],
                        "explain": r["explain"],
                        "op": op,
                        "op_label": OP_LABELS.get(op, op),
                        "threshold": val,
                        "floor": floor,
                        "default": r["default"],
                        "step": r["step"],
                        "min": r["min"],
                        "max": r["max"],
                        "unit": f.unit or "",
                        "fmt": f.fmt,
                        "label": f.label,
                        "in_count": n_in,
                        "out_count": n_out,
                        "eliminated": elim,
                        "eliminated_total": n_in - n_out,
                    }
                )

            # 最终留下的
            w_fin, p_fin = self._where(cum, "", avail)
            survivors: list[dict] = []
            if not counts_only:
                cols = ", ".join(f'"{c}"' for c in table_cols if c in avail)
                cur = con.execute(
                    f"SELECT {cols} FROM snapshot WHERE {w_fin} ORDER BY symbol LIMIT 200",
                    p_fin,
                )
                names = [d[0] for d in cur.description]
                survivors = [dict(zip(names, row)) for row in cur.fetchall()]
        finally:
            con.close()

        total = out[0]["in_count"] if out else 0
        return {
            "rounds": out,
            "survivors": survivors,
            "total": total,
            "columns": [c for c in table_cols if c in avail],
        }

    @staticmethod
    def _funnel_reason(
        f: Any, op: str, val: float, actual: Any, floor: float | None = None
    ) -> str:
        """一句话说清这只股票为什么在这一关被淘汰。

        精度要够：平安银行股息率 4.9959%，阈值 5% 时按两位小数会显示成
        「5.00%，要求 ≥ 5.00%」—— 看着像自相矛盾，实际是没达标。
        所以从小数位往上加，直到显示出来的数确实不满足条件为止。
        """
        label = f.label
        unit = f.unit or ""
        if actual is None:
            return f"{label}没有数据"
        try:
            a = float(actual)
        except (TypeError, ValueError):
            return f"{label}={actual!r} 不是数字"

        # 输给下界和输给阈值是两回事，不能都说成「要求 ≤ 70%」：
        # 亏损股的派息率是负数，它压根不是「分得太多」，是「亏钱还硬分」。
        if floor is not None and a < floor:
            return f"{label} {a:,.2f}{unit}，低于下限 {floor:,.2f}{unit}（公司亏损）"

        cmp = {
            "gt": lambda x: x > val,
            "gte": lambda x: x >= val,
            "lt": lambda x: x < val,
            "lte": lambda x: x <= val,
        }[op]

        # 年数这类整数字段别显示成「4.00年」，读起来像精度很高其实没有
        def _nd(x: float, nd: int) -> str:
            if f.fmt == "int" and nd == 2:
                return f"{x:,.0f}"
            return f"{x:,.{nd}f}"

        shown = _nd(a, 8)
        for nd in (2, 3, 4, 6, 8):
            s = _nd(a, nd)
            if not cmp(float(s.replace(",", ""))):
                shown = s
                break
        # 阈值同理：用户输了 4.9959 就别显示成「5.00%」，否则跟实际值对不上
        thr_shown = _nd(val, 8)
        for nd in (2, 3, 4, 6, 8):
            s = _nd(val, nd)
            if float(s.replace(",", "")) == val:
                thr_shown = s
                break
        sym = {"gt": ">", "gte": "≥", "lt": "<", "lte": "≤"}[op]
        return f"{label} {shown}{unit}，要求 {sym} {thr_shown}{unit}"

    def _where(
        self, filters: list[dict], search: str, avail: set[str]
    ) -> tuple[str, list]:
        clauses: list[str] = ["1=1"]
        params: list = []
        for i, flt in enumerate(filters or []):
            if not isinstance(flt, dict):
                raise ScreenError("filters 每一项必须是对象")
            key = flt.get("field")
            if not isinstance(key, str) or key not in FIELD_BY_KEY:
                raise ScreenError(f"未知筛选字段：{key!r}")
            f = FIELD_BY_KEY[key]
            op = flt.get("op")
            if op not in OPS_BY_DTYPE.get(f.dtype, ()):
                raise ScreenError(
                    f"字段 {key}（{f.dtype}）不支持运算符 {op!r}，"
                    f"可用：{', '.join(OPS_BY_DTYPE.get(f.dtype, ()))}"
                )
            col = f'"{key}"'
            if op == "is_null":
                clauses.append(f"{col} IS NULL")
                continue
            if op == "not_null":
                clauses.append(f"{col} IS NOT NULL")
                continue

            raw = flt.get("value")
            if op == "between":
                if not isinstance(raw, (list, tuple)) or len(raw) != 2:
                    raise ScreenError(f"「介于」需要两个值，字段 {key}")
                lo, hi = self._coerce(f, raw[0]), self._coerce(f, raw[1])
                clauses.append(f"{col} BETWEEN ? AND ?")
                params += [lo, hi]
                continue
            if op == "in":
                if not isinstance(raw, (list, tuple)) or not raw:
                    raise ScreenError(f"「属于」需要至少一个值，字段 {key}")
                vals = [self._coerce(f, v) for v in raw]
                marks = ", ".join("?" for _ in vals)
                clauses.append(f"{col} IN ({marks})")
                params += vals
                continue

            v = self._coerce(f, raw)
            if op == "gt":
                clauses.append(f"{col} > ?")
            elif op == "gte":
                clauses.append(f"{col} >= ?")
            elif op == "lt":
                clauses.append(f"{col} < ?")
            elif op == "lte":
                clauses.append(f"{col} <= ?")
            elif op == "eq":
                clauses.append(f"{col} = ?")
            elif op == "ne":
                clauses.append(f"{col} <> ?")
            elif op == "contains":
                clauses.append(f"CAST({col} AS VARCHAR) ILIKE ? ESCAPE '\\'")
                v = f"%{_like_escape(v)}%"
            elif op == "not_contains":
                clauses.append(f"CAST({col} AS VARCHAR) NOT ILIKE ? ESCAPE '\\'")
                v = f"%{_like_escape(v)}%"
            elif op == "starts_with":
                clauses.append(f"CAST({col} AS VARCHAR) ILIKE ? ESCAPE '\\'")
                v = f"{_like_escape(v)}%"
            else:  # pragma: no cover - OPS_BY_DTYPE 已经挡住
                raise ScreenError(f"不支持的运算符 {op!r}")
            params.append(v)

        if search:
            s = str(search).strip()
            if s:
                # ⚠️ 必须 ESCAPE。不加的话用户输 `50%` 会匹配任何名字里含「50」的票
                # （`%` 吃掉后面的 `%`），输 `_` 会匹配任意单字符 —— 搜索框直接变模糊
                # 匹配，页面上看不出为什么结果这么多。
                pat = f"%{_like_escape(s)}%"
                clauses.append('("symbol" ILIKE ? ESCAPE \'\\\' OR "name" ILIKE ? ESCAPE \'\\\')')
                params += [pat, pat]

        return " AND ".join(clauses), params

    @staticmethod
    def _coerce(f: Field, value: Any):
        if value is None or (isinstance(value, str) and not value.strip()):
            raise ScreenError(f"字段 {f.key} 的筛选值不能为空")
        if f.dtype == "num":
            try:
                return float(value)
            except (TypeError, ValueError):
                raise ScreenError(f"字段 {f.key} 需要数字，收到 {value!r}") from None
        if f.dtype == "date":
            return check_date(value)
        if f.dtype == "bool":
            if isinstance(value, bool):
                return value
            s = str(value).strip().lower()
            if s in ("true", "1", "yes", "是", "y"):
                return True
            if s in ("false", "0", "no", "否", "n"):
                return False
            raise ScreenError(f"字段 {f.key} 需要布尔值，收到 {value!r}")
        return str(value)

    @staticmethod
    def _order(sort: dict | None) -> str:
        if not sort or not sort.get("field"):
            return '"symbol" ASC'
        key = sort["field"]
        direction = "DESC" if str(sort.get("dir", "asc")).lower() == "desc" else "ASC"
        # NULL 永远排最后，否则「按 PE 升序」前几行全是空值
        return f'"{key}" {direction} NULLS LAST, "symbol" ASC'

    # ── 某字段的取值列表（下拉候选） ────────────────────────────────
    def distinct_values(self, field: str, limit: int = 200) -> list:
        meta = self.load_meta()
        if meta is None:
            raise ScreenError("还没有快照")
        if field not in FIELD_BY_KEY:
            raise ScreenError(f"未知字段 {field!r}")
        if field not in set(meta["fields"]):
            return []
        limit = max(1, min(int(limit), 1000))
        con = self._open()
        try:
            rows = con.execute(
                f'SELECT DISTINCT "{field}" FROM snapshot '
                f'WHERE "{field}" IS NOT NULL ORDER BY 1 LIMIT ?',
                [limit],
            ).fetchall()
        finally:
            con.close()
        return [r[0] for r in rows]

    # ── 概览 ────────────────────────────────────────────────────────
    def overview(self) -> dict:
        meta = self.load_meta()
        if meta is None:
            return {"ready": False}
        con = self._open()
        try:
            stat = con.execute(
                "SELECT count(*), count(DISTINCT symbol), "
                "count(*) FILTER (WHERE close IS NOT NULL), "
                "min(bar_date), max(bar_date) FROM snapshot"
            ).fetchone()
        except duckdb.Error:
            stat = (meta["rows"], None, None, None, None)
        finally:
            con.close()
        return {
            "ready": True,
            "date": meta["date"],
            "built_at": meta["built_at"],
            "rows": stat[0],
            "symbols": stat[1],
            "with_price": stat[2],
            "bar_date_min": str(stat[3]) if stat[3] else None,
            "bar_date_max": str(stat[4]) if stat[4] else None,
            "field_count": len(meta["fields"]),
            "skipped": meta.get("skipped", {}),
            "warnings": meta.get("warnings", []),
            "cte_errors": meta.get("cte_errors", {}),
            "build_seconds": meta.get("build_seconds"),
        }
