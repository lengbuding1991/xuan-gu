"""本地选股 Web 服务。

只监听 127.0.0.1 —— 这是个人工具，不对外暴露。
数据链路：CNEquity 湖（DuckDB）--snapshot.build()--> parquet 宽表 --query()--> 网页。

用法：
    .venv/bin/python -m uvicorn web.app:app --host 127.0.0.1 --port 8765
或：
    .venv/bin/python web/app.py
"""

from __future__ import annotations

import csv
import datetime as _dt
import hashlib
import hmac
import io
import json
import logging
import math
import os
import subprocess
import urllib.request
import sys
import threading
import time
from pathlib import Path
from typing import Any
from urllib.parse import quote

from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

logger = logging.getLogger("xg.update")

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
# fields / snapshot 是本文件的同目录兄弟模块，uvicorn 从项目根启动时
# web/ 不在 sys.path 上，必须自己补上。
for _p in (str(HERE), str(ROOT)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import auth as AUTH  # noqa: E402
import fields as F  # noqa: E402
from detail import DetailStore, normalize_symbol, realtime  # noqa: E402
from progress import progress  # noqa: E402
from snapshot import (  # noqa: E402
    MAX_LIMIT,
    OP_LABELS,
    OPS_BY_DTYPE,
    ScreenError,
    SnapshotStore,
    check_date,
)

# ── 路径配置 ────────────────────────────────────────────────────────
# 优先读环境变量，方便同一份代码同时指 demo 湖和正式湖。
LAKE_DB = Path(
    os.environ.get("SCREENER_LAKE_DB", ROOT / "data/cnequity-demo/duckdb/cnequity.duckdb")
)
OUT_DIR = Path(os.environ.get("SCREENER_OUT_DIR", ROOT / "data/screener"))
STATIC_DIR = HERE / "static"
# 「更新股价」按钮打的是 scripts/sync_prices.py，进度写在下面两个文件里
SYNC_SCRIPT = ROOT / "scripts/sync_prices.py"
SYNC_STATE = ROOT / "data/ext/logs/price-sync.json"
# 第 2 步「补尾巴」（scripts/build_tail.py）的进度。历史 K 线一律用湖的
# daily_bars_adj.qfq_*，所以不再有独立的日 K 线同步，也就没有 kline-sync.json。
TAIL_STATE = ROOT / "data/ext/logs/tail-sync.json"
# 「更新基本面数据」按钮：低频数据（财报/分红/股本/股东户数）的后台任务
FUND_SCRIPT = ROOT / "scripts/refresh_fundamentals.py"
FUND_STATE = ROOT / "data/ext/logs/fundamentals-sync.json"

store = SnapshotStore(LAKE_DB, OUT_DIR)
# 详情页用同一个湖和同一个快照目录：详情页上的关键指标必须和列表页/漏斗页同源，
# 否则用户会看到「列表里股息率 4.2%、点进去 3.9%」。
detail_store = DetailStore(LAKE_DB, store.ext_db, OUT_DIR)

# 详情页关键指标卡要显示的快照字段（和漏斗五关 + 常用估值/财务指标）
KEY_METRIC_FIELDS = [
    "dividend_yield",
    "payout_ratio_fy",
    "payout_ratio",
    "fcf",
    "div_years",
    "div_growth_years",
    "pe_ttm",
    "pb",
    "total_mv",
    "roe",
    "net_profit_ttm",
    "net_profit_yoy",
    "revenue_yoy",
    "debt_ratio",
    "total_shares",
    "turnover_rate",
]

# 刷新快照是重活（几秒到几十秒），串行化，避免并发建快照互相覆盖
_refresh_lock = threading.Lock()

# 「拉取最新版本」按钮：让容器自己去叫 watchtower 拉新镜像。
# ⚠️ 全 NAS 只有一个 watchtower，且 8080 只在 wt-net 里可达（不映射宿主机），
# 所以必须从这个容器里发请求。WATCHTOWER_TOKEN 要和 watchtower 项目里的
# WATCHTOWER_HTTP_API_TOKEN 完全一致 —— 不一致会静默 401（看着点了没触发）。
WATCHTOWER_URL = os.environ.get("WATCHTOWER_URL", "http://watchtower:8080")
WATCHTOWER_TOKEN = os.environ.get("WATCHTOWER_TOKEN", "")
UPDATE_COOLDOWN_S = 20.0
_update_last_triggered = 0.0
_update_lock = threading.Lock()

app = FastAPI(title="A股选股", docs_url="/api/docs", openapi_url="/api/openapi.json")


# ── JSON 序列化：DuckDB 会吐 datetime.date / Decimal，原生 JSON 不认 ──
def _jsonable(obj: Any) -> Any:
    if isinstance(obj, (_dt.date, _dt.datetime)):
        return obj.isoformat()
    if isinstance(obj, _dt.time):
        return obj.isoformat()
    if hasattr(obj, "__float__") and type(obj).__name__ == "Decimal":
        return float(obj)
    raise TypeError(f"不能序列化的类型：{type(obj)!r}")


class SafeJSON(JSONResponse):
    def render(self, content: Any) -> bytes:
        return json.dumps(
            content, ensure_ascii=False, default=_jsonable, allow_nan=False
        ).encode("utf-8")


app.router.default_response_class = SafeJSON


def _err(e: ScreenError) -> HTTPException:
    """把筛选参数错误变成 400（而不是 500）。"""
    return HTTPException(status_code=400, detail=str(e))


# ── 请求体 ──────────────────────────────────────────────────────────
class FilterSpec(BaseModel):
    field: str
    op: str
    value: Any = None


class SortSpec(BaseModel):
    field: str | None = None
    dir: str = "asc"


class ScreenRequest(BaseModel):
    fields: list[str] = Field(default_factory=lambda: list(F.DEFAULT_KEYS))
    filters: list[FilterSpec] = Field(default_factory=list)
    sort: SortSpec | None = None
    search: str = ""
    limit: int = 100
    offset: int = 0


class RefreshRequest(BaseModel):
    date: str | None = None
    fields: list[str] | None = None


# ── 接口 ────────────────────────────────────────────────────────────
# 镜像里的版本标记：Dockerfile 构建时把 commit sha 和构建时间写进 /app/VERSION
# （两行：第 1 行 sha，第 2 行构建时间）。
#
# ⚠️ 故意不读环境变量。NAS 图形界面里手工加的同名环境变量会盖掉镜像 ENV，
# 那时 /api/health 报的版本和容器里实际跑的就不是同一份了 —— 排查「到底更新
# 没有」会被这个假版本带偏。文件在镜像里，谁也改不了。
#
# 没有这个文件（本地直接 uvicorn 启动）就报 dev / unknown，不算错。
VERSION_FILE = Path(os.environ.get("XG_VERSION_FILE", ROOT / "VERSION"))


def _read_version() -> dict:
    try:
        lines = VERSION_FILE.read_text(encoding="utf-8").splitlines()
    except OSError:
        return {"sha": "dev", "build_date": "unknown"}
    sha = lines[0].strip() if len(lines) > 0 and lines[0].strip() else "dev"
    build_date = lines[1].strip() if len(lines) > 1 and lines[1].strip() else "unknown"
    return {"sha": sha, "build_date": build_date}


@app.get("/api/health")
def api_health() -> dict:
    """健康检查 + 版本。Docker healthcheck 和「有没有真的更新上」都看这里。

    刻意保持便宜：只读 data/screener/snapshot.json（几百字节），不碰湖、不碰 ext。
    healthcheck 每 30 秒打一次，而扫湖的那句 max(trade_date) 要过 415 万行
    （实测 46 ms 起步，写锁争用时能到几十秒），拿它当探针会把容器误判成 unhealthy。

    ok 的判据是「快照在不在」，不是 HTTP 状态码 —— 快照缺失时照样返 200。
    """
    ver = _read_version()
    meta = store.load_meta()
    return {
        "ok": meta is not None,
        "ready": meta is not None,
        "sha": ver["sha"],
        "build_date": ver["build_date"],
        "snapshot_date": meta["date"] if meta else None,
        "snapshot_built_at": meta["built_at"] if meta else None,
        "rows": meta["rows"] if meta else 0,
    }


# ── 登录：读操作公开，只有更新按钮要登录 ─────────────────────────────
class LoginRequest(BaseModel):
    username: str
    password: str


@app.get("/api/auth/session")
def api_auth_session(request: Request) -> dict:
    """前端启动时问一句：当前是否已登录。读操作不依赖这个结果。"""
    return AUTH.session_info(request)


@app.post("/api/auth/login")
def api_auth_login(req: LoginRequest, request: Request, response: Response) -> dict:
    pair = AUTH.login(req.username.strip(), req.password)
    if not pair:
        raise HTTPException(status_code=401, detail="用户名或密码不正确")
    value, max_age = pair
    # 公网走 Cloudflare 隧道 —— 浏览器看到的是 HTTPS，但回源到容器是 HTTP。
    # X-Forwarded-Proto 由 CF 设置，有它就给 Secure（HTTP 本地开发时不会带）。
    secure = request.headers.get("x-forwarded-proto", "").lower() == "https"
    response.set_cookie(
        AUTH.COOKIE_NAME, value, max_age=max_age, httponly=True,
        samesite="lax", secure=secure, path="/",
    )
    return {"ok": True, "user": req.username.strip()}


@app.post("/api/auth/logout")
def api_auth_logout(response: Response) -> dict:
    response.delete_cookie(AUTH.COOKIE_NAME, path="/")
    return {"ok": True}


@app.post("/api/update")
def api_update(request: Request) -> dict:
    """通知 watchtower 立刻拉最新镜像并重建容器。

    ⚠️ 公开部署：这个接口会重建容器，必须登录才能调用。

    两个必须记住的坑（见 NAS同步GitHub链路.md §3）：
    1. 不能 fire-and-forget —— 路由一返回，框架就把请求上下文拆了，没建立连接
       的那次请求会被取消。必须在新线程里发，且**不设超时**（watchtower 的
       /v1/update 同步阻塞，会一直拉到停旧容器起新容器，而「停旧容器」就是把
       发请求的这个容器自己杀掉 —— 连接中断是预期行为）。
    2. 不能在持有响应/锁的时候同步等它 —— 那会把自己卡死。
    """
    AUTH.require_admin(request)
    global _update_last_triggered
    if not WATCHTOWER_TOKEN:
        return SafeJSON(
            {"ok": False, "detail": "这台机器没接 watchtower，拉取最新版本只在 NAS 上有效",
             "message": "这台机器没接 watchtower，拉取最新版本只在 NAS 上有效"},
            status_code=400,
        )

    now = time.monotonic()
    with _update_lock:
        left = UPDATE_COOLDOWN_S - (now - _update_last_triggered)
        if left > 0:
            return {"ok": True, "cooling": True,
                    "message": f"刚刚已经触发过了（{math.ceil(left)} 秒后可再点）"}
        _update_last_triggered = now

    def _call_watchtower() -> None:
        try:
            req = urllib.request.Request(
                f"{WATCHTOWER_URL}/v1/update", method="POST",
                headers={"Authorization": f"Bearer {WATCHTOWER_TOKEN}"},
            )
            # 不设 timeout：watchtower 停旧容器时会杀掉这个请求，属正常。
            with urllib.request.urlopen(req) as resp:
                resp.read()
        except Exception as exc:  # noqa: BLE001 - 连接被中断是预期，其余只记日志
            logger.warning("watchtower update request ended: %s", exc)

    threading.Thread(target=_call_watchtower, name="watchtower-update", daemon=True).start()
    return {"ok": True,
            "message": "已通知 watchtower，正在拉镜像；重建容器时页面会短暂断开，属正常"}


@app.get("/api/fields")
def api_fields() -> dict:
    """字段字典 + 默认列 + 运算符表。前端启动时拉一次。"""
    # 整列全 NULL 的字段：在这些字段上筛选会把结果静默清零，前端要标红提示。
    # 探测失败不能吞 —— 吞了告警就静默消失，用户按那一列筛选拿到 0 行还不知道为什么。
    # 所以这里捕住、字段字典照常返回，错误单独给一个 empty_error 让页面出红字。
    try:
        empty, empty_error = store.empty_fields(), None
    except Exception as exc:  # noqa: BLE001 - 探测失败不该让整个字段字典 500
        empty, empty_error = [], f"探测「哪些列没有数据」失败：{exc}"
    return {
        "fields": F.all_fields_public(),
        "groups": F.GROUPS,
        "defaults": F.DEFAULT_KEYS,
        "ops": {k: list(v) for k, v in OPS_BY_DTYPE.items()},
        "op_labels": OP_LABELS,
        "empty": empty,
        "empty_error": empty_error,
    }


@app.get("/api/overview")
def api_overview() -> dict:
    return store.overview()


@app.post("/api/screen")
def api_screen(req: ScreenRequest) -> dict:
    try:
        return store.query(
            fields=req.fields,
            filters=[f.model_dump() for f in req.filters],
            sort=req.sort.model_dump() if req.sort else None,
            search=req.search,
            limit=req.limit,
            offset=req.offset,
        )
    except ScreenError as e:
        raise _err(e) from None


@app.post("/api/count")
def api_count(req: ScreenRequest) -> dict:
    """只数数量：拖滑块时实时显示「还剩多少只」，不用拉整页数据。"""
    try:
        return store.query(
            fields=req.fields,
            filters=[f.model_dump() for f in req.filters],
            sort=None,
            search=req.search,
            count_only=True,
        )
    except ScreenError as e:
        raise _err(e) from None


@app.get("/api/funnel")
def api_funnel(
    dividend_yield: float | None = None,
    payout_ratio_fy: float | None = None,
    fcf: float | None = None,
    div_years: float | None = None,
    div_growth_years: float | None = None,
    variant: list[str] = Query(default=[]),
    counts_only: bool = False,
) -> dict:
    """五关漏斗：每关的进来/留下/淘汰，淘汰的带原因。

    阈值走 query 参数而不是 body —— 方便把某一关的阈值直接贴进地址栏分享。
    没传的关用 fields.FUNNEL_ROUNDS 里的默认值。

    variant：给有多个口径的关选口径，格式 `关卡key:字段key`，可重复。
    例如 `variant=payout_ratio_fy:payout_ratio` 把派息率切到「近12个月」。
    阈值仍按关卡 key 传（payout_ratio_fy=...），切口径不会把阈值清掉。

    counts_only：只回每关的计数，不回淘汰名单和最终名单。列表页顶部的
    六张漏斗卡片只要六个数字，不需要那 1000 多行明细。
    """
    thr = {
        "dividend_yield": dividend_yield,
        "payout_ratio_fy": payout_ratio_fy,
        "fcf": fcf,
        "div_years": div_years,
        "div_growth_years": div_growth_years,
    }
    thr = {k: v for k, v in thr.items() if v is not None}
    variants: dict[str, str] = {}
    for item in variant:
        rk, _, fk = item.partition(":")
        if not rk or not fk:
            raise _err(ScreenError(f"variant 格式应为 `关卡key:字段key`，收到 {item!r}"))
        variants[rk] = fk
    try:
        return store.funnel(thr, variants or None, counts_only)
    except ScreenError as e:
        raise _err(e) from None


@app.get("/api/values")
def api_values(field: str = Query(...), limit: int = Query(300, ge=1, le=1000)) -> dict:
    try:
        return {"field": field, "values": store.distinct_values(field, limit)}
    except ScreenError as e:
        raise _err(e) from None


@app.post("/api/refresh")
def api_refresh(req: RefreshRequest, request: Request) -> dict:
    """重建快照。date 缺省 = 用湖里最新交易日。"""
    AUTH.require_admin(request)
    if _refresh_lock.locked():
        raise HTTPException(status_code=409, detail="正在刷新快照，请稍候")
    # 「更新股价」的第三步也会重建快照。它是另一个进程，_refresh_lock 管不住它；
    # 两个 build() 同时跑虽然临时文件已经按 PID 隔开，但 meta/parquet 是
    # last-writer-wins，手动刷新的结果可能把同步刚建好的覆盖掉。
    # 用 effective_sync_state：进程被中断、状态卡 running 超时后会判 stale 放行。
    if _effective_sync_state(_read_json(SYNC_STATE, state_file=True)) == "running":
        raise HTTPException(
            status_code=409,
            detail="正在同步股价，同步结束时会自动重建快照，请等它跑完",
        )
    with _refresh_lock:
        try:
            date = check_date(req.date) if req.date else _latest_trade_date()
            return store.build(date, field_keys=req.fields)
        except ScreenError as e:
            raise _err(e) from None
        except Exception as e:  # 湖文件缺失、DuckDB 打不开等
            raise HTTPException(status_code=500, detail=f"建快照失败：{e}") from None


# ── 更新股价 ────────────────────────────────────────────────────────
# 一次同步三步：实时快照（5 秒）→ 日 K 线（3.3 分钟）→ 重建快照。
# 「今天没点、明天点」漏掉的那几天靠日 K 线全量覆盖补齐 —— 腾讯一次给 800 根
# （3.2 年），所以不需要按缺口补的逻辑。
_sync_lock = threading.Lock()
# 和 scripts/sync_prices.py 的 STAGES 保持一致，父进程先落 running 时要用
_SYNC_STAGES = ("quotes", "tail", "snapshot")


def _read_json(path: Path, *, state_file: bool = False) -> dict:
    """读状态文件。

    ⚠️ 读失败**不能**静默返 `{}`：护栏「正在同步」全靠 `state == "running"`，
    状态文件写坏/被截断时返 `{}` 会让判断失效，第二个 sync_prices.py 就能起来 ——
    DuckDB 文件锁让它在 connect 就失败（不删数据），但两个进程都在写 price-sync.json，
    最后写入者覆盖前者，状态页显示的结果和实际跑完的那次对不上。
    所以读不到就明说 `unknown`，调用方一律按「可能在跑」处理。
    """
    try:
        obj = json.loads(path.read_text("utf-8"))
    except Exception:
        return {"state": "unknown", "message": f"状态文件读不出来：{path.name}"} if state_file else {}
    if not isinstance(obj, dict):
        return {"state": "unknown", "message": f"状态文件不是对象：{path.name}"} if state_file else {}
    return obj


# 超过这个时长还停在 running 就判「上次进程被中断，状态卡死」。
# 正常三步：实时行情 ~27s + 补尾巴通常瞬间（最坏几分钟）+ 重建快照几十秒，
# 合计 < 2 分钟；留 10 分钟余量，tail 用新浪逐票补最多 1900 根也不会误判。
SYNC_STALE_AFTER_S = 10 * 60


def _parse_started_at(value: Any) -> float | None:
    """把状态文件里的 started_at 解析成 UTC epoch；解析不了返 None。

    兼容三种写法：带 +00:00 的 UTC ISO、无时区的本地 ISO（当本地时间处理）、
    以及纯 epoch 秒/毫秒。sync_prices.py 用本地时间无时区，app.py 父进程
    之前用本地时间，历史文件里两种都可能有。
    """
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        ts = float(value)
        return ts / 1000 if ts > 1e11 else ts
    if not isinstance(value, str):
        return None
    try:
        dt = _dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (ValueError, TypeError):
        try:
            return float(value)
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.astimezone()  # 无时区当本地时间
    return dt.timestamp()


def _effective_sync_state(st: dict) -> str:
    """返回对外可见的有效状态；卡死的 running / 读不出的 unknown 降级成 stale。

    设计取舍：**不改磁盘上的状态文件** —— 判断放在读取侧，避免「修正」文件
    时和还在跑的进程抢写。stale 是「上次状态不可信」，不是「确认失败」，
    所以调用方拿到后应允许重新点击同步，但不能当作同步成功去刷新页面。
    """
    state = st.get("state") or "idle"
    if state not in ("running", "unknown"):
        return state
    started = _parse_started_at(st.get("started_at"))
    if started is None:
        # 没有 started_at 就无法判断新旧。unknown（文件读不出/被手动删）一定
        # 放行；running 但没有起始时间也视作卡死，否则又是死循环。
        return "stale"
    if time.time() - started > SYNC_STALE_AFTER_S:
        return "stale"
    return state


def _write_json_state(path: Path, **kw) -> None:
    """通用的状态文件写入（原子替换）。"""
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        cur = _read_json(path, state_file=True)
        cur.update(kw)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(cur, ensure_ascii=False, indent=2), "utf-8")
        os.replace(tmp, path)
    except Exception:
        pass


def _write_sync_state(**kw) -> None:
    """父进程先把 running 落盘，堵住「Popen 返回 → 子进程写状态」之间的窗口。

    没有这一步的话：在子进程写完 running 之前再点一次「更新股价」，第二次请求看到
    state != running、_sync_lock 也已经释放（它只包住 Popen），就会拉起第二个进程。
    """
    try:
        SYNC_STATE.parent.mkdir(parents=True, exist_ok=True)
        cur = _read_json(SYNC_STATE)
        cur.update(kw)
        tmp = SYNC_STATE.with_suffix(".tmp")
        tmp.write_text(json.dumps(cur, ensure_ascii=False, indent=2), "utf-8")
        os.replace(tmp, SYNC_STATE)
    except Exception:
        pass


_ext_stats_cache: tuple[float, dict] | None = None
_ext_stats_lock = threading.Lock()
_EXT_STATS_TTL = 60.0


def _ext_stats(*, ttl: float = _EXT_STATS_TTL) -> dict:
    """ext 两张表的最新日期和行数 + 湖的最后一根（带 60 秒缓存）。

    ⚠️ 必须缓存。前端 `setInterval(pollSync, 2000)` 每 2 秒打一次
    `/api/sync-status`，而湖那一句 `max(trade_date)` 要扫 415 万行。
    值只在湖回填 / 同步写库时才变，60 秒足够。
    """
    global _ext_stats_cache
    now = time.monotonic()
    with _ext_stats_lock:
        if _ext_stats_cache and now - _ext_stats_cache[0] < ttl:
            return _ext_stats_cache[1]
    out = _ext_stats_uncached()
    with _ext_stats_lock:
        _ext_stats_cache = (time.monotonic(), out)
    return out


def _ext_stats_uncached() -> dict:
    """同步期间库被写锁，这里失败就返回空。"""
    import duckdb

    out: dict = {}
    # 湖的最后一根：尾巴是「湖之后那几天」，页面上要能看出缺口在哪
    try:
        con = duckdb.connect(str(LAKE_DB), read_only=True)
        try:
            con.execute("SET threads=2")
            # ⚠️ 用 daily_bars 不是 daily_bars_adj：两者的 max(trade_date) 恒等
            # （实测都是 2026-12-09），但前者 46 ms、后者 318 ms。
            mx = con.execute("SELECT max(trade_date) FROM daily_bars").fetchone()[0]
            out["lake"] = {"max_date": str(mx) if mx else None}
        finally:
            con.close()
    except Exception:
        out["lake"] = {"max_date": None}

    if not store.ext_db.exists():
        return out
    try:
        con = duckdb.connect(str(store.ext_db), read_only=True)
    except Exception:
        return out
    try:
        for tbl, key in (("valuation_quotes", "quotes"), ("daily_tail", "tail")):
            try:
                n, mx = con.execute(
                    f"SELECT count(*), max(trade_date) FROM {tbl}"
                ).fetchone()
                out[key] = {"rows": int(n or 0), "max_date": str(mx) if mx else None}
            except duckdb.Error:
                out[key] = {"rows": 0, "max_date": None}
        return out
    except Exception:
        return out
    finally:
        try:
            con.close()
        except Exception:
            pass


@app.post("/api/sync-quotes")
def api_sync_quotes(request: Request) -> dict:
    """拉起一次股价同步。立刻返回，进度看 GET /api/sync-status。"""
    AUTH.require_admin(request)
    raw = _read_json(SYNC_STATE, state_file=True)
    state = _effective_sync_state(raw)
    # 只有真正在跑（未超时）才拒绝；卡死超时 / 状态文件读不出来都降级成 stale，
    # 允许重新点。两个 sync_prices.py 抢写的风险由 _sync_lock + 父进程先落
    # running 兜住，不再靠「一律拒绝 unknown」把用户锁死在死循环里。
    if state == "running":
        raise HTTPException(status_code=409, detail="正在同步股价，请等它跑完")
    if not SYNC_SCRIPT.exists():
        raise HTTPException(status_code=500, detail=f"同步脚本不在：{SYNC_SCRIPT}")
    if _sync_lock.locked():
        raise HTTPException(status_code=409, detail="正在同步股价，请等它跑完")

    with _sync_lock:
        # 先落 running 再 Popen —— 堵住「Popen 返回到子进程自己写状态」之间的窗口
        _write_sync_state(
            state="running", stage=None, stage_index=None,
            stages=list(_SYNC_STAGES),
            started_at=_dt.datetime.now().isoformat(timespec="seconds"),
            message="已拉起同步进程",
        )
        try:
            subprocess.Popen(
                [sys.executable, str(SYNC_SCRIPT)],
                cwd=str(ROOT),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,   # 脱离请求进程，HTTP 返回后继续跑
            )
        except Exception as e:
            # 拉起失败要把状态改回去，否则页面永远卡在「正在同步」
            _write_sync_state(state="failed", message=f"拉起同步失败：{e}")
            raise HTTPException(status_code=500, detail=f"拉起同步失败：{e}") from None
    return {"ok": True, "started": True,
            "hint": "实时行情约 27 秒，补尾巴通常瞬间完成，之后自动重建快照"}


@app.get("/api/sync-status")
def api_sync_status() -> dict:
    """同步进度：整体阶段 + 补尾巴明细 + 三张表的实际最新日期。"""
    st = _read_json(SYNC_STATE, state_file=True)
    tl = _read_json(TAIL_STATE, state_file=True)
    stats = _ext_stats()
    state = _effective_sync_state(st)
    running = state == "running"
    if state == "stale":
        st = dict(st)
        st["message"] = "上次同步被中断，状态已卡住；可以重新点击「更新股价」"
    return {
        "running": running,
        "state": state,
        "stage": st.get("stage"),
        "stage_index": st.get("stage_index"),
        "stages": st.get("stages") or [],
        "started_at": st.get("started_at"),
        "finished_at": st.get("finished_at"),
        "elapsed_s": st.get("elapsed_s"),
        "message": st.get("message"),
        "error": st.get("error"),
        "tail": {
            "state": tl.get("state"),
            "total": tl.get("total"),
            "done": tl.get("done"),
            "failed": tl.get("failed"),
            "rows": tl.get("rows"),
            "from_quotes": tl.get("from_quotes"),
            "from_sina": tl.get("from_sina"),
            "halted": tl.get("halted"),
            "eta_s": tl.get("eta_s"),
            "gap": tl.get("gap") or [],
        },
        "tables": stats,
    }


# ── 更新基本面数据（低频：财报/分红/股本/股东户数）────────────────────
_fund_lock = threading.Lock()
_FUND_STALE_AFTER_S = 30 * 60  # 四个 cne backfill 可能跑很久；超过 30 分钟才判卡死


def _fund_effective(st: dict) -> str:
    state = st.get("state") or "idle"
    if state not in ("running", "unknown"):
        return state
    started = _parse_started_at(st.get("started_at"))
    if started is None or time.time() - started > _FUND_STALE_AFTER_S:
        return "stale"
    return state


@app.post("/api/fundamentals-sync")
def api_fundamentals_sync(request: Request) -> dict:
    AUTH.require_admin(request)
    raw = _read_json(FUND_STATE, state_file=True)
    if _fund_effective(raw) == "running":
        raise HTTPException(status_code=409, detail="正在更新基本面数据，请等它跑完")
    if not FUND_SCRIPT.exists():
        raise HTTPException(status_code=500, detail=f"更新脚本不在：{FUND_SCRIPT}")
    if _fund_lock.locked():
        raise HTTPException(status_code=409, detail="正在更新基本面数据，请等它跑完")
    with _fund_lock:
        _write_json_state(FUND_STATE, state="running", stage=None, stage_index=None,
                          started_at=_dt.datetime.now().isoformat(timespec="seconds"),
                          message="已拉起基本面更新")
        try:
            subprocess.Popen(
                [sys.executable, str(FUND_SCRIPT)], cwd=str(ROOT),
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                start_new_session=True,
            )
        except Exception as e:
            _write_json_state(FUND_STATE, state="failed", message=f"拉起失败：{e}")
            raise HTTPException(status_code=500, detail=f"拉起失败：{e}") from None
    return {"ok": True, "started": True,
            "hint": "依次更新财报、分红、股本、股东户数，再刷新湖视图和快照"}


@app.get("/api/fundamentals-status")
def api_fundamentals_status() -> dict:
    # 状态文件不存在 = 从未更新过，报 idle（不是 stale）；只有文件存在但读不出来
    # 才按 unknown/stale 处理，避免第一次打开页面就显示「上次被中断」。
    st = _read_json(FUND_STATE, state_file=FUND_STATE.exists())
    state = _fund_effective(st)
    return {
        "state": state,
        "stage": st.get("stage"),
        "stage_index": st.get("stage_index"),
        "stages": st.get("stages") or [],
        "completed": st.get("completed") or [],
        "started_at": st.get("started_at"),
        "finished_at": st.get("finished_at"),
        "elapsed_s": st.get("elapsed_s"),
        "from_date": st.get("from_date"),
        "message": st.get("message"),
        "error": st.get("error"),
        "last_success": st.get("last_success"),
    }


@app.post("/api/export.csv")
def api_export(req: ScreenRequest) -> StreamingResponse:
    """把当前筛选结果导出成 CSV（UTF-8 BOM，Excel 直接开不乱码）。"""
    try:
        res = store.query(
            fields=req.fields,
            filters=[f.model_dump() for f in req.filters],
            sort=req.sort.model_dump() if req.sort else None,
            search=req.search,
            limit=MAX_LIMIT,
            offset=0,
        )
    except ScreenError as e:
        raise _err(e) from None

    labels = [F.FIELD_BY_KEY[k].label if k in F.FIELD_BY_KEY else k for k in res["columns"]]
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(labels)
    for row in res["rows"]:
        w.writerow(["" if row.get(c) is None else row.get(c) for c in res["columns"]])
    body = "﻿" + buf.getvalue()
    # HTTP 头只能是 latin-1，中文文件名必须 percent-encode 走 filename*，
    # 同时给一个纯 ASCII 的 filename 兜底老浏览器。
    name = f"选股_{res['total']}只_{_dt.date.today():%Y%m%d}.csv"
    ascii_name = f"screener_{res['total']}_{_dt.date.today():%Y%m%d}.csv"
    return StreamingResponse(
        iter([body.encode("utf-8")]),
        media_type="text/csv; charset=utf-8",
        headers={
            "Content-Disposition": (
                f'attachment; filename="{ascii_name}"; '
                f"filename*=UTF-8''{quote(name)}"
            )
        },
    )


# ── 个股详情 ────────────────────────────────────────────────────────
def _sym(raw: str) -> str:
    """URL 里的各种写法 → 湖里的 `600519.SH`；识别不出来就 404。"""
    s = normalize_symbol(raw)
    if not s or "." not in s:
        raise HTTPException(status_code=404, detail=f"不认识的股票代码：{raw}")
    return s


@app.get("/api/stock/{symbol}")
def api_stock(symbol: str) -> dict:
    """详情页首屏要的一切：基础信息 + 实时行情 + 区间涨跌 + 关键指标。

    实时行情拉不到不算错 —— 那是外部接口，故障时返回 `realtime.ok=false`，
    前端把实时卡片降级成「显示最新收盘价」，整页照常打开。
    """
    s = _sym(symbol)
    prof = detail_store.profile(s)
    if not prof.get("found"):
        raise HTTPException(status_code=404, detail=f"湖里没有这只票：{s}")
    # all_fields_public() 是按分组排好序的 list，不是 dict；按 key 建索引取
    by_key = {d["key"]: d for d in F.all_fields_public()}
    return {
        "profile": prof,
        "realtime": realtime(s),
        "returns": detail_store.returns(s),
        "metrics": detail_store.key_metrics(s, KEY_METRIC_FIELDS),
        "metric_fields": [by_key[k] for k in KEY_METRIC_FIELDS if k in by_key],
    }


@app.get("/api/stock/{symbol}/kline")
def api_stock_kline(symbol: str, period: str = Query("60d")) -> dict:
    if period not in DetailStore.BARS:
        raise HTTPException(
            status_code=400, detail=f"period 只支持 {'/'.join(DetailStore.BARS)}，收到 {period!r}"
        )
    return detail_store.kline(_sym(symbol), period)


@app.get("/api/stock/{symbol}/dividends")
def api_stock_dividends(symbol: str) -> dict:
    return detail_store.dividends(_sym(symbol))


@app.get("/api/stock/{symbol}/repurchases")
def api_stock_repurchases(symbol: str) -> dict:
    """回购历史。ext.repurchase 没挂上时返回 available=false，前端不画这一块。"""
    return detail_store.repurchases(_sym(symbol))


@app.get("/api/stock/{symbol}/financials")
def api_stock_financials(symbol: str, periods: int = Query(8, ge=1, le=20)) -> dict:
    return detail_store.financials(_sym(symbol), periods)


@app.get("/api/stock/{symbol}/shareholders")
def api_stock_shareholders(symbol: str) -> dict:
    return detail_store.shareholders(_sym(symbol))


@app.get("/api/stock/{symbol}/funnel")
def api_stock_funnel(
    symbol: str,
    dividend_yield: float | None = None,
    payout_ratio_fy: float | None = None,
    fcf: float | None = None,
    div_years: float | None = None,
    div_growth_years: float | None = None,
    variant: list[str] = Query(default=[]),
) -> dict:
    """这只票在五关里每关过没过。参数和 /api/funnel 一模一样，
    详情页直接把漏斗页地址栏里的 query 原样带过来，口径不会走样。"""
    thr = {
        "dividend_yield": dividend_yield,
        "payout_ratio_fy": payout_ratio_fy,
        "fcf": fcf,
        "div_years": div_years,
        "div_growth_years": div_growth_years,
    }
    thr = {k: v for k, v in thr.items() if v is not None}
    variants: dict[str, str] = {}
    for item in variant:
        rk, _, fk = item.partition(":")
        if rk and fk:
            variants[rk] = fk
    return detail_store.funnel_status(_sym(symbol), thr, variants)


def _latest_trade_date() -> str:
    """快照的 as-of 日期。

    ⚠️ 这里原来查 `trading_calendar WHERE is_open = true`，**那条 SQL 一直是错的**：
    湖里这列叫 `is_trading`（实测 `DESCRIBE trading_calendar` →
    `trade_date, is_trading, source, data_version, fetched_at`），`is_open` 会抛
    `BinderException`，被下面的 `except duckdb.Error` 静默吞掉，于是**每一次**都走
    `date.today()` 兜底。功能上没出事（as-of 取今天会把湖和 ext.daily_tail 里
    截至今天的数据都带上，比「最后一个交易日」更对），但这是个静默失败。

    而且不能直接把它修成 `is_trading`：`trading_calendar` 一直排到 2027-12-09，
    `max(trade_date) WHERE is_trading` 会返回一个**未来**日期，拿去当 as-of
    上界就把还没发生的交易日也框进去了。

    所以直接写死「今天」——这就是它一直以来的实际行为，也正是想要的行为。
    """
    return _dt.date.today().isoformat()


@app.get("/api/progress")
def api_progress() -> dict:
    """数据回填进度：每个数据集覆盖多少票、当前跑到哪一步、卡没卡住。

    读日志 + 现查湖里的 count，所以看到的永远是真实覆盖，不是「脚本以为的进度」。
    """
    try:
        return progress()
    except Exception as e:  # 湖文件缺失、日志目录不存在等
        raise HTTPException(status_code=500, detail=f"读进度失败：{e}") from None


# ── 静态页 ──────────────────────────────────────────────────────────
STATIC_DIR.mkdir(parents=True, exist_ok=True)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/")
def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/progress")
def progress_page() -> FileResponse:
    """数据回填进度页。数据从 /api/progress 来，这里只负责画。"""
    return FileResponse(STATIC_DIR / "progress.html")


@app.get("/stock/{symbol}")
def stock_page(symbol: str) -> FileResponse:
    """个股详情页。symbol 只用来在前端拼 API 地址，这里不做校验 ——
    校验交给 /api/stock/{symbol}，那里的 404 才有意义。"""
    return FileResponse(STATIC_DIR / "stock.html")


if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("SCREENER_PORT", "8765"))
    uvicorn.run(app, host="127.0.0.1", port=port, log_level="info")
