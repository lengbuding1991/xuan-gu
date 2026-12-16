"""个股详情页的数据层。

三层数据源，各管一段，互不混淆：

  实时   → 腾讯 qt.gtimg.cn（新浪 hq.sinajs.cn 降级），带 5 秒内存缓存。
           盘中会变，所以不和湖里的收盘价混着显示。
  历史   → 湖 daily_bars_adj.qfq_*（10 年前复权）∪ ext.daily_tail（回填之后那几天,
           scripts/build_tail.py 按 trading_calendar 的缺口补，OHLCV 直接取
           ext.valuation_quotes，缺的才发新浪 K 线）
           + CNEquity 湖（corporate_actions / share_structure /
           shareholder_counts / financial_statement_items，daily_bars 只用于
           成交额——腾讯 K 线没有）+ ext.dividend_plans。
  快照   → data/screener/snapshot.parquet（169 字段宽表）。关键指标和五关判定
           一律读它 —— 详情页和列表页、漏斗页必须是同一份数字，否则用户会发现
           「列表里股息率 4.2%、点进去是 3.9%」。

单位约定（都核对过）：
  daily_bars.volume  股      daily_bars.amount  元
  腾讯 [36] 成交量    手      腾讯 [37] 成交额    万
"""

from __future__ import annotations

import datetime as _dt
import json
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import duckdb

# ── 实时行情 ────────────────────────────────────────────────────────
_TENCENT = "https://qt.gtimg.cn/q={}"
_SINA = "https://hq.sinajs.cn/list={}"
_UA = {"User-Agent": "Mozilla/5.0"}
_SINA_UA = {**_UA, "Referer": "https://finance.sina.com.cn"}

# 腾讯 qt.gtimg.cn 的字段是 ~ 分隔的定长数组，位置固定（88 段）。
# 这里只取详情页要用的，剩下的是五档盘口明细。
_TENCENT_FIELDS: dict[str, int] = {
    "name": 1,
    "code": 2,
    "price": 3,
    "pre_close": 4,
    "open": 5,
    "volume_lots": 6,
    "outer": 7,
    "inner": 8,
    "timestamp": 30,
    "change": 31,
    "change_pct": 32,
    "high": 33,
    "low": 34,
    "amount_wan": 37,
    "turnover_pct": 38,
    "pe_ttm": 39,
    "amplitude_pct": 43,
    "float_mv_yi": 44,
    "total_mv_yi": 45,
    "pb": 46,
    "limit_up": 47,
    "limit_down": 48,
    "volume_ratio": 49,
    "avg_price": 51,
    "pe_dynamic": 52,
    "pe_static": 53,
    "total_shares": 72,
    "float_shares": 73,
}
# 腾讯 [62]/[67]/[68] 也有「年初至今」和「52周高低」，但实测和湖对不上：
# 茅台年初至今腾讯给 12.89%、湖算 9.06%（2025-12-31 收盘 1377.18），
# 52周高腾讯给 1539.98、湖里近 250 交易日的 max(high) 是 1568.00。
# 区间涨跌一律以湖为准，接口这三个字段只解析不展示。

# 五档盘口：买一到买五 / 卖一到卖五，价量交替
_BID_START, _ASK_START = 9, 19

_cache: dict[str, tuple[float, dict]] = {}
_cache_lock = threading.Lock()
CACHE_TTL = 5.0

# 详情页历史数据的缓存。行情按天变、财报按季变，60 秒足够 —— 目的是「来回切股票
# 时不用每次都重扫湖」。2026-12-16 实测：returns() 未缓存时单次 4.2 秒（7 条
# _PRICE_SQL，每条都要付 300 ms 的 daily_bars_adj 视图开销）。
_hist_cache: dict[str, tuple[float, dict]] = {}
_hist_lock = threading.Lock()
HIST_TTL = 60.0


def _hist_get(key: str) -> dict | None:
    with _hist_lock:
        hit = _hist_cache.get(key)
        if hit and time.monotonic() - hit[0] < HIST_TTL:
            return hit[1]
    return None


def _hist_put(key: str, value: dict) -> None:
    with _hist_lock:
        _hist_cache[key] = (time.monotonic(), value)
        # 别让缓存无限长：详情页是按 symbol 存的，全市场 5582 只都翻一遍会撑爆内存
        if len(_hist_cache) > 512:
            for k in sorted(_hist_cache, key=lambda k: _hist_cache[k][0])[:128]:
                _hist_cache.pop(k, None)


def api_symbol(symbol: str) -> str:
    """湖里的 `600519.SH` → 行情接口的 `sh600519`。"""
    code, _, ex = symbol.partition(".")
    return f"{(ex or 'sh').lower()}{code}"


def _f(v: Any) -> float | None:
    """接口字段是字符串，'--' / '' / '-' 都表示没有。"""
    if v is None:
        return None
    s = str(v).strip()
    if not s or s in ("--", "-", "None"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def _http_get(url: str, headers: dict[str, str], timeout: float = 3.0) -> str:
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode("gbk", "replace")


def _parse_tencent(body: str, symbol: str) -> dict | None:
    """`v_sh600519="1~贵州茅台~..."` → 规范化 dict。"""
    for line in body.splitlines():
        if not line.startswith("v_"):
            continue
        _, _, rest = line.partition('="')
        parts = rest.rstrip('";').split("~")
        if len(parts) < 74:
            continue
        out: dict[str, Any] = {"symbol": symbol, "source": "tencent"}
        for key, idx in _TENCENT_FIELDS.items():
            raw = parts[idx]
            out[key] = raw if key in ("name", "code", "timestamp") else _f(raw)
        out["bids"] = [
            {"price": _f(parts[_BID_START + i * 2]), "lots": _f(parts[_BID_START + i * 2 + 1])}
            for i in range(5)
        ]
        out["asks"] = [
            {"price": _f(parts[_ASK_START + i * 2]), "lots": _f(parts[_ASK_START + i * 2 + 1])}
            for i in range(5)
        ]
        # 成交额：万 → 元，和湖里 daily_bars.amount 对齐
        if out.get("amount_wan") is not None:
            out["amount"] = out["amount_wan"] * 1e4
        if out.get("volume_lots") is not None:
            out["volume"] = out["volume_lots"] * 100
        ts = out.get("timestamp")
        if ts and len(str(ts)) >= 14:
            s = str(ts)
            out["quote_time"] = f"{s[0:4]}-{s[4:6]}-{s[6:8]} {s[8:10]}:{s[10:12]}:{s[12:14]}"
        return out
    return None


def _parse_sina(body: str, symbol: str) -> dict | None:
    """`var hq_str_sh600519="贵州茅台,1510.00,..."` → 规范化 dict。

    新浪的字段比腾讯少（没有 PE/PB/市值），只做降级用：能拿到价量就行，
    估值类字段留 None，前端显示成「—」。
    """
    for line in body.splitlines():
        if "hq_str_" not in line:
            continue
        _, _, rest = line.partition('="')
        parts = rest.rstrip('";').split(",")
        if len(parts) < 32:
            continue
        g = lambda i: _f(parts[i])  # noqa: E731
        out = {
            "symbol": symbol,
            "source": "sina",
            "name": parts[0],
            "code": api_symbol(symbol)[2:],
            "open": g(1),
            "pre_close": g(2),
            "price": g(3),
            "high": g(4),
            "low": g(5),
            "volume": g(8),
            "amount": g(9),
            "bids": [{"price": g(11 + i * 2), "lots": g(12 + i * 2)} for i in range(5)],
            "asks": [{"price": g(21 + i * 2), "lots": g(22 + i * 2)} for i in range(5)],
            "quote_time": f"{parts[30]} {parts[31]}",
        }
        if out["price"] is not None and out["pre_close"]:
            out["change"] = out["price"] - out["pre_close"]
            out["change_pct"] = out["change"] / out["pre_close"] * 100
        return out
    return None


def realtime(symbol: str, *, ttl: float = CACHE_TTL) -> dict:
    """实时行情。拉不到就返回 `{"ok": False, "error": ...}`，绝不抛。

    详情页的实时卡片是「锦上添花」：接口挂了不能让整页 500。
    """
    now = time.monotonic()
    with _cache_lock:
        hit = _cache.get(symbol)
        if hit and now - hit[0] < ttl:
            return {**hit[1], "cached": True}

    q = api_symbol(symbol)
    err = ""
    # 每个源试两次：这两个接口偶发超时/返回半截，单次失败就让整张实时卡片降级
    # 成「收盘价」太粗暴 —— 用户看到的是「行情挂了」而不是「刚才抖了一下」。
    for parser, url, hdr in (
        (_parse_tencent, _TENCENT.format(q), _UA),
        (_parse_sina, _SINA.format(q), _SINA_UA),
    ):
        for attempt in range(2):
            try:
                body = _http_get(url, hdr)
            except (urllib.error.URLError, OSError, TimeoutError) as e:
                err = f"{type(e).__name__}: {e}"
                if attempt == 0:
                    time.sleep(0.4)
                continue
            parsed = parser(body, symbol)
            if parsed and parsed.get("price"):
                with _cache_lock:
                    # ⚠️ 时间戳要在拿到数据之后取。原来用的是发请求前取的 `now`，
                    # TTL 实际从「请求开始」算起，比看上去短。
                    _cache[symbol] = (time.monotonic(), parsed)
                return {**parsed, "ok": True, "cached": False}
            err = "接口返回空数据"
            if attempt == 0:
                time.sleep(0.4)

    # ⚠️ 失败也要进缓存。原来只有成功分支写 _cache，接口挂掉时**每个请求**都要
    # 重跑一遍 2 源 × 2 次重试 —— 超时 8 秒时最坏 ~33 秒，详情页首屏的 head 卡片
    # 就卡在这。失败缓存 30 秒：既不让首屏反复卡死，也不至于让行情恢复后还看不到。
    out = {"symbol": symbol, "ok": False, "error": err or "实时行情不可用"}
    with _cache_lock:
        _cache[symbol] = (time.monotonic(), {"__fail__": out})
    return out


# ── 历史数据（湖 + ext） ────────────────────────────────────────────
# 价格序列：湖的 10 年前复权 ∪ ext.daily_tail（cne 回填之后那几天）。
#
# 口径：
#   * 湖的 daily_bars_adj.qfq_* 是 cne 用 TDX 算的，10 年、5582 只、全非空，
#     自洽 —— 历史就该用它，不要另外去抓一遍。
#   * 湖是 read_parquet 视图，补不进去；「回填之后那几天」由
#     scripts/build_tail.py 写进 ext.daily_tail。
#   * 尾巴存未复权，但前复权「最新一根 = 未复权」，湖最后一根 qfq/close
#     实测恒为 1.000000，所以缺口里**没有除权**时尾巴的未复权价就是 qfq 价。
#     缺口里**有**除权时不行 —— 见下面 _gap_f 的注释。
#   * ⚠️ 尾巴分支的 `> max(daily_bars.trade_date)` 是必须的：湖哪天重新
#     回填追上来，两边重叠会让 ORDER BY/OFFSET 错位、涨跌幅全歪。
#     （用 `daily_bars` 而不是 `daily_bars_adj`：两者的 max(trade_date) 恒等，
#     但前者 46 ms、后者 318 ms —— 这句在每条查询里都要跑一遍。）
#
# 用法：`SELECT ... FROM ({_PRICE_SQL}) WHERE ...`，**参数要传三个 symbol**
# （湖、尾巴、缺口除权各一次）。
_PRICE_SQL = """
    WITH _px AS (
        SELECT symbol, trade_date,
               qfq_open AS open, qfq_high AS high, qfq_low AS low,
               qfq_close AS close, volume
        FROM daily_bars_adj
        WHERE symbol = ?
        UNION ALL
        SELECT symbol, trade_date, open, high, low, close, volume
        FROM ext.daily_tail
        WHERE symbol = ?
          AND trade_date > (SELECT max(trade_date) FROM daily_bars)
    ),
    -- 缺口期间除权的前复权修正。尾巴存的是**未复权**价，而前复权「最新一根 = 未复权」
    -- 只在缺口里没有除权时成立。缺口里一旦有除权，除权日之前的那几根就得按
    -- f = (前收盘 - 每股现金分红) / ((1 + 送股 + 转股) × 前收盘) 逐个缩回去，
    -- 否则除权造成的跳空会被当成真实涨跌（实测 601336.SH 12-10 派 0.73，
    -- 不修正的话 12-09 的 52.31 和 12-10 的 51.97 之间凭空多出 -0.65%）。
    -- 2026-12-16 缺口里有 8 只这样的票，全在 2026-12-10。
    _gap_f AS (
        SELECT ca.symbol, ca.ex_date,
               (px.close - ca.cash_dividend)
                 / ((1 + COALESCE(ca.bonus_ratio, 0) + COALESCE(ca.transfer_ratio, 0))
                    * px.close) AS f
        FROM corporate_actions ca
        JOIN _px px
          ON px.symbol = ca.symbol
         AND px.trade_date = (SELECT max(p2.trade_date) FROM _px p2
                              WHERE p2.symbol = ca.symbol
                                AND p2.trade_date < ca.ex_date)
        WHERE ca.symbol = ?
          AND ca.ex_date > (SELECT max(trade_date) FROM daily_bars)
          AND ca.ex_date <= (SELECT max(trade_date) FROM _px)
          AND ca.cash_dividend IS NOT NULL
          AND px.close > 0
    ),
    _gap_cum AS (
        SELECT symbol, ex_date,
               exp(sum(ln(f)) OVER (PARTITION BY symbol ORDER BY ex_date DESC
                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)) AS k
        FROM _gap_f WHERE f > 0
    )
    SELECT q.symbol, q.trade_date,
           q.open * q.k AS open, q.high * q.k AS high,
           q.low * q.k AS low, q.close * q.k AS close, q.volume
    FROM (
        SELECT p.*,
               COALESCE((SELECT c2.k FROM _gap_cum c2
                         WHERE c2.symbol = p.symbol AND c2.ex_date > p.trade_date
                         ORDER BY c2.ex_date LIMIT 1), 1.0) AS k
        FROM _px p
    ) q
"""

# ext 没挂上时的降级：只用湖（详情页不至于白屏）。湖里的 qfq 是 cne 用 TDX 算好的，
# 本身就自洽，不需要缺口修正。
_PRICE_SQL_LAKE_ONLY = """
    SELECT symbol, trade_date,
           qfq_open AS open, qfq_high AS high, qfq_low AS low,
           qfq_close AS close, volume
    FROM daily_bars_adj
    WHERE symbol = ?
"""


class DetailStore:
    """个股详情的历史数据。只读打开湖，ext 挂成 ext schema。"""

    def __init__(self, lake_db: Path, ext_db: Path | None, snapshot_dir: Path) -> None:
        self.lake_db = Path(lake_db)
        self.ext_db = Path(ext_db) if ext_db else None
        self.snapshot_dir = Path(snapshot_dir)
        self.parquet = self.snapshot_dir / "snapshot.parquet"

    def _open(self) -> duckdb.DuckDBPyConnection:
        con = duckdb.connect(self.lake_db.as_posix(), read_only=True)
        # ⚠️ 必须限线程。详情页首屏并发打 7 个端点，每个端点各自新建连接，
        # 而 DuckDB 每个连接默认吃满机器核数（10 核机器 = 10 线程/连接）——
        # 7 个连接 = 70 个工作线程抢 10 核。2026-12-16 实测：模拟一次详情页
        # wall 4818 ms、进程 CPU 28.28 秒，kline 从单独跑 645 ms 劣化到 1712 ms。
        # 限到 2 之后总线程数 ≤ 14，够用且不再互相抢。
        try:
            con.execute("SET threads=2")
        except duckdb.Error:
            pass
        if self.ext_db and self.ext_db.exists():
            try:
                con.execute(f"ATTACH '{self.ext_db.as_posix()}' AS ext (READ_ONLY)")
            except duckdb.Error:
                pass
        return con

    # ── K 线 ────────────────────────────────────────────────────────
    # 周期 → 取最近多少个交易日。1y/5y 按交易日数估（一年约 243 个交易日）。
    BARS = {"5d": 5, "20d": 20, "60d": 60, "1y": 250, "5y": 1250, "all": 0}

    def kline(self, symbol: str, period: str = "60d") -> dict:
        """日 K 线（前复权）。

        数据源是湖的 daily_bars_adj.qfq_* ∪ ext.daily_tail，见 _PRICE_SQL。
        ext 没挂上时退回只用湖，保证详情页不至于白屏。

        ⚠️ 成交额尾巴给不了（ext.daily_tail 只有 OHLCV），所以这里不返回
        amount —— 前端 tooltip 本来也没用它。
        """
        n = self.BARS.get(period, 60)
        ck = f"kline:{symbol}:{period}"
        hit = _hist_get(ck)
        if hit is not None:
            return hit

        con = self._open()
        try:
            has_ext = self._has_ext(con)
            sql = f"SELECT trade_date, open, high, low, close, volume FROM ({_PRICE_SQL})"
            # ⚠️ _PRICE_SQL 要三个 symbol（湖 / 尾巴 / 缺口除权），少一个会报
            # "Incorrect number of bindings supplied"。
            params = [symbol, symbol, symbol]
            if not has_ext:
                sql = (f"SELECT trade_date, open, high, low, close, volume "
                       f"FROM ({_PRICE_SQL_LAKE_ONLY})")
                params = [symbol]
            sql += " ORDER BY trade_date DESC"
            if n:
                sql += f" LIMIT {int(n)}"
            rows = con.execute(sql, params).fetchall()
        finally:
            con.close()
        bars = [
            {
                "date": str(r[0]),
                "open": r[1],
                "high": r[2],
                "low": r[3],
                "close": r[4],
                "volume": r[5],
            }
            for r in reversed(rows)
        ]
        out = {
            "symbol": symbol,
            "period": period,
            "source": "lake+tail" if has_ext else "lake",
            "bars": bars,
            "first": bars[0]["date"] if bars else None,
            "last": bars[-1]["date"] if bars else None,
        }
        _hist_put(ck, out)
        return out

    @staticmethod
    def _has_ext(con: duckdb.DuckDBPyConnection) -> bool:
        """ext 库挂上了吗。ATTACH 进来的库不在 information_schema.schemata 里
        （实测只有 main/information_schema/pg_catalog），得用 duckdb_databases()。"""
        try:
            return any(
                r[0] == "ext"
                for r in con.execute(
                    "SELECT database_name FROM duckdb_databases()"
                ).fetchall()
            )
        except duckdb.Error:
            return False

    # ── 区间涨跌幅 ──────────────────────────────────────────────────
    def returns(self, symbol: str) -> dict:
        """5日/20日/60日/年初至今/1年涨跌幅。

        口径：最新收盘 / N 个交易日前的收盘 - 1。年初至今用「上年最后一个收盘」
        做基准，不用 1 月 1 日（那天不是交易日，库里也没有）。

        数据源同 kline()：湖的 10 年前复权 ∪ ext.daily_tail。
        """
        ck = f"returns:{symbol}"
        hit = _hist_get(ck)
        if hit is not None:
            return hit

        con = self._open()
        try:
            has_ext = self._has_ext(con)
            px = _PRICE_SQL if has_ext else _PRICE_SQL_LAKE_ONLY
            # _PRICE_SQL 要三个 symbol（湖 / 尾巴 / 缺口除权），见它的注释
            p2 = [symbol, symbol, symbol] if has_ext else [symbol]

            # ⚠️ 一次拿全历史，在 Python 里切。原来这里跑 7 条 _PRICE_SQL
            # （last / ago(5) / ago(20) / ago(60) / ago(250) / ytd / 52 周），
            # 每条都要重付一遍 `daily_bars_adj` 视图的固定开销 —— DuckDB 不跨语句
            # 缓存。2026-12-16 实测单次请求 4207 ms；压成 1 条后约 250 ms。
            rows = con.execute(
                f"SELECT trade_date, close, high, low FROM ({px}) "
                f"ORDER BY trade_date DESC",
                p2,
            ).fetchall()
        finally:
            con.close()

        if not rows or rows[0][1] is None:
            out = {"symbol": symbol, "as_of": None, "items": []}
            _hist_put(ck, out)
            return out

        as_of, last_close = rows[0][0], float(rows[0][1])

        def ago(n: int) -> float | None:
            # rows 已按 trade_date DESC 排，rows[n] 就是原来 `LIMIT 1 OFFSET n`
            if n < len(rows) and rows[n][1] is not None:
                return float(rows[n][1])
            return None

        # 年初至今：上年最后一个收盘。rows 是倒序，第一个 < 当年 1/1 的就是它。
        jan1 = _dt.date(as_of.year, 1, 1)
        ytd = next((float(r[1]) for r in rows if r[0] < jan1 and r[1] is not None), None)

        items = []
        for label, base in (
            ("5日", ago(5)),
            ("20日", ago(20)),
            ("60日", ago(60)),
            ("年初至今", ytd),
            ("1年", ago(250)),
        ):
            items.append(
                {
                    "label": label,
                    "base": base,
                    "pct": (last_close / base - 1) * 100 if base else None,
                }
            )

        # 52 周高低用盘中 high/low（不是收盘价），窗口取近 250 个交易日。
        # bars_used 一起返回：票还没回填满一年时前端要能标出来，别把
        # 「近 38 天的最低价」当成「52 周最低」给用户看。
        win = rows[:250]
        highs = [float(r[2]) for r in win if r[2] is not None]
        lows = [float(r[3]) for r in win if r[3] is not None]
        out = {
            "symbol": symbol,
            "as_of": str(as_of),
            "close": last_close,
            "items": items,
            "high_52w": max(highs) if highs else None,
            "low_52w": min(lows) if lows else None,
            "bars_52w": len(win),
        }
        _hist_put(ck, out)
        return out

    # ── 分红 ────────────────────────────────────────────────────────
    def dividends(self, symbol: str) -> dict:
        """分红历史：按财年汇总 + 逐笔明细。

        财年汇总走 ext.dividend_plans（带 report_date，能把中期和年度分红归到
        同一个财年）；湖里的 corporate_actions 只有除权日，按除权日历年配对会把
        FY2024 的分红算到 2025 年头上。
        """
        con = self._open()
        try:
            # ATTACH 进来的库不会出现在 information_schema.schemata 里（实测只有
            # main/information_schema/pg_catalog），所以用 duckdb_databases() 判断。
            has_ext = any(
                r[0] == "ext"
                for r in con.execute("SELECT database_name FROM duckdb_databases()").fetchall()
            )
            # 现金分红总额 = 该财年每股分红合计 × 最新总股本。
            # 故意不用「每笔方案自带的 total_shares 逐行相乘再求和」：那样和快照里
            # payout_ratio_fy 的算法差 0.08%（茅台 650.33 亿 vs 649.81 亿），详情页
            # 和漏斗页会显示成 79.0% 和 78.9% 两个数。口径跟着漏斗走。
            ts_row = con.execute(
                "SELECT total_shares FROM share_structure WHERE symbol=? "
                "ORDER BY change_date DESC LIMIT 1",
                [symbol],
            ).fetchone()
            total_shares = float(ts_row[0]) if ts_row and ts_row[0] else None

            by_year: list[dict] = []
            if has_ext:
                for r in con.execute(
                    """
                    SELECT fiscal_year,
                           sum(dps)                                               AS dps,
                           count(*)                                               AS plans,
                           max(CASE WHEN plan_status='实施分配' THEN 1 ELSE 0 END) AS done
                    FROM ext.dividend_plans
                    WHERE symbol = ? AND fiscal_year IS NOT NULL AND dps IS NOT NULL
                      AND plan_status = '实施分配'
                    GROUP BY 1 ORDER BY 1 DESC
                    """,
                    [symbol],
                ).fetchall():
                    dps = float(r[1]) if r[1] else None
                    by_year.append(
                        {
                            "fiscal_year": int(r[0]),
                            "dps": dps,
                            "cash": dps * total_shares if (dps and total_shares) else None,
                            "plans": int(r[2]),
                            "done": bool(r[3]),
                        }
                    )

            records = [
                {
                    "ex_date": str(r[0]) if r[0] else None,
                    "action_type": r[1],
                    "cash_dividend": r[2],
                    "bonus_ratio": r[3],
                    "transfer_ratio": r[4],
                }
                for r in con.execute(
                    """
                    SELECT ex_date, action_type, cash_dividend, bonus_ratio, transfer_ratio
                    FROM corporate_actions WHERE symbol = ?
                    ORDER BY ex_date DESC LIMIT 60
                    """,
                    [symbol],
                ).fetchall()
            ]

            # 派息率：年度现金分红 / 该财年归母净利润（年报口径）
            # ⚠️ 这段原来另开一次 self._open()。同一个请求开两次湖连接（每次都要
            # ATTACH ext + SET threads），合到同一个 con 里省掉一半连接开销。
            profits = {
                int(r[0]): float(r[1])
                for r in con.execute(
                    """
                    SELECT CAST(substr(report_period,1,4) AS INT) AS y, item_value
                    FROM financial_statement_items
                    WHERE symbol=? AND statement_type='income'
                      AND item_code='net_profit' AND report_period LIKE '%Q4'
                    ORDER BY report_period DESC
                    """,
                    [symbol],
                ).fetchall()
                if r[1] is not None
            }
        finally:
            con.close()
        for y in by_year:
            np_ = profits.get(y["fiscal_year"])
            y["net_profit"] = np_
            y["payout_ratio"] = (y["cash"] / np_ * 100) if (np_ and y["cash"]) else None

        return {"symbol": symbol, "by_year": by_year, "records": records}

    # ── 回购历史 ────────────────────────────────────────────────────
    # 有效回购 = 实施进度「完成实施」或「实施中」。董事会预案 / 股东大会通过还没
    # 真金白银买，停止实施 / 股东大会否决的更不算 —— 这两档要显示出来让人知道
    # 有过方案，但不能算进金额合计。判定和 fields.py 的 repurchase CTE 一致。
    _REP_VALID = ("完成实施", "实施中")

    def repurchases(self, symbol: str) -> dict:
        """回购历史：逐笔方案 + 按年汇总。

        数据来自 ext.repurchase（scripts/fetch_repurchase.py，东财
        stock_repurchase_em）。**金额是方案口径，不是年度口径** —— 东财只给方案的
        起始时间和总已回购金额，不给逐日/分年明细，而实测 52.7% 的方案跨年
        （占 58% 的金额）。例：600655 豫园股份 2025-11-11 起始的方案记 2.00 亿 /
        4024 万股，公司公告的「2025 年度累计回购」是 1.77 亿 / 3166 万股，差的
        0.23 亿是 2026 年才买的。所以按年汇总只能按**方案起始年**归，
        和年报里的年度回购金额会有出入，前端要标明。
        """
        con = self._open()
        try:
            has_ext = any(
                r[0] == "ext"
                for r in con.execute("SELECT database_name FROM duckdb_databases()").fetchall()
            )
            if not has_ext:
                return {
                    "symbol": symbol, "available": False, "records": [], "by_year": [],
                    "total_amount": None, "total_qty": None, "valid_count": None,
                    "valid_years": None, "last_date": None, "last_progress": None,
                    "amt_1y": None, "yield_1y": None, "total_mv": None,
                }

            rows = con.execute(
                """
                SELECT start_date, start_year, progress, done_amount, done_qty,
                       done_price_low, done_price_high,
                       plan_amt_low, plan_amt_high, plan_pct_low, plan_pct_high,
                       plan_price, latest_price, announce_date
                FROM ext.repurchase WHERE symbol = ?
                ORDER BY start_date DESC NULLS LAST
                """,
                [symbol],
            ).fetchall()

            mv_row = con.execute(
                "SELECT total_mv FROM ext.valuation_quotes WHERE symbol=? "
                "ORDER BY trade_date DESC LIMIT 1",
                [symbol],
            ).fetchone()
            total_mv = float(mv_row[0]) if mv_row and mv_row[0] else None
        finally:
            con.close()

        records: list[dict] = []
        by_year_map: dict[int, dict] = {}
        for r in rows:
            valid = r[2] in self._REP_VALID and (r[3] or 0) > 0
            rec = {
                "start_date": str(r[0]) if r[0] else None,
                "start_year": int(r[1]) if r[1] else None,
                "progress": r[2],
                "valid": valid,
                "amount": float(r[3]) if r[3] is not None else None,
                "qty": float(r[4]) if r[4] is not None else None,
                "price_low": float(r[5]) if r[5] is not None else None,
                "price_high": float(r[6]) if r[6] is not None else None,
                "plan_amt_low": float(r[7]) if r[7] is not None else None,
                "plan_amt_high": float(r[8]) if r[8] is not None else None,
                "plan_pct_low": float(r[9]) if r[9] is not None else None,
                "plan_pct_high": float(r[10]) if r[10] is not None else None,
                "plan_price": float(r[11]) if r[11] is not None else None,
                "latest_price": float(r[12]) if r[12] is not None else None,
                "announce_date": str(r[13]) if r[13] else None,
            }
            # 成交均价：优先用已回购价格区间的中值，比 latest_price 有意义
            if rec["price_low"] and rec["price_high"]:
                rec["avg_price"] = (rec["price_low"] + rec["price_high"]) / 2
            elif rec["price_low"] or rec["price_high"]:
                rec["avg_price"] = rec["price_low"] or rec["price_high"]
            else:
                rec["avg_price"] = None
            records.append(rec)

            if valid and rec["start_year"]:
                y = by_year_map.setdefault(
                    rec["start_year"],
                    {"year": rec["start_year"], "amount": 0.0, "qty": 0.0, "plans": 0},
                )
                y["amount"] += rec["amount"] or 0.0
                y["qty"] += rec["qty"] or 0.0
                y["plans"] += 1

        by_year = sorted(by_year_map.values(), key=lambda d: d["year"], reverse=True)
        for y in by_year:
            y["yield_pct"] = (y["amount"] / total_mv * 100) if total_mv else None

        valid_recs = [r for r in records if r["valid"]]
        total_amount = sum(r["amount"] or 0.0 for r in valid_recs) or None
        total_qty = sum(r["qty"] or 0.0 for r in valid_recs) or None
        valid_years = len({r["start_year"] for r in valid_recs if r["start_year"]}) or None

        # 近 1 年：按方案起始日，和 fields.py 的 repurchase_amt_1y 同一口径
        today = _dt.date.today()
        cutoff = today - _dt.timedelta(days=365)
        amt_1y = sum(
            r["amount"] or 0.0
            for r in valid_recs
            if r["start_date"] and _dt.date.fromisoformat(r["start_date"]) > cutoff
        ) or None

        return {
            "symbol": symbol,
            "available": True,
            "records": records,
            "by_year": by_year,
            "total_amount": total_amount,
            "total_qty": total_qty,
            "valid_count": len(valid_recs) or None,
            "valid_years": valid_years,
            "last_date": records[0]["start_date"] if records else None,
            "last_progress": records[0]["progress"] if records else None,
            "amt_1y": amt_1y,
            "yield_1y": (amt_1y / total_mv * 100) if (amt_1y and total_mv) else None,
            "total_mv": total_mv,
            "cutoff": str(cutoff),
        }

    # ── 财务摘要 ────────────────────────────────────────────────────
    # (展示名, statement_type, item_code, 单位)
    FIN_ITEMS = [
        ("营业总收入", "income", "revenue", "元"),
        ("归母净利润", "income", "net_profit", "元"),
        ("扣非归母净利润", "income", "net_profit_deducted", "元"),
        ("营业利润", "income", "operating_profit", "元"),
        ("基本每股收益", "income", "basic_eps", "元/股"),
        ("经营现金流净额", "cashflow", "net_cash_operate", "元"),
        ("购建固定资产等", "cashflow", "capex", "元"),
        ("分配股利支付的现金", "cashflow", "assign_dividend_porfit", "元"),
        ("总资产", "balance", "total_assets", "元"),
        ("总负债", "balance", "total_liabilities", "元"),
        ("归母净资产", "balance", "total_parent_equity", "元"),
        ("货币资金", "balance", "monetary_funds", "元"),
        ("存货", "balance", "inventory", "元"),
        ("ROE", "indicator", "roe", "%"),
        ("营收同比", "indicator", "revenue_yoy", "%"),
        ("归母净利同比", "indicator", "net_profit_yoy", "%"),
        ("毛利率", "indicator", "gross_margin", "%"),
        ("每股净资产", "indicator", "bps", "元/股"),
    ]

    def financials(self, symbol: str, periods: int = 8) -> dict:
        """近 N 期关键科目。返回 `periods`（时间轴）+ `items`（科目行）。"""
        con = self._open()
        try:
            plist = [
                r[0]
                for r in con.execute(
                    "SELECT DISTINCT report_period FROM financial_statement_items "
                    "WHERE symbol=? ORDER BY report_period DESC LIMIT ?",
                    [symbol, periods],
                ).fetchall()
            ]
            if not plist:
                return {"symbol": symbol, "periods": [], "items": []}
            ph = ",".join("?" * len(plist))
            wanted = {(st, ic) for _, st, ic, _ in self.FIN_ITEMS}
            # consolidation **不能当过滤条件用**（fields.py:32 记着这个坑）：这列一半是
            # NULL，而 revenue / net_profit / total_assets 这些恰恰都是 NULL 存着合并
            # 口径。写 `consolidation = 'consolidated'` 会把它们整行漏掉。
            # 这里放宽成「NULL 或 consolidated」，再靠 arg_max 在万一两行都存在时
            # 优先取 consolidated，避免 dict 覆盖顺序带来的不确定性。
            rows = con.execute(
                f"""
                SELECT statement_type, item_code, report_period,
                       arg_max(item_value,
                               CASE WHEN consolidation = 'consolidated' THEN 2 ELSE 1 END)
                FROM financial_statement_items
                WHERE symbol = ? AND report_period IN ({ph})
                  AND (consolidation IS NULL OR consolidation = 'consolidated')
                GROUP BY 1, 2, 3
                """,
                [symbol, *plist],
            ).fetchall()
        finally:
            con.close()

        cell: dict[tuple[str, str], dict[str, float | None]] = {}
        for st, ic, rp, val in rows:
            if (st, ic) in wanted:
                cell.setdefault((st, ic), {})[rp] = val

        items = []
        for label, st, ic, unit in self.FIN_ITEMS:
            vals = cell.get((st, ic))
            if not vals:
                continue
            items.append(
                {
                    "label": label,
                    "item_code": ic,
                    "unit": unit,
                    "values": [vals.get(p) for p in plist],
                }
            )
        return {"symbol": symbol, "periods": plist, "items": items}

    # ── 股东与股本 ──────────────────────────────────────────────────
    def shareholders(self, symbol: str) -> dict:
        con = self._open()
        try:
            structure = [
                {
                    "change_date": str(r[0]) if r[0] else None,
                    "total_shares": r[1],
                    "float_shares": r[2],
                    "restricted_shares": r[3],
                    "change_reason": r[4],
                    "announce_date": str(r[5]) if r[5] else None,
                }
                for r in con.execute(
                    """
                    SELECT change_date, total_shares, float_shares, restricted_shares,
                           change_reason, announce_date
                    FROM share_structure WHERE symbol=?
                    ORDER BY change_date DESC LIMIT 40
                    """,
                    [symbol],
                ).fetchall()
            ]
            counts = [
                {
                    "count_date": str(r[0]) if r[0] else None,
                    "holder_count": r[1],
                    "change_pct": r[2],
                    "avg_float_shares": r[3],
                    "avg_holding_value": r[4],
                }
                for r in con.execute(
                    """
                    SELECT count_date, holder_count, holder_count_change_pct,
                           avg_float_shares, avg_holding_value
                    FROM shareholder_counts WHERE symbol=?
                    ORDER BY count_date DESC LIMIT 40
                    """,
                    [symbol],
                ).fetchall()
            ]
        finally:
            con.close()
        return {"symbol": symbol, "structure": structure, "counts": counts}

    # ── 五关判定 ────────────────────────────────────────────────────
    def funnel_status(
        self, symbol: str, thresholds: dict[str, float], variants: dict[str, str]
    ) -> dict:
        """这只票在五关里每关过没过、差多少。

        阈值和口径由调用方从 URL query 传进来，和漏斗页保持同一套参数 ——
        用户在漏斗页把派息率切到「近12个月」，点进详情页也得是同一个口径。
        """
        import fields as F  # 同目录兄弟模块，app.py 已把 web/ 放进 sys.path

        if not self.parquet.exists():
            return {"symbol": symbol, "available": False, "reason": "还没有快照"}

        rounds = F.FUNNEL_ROUNDS
        sel: dict[str, str] = {}
        for r in rounds:
            allowed = r.get("variants") or {}
            want = variants.get(r["key"], r["key"])
            sel[r["key"]] = want if want == r["key"] or want in allowed else r["key"]

        cols = ["symbol", "name", "close", *dict.fromkeys(sel.values())]
        con = duckdb.connect(":memory:")
        try:
            con.execute(
                f"CREATE VIEW snapshot AS SELECT * FROM read_parquet('{self.parquet.as_posix()}')"
            )
            row = con.execute(
                f"SELECT {', '.join(chr(34)+c+chr(34) for c in cols)} "
                "FROM snapshot WHERE symbol = ?",
                [symbol],
            ).fetchone()
            if row is None:
                return {"symbol": symbol, "available": False, "reason": "快照里没有这只票"}
            data = dict(zip(cols, row))
        finally:
            con.close()

        from snapshot import OP_LABELS, OP_SQL  # noqa: F401

        out_rounds = []
        alive = True
        for r in rounds:
            fk = sel[r["key"]]
            thr = float(thresholds.get(r["key"], r["default"]))
            actual = data.get(fk)
            op = r["op"]
            if not alive:
                passed, reason = False, "前面已有关卡没过"
            elif actual is None:
                passed, reason = False, "这只票在这个指标上没有数据"
            else:
                passed = {
                    "gt": actual > thr,
                    "gte": actual >= thr,
                    "lt": actual < thr,
                    "lte": actual <= thr,
                }[op]
                reason = "" if passed else f"实际 {actual:.2f}，要求{OP_LABELS[op]} {thr}"
            out_rounds.append(
                {
                    "key": r["key"],
                    "title": r["title"],
                    "tagline": r["tagline"],
                    "explain": r["explain"],
                    "field_key": fk,
                    "op": op,
                    "op_label": OP_LABELS.get(op, op),
                    "threshold": thr,
                    "unit": F.FIELD_BY_KEY[fk].unit or "",
                    "actual": actual,
                    "passed": passed,
                    "reason": reason,
                }
            )
            alive = alive and passed

        return {
            "symbol": symbol,
            "available": True,
            "name": data.get("name"),
            "close": data.get("close"),
            "rounds": out_rounds,
            "passed_all": alive,
        }

    # ── 关键指标（读快照，和列表页同源） ────────────────────────────
    def key_metrics(self, symbol: str, keys: list[str]) -> dict:
        if not self.parquet.exists():
            return {"symbol": symbol, "values": {}}
        con = duckdb.connect(":memory:")
        try:
            con.execute(
                f"CREATE VIEW snapshot AS SELECT * FROM read_parquet('{self.parquet.as_posix()}')"
            )
            have = {r[0] for r in con.execute("DESCRIBE snapshot").fetchall()}
            use = [k for k in keys if k in have]
            if not use:
                return {"symbol": symbol, "values": {}}
            row = con.execute(
                f"SELECT {', '.join(chr(34)+c+chr(34) for c in use)} "
                "FROM snapshot WHERE symbol = ?",
                [symbol],
            ).fetchone()
        finally:
            con.close()
        if row is None:
            return {"symbol": symbol, "values": {}}
        return {"symbol": symbol, "values": dict(zip(use, row))}

    # ── 基础信息 ────────────────────────────────────────────────────
    def profile(self, symbol: str) -> dict:
        con = self._open()
        try:
            row = con.execute(
                "SELECT symbol, name, exchange, asset_type, list_date, delist_date "
                "FROM instruments WHERE symbol = ?",
                [symbol],
            ).fetchone()
        finally:
            con.close()
        if row is None:
            return {"symbol": symbol, "found": False}
        return {
            "symbol": row[0],
            "name": row[1],
            "exchange": row[2],
            "asset_type": row[3],
            "list_date": str(row[4]) if row[4] else None,
            "delist_date": str(row[5]) if row[5] else None,
            "found": True,
        }


def normalize_symbol(raw: str) -> str:
    """把用户输入/URL 里的各种写法统一成湖里的 `600519.SH`。

    接受 `600519`、`sh600519`、`600519.SH`、`SH600519`。识别不出来就原样返回，
    交给上层报 404。
    """
    s = (raw or "").strip().upper()
    if not s:
        return ""
    if "." in s:
        code, _, ex = s.partition(".")
        return f"{code.zfill(6)}.{ex}"
    if s[:2] in ("SH", "SZ", "BJ") and s[2:].isdigit():
        return f"{s[2:].zfill(6)}.{s[:2]}"
    if s.isdigit():
        # 6 位裸代码：按沪深北的号段规则猜交易所
        if s.startswith(("60", "68", "9")):
            return f"{s}.SH"
        if s.startswith(("00", "30", "20")):
            return f"{s}.SZ"
        if s.startswith(("43", "83", "87", "92")):
            return f"{s}.BJ"
        return f"{s}.SH"
    return s
