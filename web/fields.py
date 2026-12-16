"""字段注册表 —— 把 90 个 long 格式数据集压成一张「一只股票一行」的 wide 快照。

CNEquity 的每个数据集都是 symbol × 日期 的 long 表。选股需要的是 wide 快照：
一只股票一行，每列是某个指标在基准日的最新值。本模块用声明式的方式描述
「每个快照列从哪个数据集、按哪个日期列取最新值」，由 snapshot.py 生成 SQL。

字段来源四种：
  dim   直接从 instruments 维度表取（一只股票一行）
  raw   从某个数据集按日期列取最新值 —— DuckDB arg_max(col, date)
  cte   自定义 CTE 算出来的（多日聚合、最新报告期、字符串拼接）
  expr  在已取到的列上做 SQL 表达式（涨跌幅、ROE 这类比值）

安全约定（重要，别改）：
  * 所有标识符（表名、列名、别名）都来自本文件，不接受客户端输入；
  * 客户端只能传 field key，且必须在本注册表里存在（snapshot.py 会白名单校验）；
  * 筛选值一律走 DuckDB 参数绑定，不拼进 SQL。
"""

from __future__ import annotations

from dataclasses import dataclass, field as _dc_field

# ──────────────────────────────────────────────────────────────────────────
# 财务科目口径表。
#
# 入库 item_code 是**小写 snake_case**（不是东财原始的大写字段名），而且
# **必须和 statement_type 一起才能唯一定位一个科目**：finance_expense /
# netprofit / other_compre_income / asset_impairment 在 income 和 cashflow 里
# 都存在，值还不一样 —— 贵州茅台 2025 年报 income.finance_expense = -8.15 亿，
# cashflow.finance_expense = +0.29 亿。只按 item_code 去重会静默取错值。
#
# consolidation **不能当过滤条件用**（踩过坑）：这列一半是 NULL，而且湖里根本
# 没有母公司报表 —— 同一个 (symbol, statement_type, item_code, report_period)
# 永远只有一行。写 `consolidation = 'consolidated'` 会把 revenue / net_profit /
# total_assets / total_liabilities / total_equity / monetary_funds / inventory /
# 全部 net_cash_* 静默丢光（11,067 组数据），整张利润表和现金流量表直接空掉。
# 贵州茅台 2025Q4 的 revenue = 1720.54 亿（consolidation 为 NULL）就是合并口径，
# 母公司营业收入远低于此。所以只排除明确的非合并值，NULL 放行。
#
# 口径用贵州茅台 2025 年报核对过（亿元）：
#   revenue 1720.54 = 营业总收入      operate_income 1688.38 = 营业收入
#   operating_cost 148.92 = 营业成本   total_operate_cost 573.71 = 营业总成本
#   operating_profit 1148.09 = 营业利润 total_profit 1147.55 = 利润总额
#   netprofit 853.10 = 净利润         net_profit 823.20 = 归母净利润
#   net_profit_deducted 822.93 = 扣非归母净利润
# ──────────────────────────────────────────────────────────────────────────
# (statement_type, item_code, 快照列名, 中文名)
FIN_ITEMS: tuple[tuple[str, str, str, str], ...] = (
    # 利润表
    ("income", "revenue", "revenue", "营业总收入"),
    ("income", "operate_income", "operate_income", "营业收入"),
    ("income", "operating_cost", "operate_cost", "营业成本"),
    ("income", "operating_profit", "operate_profit", "营业利润"),
    ("income", "total_profit", "total_profit", "利润总额"),
    ("income", "netprofit", "netprofit", "净利润"),
    ("income", "net_profit", "net_profit", "归母净利润"),
    ("income", "net_profit_deducted", "net_profit_deducted", "扣非归母净利润"),
    ("income", "sale_expense", "sale_expense", "销售费用"),
    ("income", "manage_expense", "manage_expense", "管理费用"),
    ("income", "finance_expense", "finance_expense", "财务费用"),
    ("income", "research_expense", "research_expense", "研发费用"),
    # 资产负债表
    ("balance", "total_assets", "total_assets", "资产总计"),
    ("balance", "total_liabilities", "total_liabilities", "负债合计"),
    ("balance", "total_equity", "total_equity", "股东权益合计"),
    ("balance", "total_parent_equity", "parent_equity", "归母股东权益"),
    ("balance", "total_current_assets", "current_assets", "流动资产合计"),
    ("balance", "total_current_liab", "current_liab", "流动负债合计"),
    ("balance", "monetary_funds", "monetary_funds", "货币资金"),
    ("balance", "accounts_receivable", "accounts_rece", "应收账款"),
    ("balance", "inventory", "inventory", "存货"),
    ("balance", "goodwill", "goodwill", "商誉"),
    # 现金流量表
    ("cashflow", "net_cash_operate", "netcash_operate", "经营现金流净额"),
    ("cashflow", "net_cash_invest", "netcash_invest", "投资现金流净额"),
    ("cashflow", "net_cash_finance", "netcash_finance", "筹资现金流净额"),
    # capex 必须同时进 FIN_ITEMS：fin_dedup 按 _FIN_ITEM_LIST 过滤，漏了会让
    # capex_ttm 在 fin_ttm 里取不到值（CTE 探测直接报错，字段被静默跳过）。
    ("cashflow", "capex", "capex", "资本开支"),
)

# 需要算同比的科目（当期 vs 去年同期）：(statement_type, item_code, 快照列名)
FIN_YOY_ITEMS: tuple[tuple[str, str, str], ...] = (
    ("income", "revenue", "revenue"),
    ("income", "net_profit", "net_profit"),
    ("income", "net_profit_deducted", "net_profit_deducted"),
)

# 需要算 TTM 的科目：(statement_type, item_code, 快照列名)
FIN_TTM_ITEMS: tuple[tuple[str, str, str], ...] = (
    ("income", "revenue", "revenue_ttm"),
    ("income", "net_profit", "net_profit_ttm"),
    ("income", "net_profit_deducted", "net_profit_deducted_ttm"),
    ("cashflow", "net_cash_operate", "netcash_operate_ttm"),
    ("cashflow", "capex", "capex_ttm"),
)

_FIN_ITEM_LIST = ", ".join(f"'{code}'" for _, code, _, _ in FIN_ITEMS)
_FIN_STMT_LIST = ", ".join(
    f"'{st}'" for st in sorted({st for st, _, _, _ in FIN_ITEMS})
)
_FIN_TTM_ITEM_LIST = ", ".join(f"'{code}'" for _, code, _ in FIN_TTM_ITEMS)
_FIN_TTM_STMT_LIST = ", ".join(
    f"'{st}'" for st in sorted({st for st, _, _ in FIN_TTM_ITEMS})
)


def _fin_key(stmt: str, code: str) -> str:
    """生成「某个科目」在 SQL 里的匹配条件（statement_type + item_code）。"""
    return f"c.statement_type = '{stmt}' AND c.item_code = '{code}'"


def _fin_pivot() -> str:
    """把 long 格式的 fin_cur 行转成 wide 列。"""
    return ",\n            ".join(
        f"max(c.item_value) FILTER (WHERE {_fin_key(st, code)}) AS {alias}"
        for st, code, alias, _ in FIN_ITEMS
    )


def _fin_pivot_py() -> str:
    """去年同期值（只对需要算同比的科目）。"""
    return ",\n            ".join(
        f"max(p.item_value) FILTER (WHERE {_fin_key(st, code)}) AS {alias}_py"
        for st, code, alias in FIN_YOY_ITEMS
    )


_TTM_CASE = """CASE
                WHEN extract(month FROM cur.report_date) = 12 THEN cur.item_value
                WHEN py.item_value IS NULL OR fy.item_value IS NULL THEN NULL
                ELSE cur.item_value - py.item_value + fy.item_value
            END"""


def _fin_ttm_pivot() -> str:
    """TTM 值。A 股财报是累计口径：TTM = 当期累计 - 去年同期累计 + 上一完整年报。"""
    return ",\n            ".join(
        f"max({_TTM_CASE}) FILTER (WHERE {_fin_key(st, code).replace('c.', 'cur.')})"
        f" AS {alias}"
        for st, code, alias in FIN_TTM_ITEMS
    )

# financial_statement_items.report_period 存的是季度标签（"2026Q3"），不是 DATE。
# 统一解析成报告期末日；万一哪天源改成日期串，TRY_CAST 兜底。
# （湖里这列的类型是 VARCHAR，直接做日期运算会 Binder Error。）
# 正则里的量词故意写成 [0-9][0-9][0-9][0-9] 而不是 {4}：这段 SQL 后面还要过
# str.format(D=...)，花括号会被当成占位符。
_REPORT_DATE = """CASE
            WHEN regexp_matches(report_period, '^[0-9][0-9][0-9][0-9]Q[1-4]$')
              THEN last_day(make_date(
                       CAST(substr(report_period, 1, 4) AS INTEGER),
                       CAST(substr(report_period, 6, 1) AS INTEGER) * 3, 1))
            ELSE TRY_CAST(report_period AS DATE)
          END"""


# ──────────────────────────────────────────────────────────────────────────
# 自定义 CTE。每个 CTE 必须输出 symbol 列 + 若干具名指标列。
# {D} 会被替换成经过严格校验的 YYYY-MM-DD 基准日。
# ──────────────────────────────────────────────────────────────────────────
CTES: dict[str, str] = {
    # 行情历史聚合：一次扫描算出 5/20/60 日涨跌幅、均线、量能、波动率。
    #
    # 数据源（2026-12-10 二次改）：**湖的 daily_bars_adj.qfq_* ∪ ext.daily_tail**。
    #   * 湖的 daily_bars_adj 有 10 年、5582 只、qfq_* 全非空，是 cne 用 TDX 算的，
    #     口径自洽 —— 历史就该用它，不要另外去抓一遍。
    #   * 湖停在 cne 回填那天（2026-12-09），而湖是 read_parquet 视图，补不进去。
    #     所以「回填之后那几天」由 scripts/build_tail.py 写进 ext.daily_tail，
    #     这里 UNION ALL 接上。点「更新股价」就会补。
    #
    # 口径约定（踩过坑，别再改回去）：
    #   * 全部是**前复权**（qfq）价。前复权以最新价为基准缩放历史，最新一根就是
    #     真实价格，所以复权因子 af_1 恒为 1 —— 字段层那些
    #     `hq_ma20 / NULLIF(af_1, 0)` 表达式一个字都不用改。
    #   * 尾巴存的是**未复权**，但前复权「最新一根 = 未复权」，湖最后一根的
    #     qfq/close 实测恒为 1.000000，所以尾巴的未复权价就是 qfq 价。
    #     唯一例外是缺口期间除权 —— build_tail.py 会查 corporate_actions 并告警。
    #   * **成交额尾巴给不了**（ext.daily_tail 只有 OHLCV），所以 amount20 另开
    #     hist_amt CTE 读湖，它的日期会比价格旧。
    #
    # ⚠️ 尾巴分支加了 `trade_date > (SELECT max(trade_date) FROM daily_bars_adj)`：
    #   湖要是哪天重新回填追上来了，两边重叠会让 rn 错位、MA 全歪。
    "hist": f"""
        WITH _lake AS (
            SELECT symbol, trade_date,
                   qfq_high AS high, qfq_low AS low, qfq_close AS close, volume
            FROM daily_bars_adj
            WHERE trade_date <= DATE '{{D}}'
              AND trade_date >= DATE '{{D}}' - INTERVAL 400 DAY
        ),
        _px AS (
            SELECT * FROM _lake
            UNION ALL
            SELECT symbol, trade_date, high, low, close, volume
            FROM ext.daily_tail
            WHERE trade_date <= DATE '{{D}}'
              AND trade_date >= DATE '{{D}}' - INTERVAL 400 DAY
              AND trade_date > (SELECT max(trade_date) FROM daily_bars)
        ),
        -- 缺口期间除权的前复权修正（口径同 web/detail.py 的 _PRICE_SQL，那里注释更全）。
        -- 尾巴存未复权；缺口里没除权时它就等于 qfq，有除权时除权日之前的几根必须缩回去，
        -- 否则除权跳空会被当成真实涨跌。2026-12-16 缺口里 8 只票在 12-10 除权。
        _gap_f AS (
            SELECT ca.symbol, ca.ex_date,
                   (px.close - ca.cash_dividend)
                     / ((1 + COALESCE(ca.bonus_ratio, 0) + COALESCE(ca.transfer_ratio, 0))
                        * px.close) AS f
            FROM corporate_actions ca
            JOIN _px px
              ON px.symbol = ca.symbol
             AND px.trade_date = (SELECT max(p2.trade_date) FROM _px p2
                                  WHERE p2.symbol = ca.symbol AND p2.trade_date < ca.ex_date)
            WHERE ca.ex_date > (SELECT max(trade_date) FROM daily_bars)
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
        SELECT
            symbol,
            max(close) FILTER (WHERE rn = 1)   AS hq_1,
            max(close) FILTER (WHERE rn = 2)   AS hq_2,
            max(close) FILTER (WHERE rn = 6)   AS hq_6,
            max(close) FILTER (WHERE rn = 21)  AS hq_21,
            max(close) FILTER (WHERE rn = 61)  AS hq_61,
            max(high)  FILTER (WHERE rn = 1)   AS hq_high_1,
            max(low)   FILTER (WHERE rn = 1)   AS hq_low_1,
            1.0                                   AS af_1,
            avg(close) FILTER (WHERE rn <= 5)  AS hq_ma5,
            avg(close) FILTER (WHERE rn <= 20) AS hq_ma20,
            avg(close) FILTER (WHERE rn <= 60) AS hq_ma60,
            max(high)  FILTER (WHERE rn <= 60) AS hq_high_60d,
            min(low)   FILTER (WHERE rn <= 60) AS hq_low_60d,
            avg(volume) FILTER (WHERE rn <= 5)  AS vol5,
            stddev_samp(close) FILTER (WHERE rn <= 20) AS vol20,
            count(*)                              AS hist_days
        FROM (
            SELECT symbol, high, low, close, volume,
                   row_number() OVER (PARTITION BY symbol ORDER BY trade_date DESC) AS rn
            FROM (
                SELECT p.symbol, p.trade_date,
                       p.high * k AS high, p.low * k AS low,
                       p.close * k AS close, p.volume
                FROM (
                    SELECT p.*,
                           COALESCE((SELECT c2.k FROM _gap_cum c2
                                     WHERE c2.symbol = p.symbol AND c2.ex_date > p.trade_date
                                     ORDER BY c2.ex_date LIMIT 1), 1.0) AS k
                    FROM _px p
                ) p
            )
        )
        GROUP BY symbol
    """,
    # 20 日均成交额：ext.daily_tail 只有 OHLCV、没有成交额，只能读湖。
    # 单独一个 CTE，不和 hist 混 —— 免得为了一个展示字段把整条 hist 拖回湖里。
    # ⚠️ 它的日期会比 hist 旧（湖停在回填那天），字段 desc 里写明了。
    "hist_amt": f"""
        SELECT
            symbol,
            avg(amount) FILTER (WHERE rn <= 20) AS amount20
        FROM (
            SELECT symbol, amount,
                   row_number() OVER (PARTITION BY symbol ORDER BY trade_date DESC) AS rn
            FROM daily_bars
            WHERE trade_date <= DATE '{{D}}'
              AND trade_date >= DATE '{{D}}' - INTERVAL 400 DAY
        )
        GROUP BY symbol
    """,
    # 财务：按 PIT（公告日 <= 基准日）取最新报告期，并配对去年同期算同比
    "fin": f"""
        SELECT
            c.symbol,
            max(c.report_date) AS fin_period,
            {_fin_pivot()},
            {_fin_pivot_py()}
        FROM c_fin_cur c
        LEFT JOIN c_fin_dedup p
               ON p.symbol = c.symbol
              AND p.statement_type = c.statement_type
              AND p.item_code = c.item_code
              AND p.report_date = c.report_date - INTERVAL 1 YEAR
        GROUP BY c.symbol
    """,
    # 分红：近 12 个月已除权的现金分红（corporate_actions.cash_dividend = 每股税前，元/股）
    "dividend": """
        SELECT
            symbol,
            sum(cash_dividend) FILTER (WHERE ex_date > DATE '{D}' - INTERVAL 365 DAY)
                AS dps_ttm,
            count(*) FILTER (WHERE ex_date > DATE '{D}' - INTERVAL 365 DAY)
                AS div_count_ttm,
            arg_max(cash_dividend, ex_date) AS last_dps,
            max(ex_date)                   AS last_ex_date,
            count(DISTINCT extract(year FROM ex_date))
                FILTER (WHERE ex_date > DATE '{D}' - INTERVAL 1825 DAY) AS div_years_5y,
            sum(cash_dividend) FILTER (WHERE ex_date > DATE '{D}' - INTERVAL 1825 DAY)
                AS dps_5y
        FROM corporate_actions
        WHERE action_type = 'cash_dividend'
          AND ex_date <= DATE '{D}'
          AND cash_dividend > 0
        GROUP BY symbol
    """,
    # 送转（近 12 个月）
    "bonus": """
        SELECT
            symbol,
            sum(bonus_ratio) FILTER (WHERE ex_date > DATE '{D}' - INTERVAL 365 DAY)
                AS bonus_ttm,
            sum(transfer_ratio) FILTER (WHERE ex_date > DATE '{D}' - INTERVAL 365 DAY)
                AS transfer_ttm
        FROM corporate_actions
        WHERE action_type IN ('bonus', 'transfer')
          AND ex_date <= DATE '{D}'
          AND ex_date > DATE '{D}' - INTERVAL 365 DAY
        GROUP BY symbol
    """,
    # 股份回购（ext.repurchase，来自 scripts/fetch_repurchase.py）
    #
    # 为什么单独一个 CTE 而不是并进 dividend：回购的钱**没有直接进股东口袋**，
    # 它是公司买回自己的股票。按监管规则它「视同现金分红」，但「视同」不等于
    # 「就是」——「选零花钱公司」要的是真金白银到手，所以回购**不进五关**，
    # 只作为独立字段展示，让人能自己判断这家公司是不是改用回购回报股东。
    #
    # ⚠️ 年份归属只能按「方案起始日」：东财接口只给方案的起始时间和**总**已回购
    # 金额，不给逐日/分年明细。实测 52.7% 的方案跨年（占 58% 的金额）。
    # 例：600655 豫园股份 2025-11-11 起始的方案已回购 2.00 亿 / 4024 万股，
    # 而公司公告的「2025 年度累计回购」是 1.77 亿 / 3166 万股 —— 差的 0.23 亿
    # 是 2026 年才买的，被我们算进了 2025。所以本 CTE 的金额是**方案口径**，
    # 不是**年度口径**，跟年报里的年度回购金额会有出入。
    "repurchase": """
        SELECT
            symbol,
            sum(done_amount) FILTER (WHERE start_date > DATE '{D}' - INTERVAL 365 DAY)
                AS repurchase_amt_1y,
            sum(done_amount) FILTER (WHERE start_date > DATE '{D}' - INTERVAL 1095 DAY)
                AS repurchase_amt_3y,
            sum(done_amount)                                        AS repurchase_amt_all,
            count(*)                                                AS repurchase_count,
            count(DISTINCT start_year)                              AS repurchase_years,
            max(start_date)                                         AS repurchase_last_date,
            arg_max(progress, start_date)                           AS repurchase_progress,
            sum(done_qty) FILTER (WHERE start_date > DATE '{D}' - INTERVAL 365 DAY)
                AS repurchase_qty_1y
        FROM ext.repurchase
        WHERE progress IN ('完成实施', '实施中')
          AND done_amount IS NOT NULL
          AND done_amount > 0
          AND start_date IS NOT NULL
          AND start_date <= DATE '{D}'
        GROUP BY symbol
    """,
    # TTM 利润：A 股财报是累计口径，TTM = 当期累计 - 去年同期累计 + 上一完整年报。
    # 缺去年同期或缺上一完整年报时给 NULL，不给一个偏小的错数。
    "fin_ttm": f"""
        SELECT
            cur.symbol,
            max(cur.report_date) AS ttm_period,
            {_fin_ttm_pivot()}
        FROM c_fin_cur cur
        LEFT JOIN c_fin_dedup py
               ON py.symbol = cur.symbol
              AND py.statement_type = cur.statement_type
              AND py.item_code = cur.item_code
              AND py.report_date = cur.report_date - INTERVAL 1 YEAR
        LEFT JOIN (
            SELECT symbol, statement_type, item_code, item_value, report_date,
                   row_number() OVER (
                       PARTITION BY symbol, statement_type, item_code
                       ORDER BY report_date DESC
                   ) AS rn
            FROM c_fin_dedup
            WHERE extract(month FROM report_date) = 12
        ) fy ON fy.symbol = cur.symbol
             AND fy.statement_type = cur.statement_type
             AND fy.item_code = cur.item_code
             AND fy.report_date < cur.report_date
             AND fy.rn = 1
        WHERE cur.item_code IN ({_FIN_TTM_ITEM_LIST})
          AND cur.statement_type IN ({_FIN_TTM_STMT_LIST})
        GROUP BY cur.symbol
    """,
    # 十大股东：取最新记录日的持股集中度
    "top_holders": """
        SELECT
            symbol,
            max(record_date) AS th_period,
            max(holding_pct) FILTER (WHERE holder_rank = 1) AS top1_pct,
            sum(holding_pct) FILTER (WHERE holder_rank <= 10) AS top10_pct,
            sum(holding_pct) FILTER (WHERE holder_rank <= 10 AND is_institution) AS top10_inst_pct,
            sum(holding_shares) FILTER (WHERE holder_rank <= 10) AS top10_shares
        FROM (
            SELECT symbol, holder_rank, holding_pct, holding_shares, is_institution, record_date,
                   dense_rank() OVER (PARTITION BY symbol ORDER BY record_date DESC) AS dr
            FROM top_holders
            WHERE record_date <= DATE '{D}'
              AND (announce_date IS NULL OR announce_date <= DATE '{D}')
        )
        WHERE dr = 1
        GROUP BY symbol
    """,
    # 所属板块（多值，拼接成字符串）
    "sectors": """
        SELECT symbol, string_agg(sector_name, '、' ORDER BY sector_name) AS sectors
        FROM (
            SELECT symbol, sector_name,
                   dense_rank() OVER (PARTITION BY symbol ORDER BY as_of_date DESC) AS dr
            FROM sector_members
            WHERE as_of_date <= DATE '{D}'
        )
        WHERE dr = 1
        GROUP BY symbol
    """,
    # 指数成分（多值，拼接成字符串；用 contains 筛「在不在沪深300」）
    "indexes": """
        SELECT symbol, string_agg(index_symbol, ',' ORDER BY index_symbol) AS indexes
        FROM (
            SELECT symbol, index_symbol,
                   dense_rank() OVER (PARTITION BY symbol, index_symbol ORDER BY as_of_date DESC) AS dr
            FROM index_constituents
            WHERE as_of_date <= DATE '{D}'
        )
        WHERE dr = 1
        GROUP BY symbol
    """,
    # 涨停/跌停事件统计
    "limits": """
        SELECT
            symbol,
            count(*) FILTER (WHERE rn <= 20) AS limit_events_20d,
            max(limit_type) FILTER (WHERE rn = 1) AS last_limit_type,
            max(consecutive_limits) FILTER (WHERE rn = 1) AS consecutive_limits
        FROM (
            SELECT symbol, limit_type, consecutive_limits,
                   row_number() OVER (PARTITION BY symbol ORDER BY trade_date DESC) AS rn
            FROM limit_events
            WHERE trade_date <= DATE '{D}'
              AND trade_date >= DATE '{D}' - INTERVAL 90 DAY
        )
        GROUP BY symbol
    """,
    # 分析师一致预期：取基准日所在年份及以后的最近预测
    "consensus": """
        SELECT
            symbol,
            max(forecast_year)  AS forecast_year,
            max(eps_forecast)   AS eps_forecast,
            max(target_price)   AS target_price,
            max(rating)         AS rating,
            max(analyst_count)  AS analyst_count
        FROM (
            SELECT symbol, forecast_year, eps_forecast, target_price, rating, analyst_count,
                   row_number() OVER (
                       PARTITION BY symbol ORDER BY forecast_year ASC, forecast_date DESC
                   ) AS rn
            FROM analyst_consensus
            WHERE forecast_date <= DATE '{D}'
              AND forecast_year >= year(DATE '{D}')
        )
        WHERE rn = 1
        GROUP BY symbol
    """,
    # 主力资金多日累计
    "flow_hist": """
        SELECT
            symbol,
            sum(main_net_inflow) FILTER (WHERE rn <= 5)  AS main_inflow_5d,
            sum(main_net_inflow) FILTER (WHERE rn <= 20) AS main_inflow_20d
        FROM (
            SELECT symbol, main_net_inflow,
                   row_number() OVER (PARTITION BY symbol ORDER BY trade_date DESC) AS rn
            FROM fund_flow
            WHERE trade_date <= DATE '{D}'
              AND trade_date >= DATE '{D}' - INTERVAL 90 DAY
        )
        GROUP BY symbol
    """,
    # 未来解禁
    "unlock": """
        SELECT
            symbol,
            min(unlock_date) AS next_unlock_date,
            sum(unlock_shares) FILTER (WHERE unlock_date <= DATE '{D}' + INTERVAL 90 DAY)
                AS unlock_shares_90d,
            max(unlock_ratio) FILTER (WHERE unlock_date <= DATE '{D}' + INTERVAL 90 DAY)
                AS unlock_ratio_90d
        FROM share_unlock_schedule
        WHERE unlock_date >= DATE '{D}'
          AND unlock_date <= DATE '{D}' + INTERVAL 180 DAY
        GROUP BY symbol
    """,
    # 龙虎榜
    "dragon_tiger": """
        SELECT
            symbol,
            count(*) AS dt_count_20d,
            sum(net_amount) AS dt_net_20d
        FROM (
            SELECT symbol, net_amount,
                   row_number() OVER (PARTITION BY symbol ORDER BY trade_date DESC) AS rn
            FROM dragon_tiger
            WHERE trade_date <= DATE '{D}'
              AND trade_date >= DATE '{D}' - INTERVAL 90 DAY
        )
        WHERE rn <= 20
        GROUP BY symbol
    """,
    # 大宗交易
    "block_trades": """
        SELECT
            symbol,
            count(*) AS bt_count_20d,
            sum(amount) AS bt_amount_20d,
            avg(premium_ratio) AS bt_premium_avg
        FROM (
            SELECT symbol, amount, premium_ratio,
                   row_number() OVER (PARTITION BY symbol ORDER BY trade_date DESC) AS rn
            FROM block_trades
            WHERE trade_date <= DATE '{D}'
              AND trade_date >= DATE '{D}' - INTERVAL 90 DAY
        )
        WHERE rn <= 20
        GROUP BY symbol
    """,
    # 监管事件（近一年）
    "regulatory": """
        SELECT symbol, count(*) AS reg_events_1y
        FROM regulatory_events
        WHERE event_date <= DATE '{D}'
          AND event_date >= DATE '{D}' - INTERVAL 365 DAY
        GROUP BY symbol
    """,
    # 业绩预告：最近一次
    "forecast": """
        SELECT
            symbol,
            max(period_end) AS fc_period,
            max(change_min_pct) AS fc_change_min,
            max(change_max_pct) AS fc_change_max,
            max(forecast_type) AS fc_type
        FROM (
            SELECT symbol, period_end, change_min_pct, change_max_pct, forecast_type,
                   row_number() OVER (
                       PARTITION BY symbol ORDER BY ann_date DESC, period_end DESC
                   ) AS rn
            FROM earnings_forecasts
            WHERE ann_date <= DATE '{D}'
        )
        WHERE rn = 1
        GROUP BY symbol
    """,
    # 分红（年度口径）：按**报告期**归属，不是按除权日。
    #
    # 为什么不能拿 corporate_actions 做：那张表只有 ex_date，没有报告期。FY2024 的
    # 分红通常在 2025 年除权，按除权日历年配对会把 FY2024 的分红算到 2025 年的利润
    # 头上 —— 五粮液就是这么算出「派息率 164%」的假数。ext.dividend_plans 来自
    # AKShare 的 stock_fhps_detail_em，带报告期，中期+年度都归同一个财年。
    #
    # div_growth_years 用 gaps-and-islands 算：从最近财年往回连续多少次同比正增长。
    # 只认「连着的」（gap = 1），中间停一年再涨不算连续。
    "dividend_fy": """
        WITH fy AS (
            SELECT symbol, fiscal_year, sum(dps) AS dps
            FROM ext.dividend_plans
            WHERE plan_status = '实施分配'
              AND dps IS NOT NULL
              AND report_date <= DATE '{D}'
            GROUP BY symbol, fiscal_year
        ),
        np AS (
            SELECT symbol,
                   extract(year FROM report_date) AS fiscal_year,
                   item_value                     AS net_profit_fy
            FROM c_fin_dedup
            WHERE statement_type = 'income'
              AND item_code = 'net_profit'
              AND extract(month FROM report_date) = 12
        ),
        ordered AS (
            SELECT symbol, fiscal_year, dps,
                   lag(dps)         OVER w AS prev_dps,
                   fiscal_year - lag(fiscal_year) OVER w AS gap
            FROM fy
            WINDOW w AS (PARTITION BY symbol ORDER BY fiscal_year)
        ),
        marked AS (
            SELECT symbol, fiscal_year,
                   CASE WHEN prev_dps IS NOT NULL AND gap = 1 AND dps > prev_dps
                        THEN 0 ELSE 1 END AS breaks
            FROM ordered
        ),
        grouped AS (
            SELECT symbol, fiscal_year,
                   sum(breaks) OVER (PARTITION BY symbol ORDER BY fiscal_year
                                     ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS grp
            FROM marked
        ),
        streaks AS (
            SELECT symbol, grp, min(fiscal_year) AS start_fy, max(fiscal_year) AS end_fy
            FROM grouped
            GROUP BY symbol, grp
        ),
        -- 连续分红年数：和上面同构，但只看「财年连着」（gap = 1），不要求金额增长。
        -- 五关里 Round 4 要的是「年年都给钱」，不是「钱越给越多」—— 那关是 Round 5。
        -- 现有的 div_years_5y 是「近 5 年里有几年分过」，中间断一年也算 4 年，
        -- 跟「连续」不是一回事，不能拿来替。
        paid_ordered AS (
            SELECT symbol, fiscal_year,
                   fiscal_year - lag(fiscal_year) OVER w AS gap
            FROM fy
            WINDOW w AS (PARTITION BY symbol ORDER BY fiscal_year)
        ),
        paid_marked AS (
            SELECT symbol, fiscal_year,
                   CASE WHEN gap = 1 THEN 0 ELSE 1 END AS breaks
            FROM paid_ordered
        ),
        paid_grouped AS (
            SELECT symbol, fiscal_year,
                   sum(breaks) OVER (PARTITION BY symbol ORDER BY fiscal_year
                                     ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS grp
            FROM paid_marked
        ),
        paid_streaks AS (
            SELECT symbol, grp, min(fiscal_year) AS start_fy, max(fiscal_year) AS end_fy
            FROM paid_grouped
            GROUP BY symbol, grp
        ),
        latest AS (
            -- 取「分红和年报都齐了」的最新财年。只看分红会踩到中期：平安银行 / 宁德 /
            -- 中国平安 的 FY2026 中期分红已除权，但 FY2026 年报还没出，net_profit_fy
            -- 是 NULL，派息率会整列变空 —— 那不是「没数据」，是口径选错了财年。
            SELECT f.symbol, max(f.fiscal_year) AS fy_year
            FROM fy f
            JOIN np n ON n.symbol = f.symbol AND n.fiscal_year = f.fiscal_year
            GROUP BY f.symbol
        )
        SELECT
            l.symbol,
            l.fy_year,
            f.dps                 AS dps_fy,
            n.net_profit_fy,
            -- 岛按 fy_year 截断后数，不是整岛的长度：平安银行的分红岛是
            -- [2019..2026]，但 fy_year 只能到 2025（FY2026 年报未出），
            -- 拿 end_fy 等值匹配会匹配不上、把连续年数错报成 1。
            CASE WHEN s.start_fy IS NULL THEN 0
                 ELSE l.fy_year - s.start_fy END AS div_growth_years,
            CASE WHEN p.start_fy IS NULL THEN 0
                 ELSE l.fy_year - p.start_fy + 1 END AS div_years
        FROM latest l
        JOIN fy f           ON f.symbol = l.symbol AND f.fiscal_year = l.fy_year
        LEFT JOIN np n      ON n.symbol = l.symbol AND n.fiscal_year = l.fy_year
        LEFT JOIN streaks s      ON s.symbol = l.symbol
                                  AND s.start_fy <= l.fy_year AND l.fy_year <= s.end_fy
        LEFT JOIN paid_streaks p ON p.symbol = l.symbol
                                  AND p.start_fy <= l.fy_year AND l.fy_year <= p.end_fy
    """,
}

# fin CTE 依赖的两个中间 CTE（不算指标列，只做去重与取最新）
# 注意：CTE 之间互相引用时必须写带 c_ 前缀的别名（快照生成器会把每个 CTE
# 注册成 c_<名字>）。不能写裸名——湖里本来就有 block_trades / dragon_tiger /
# top_holders 这几张表，裸名会自己引用自己。
FIN_HELPER_CTES: dict[str, str] = {
    "fin_dedup": f"""
        SELECT symbol, statement_type, item_code, item_value, report_period, report_date
        FROM (
            SELECT symbol, statement_type, item_code, item_value, report_period,
                   {_REPORT_DATE} AS report_date,
                   row_number() OVER (
                       PARTITION BY symbol, statement_type, item_code, report_period
                       ORDER BY announce_date DESC
                   ) AS vr
            FROM financial_statement_items
            WHERE announce_date <= DATE '{{D}}'
              AND (consolidation IS NULL OR consolidation = 'consolidated')
              AND statement_type IN ({_FIN_STMT_LIST})
              AND item_code IN ({_FIN_ITEM_LIST})
        )
        WHERE vr = 1 AND report_date IS NOT NULL
    """,
    "fin_cur": """
        SELECT symbol, statement_type, item_code, item_value, report_period, report_date
        FROM (
            SELECT symbol, statement_type, item_code, item_value, report_period, report_date,
                   row_number() OVER (
                       PARTITION BY symbol, statement_type, item_code
                       ORDER BY report_date DESC
                   ) AS rn
            FROM c_fin_dedup
        )
        WHERE rn = 1
    """,
}


# ──────────────────────────────────────────────────────────────────────────
# 字段定义
# ──────────────────────────────────────────────────────────────────────────
@dataclass(frozen=True)
class Field:
    key: str                      # 快照列名（唯一）
    label: str                    # 中文名
    group: str                    # 分组
    kind: str = "raw"             # dim | raw | cte | expr
    src: str = ""                 # raw: 数据集名
    col: str = ""                 # raw/dim: 数据集里的列名
    asof: str = ""                # raw: 用哪一列取「最新」
    where: str = ""               # raw: 额外 SQL 过滤（可含 {D}）
    cte: str = ""                 # cte: CTES 里的键名
    expr: str = ""                # expr: SQL 表达式，引用其他 key；可含 {D}
    dtype: str = "num"            # num | str | date | bool
    unit: str = ""
    fmt: str = "raw"              # raw | int | num2 | num4 | pct | pct0 | mv | price | date | bool
    desc: str = ""
    default: bool = False         # 默认是否显示
    width: int = 0                # 前端列宽（0 = 自动）
    hidden: bool = False          # 不进「添加条件」的选择器（已保存的筛选仍然能用）


G = "基本信息"
Q = "行情"
V = "估值"
S = "股本与股东"
F = "财务"
I = "行业与板块"
M = "资金与两融"
C = "筹码与情绪"
R = "风险与合规"
A = "分析师与预告"
E = "事件"
D = "分红"
B = "回购"

FIELDS: list[Field] = [
    # ── 基本信息（dim：instruments 一只股票一行） ──────────────────────
    Field("symbol", "代码", G, "dim", "instruments", "symbol", dtype="str", default=True, width=104),
    Field("name", "名称", G, "dim", "instruments", "name", dtype="str", default=True, width=104),
    Field("exchange", "交易所", G, "dim", "instruments", "exchange", dtype="str", width=64),
    Field("asset_type", "类型", G, "dim", "instruments", "asset_type", dtype="str", width=64),
    # 上市日 / 退市日 / 上市天数：湖里 instruments 的 A 股 5582 只全是空（只有 ETF 的
    # 2130 条有 list_date），快照覆盖 0.0%，筛选条件点了没反应。2026-12-10 用户决定
    # 不补数据、直接从选择器里藏起来。hidden 只影响「添加条件」的选择器，FIELD_BY_KEY
    # 里还留着，已经存下来的筛选条件仍然能跑、不会 400。
    # 想恢复：把下面三个 hidden=True 去掉，并先把 list_date 补上（从最早日线交易日
    # 反推，或调东财接口拿真实上市日）。
    Field("list_date", "上市日", G, "dim", "instruments", "list_date",
          dtype="date", fmt="date", width=96, hidden=True),
    Field("delist_date", "退市日", G, "dim", "instruments", "delist_date",
          dtype="date", fmt="date", width=96, hidden=True),
    Field("list_days", "上市天数", G, "expr",
          expr="datediff('day', CAST(list_date AS DATE), DATE '{D}')",
          dtype="num", fmt="int", unit="天", width=84, hidden=True),

    # ── 行情 ─────────────────────────────────────────────────────────
    # 2026-12-10：价格类字段从湖 daily_bars 搬到 ext。
    #   全部读 **ext.valuation_quotes**（腾讯批量行情，点「更新股价」5 秒刷新，
    #   而且它带 OHLCV —— 2026-12-10 补的列）。
    #   * close 是第 1 关股息率 = dps_ttm / close 的分母，必须是最快能刷新的那个。
    #   * 昨收/涨跌幅/振幅 用同一行的 pre_close，不走 hist 的 hq_2 ——
    #     尾巴没补上时 hq_2 会落后一天，算出来的涨跌幅就是错的。
    #   * 成交额只能读湖（腾讯行情没有成交额），日期会比价格旧。
    Field("close", "收盘价", Q, "raw", "ext.valuation_quotes", "close", "trade_date",
          dtype="num", fmt="price", unit="元", default=True, width=84,
          desc="腾讯实时收盘价；点「更新股价」5 秒刷新。不是湖里的回填价"),
    Field("open", "开盘价", Q, "raw", "ext.valuation_quotes", "open", "trade_date",
          dtype="num", fmt="price", unit="元", width=84,
          desc="腾讯实时行情的今开"),
    Field("high", "最高价", Q, "raw", "ext.valuation_quotes", "high", "trade_date",
          dtype="num", fmt="price", unit="元", width=84,
          desc="腾讯实时行情的当日最高"),
    Field("low", "最低价", Q, "raw", "ext.valuation_quotes", "low", "trade_date",
          dtype="num", fmt="price", unit="元", width=84,
          desc="腾讯实时行情的当日最低"),
    Field("pre_close", "昨收价", Q, "raw", "ext.valuation_quotes", "pre_close", "trade_date",
          dtype="num", fmt="price", unit="元", width=84,
          desc="腾讯实时行情的昨收，和收盘价同一行，不会错位"),
    Field("volume", "成交量", Q, "raw", "ext.valuation_quotes", "volume", "trade_date",
          dtype="num", fmt="int", unit="股", width=104,
          desc="腾讯给的是「手」，入库时已 ×100 成「股」，和湖一致"),
    Field("amount", "成交额", Q, "raw", "daily_bars", "amount", "trade_date",
          dtype="num", fmt="mv", unit="元", default=True, width=104,
          desc="⚠️ 只能读湖：腾讯行情没有成交额。日期会比价格旧，看「行情日期」"),
    Field("bar_date", "行情日期", Q, "raw", "ext.valuation_quotes", "trade_date", "trade_date",
          dtype="date", fmt="date", width=96,
          desc="实时行情那一行的日期。成交额那一列的日期以湖的回填日为准，会更旧"),
    Field("pct_chg", "涨跌幅", Q, "expr",
          expr="(close / NULLIF(pre_close, 0) - 1) * 100",
          dtype="num", fmt="pct", unit="%", default=True, width=84,
          desc="收盘价 ÷ 昨收 − 1。两者取自腾讯同一行，不会因尾巴没补而错位"),
    Field("amplitude", "振幅", Q, "expr",
          expr="(high - low) / NULLIF(pre_close, 0) * 100",
          dtype="num", fmt="pct", unit="%", width=76,
          desc="（最高 − 最低）÷ 昨收，三者取自腾讯同一行"),
    Field("vwap", "均价", Q, "expr",
          expr="amount / NULLIF(volume, 0)",
          dtype="num", fmt="price", unit="元", width=84),
    Field("chg_5d", "5日涨跌", Q, "expr", expr="(hq_1 / NULLIF(hq_6, 0) - 1) * 100",
          dtype="num", fmt="pct", unit="%", width=84),
    Field("chg_20d", "20日涨跌", Q, "expr", expr="(hq_1 / NULLIF(hq_21, 0) - 1) * 100",
          dtype="num", fmt="pct", unit="%", default=True, width=88),
    Field("chg_60d", "60日涨跌", Q, "expr", expr="(hq_1 / NULLIF(hq_61, 0) - 1) * 100",
          dtype="num", fmt="pct", unit="%", width=88),
    # 均线 / 高低点：内部用后复权算（除权除息不失真），展示时除回未复权，
    # 这样和「收盘价」摆在一起数字量级一致。af_1 = 最新一日复权因子。
    # 交易日不够时**返回 NULL 而不是降级平均** —— 拿 30 天算出来的「MA60」
    # 会静默骗人（次新股尤其容易中招），宁可空着让用户看出来。
    Field("ma5", "MA5", Q, "expr",
          expr="CASE WHEN hist_days >= 5 THEN hq_ma5 / NULLIF(af_1, 0) END",
          dtype="num", fmt="price", width=84, desc="前复权口径，5 日收盘均价"),
    Field("ma20", "MA20", Q, "expr",
          expr="CASE WHEN hist_days >= 20 THEN hq_ma20 / NULLIF(af_1, 0) END",
          dtype="num", fmt="price", width=84, desc="前复权口径，20 日收盘均价"),
    Field("ma60", "MA60", Q, "expr",
          expr="CASE WHEN hist_days >= 60 THEN hq_ma60 / NULLIF(af_1, 0) END",
          dtype="num", fmt="price", width=84, desc="前复权口径，60 日收盘均价；不足 60 个交易日为空"),
    Field("high_60d", "60日最高价", Q, "expr",
          expr="CASE WHEN hist_days >= 60 THEN hq_high_60d / NULLIF(af_1, 0) END",
          dtype="num", fmt="price", unit="元", width=96,
          desc="不足 60 个交易日为空"),
    Field("low_60d", "60日最低价", Q, "expr",
          expr="CASE WHEN hist_days >= 60 THEN hq_low_60d / NULLIF(af_1, 0) END",
          dtype="num", fmt="price", unit="元", width=96,
          desc="不足 60 个交易日为空"),
    # 下面三个是「比值」，两边同为后复权，尺度无关，不需要除回未复权。
    Field("above_ma20", "站上MA20", Q, "expr",
          expr="CASE WHEN hq_1 > hq_ma20 AND hq_ma20 IS NOT NULL THEN 1 ELSE 0 END",
          dtype="bool", fmt="bool", width=88),
    Field("pct_from_high_60d", "距60日高点", Q, "expr",
          expr="(hq_1 / NULLIF(hq_high_60d, 0) - 1) * 100",
          dtype="num", fmt="pct", unit="%", width=96),
    Field("pct_from_low_60d", "距60日低点", Q, "expr",
          expr="(hq_1 / NULLIF(hq_low_60d, 0) - 1) * 100",
          dtype="num", fmt="pct", unit="%", width=96),
    Field("vol_ratio_5d", "量比(5日)", Q, "expr",
          expr="volume / NULLIF(vol5, 0)", dtype="num", fmt="num2", unit="倍", width=88),
    Field("amount20", "20日均成交额", Q, "cte", cte="hist_amt", col="amount20",
          dtype="num", fmt="mv", unit="元", width=112,
          desc="⚠️ 读湖（腾讯 K 线没有成交额），日期比价格旧"),
    Field("volatility_20d", "20日波动率", Q, "expr",
          expr="CASE WHEN hist_days >= 20 THEN vol20 / NULLIF(hq_ma20, 0) * 100 END",
          dtype="num", fmt="pct", unit="%", width=96,
          desc="20日前复权收盘价标准差 / 20日均价"),
    Field("hist_days", "可用交易日", Q, "cte", cte="hist", col="hist_days",
          dtype="num", fmt="int", unit="天", width=96,
          desc="近 400 个自然日内的交易日数，用于剔除次新股"),

    # ── 估值 ───────────────────────────────────────────────────────────
    # 2026-12-10 改读 ext.valuation_quotes：湖里的 valuation_metrics 是
    # read_parquet 视图（不能写），而且 baostock 那条回填路 29.3 秒/只、
    # 5224 只要 42.5 小时、socket 没超时还会挂死。改用腾讯批量行情，
    # 全市场 5582 只 5.2 秒、0 失败（scripts/fetch_valuation_tencent.py）。
    Field("pe_ttm", "PE(TTM)", V, "raw", "ext.valuation_quotes", "pe_ttm", "trade_date",
          dtype="num", fmt="num2", unit="倍", width=88,
          desc="腾讯批量行情，2 位小数"),
    Field("pe_dynamic", "PE(动态)", V, "raw", "valuation_metrics", "pe_dynamic", "trade_date",
          dtype="num", fmt="num2", unit="倍", width=88, hidden=True,
          desc="腾讯接口给不了；只有 5 只样本股有 baostock 旧值，已从选择器隐藏"),
    Field("pb", "PB", V, "raw", "ext.valuation_quotes", "pb", "trade_date",
          dtype="num", fmt="num2", unit="倍", width=76,
          desc="腾讯批量行情，2 位小数"),
    Field("ps_ttm", "PS(TTM)", V, "raw", "valuation_metrics", "ps_ttm", "trade_date",
          dtype="num", fmt="num2", unit="倍", width=88, hidden=True,
          desc="腾讯接口给不了；只有 5 只样本股有 baostock 旧值，已从选择器隐藏"),
    Field("total_mv", "总市值", V, "raw", "ext.valuation_quotes", "total_mv", "trade_date",
          dtype="num", fmt="mv", unit="元", width=104,
          desc="腾讯批量行情"),
    Field("float_mv", "流通市值", V, "raw", "ext.valuation_quotes", "float_mv", "trade_date",
          dtype="num", fmt="mv", unit="元", width=104,
          desc="腾讯批量行情"),

    # ── 股本与股东 ─────────────────────────────────────────────────────
    Field("total_shares", "总股本", S, "raw", "share_structure", "total_shares", "change_date",
          where="(announce_date IS NULL OR announce_date <= DATE '{D}')",
          dtype="num", fmt="mv", unit="股", width=104),
    Field("float_shares", "流通股本", S, "raw", "share_structure", "float_shares", "change_date",
          where="(announce_date IS NULL OR announce_date <= DATE '{D}')",
          dtype="num", fmt="mv", unit="股", width=104),
    Field("free_float_shares", "自由流通股本", S, "raw", "share_structure", "free_float_shares",
          "change_date", where="(announce_date IS NULL OR announce_date <= DATE '{D}')",
          dtype="num", fmt="mv", unit="股", width=112),
    Field("restricted_shares", "限售股本", S, "raw", "share_structure", "restricted_shares",
          "change_date", where="(announce_date IS NULL OR announce_date <= DATE '{D}')",
          dtype="num", fmt="mv", unit="股", width=104),
    Field("turnover_rate", "换手率", S, "expr",
          expr="volume / NULLIF(float_shares, 0) * 100",
          dtype="num", fmt="pct", unit="%", default=True, width=84),
    Field("holder_count", "股东户数", S, "raw", "shareholder_counts", "holder_count", "count_date",
          where="(announce_date IS NULL OR announce_date <= DATE '{D}')",
          dtype="num", fmt="int", unit="户", width=96),
    Field("holder_count_change_pct", "股东户数变化", S, "raw", "shareholder_counts",
          "holder_count_change_pct", "count_date",
          where="(announce_date IS NULL OR announce_date <= DATE '{D}')",
          dtype="num", fmt="pct", unit="%", width=104),
    Field("avg_holding_value", "户均持股市值", S, "raw", "shareholder_counts",
          "avg_holding_value", "count_date",
          where="(announce_date IS NULL OR announce_date <= DATE '{D}')",
          dtype="num", fmt="mv", unit="元", width=112),
    Field("top1_pct", "第一大股东持股", S, "cte", cte="top_holders", col="top1_pct",
          dtype="num", fmt="pct", unit="%", width=112),
    Field("top10_pct", "十大股东合计", S, "cte", cte="top_holders", col="top10_pct",
          dtype="num", fmt="pct", unit="%", width=112),
    Field("top10_inst_pct", "十大股东中机构", S, "cte", cte="top_holders", col="top10_inst_pct",
          dtype="num", fmt="pct", unit="%", width=120),
    Field("th_period", "股东名册期", S, "cte", cte="top_holders", col="th_period",
          dtype="date", fmt="date", width=104),

    # ── 财务 ───────────────────────────────────────────────────────────
    Field("fin_period", "最新报告期", F, "cte", cte="fin", col="fin_period",
          dtype="date", fmt="date", width=104,
          desc="按公告日 <= 基准日 过滤后的最新报告期（Point-in-Time）"),
    Field("revenue", "营业总收入", F, "cte", cte="fin", col="revenue",
          dtype="num", fmt="mv", unit="元", width=112),
    Field("operate_income", "营业收入", F, "cte", cte="fin", col="operate_income",
          dtype="num", fmt="mv", unit="元", width=104),
    Field("operate_cost", "营业成本", F, "cte", cte="fin", col="operate_cost",
          dtype="num", fmt="mv", unit="元", width=104),
    Field("net_profit", "归母净利润", F, "cte", cte="fin", col="net_profit",
          dtype="num", fmt="mv", unit="元", default=True, width=112),
    Field("net_profit_deducted", "扣非归母净利润", F, "cte", cte="fin", col="net_profit_deducted",
          dtype="num", fmt="mv", unit="元", width=120),
    Field("netprofit", "净利润", F, "cte", cte="fin", col="netprofit",
          dtype="num", fmt="mv", unit="元", width=104),
    Field("operate_profit", "营业利润", F, "cte", cte="fin", col="operate_profit",
          dtype="num", fmt="mv", unit="元", width=112),
    Field("total_profit", "利润总额", F, "cte", cte="fin", col="total_profit",
          dtype="num", fmt="mv", unit="元", width=104),
    Field("sale_expense", "销售费用", F, "cte", cte="fin", col="sale_expense",
          dtype="num", fmt="mv", unit="元", width=104),
    Field("manage_expense", "管理费用", F, "cte", cte="fin", col="manage_expense",
          dtype="num", fmt="mv", unit="元", width=104),
    Field("finance_expense", "财务费用", F, "cte", cte="fin", col="finance_expense",
          dtype="num", fmt="mv", unit="元", width=104),
    Field("total_assets", "资产总计", F, "cte", cte="fin", col="total_assets",
          dtype="num", fmt="mv", unit="元", width=112),
    Field("total_liabilities", "负债合计", F, "cte", cte="fin", col="total_liabilities",
          dtype="num", fmt="mv", unit="元", width=112),
    Field("total_equity", "股东权益合计", F, "cte", cte="fin", col="total_equity",
          dtype="num", fmt="mv", unit="元", width=112),
    Field("parent_equity", "归母净资产", F, "cte", cte="fin", col="parent_equity",
          dtype="num", fmt="mv", unit="元", width=112),
    Field("current_assets", "流动资产合计", F, "cte", cte="fin", col="current_assets",
          dtype="num", fmt="mv", unit="元", width=112),
    Field("current_liab", "流动负债合计", F, "cte", cte="fin", col="current_liab",
          dtype="num", fmt="mv", unit="元", width=112),
    Field("monetary_funds", "货币资金", F, "cte", cte="fin", col="monetary_funds",
          dtype="num", fmt="mv", unit="元", width=104),
    Field("accounts_rece", "应收账款", F, "cte", cte="fin", col="accounts_rece",
          dtype="num", fmt="mv", unit="元", width=104),
    Field("inventory", "存货", F, "cte", cte="fin", col="inventory",
          dtype="num", fmt="mv", unit="元", width=96),
    Field("goodwill", "商誉", F, "cte", cte="fin", col="goodwill",
          dtype="num", fmt="mv", unit="元", width=104),
    Field("netcash_operate", "经营现金流净额", F, "cte", cte="fin", col="netcash_operate",
          dtype="num", fmt="mv", unit="元", width=120),
    Field("netcash_invest", "投资现金流净额", F, "cte", cte="fin", col="netcash_invest",
          dtype="num", fmt="mv", unit="元", width=120),
    Field("netcash_finance", "筹资现金流净额", F, "cte", cte="fin", col="netcash_finance",
          dtype="num", fmt="mv", unit="元", width=120),
    Field("research_expense", "研发费用", F, "cte", cte="fin", col="research_expense",
          dtype="num", fmt="mv", unit="元", width=104),
    Field("revenue_yoy", "营收同比", F, "expr",
          expr="(revenue / NULLIF(revenue_py, 0) - 1) * 100",
          dtype="num", fmt="pct", unit="%", default=True, width=88,
          desc="最新报告期 vs 去年同期"),
    Field("net_profit_yoy", "归母净利同比", F, "expr",
          expr="(net_profit / NULLIF(net_profit_py, 0) - 1) * 100",
          dtype="num", fmt="pct", unit="%", default=True, width=104),
    Field("net_profit_deducted_yoy", "扣非净利同比", F, "expr",
          expr="(net_profit_deducted / NULLIF(net_profit_deducted_py, 0) - 1) * 100",
          dtype="num", fmt="pct", unit="%", width=104),
    Field("net_margin", "净利率", F, "expr",
          expr="net_profit / NULLIF(revenue, 0) * 100",
          dtype="num", fmt="pct", unit="%", width=84),
    Field("gross_margin", "毛利率", F, "expr",
          expr="(revenue - operate_cost) / NULLIF(revenue, 0) * 100",
          dtype="num", fmt="pct", unit="%", width=84),
    Field("roe", "ROE(单期)", F, "expr",
          expr="net_profit / NULLIF(parent_equity, 0) * 100",
          dtype="num", fmt="pct", unit="%", default=True, width=96,
          desc="最新报告期归母净利润 / 归母净资产，未年化"),
    Field("debt_ratio", "资产负债率", F, "expr",
          expr="total_liabilities / NULLIF(total_assets, 0) * 100",
          dtype="num", fmt="pct", unit="%", width=96),
    Field("current_ratio", "流动比率", F, "expr",
          expr="current_assets / NULLIF(current_liab, 0)",
          dtype="num", fmt="num2", unit="倍", width=84),
    Field("ocf_to_profit", "现金流/净利", F, "expr",
          expr="netcash_operate / NULLIF(net_profit, 0)",
          dtype="num", fmt="num2", unit="倍", width=104,
          desc="经营现金流净额 / 归母净利润，>1 说明利润有现金支撑"),
    Field("rd_intensity", "研发费用率", F, "expr",
          expr="research_expense / NULLIF(revenue, 0) * 100",
          dtype="num", fmt="pct", unit="%", width=96),

    # TTM 口径（A 股财报是累计值，TTM = 当期累计 - 去年同期 + 上一完整年报）
    Field("ttm_period", "TTM截止期", F, "cte", cte="fin_ttm", col="ttm_period",
          dtype="date", fmt="date", width=104),
    Field("revenue_ttm", "营业总收入(TTM)", F, "cte", cte="fin_ttm", col="revenue_ttm",
          dtype="num", fmt="mv", unit="元", width=128),
    Field("net_profit_ttm", "归母净利润(TTM)", F, "cte", cte="fin_ttm", col="net_profit_ttm",
          dtype="num", fmt="mv", unit="元", width=128),
    Field("net_profit_deducted_ttm", "扣非净利(TTM)", F, "cte", cte="fin_ttm",
          col="net_profit_deducted_ttm", dtype="num", fmt="mv", unit="元", width=120),
    Field("netcash_operate_ttm", "经营现金流(TTM)", F, "cte", cte="fin_ttm",
          col="netcash_operate_ttm", dtype="num", fmt="mv", unit="元", width=128),
    # 自算估值：valuation_metrics 不支持按 symbol 拉取（`--symbols only applies to
    # datasets with a scope in the config`），全市场湖才有值。与其让默认列空着，
    # 不如用手里已有的 close / total_shares / parent_equity 自算一套，口径还和
    # 快照里的收盘价、股本完全一致。表达式刻意各自展开写，不互相引用别名 ——
    # 所有 expr 都在同一层 SELECT 里，链式引用依赖 DuckDB 的 lateral alias，
    # 排序一乱就报「referenced before it is defined」。
    Field("total_mv_calc", "总市值(自算)", V, "expr",
          expr="close * total_shares",
          dtype="num", fmt="mv", unit="元", default=True, width=116,
          desc="收盘价 × 总股本"),
    Field("float_mv_calc", "流通市值(自算)", V, "expr",
          expr="close * float_shares",
          dtype="num", fmt="mv", unit="元", default=True, width=124,
          desc="收盘价 × 流通股本"),
    Field("pe_ttm_calc", "PE(TTM)自算", F, "expr",
          expr="close * total_shares / NULLIF(net_profit_ttm, 0)",
          dtype="num", fmt="num2", unit="倍", default=True, width=112,
          desc="总市值 / 归母净利润(TTM)；负值表示 TTM 亏损"),
    Field("pb_calc", "PB(自算)", F, "expr",
          expr="close * total_shares / NULLIF(parent_equity, 0)",
          dtype="num", fmt="num2", unit="倍", default=True, width=96,
          desc="总市值 / 最新归母净资产"),
    Field("ps_ttm_calc", "PS(TTM)自算", F, "expr",
          expr="close * total_shares / NULLIF(revenue_ttm, 0)",
          dtype="num", fmt="num2", unit="倍", width=112,
          desc="总市值 / 营业总收入(TTM)"),
    Field("roe_ttm", "ROE(TTM)", F, "expr",
          expr="net_profit_ttm / NULLIF(parent_equity, 0) * 100",
          dtype="num", fmt="pct", unit="%", width=96,
          desc="归母净利润(TTM) / 最新归母净资产，比单期 ROE 更可比"),
    Field("net_margin_ttm", "净利率(TTM)", F, "expr",
          expr="net_profit_ttm / NULLIF(revenue_ttm, 0) * 100",
          dtype="num", fmt="pct", unit="%", width=104),
    Field("ocf_to_profit_ttm", "现金流/净利(TTM)", F, "expr",
          expr="netcash_operate_ttm / NULLIF(net_profit_ttm, 0)",
          dtype="num", fmt="num2", unit="倍", width=128,
          desc="经营现金流(TTM) / 归母净利润(TTM)，>1 说明利润有现金支撑"),

    # ── 分红 ───────────────────────────────────────────────────────────
    Field("dps_ttm", "每股分红(近12月)", D, "cte", cte="dividend", col="dps_ttm",
          dtype="num", fmt="num4", unit="元/股", width=128,
          desc="近 12 个月已除权的每股税前现金分红合计"),
    Field("dividend_yield", "股息率", D, "expr",
          expr="dps_ttm / NULLIF(close, 0) * 100",
          dtype="num", fmt="pct", unit="%", default=True, width=88,
          desc="近 12 个月每股现金分红 / 当前收盘价"),
    Field("payout_ratio", "派息率", D, "expr",
          expr="dps_ttm * total_shares / NULLIF(net_profit_ttm, 0) * 100",
          dtype="num", fmt="pct", unit="%", default=True, width=88,
          desc="近 12 个月现金分红总额 / 归母净利润(TTM)"),
    Field("div_count_ttm", "近12月分红次数", D, "cte", cte="dividend", col="div_count_ttm",
          dtype="num", fmt="int", unit="次", width=120),
    Field("last_dps", "最近一次每股分红", D, "cte", cte="dividend", col="last_dps",
          dtype="num", fmt="num4", unit="元/股", width=136),
    Field("last_ex_date", "最近除权日", D, "cte", cte="dividend", col="last_ex_date",
          dtype="date", fmt="date", width=104),
    Field("div_years_5y", "近5年分红年数", D, "cte", cte="dividend", col="div_years_5y",
          dtype="num", fmt="int", unit="年", width=112,
          desc="近 5 年里有现金分红的年份数，5 = 连续五年"),
    Field("dps_5y", "近5年每股分红合计", D, "cte", cte="dividend", col="dps_5y",
          dtype="num", fmt="num4", unit="元/股", width=136),
    Field("dividend_yield_5y", "近5年平均股息率", D, "expr",
          expr="dps_5y / 5 / NULLIF(close, 0) * 100",
          dtype="num", fmt="pct", unit="%", width=128,
          desc="近 5 年每股分红合计 / 5 / 当前收盘价"),
    Field("bonus_ttm", "近12月送股比例", D, "cte", cte="bonus", col="bonus_ttm",
          dtype="num", fmt="num2", unit="股/10股", width=120),
    Field("transfer_ttm", "近12月转增比例", D, "cte", cte="bonus", col="transfer_ttm",
          dtype="num", fmt="num2", unit="股/10股", width=120),
    # 年度口径（按报告期归属，分红和利润严格对齐同一个财年）
    Field("dps_fy", "每股分红(最近财年)", D, "cte", cte="dividend_fy", col="dps_fy",
          dtype="num", fmt="num4", unit="元/股", width=148,
          desc="最近一个已实施财年的每股现金分红合计（中期 + 年度），按报告期归属"),
    Field("fy_year", "最近分红财年", D, "cte", cte="dividend_fy", col="fy_year",
          dtype="num", fmt="int", unit="年", width=112),
    Field("net_profit_fy", "归母净利润(年报)", F, "cte", cte="dividend_fy", col="net_profit_fy",
          dtype="num", fmt="mv", unit="元", width=140,
          desc="与最近分红财年同期的年报归母净利润"),
    Field("payout_ratio_fy", "派息率(年度)", D, "expr",
          expr="dps_fy * total_shares / NULLIF(net_profit_fy, 0) * 100",
          dtype="num", fmt="pct", unit="%", width=116,
          desc="最近财年现金分红总额 / 该财年年报归母净利润。分红和利润按报告期对齐，"
               "不会像 TTM 口径那样把上一财年的分红算到今年利润头上"),
    Field("div_growth_years", "股息连续增长年数", D, "cte", cte="dividend_fy",
          col="div_growth_years", dtype="num", fmt="int", unit="年", width=148,
          desc="从最近财年往回，每股分红连续多少次比上年多；0 = 最近一年没增长。"
               "中间停一年再涨会重新计数"),
    Field("div_years", "股息连续支付年数", D, "cte", cte="dividend_fy",
          col="div_years", dtype="num", fmt="int", unit="年", width=148,
          desc="从最近财年往回，连续多少个财年都有现金分红（不要求金额增长）。"
               "和 div_years_5y 的区别：那个是「近 5 年里有几年分过」，中间断一年也计数；"
               "这个要求财年相连"),

    # ── 自由现金流 ─────────────────────────────────────────────────────
    Field("capex_ttm", "资本开支(TTM)", F, "cte", cte="fin_ttm", col="capex_ttm",
          dtype="num", fmt="mv", unit="元", width=128,
          desc="购建固定资产、无形资产和其他长期资产支付的现金（TTM）"),
    Field("fcf", "自由现金流(TTM)", F, "expr",
          expr="netcash_operate_ttm - capex_ttm",
          dtype="num", fmt="mv", unit="元", width=140,
          desc="经营现金流(TTM) − 资本开支(TTM)。>0 说明公司做完生意、花完成本后"
               "手里真的剩现金，有能力持续分红"),
    Field("fcf_per_share", "每股自由现金流", F, "expr",
          expr="fcf / NULLIF(total_shares, 0)",
          dtype="num", fmt="num4", unit="元/股", width=128),

    # ── 行业与板块 ─────────────────────────────────────────────────────
    Field("sw_l1", "申万一级", I, "raw", "industry_members", "l1_name", "as_of_date",
          where="classification_system = 'sw'", dtype="str", width=112),
    Field("sw_l2", "申万二级", I, "raw", "industry_members", "l2_name", "as_of_date",
          where="classification_system = 'sw'", dtype="str", width=120),
    Field("sw_l3", "申万三级", I, "raw", "industry_members", "l3_name", "as_of_date",
          where="classification_system = 'sw'", dtype="str", width=128),
    Field("em_industry", "东财行业", I, "raw", "industry_members", "industry_name", "as_of_date",
          where="classification_system = 'eastmoney'", dtype="str", width=120),
    Field("sectors", "所属板块", I, "cte", cte="sectors", col="sectors",
          dtype="str", width=220, desc="多值拼接，用「包含」筛选"),
    Field("indexes", "指数成分", I, "cte", cte="indexes", col="indexes",
          dtype="str", width=180, desc="多值拼接，如 000300.SH 表示沪深300成分"),

    # ── 资金与两融 ─────────────────────────────────────────────────────
    Field("main_net_inflow", "主力净流入", M, "raw", "fund_flow", "main_net_inflow", "trade_date",
          dtype="num", fmt="mv", unit="元", width=112),
    Field("super_large_net_inflow", "超大单净流入", M, "raw", "fund_flow",
          "super_large_net_inflow", "trade_date", dtype="num", fmt="mv", unit="元", width=120),
    Field("large_net_inflow", "大单净流入", M, "raw", "fund_flow", "large_net_inflow", "trade_date",
          dtype="num", fmt="mv", unit="元", width=112),
    Field("main_inflow_5d", "5日主力净流入", M, "cte", cte="flow_hist", col="main_inflow_5d",
          dtype="num", fmt="mv", unit="元", width=120),
    Field("main_inflow_20d", "20日主力净流入", M, "cte", cte="flow_hist", col="main_inflow_20d",
          dtype="num", fmt="mv", unit="元", width=120),
    Field("main_inflow_ratio", "主力净流入/成交额", M, "expr",
          expr="main_net_inflow / NULLIF(amount, 0) * 100",
          dtype="num", fmt="pct", unit="%", width=128),
    Field("margin_balance", "融资余额", M, "raw", "margin_trading", "margin_balance", "trade_date",
          dtype="num", fmt="mv", unit="元", width=112),
    Field("short_balance", "融券余额", M, "raw", "margin_trading", "short_balance", "trade_date",
          dtype="num", fmt="mv", unit="元", width=112),
    Field("nb_holding_ratio", "北向持股比例", M, "raw", "northbound_holdings", "holding_ratio",
          "trade_date", dtype="num", fmt="pct", unit="%", width=112),
    Field("nb_holding_mv", "北向持股市值", M, "raw", "northbound_holdings", "holding_mv",
          "trade_date", dtype="num", fmt="mv", unit="元", width=120),

    # ── 筹码与情绪 ─────────────────────────────────────────────────────
    Field("winner_rate", "获利盘比例", C, "raw", "chip_distribution", "winner_rate", "trade_date",
          dtype="num", fmt="pct", unit="%", width=104),
    Field("cost_50pct", "50%成本位", C, "raw", "chip_distribution", "cost_50pct", "trade_date",
          dtype="num", fmt="price", unit="元", width=96),
    Field("cost_mean", "平均成本", C, "raw", "chip_distribution", "cost_mean", "trade_date",
          dtype="num", fmt="price", unit="元", width=96),
    Field("cost_premium", "股价/平均成本", C, "expr",
          expr="close / NULLIF(cost_mean, 0)",
          dtype="num", fmt="num2", unit="倍", width=112),
    Field("hot_rank", "热度排名", C, "raw", "hot_rank", "rank", "trade_date",
          dtype="num", fmt="int", unit="名", width=84),
    Field("hot_rank_change", "热度排名变化", C, "raw", "hot_rank", "rank_change", "trade_date",
          dtype="num", fmt="int", unit="名", width=104),
    Field("limit_events_20d", "20日涨跌停次数", C, "cte", cte="limits", col="limit_events_20d",
          dtype="num", fmt="int", unit="次", width=120),
    Field("consecutive_limits", "连板数", C, "cte", cte="limits", col="consecutive_limits",
          dtype="num", fmt="int", unit="板", width=76),
    Field("last_limit_type", "最近涨跌停类型", C, "cte", cte="limits", col="last_limit_type",
          dtype="str", width=120),

    # ── 风险与合规 ─────────────────────────────────────────────────────
    Field("is_trading", "当日交易", R, "raw", "trading_status", "is_trading", "trade_date",
          dtype="bool", fmt="bool", width=88),
    Field("status", "交易状态", R, "raw", "trading_status", "status", "trade_date",
          dtype="str", width=96),
    Field("risk_warning", "风险警示", R, "raw", "trading_status", "risk_warning", "trade_date",
          dtype="str", width=104, desc="如 ST / *ST / 退市整理"),
    Field("pledge_ratio", "质押比例", R, "raw", "pledge_stats", "pledge_ratio", "end_date",
          dtype="num", fmt="pct", unit="%", width=96),
    Field("pledge_count", "质押笔数", R, "raw", "pledge_stats", "pledge_count", "end_date",
          dtype="num", fmt="int", unit="笔", width=88),
    Field("reg_events_1y", "近一年监管事件", R, "cte", cte="regulatory", col="reg_events_1y",
          dtype="num", fmt="int", unit="次", width=120),
    Field("unlock_shares_90d", "90日内解禁股数", R, "cte", cte="unlock", col="unlock_shares_90d",
          dtype="num", fmt="mv", unit="股", width=120),
    Field("unlock_ratio_90d", "90日内解禁比例", R, "cte", cte="unlock", col="unlock_ratio_90d",
          dtype="num", fmt="pct", unit="%", width=120),
    Field("next_unlock_date", "下次解禁日", R, "cte", cte="unlock", col="next_unlock_date",
          dtype="date", fmt="date", width=104),

    # ── 分析师与预告 ───────────────────────────────────────────────────
    Field("forecast_year", "预测年度", A, "cte", cte="consensus", col="forecast_year",
          dtype="num", fmt="int", width=84),
    Field("eps_forecast", "一致预期EPS", A, "cte", cte="consensus", col="eps_forecast",
          dtype="num", fmt="num2", unit="元", width=112),
    Field("target_price", "目标价", A, "cte", cte="consensus", col="target_price",
          dtype="num", fmt="price", unit="元", width=88),
    Field("target_upside", "目标价空间", A, "expr",
          expr="(target_price / NULLIF(close, 0) - 1) * 100",
          dtype="num", fmt="pct", unit="%", width=104),
    Field("rating", "评级", A, "cte", cte="consensus", col="rating", dtype="str", width=96),
    Field("analyst_count", "覆盖分析师数", A, "cte", cte="consensus", col="analyst_count",
          dtype="num", fmt="int", unit="家", width=112),
    Field("fc_period", "预告报告期", A, "cte", cte="forecast", col="fc_period",
          dtype="date", fmt="date", width=104),
    Field("fc_type", "预告类型", A, "cte", cte="forecast", col="fc_type", dtype="str", width=96),
    Field("fc_change_min", "预告净利变动下限", A, "cte", cte="forecast", col="fc_change_min",
          dtype="num", fmt="pct", unit="%", width=128),
    Field("fc_change_max", "预告净利变动上限", A, "cte", cte="forecast", col="fc_change_max",
          dtype="num", fmt="pct", unit="%", width=128),

    # ── 事件 ───────────────────────────────────────────────────────────
    Field("dt_count_20d", "20日龙虎榜次数", E, "cte", cte="dragon_tiger", col="dt_count_20d",
          dtype="num", fmt="int", unit="次", width=120),
    Field("dt_net_20d", "20日龙虎榜净额", E, "cte", cte="dragon_tiger", col="dt_net_20d",
          dtype="num", fmt="mv", unit="元", width=120),
    Field("bt_count_20d", "20日大宗交易次数", E, "cte", cte="block_trades", col="bt_count_20d",
          dtype="num", fmt="int", unit="次", width=128),
    Field("bt_amount_20d", "20日大宗交易额", E, "cte", cte="block_trades", col="bt_amount_20d",
          dtype="num", fmt="mv", unit="元", width=120),
    Field("bt_premium_avg", "大宗交易平均溢价", E, "cte", cte="block_trades", col="bt_premium_avg",
          dtype="num", fmt="pct", unit="%", width=128),

    # ── 回购（ext.repurchase）──────────────────────────────────────────
    # 只展示、不进五关。回购的钱没直接进股东口袋，「视同现金分红」不等于
    # 「就是现金分红」——「选零花钱公司」要的是真金白银到手，所以第 1/2/4/5 关
    # 的口径一律不动。回购单独摆出来，让人能自己判断这家公司是不是改用回购
    # 回报股东（例：600655 豫园股份 2025 年度不分配，改回购 1.77 亿）。
    # 金额是**方案口径**（按方案起始日归属），不是年报里的**年度口径**，见 CTE 注释。
    Field("repurchase_amt_1y", "近1年回购金额", B, "cte", cte="repurchase",
          col="repurchase_amt_1y", dtype="num", fmt="mv", unit="元", width=140,
          desc="近 12 个月**起始**的回购方案已回购金额合计。只算「完成实施」和"
               "「实施中」的方案；按方案起始日归属，跨年方案会全部算进起始年，"
               "所以跟年报里的「当年累计回购金额」会有出入"),
    Field("repurchase_amt_3y", "近3年回购金额", B, "cte", cte="repurchase",
          col="repurchase_amt_3y", dtype="num", fmt="mv", unit="元", width=140,
          desc="近 3 年起始的回购方案已回购金额合计（方案口径）"),
    Field("repurchase_amt_all", "历史回购金额", B, "cte", cte="repurchase",
          col="repurchase_amt_all", dtype="num", fmt="mv", unit="元", width=140,
          desc="2005 年以来全部有效回购方案的已回购金额合计（方案口径）"),
    Field("repurchase_yield", "回购收益率", B, "expr",
          expr="repurchase_amt_1y / NULLIF(total_mv, 0) * 100",
          dtype="num", fmt="pct", unit="%", width=116,
          desc="近 1 年回购金额 / 当前总市值。和股息率同一个分母，方便对比"
               "「这家公司是靠分红还是靠回购回报股东」。**不进五关**"),
    Field("repurchase_qty_1y", "近1年回购股数", B, "cte", cte="repurchase",
          col="repurchase_qty_1y", dtype="num", fmt="mv", unit="股", width=140),
    Field("repurchase_count", "回购方案数", B, "cte", cte="repurchase",
          col="repurchase_count", dtype="num", fmt="int", unit="次", width=112,
          desc="有效回购方案（完成实施 + 实施中）的个数，不含董事会预案 / "
               "停止实施 / 股东大会否决"),
    Field("repurchase_years", "回购年份数", B, "cte", cte="repurchase",
          col="repurchase_years", dtype="num", fmt="int", unit="年", width=112,
          desc="有有效回购方案的年份数（按方案起始年，跨年方案只算起始年）"),
    Field("repurchase_last_date", "最近回购起始日", B, "cte", cte="repurchase",
          col="repurchase_last_date", dtype="date", fmt="date", width=136),
    Field("repurchase_progress", "最近回购进度", B, "cte", cte="repurchase",
          col="repurchase_progress", dtype="str", width=120,
          desc="最近一个回购方案的实施进度：完成实施 / 实施中"),
]

# ── 索引（供 snapshot.py 白名单校验与 SQL 生成） ────────────────────────
FIELD_BY_KEY: dict[str, Field] = {f.key: f for f in FIELDS}
assert len(FIELD_BY_KEY) == len(FIELDS), "字段 key 有重复"

GROUPS: list[str] = []
for _f in FIELDS:
    if _f.group not in GROUPS:
        GROUPS.append(_f.group)

DEFAULT_KEYS: list[str] = [f.key for f in FIELDS if f.default]


# ── 五关漏斗 ──────────────────────────────────────────────────────────
# 「选零花钱公司」的关卡定义。口径写在这里，前端只负责显示。
#
# 恒等式（先写清楚再写代码）：
#   进来(k) = 过了第 1..k-1 关的股票数
#   留下(k) = 进来(k) 里过得了第 k 关的
#   淘汰(k) = 进来(k) − 留下(k)，每只都要说得出「差在哪」
#
# 顺序有讲究：先筛便宜的（股息率只看行情，快），再筛要翻财报的。
# 池子从 5 只扩到全市场时，前几关一次调用就能过掉大半。
FUNNEL_ROUNDS: list[dict] = [
    {
        "key": "dividend_yield",
        "title": "股息率",
        "tagline": "找愿意发钱的公司",
        "explain": "花 100 块买股票，一年能拿回多少零花钱",
        "op": "gte",
        "default": 3.0,
        "step": 0.1,
        "min": 0.0,
        "max": 15.0,
    },
    {
        "key": "payout_ratio_fy",
        # 这一关有两个口径，用户要能切换：
        #   年度   = 最近财年现金分红 / 该财年年报归母净利润 —— 分红和利润严格对齐同一个财年
        #   近12月 = 近 12 个月已除权分红 / TTM 归母净利润 —— 更新鲜，但分子含上一财年的
        #            年度分红、分母只含该财年的一个季度，两边时间窗对不齐
        # 默认用年度口径：它不会把上一年的分红算到今年的利润头上。
        "variants": {
            "payout_ratio_fy": "年度",
            "payout_ratio": "近12个月",
        },
        "title": "派息率",
        "tagline": "找给得起钱的公司",
        "explain": "公司赚 100 块，拿多少出来分。分光了就没钱接着分",
        "op": "lte",
        "default": 70.0,
        "step": 1.0,
        "min": 0.0,
        "max": 200.0,
        # ⚠️ 必须有下界。派息率 = 分红 / 净利润，公司亏损时净利润为负 → 派息率是负数，
        # 而负数天然满足 `payout_ratio_fy <= 70`。2026-12-16 实测：`<= 70` 留 398 只，
        # 加上 `>= 0` 只剩 385 只 —— 13 只亏损股靠负派息率过了这一关，淘汰理由栏还会
        # 显示一个负的百分比。min 只是前端滑块下限，服务端不夹取，所以下界要单独给。
        "floor": 0.0,
    },
    {
        "key": "fcf",
        "title": "自由现金流",
        "tagline": "找真有钱的公司",
        "explain": "做完生意、花完成本后手里剩的现金。剩不下钱就没法持续分红",
        "op": "gt",
        "default": 0.0,
        "step": 100000000.0,
        "min": -50000000000.0,
        "max": 50000000000.0,
    },
    {
        "key": "div_years",
        "title": "持续股息支付",
        "tagline": "找年年都给钱的公司",
        "explain": "一个今年给 50 块就不给了，一个每年给 10 块坚持多年 —— 后者更靠谱",
        "op": "gte",
        "default": 5.0,
        "step": 1.0,
        "min": 0.0,
        "max": 30.0,
    },
    {
        "key": "div_growth_years",
        "title": "持续股息增长",
        "tagline": "找钱越给越多的公司",
        "explain": "分红金额年年往上走，才跑得赢通胀",
        "op": "gte",
        "default": 5.0,
        "step": 1.0,
        "min": 0.0,
        "max": 30.0,
    },
]

# 漏斗要展示的列：每关的判定字段 + 身份列
def funnel_fields(sel: dict[str, str] | None = None) -> list[str]:
    """漏斗结果表要显示的列：代码/名称/收盘价 + 每一关实际用的那个字段。

    有 variants 的关（比如派息率）要按选中的口径取列，否则切到「近12个月」
    之后表里还显示「派息率(年度)」，数字对不上。
    """
    sel = sel or {}
    keys = [sel.get(r["key"], r["key"]) for r in FUNNEL_ROUNDS]
    return ["symbol", "name", "close"] + keys


FUNNEL_FIELDS: list[str] = funnel_fields()

# 断言：漏斗引用的字段必须真实存在，否则前端会拿到一个永远筛不出东西的关卡
for _r in FUNNEL_ROUNDS:
    assert _r["key"] in FIELD_BY_KEY, f"漏斗引用了不存在的字段 {_r['key']!r}"
    assert _r["op"] in ("gt", "gte", "lt", "lte"), f"漏斗只支持大小比较：{_r['op']!r}"
    for _k in _r.get("variants", {}):
        assert _k in FIELD_BY_KEY, f"漏斗口径 {_k!r} 引用了不存在的字段"
        assert FIELD_BY_KEY[_k].dtype == "num", f"漏斗口径 {_k!r} 必须是数值字段"


def group_order() -> dict[str, int]:
    return {g: i for i, g in enumerate(GROUPS)}


def field_public(f: Field) -> dict:
    """给前端的字段描述（不含 SQL）。"""
    return {
        "key": f.key,
        "label": f.label,
        "group": f.group,
        "dtype": f.dtype,
        "unit": f.unit,
        "fmt": f.fmt,
        "desc": f.desc,
        "default": f.default,
        "width": f.width,
        "source": f.src or (f"cte:{f.cte}" if f.cte else "computed"),
    }


def all_fields_public() -> list[dict]:
    order = group_order()
    # hidden 的字段不进选择器 —— 但 FIELD_BY_KEY 里还留着，
    # 已经存下来的筛选条件仍然能跑，不会 400。
    return sorted(
        (field_public(f) for f in FIELDS if not f.hidden),
        key=lambda d: (order[d["group"]], not d["default"], d["label"]),
    )
