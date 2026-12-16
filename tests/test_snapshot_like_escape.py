"""防坑：搜索框 / 「包含」筛选里的 LIKE 通配符没转义。

踩过的坑（web/snapshot.py 的 _where() 里写着）：用户输 `50%`，`%` 被当成通配符 →
命中所有名字里含「50」的票；输 `_` 命中任意单字符。搜索框直接变成模糊匹配，
页面上看不出为什么结果这么多。

防线有两层，缺一不可：
  1. `_like_escape()` 把 `\\` `%` `_` 转义；
  2. SQL 里每一处 ILIKE 都必须带 `ESCAPE '\\'`。
只做 1 不做 2 的话反斜杠会被当成普通字符，转义白做。所以这里既测纯函数，
也用真的 DuckDB 跑一遍 query()，验证整条链路。
"""

import unittest

import conftest  # noqa: F401  —— 把 web/ 加进 sys.path

from snapshot import _like_escape

COLUMNS = [("symbol", "VARCHAR"), ("name", "VARCHAR")]
ROWS = [
    ("600519.SH", "贵州茅台"),
    ("000001.SZ", "50%控股"),   # 名字里真的有「50%」
    ("000002.SZ", "50ETF"),     # 只有「50」，不该被 `50%` 命中
    ("000003.SZ", "A_B股份"),   # 名字里真的有下划线
    ("000004.SZ", "AXB股份"),   # `_` 若当通配符就会被命中
    ("000005.SZ", "A\\B股份"),  # 名字里真的有反斜杠
]


class LikeEscapeTest(unittest.TestCase):
    def setUp(self) -> None:
        self.store = conftest.make_snapshot(
            conftest.new_tmp_dir("like-escape"), COLUMNS, ROWS
        )

    def _names(self, search: str) -> set[str]:
        res = self.store.query(fields=["symbol", "name"], filters=[], search=search)
        return {r["name"] for r in res["rows"]}

    # ── 第 1 层：转义函数本身 ────────────────────────────────────────────
    def test_percent_underscore_and_backslash_are_escaped(self) -> None:
        self.assertEqual(_like_escape("50%"), "50\\%")
        self.assertEqual(_like_escape("_"), "\\_")
        self.assertEqual(_like_escape("a\\b"), "a\\\\b")
        # 反斜杠必须**先**转义：否则后面给 % 和 _ 补的反斜杠会被二次转义，
        # 模式变成「字面反斜杠 + 通配符」，等于没转义。
        self.assertEqual(_like_escape("\\%"), "\\\\\\%")
        self.assertEqual(_like_escape("100%_x"), "100\\%\\_x")
        # 没有任何通配符的普通词原样返回
        self.assertEqual(_like_escape("茅台"), "茅台")

    # ── 第 2 层：SQL 里的 ESCAPE 真的生效 ───────────────────────────────
    def test_search_50_percent_does_not_match_names_that_only_contain_50(self) -> None:
        names = self._names("50%")
        self.assertEqual(names, {"50%控股"})
        self.assertNotIn("50ETF", names)

    def test_search_underscore_is_literal_not_any_single_char(self) -> None:
        self.assertEqual(self._names("_"), {"A_B股份"})
        self.assertNotIn("AXB股份", self._names("_"))

    def test_search_backslash_is_literal(self) -> None:
        self.assertEqual(self._names("A\\B"), {"A\\B股份"})

    def test_search_without_wildcards_still_matches_substrings(self) -> None:
        # 别把转义做成「搜不到」：普通子串搜索必须照常工作
        self.assertEqual(self._names("50"), {"50%控股", "50ETF"})
        self.assertEqual(self._names("茅台"), {"贵州茅台"})

    # ── 同一个转义也用在筛选的 contains / not_contains 上 ────────────────
    def test_contains_filter_uses_the_same_escape(self) -> None:
        res = self.store.query(
            fields=["symbol", "name"],
            filters=[{"field": "name", "op": "contains", "value": "50%"}],
        )
        self.assertEqual({r["name"] for r in res["rows"]}, {"50%控股"})

    def test_not_contains_filter_uses_the_same_escape(self) -> None:
        res = self.store.query(
            fields=["symbol", "name"],
            filters=[{"field": "name", "op": "not_contains", "value": "50%"}],
        )
        names = {r["name"] for r in res["rows"]}
        self.assertEqual(len(names), len(ROWS) - 1)
        self.assertNotIn("50%控股", names)
        self.assertIn("50ETF", names)


if __name__ == "__main__":
    unittest.main()
