"""防坑：公开只读 + 登录后才能点更新按钮。

两件事必须同时成立：
1. 没配账号时（本机开发）auth 关闭，接口照常可用；
2. 配了账号后，读接口匿名 200、更新接口匿名 401、登录后 200 —— 光靠前端
   禁用按钮不算安全，后端必须真的挡住。
"""

import os
import unittest

import conftest  # noqa: F401
from fastapi.testclient import TestClient

from web import auth
from web.app import app

USER = "admin"
PASSWORD = "test-pass-123"
SALT = "09146bc253e01f865932940c7c60b90d"
SECRET = "test-secret"


def _digest(password: str) -> str:
    import hashlib
    return hashlib.pbkdf2_hmac(
        "sha256", password.encode(), bytes.fromhex(SALT), 200_000
    ).hex()


class AuthTests(unittest.TestCase):
    def setUp(self):
        self.saved = {k: os.environ.get(k) for k in
                      ("XG_SESSION_SECRET", "XG_AUTH_SALT", "XG_ADMINS")}

    def tearDown(self):
        for k, v in self.saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    def _enable(self):
        os.environ["XG_SESSION_SECRET"] = SECRET
        os.environ["XG_AUTH_SALT"] = SALT
        os.environ["XG_ADMINS"] = f"{USER}:{_digest(PASSWORD)}"

    def test_login_and_tamper(self):
        self._enable()
        pair = auth.login(USER, PASSWORD)
        self.assertIsNotNone(pair)
        self.assertIsNone(auth.login(USER, "wrong"))
        self.assertIsNone(auth.login("nobody", PASSWORD))

        class R:
            def __init__(self, c):
                self.cookies = c

        self.assertEqual(auth.current_user(R({auth.COOKIE_NAME: pair[0]})), USER)
        self.assertIsNone(auth.current_user(R({auth.COOKIE_NAME: pair[0][:-1] + "x"})))

    def test_protected_routes(self):
        client = TestClient(app)
        self._enable()
        # 读操作公开
        self.assertEqual(client.get("/api/auth/session").status_code, 200)
        # 更新操作匿名被挡
        self.assertEqual(client.post("/api/refresh", json={}).status_code, 401)
        self.assertEqual(client.post("/api/sync-quotes").status_code, 401)
        self.assertEqual(client.post("/api/update").status_code, 401)
        self.assertEqual(client.post("/api/fundamentals-sync").status_code, 401)
        # 登录态写进 cookie 后守卫放行（真正的脚本可能不存在，返回 500 而非 401 即证明过了 auth）
        r = client.post("/api/auth/login", json={"username": USER, "password": PASSWORD})
        self.assertEqual(r.status_code, 200)
        self.assertIn(auth.COOKIE_NAME, r.cookies)
        self.assertEqual(client.get("/api/auth/session").json()["authenticated"], True)
        self.assertNotEqual(client.post("/api/refresh", json={}).status_code, 401)

    def test_disabled_auth_is_local_open(self):
        for k in ("XG_SESSION_SECRET", "XG_ADMINS"):
            os.environ.pop(k, None)
        self.assertFalse(auth.auth_enabled())
        self.assertEqual(auth.require_admin(None), "local")


if __name__ == "__main__":
    unittest.main()
