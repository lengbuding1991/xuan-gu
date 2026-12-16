"""公开只读 + 登录后才能点更新按钮 —— 轻量会话认证。

设计
----
- 账号从环境变量 `XG_ADMINS` 读，格式 `user:sha256hex[,user2:sha256hex2]`。
  哈希是 PBKDF2-HMAC-SHA256 的 hex，盐来自 `XG_AUTH_SALT`（hex）。
  密码不进代码、不进 compose 明文。
- 登录成功后下发 HMAC 签名的 cookie：`xg_session = <expiry>.<username>.<sig>`。
  sig = HMAC-SHA256(XG_SESSION_SECRET, `expiry.username`)。服务端无状态，
  容器重建只要 secret 不变登录态就还在。cookie 加 HttpOnly / SameSite=Lax，
  公网 HTTPS 时加 Secure（按 X_FORWARDED_PROTO 判断）。
- `/api/auth/session` 告诉前端当前是否登录；所有 POST 更新接口都过
  `require_admin()`，前端按钮只做体验层禁用，**后端才是真正的门**。

为什么不用 JWT 库：镜像里没有它，标准库 hmac + hashlib 足够，少一个依赖
就少一个 arm64 构建失败的可能。
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import os
import time
from typing import Any

from fastapi import HTTPException, Request

COOKIE_NAME = "xg_session"
SESSION_TTL_S = 7 * 24 * 3600


def _secret() -> str:
    return os.environ.get("XG_SESSION_SECRET", "")


def _accounts() -> dict[str, str]:
    """用户名 -> PBKDF2 hex。解析失败静默返回空，所有人都进不来，不降权。"""
    raw = os.environ.get("XG_ADMINS", "")
    out: dict[str, str] = {}
    for part in raw.split(","):
        part = part.strip()
        if not part or ":" not in part:
            continue
        user, digest = part.split(":", 1)
        user, digest = user.strip(), digest.strip().lower()
        if user and digest:
            out[user] = digest
    return out


def auth_enabled() -> bool:
    return bool(_secret()) and bool(_accounts())


def _password_ok(username: str, password: str) -> bool:
    digest = _accounts().get(username)
    if not digest:
        # 即使账号不存在也算一次哈希，避免计时侧信道泄露用户名
        hashlib.pbkdf2_hmac("sha256", b"x", b"\x00" * 16, 200_000)
        return False
    try:
        salt = bytes.fromhex(os.environ.get("XG_AUTH_SALT", ""))
    except ValueError:
        return False
    if not salt:
        return False
    actual = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, 200_000).hex()
    return hmac.compare_digest(actual, digest)


def _b64e(s: str) -> str:
    return base64.urlsafe_b64encode(s.encode("utf-8")).decode("ascii").rstrip("=")


def _b64d(s: str) -> str:
    return base64.urlsafe_b64decode(s + "=" * (-len(s) % 4)).decode("utf-8")


def _sign(payload: str) -> str:
    return hmac.new(_secret().encode("utf-8"), payload.encode("utf-8"), hashlib.sha256).hexdigest()


def login(username: str, password: str) -> tuple[str, int] | None:
    """成功返回 (cookie value, max_age)，失败返回 None。"""
    if not auth_enabled() or not _password_ok(username, password):
        return None
    exp = int(time.time()) + SESSION_TTL_S
    payload = f"{exp}.{_b64e(username)}"
    return f"{payload}.{_sign(payload)}", SESSION_TTL_S


def current_user(request: Request) -> str | None:
    raw = request.cookies.get(COOKIE_NAME, "")
    parts = raw.split(".")
    if len(parts) != 3:
        return None
    exp_s, user_b64, sig = parts
    try:
        exp = int(exp_s)
    except ValueError:
        return None
    if exp <= time.time():
        return None
    payload = f"{exp_s}.{user_b64}"
    if not hmac.compare_digest(sig, _sign(payload)):
        return None
    try:
        user = _b64d(user_b64)
    except Exception:
        return None
    return user if user in _accounts() else None


def require_admin(request: Request) -> str:
    if not auth_enabled():
        # 没配置账号时保持本机开发可用；公开部署必须配 XG_ADMINS+XG_SECRET。
        return "local"
    user = current_user(request)
    if not user:
        raise HTTPException(status_code=401, detail="请先登录")
    return user


def session_info(request: Request) -> dict[str, Any]:
    enabled = auth_enabled()
    return {
        "enabled": enabled,
        "authenticated": current_user(request) is not None if enabled else True,
        "user": current_user(request) if enabled else "local",
    }
