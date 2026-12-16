#!/usr/bin/env python3
"""幂等地给 cnequity 打 SetupCmd3 补丁。

背景
----
cnequity 0.27.0（及 0.25.0）通过通达信（TDX）协议取行情时，握手阶段会依次发送
SetupCmd1 / SetupCmd2 / SetupCmd3。其中 SetupCmd3 会让服务端把当前会话标记为
「无行情权限」，于是后续所有行情调用都返回空：

    get_security_bars   -> TdxFunctionCallError / 0 行
    get_index_bars      -> 同上
    get_security_quotes -> 0 行

而 get_security_count / get_security_list 不受影响，所以表现为「能连上、能列股票、
就是取不到 K 线」——很容易误判成网络或主机问题。

依据：https://github.com/rootSunc/CNEquity/issues/72
      （2026-12-07 提交，两位用户在 Debian 13 / Windows 11 上独立复现，
        换出口 IP、直连与代理均无效，排除网络因素）

本脚本把 `SetupCmd3(self.client).call_api()` 注释掉。补丁打在 site-packages 里，
**升级 cnequity 会被覆盖**，升级后需重跑本脚本。

用法
----
    python scripts/patch_cnequity.py            # 打补丁（已打则跳过）
    python scripts/patch_cnequity.py --check    # 只检查，不改文件；退出码 0=已打 / 1=未打
    python scripts/patch_cnequity.py --status   # 打印详细状态
"""

from __future__ import annotations

import argparse
import re
import shutil
import sys
from pathlib import Path

MARKER = "本地临时补丁（SetupCmd3 跳过）"
ORIGINAL_LINE = "SetupCmd3(self.client).call_api()"
BACKUP_SUFFIX = ".orig"

# 只在 setup() 方法体里改，避免误伤 import 段里的 `SetupCmd3,`
SETUP_RE = re.compile(
    r"(def setup\(self\):\n(?:[ \t]+[^\n]*\n)*?)([ \t]+)" + re.escape(ORIGINAL_LINE) + r"\n",
    re.MULTILINE,
)


def find_target() -> Path:
    """定位 cnequity 的 TDX wire 模块。"""
    try:
        import cnequity
    except ImportError:
        sys.exit("找不到 cnequity，请先安装：uv pip install cnequity")
    pkg = Path(cnequity.__file__).parent
    candidates = [
        pkg / "sources" / "tdx_protocol" / "_wire" / "__init__.py",   # 0.26+
        pkg / "adapters" / "tdx_protocol" / "_wire" / "__init__.py",  # <= 0.25
    ]
    for c in candidates:
        if c.exists():
            return c
    sys.exit("找不到 TDX wire 模块，cnequity 的目录结构可能已变：\n  " + "\n  ".join(map(str, candidates)))


def read_state(target: Path) -> str:
    """返回 'patched' / 'unpatched' / 'unknown'。"""
    text = target.read_text(encoding="utf-8")
    if MARKER in text:
        return "patched"
    if SETUP_RE.search(text):
        return "unpatched"
    return "unknown"


def apply_patch(target: Path) -> None:
    text = target.read_text(encoding="utf-8")
    m = SETUP_RE.search(text)
    if not m:
        sys.exit("setup() 里没有找到未注释的 SetupCmd3 调用，放弃修改。")

    backup = target.with_name(target.name + BACKUP_SUFFIX)
    if not backup.exists():
        shutil.copy2(target, backup)

    indent = m.group(2)
    note = (
        f"{indent}# {ORIGINAL_LINE}\n"
        f"{indent}# {MARKER}：TDX 握手帧 SetupCmd3 会使会话失去行情权限，\n"
        f"{indent}# 导致 get_security_bars / get_index_bars / get_security_quotes 恒返回 0 行。\n"
        f"{indent}# 依据 rootSunc/CNEquity issue #72。升级 cnequity 后需重跑 scripts/patch_cnequity.py。\n"
    )
    new_text = text[: m.start()] + m.group(1) + note + text[m.end():]
    target.write_text(new_text, encoding="utf-8")


def main() -> int:
    ap = argparse.ArgumentParser(description="给 cnequity 打 SetupCmd3 补丁")
    ap.add_argument("--check", action="store_true", help="只检查，不修改；退出码 0=已打 1=未打")
    ap.add_argument("--status", action="store_true", help="打印详细状态")
    args = ap.parse_args()

    target = find_target()
    state = read_state(target)

    if args.status:
        try:
            import cnequity
            ver = getattr(cnequity, "__version__", "未知")
        except Exception:
            ver = "未知"
        print(f"cnequity 版本 : {ver}")
        print(f"目标文件      : {target}")
        print(f"备份文件      : {target.with_name(target.name + BACKUP_SUFFIX)}"
              f"{'（存在）' if target.with_name(target.name + BACKUP_SUFFIX).exists() else '（不存在）'}")
        print(f"当前状态      : {state}")
        if state == "unknown":
            print("  setup() 里既没有 MARKER 也没有未注释的 SetupCmd3 —— "
                  "可能是上游已修复，或目录结构变了。请人工确认。")
        return 0

    if state == "patched":
        print(f"[跳过] 补丁已在：{target}")
        return 0

    if state == "unknown":
        print(f"[警告] 认不出 setup() 的结构，未做修改：{target}")
        print("       请人工检查该文件，确认上游是否已修复 issue #72。")
        return 1

    if args.check:
        print(f"[未打补丁] {target}")
        return 1

    apply_patch(target)
    print(f"[已打补丁] {target}")
    print(f"           备份：{target.with_name(target.name + BACKUP_SUFFIX)}")
    print("           验证：cne sources probe --vantage cn --only tdx_protocol")
    return 0


if __name__ == "__main__":
    sys.exit(main())
