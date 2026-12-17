#!/usr/bin/env python3
"""「更新基本面数据」按钮的后台任务：低频数据一次全补 + 刷新湖视图 + 重建快照。

低频数据集（财报 / 分红 / 股本 / 股东户数）按 report/observe 日期补新增，
**不拉日线**（日线是高频的，走「更新股价」）。流程：

  1. cne backfill financial_statement_items / corporate_actions /
     share_structure / shareholder_counts，--start 取上次成功水位线。
  2. cnequity.query.views.ensure_duckdb_views(force=True) 重建湖视图 ——
     视图里写死了 parquet 文件清单，不刷新就看不到新分区。
  3. scripts/sync_prices.py --snapshot-only 重建快照（可选，失败不吞）。

水位线文件 data/ext/logs/fundamentals-sync.json 记最后成功起始日和完成时间，
下次从这个日期往后补（同一天重跑幂等）。
进度写同一个文件，网页 GET /api/fundamentals-status 轮询。

⚠️ 这个脚本在容器里跑，依赖 cnequity/akshare/pandas/duckdb 已装进镜像。
"""
from __future__ import annotations

import datetime as dt
import json
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
STATE = ROOT / "data/ext/logs/fundamentals-sync.json"
DATA_ROOT = ROOT / "data/cnequity-demo"
CONFIG = ROOT / "configs/cnequity.demo.toml"
if not CONFIG.exists():
    CONFIG = ROOT / "configs/cnequity.toml"

# 只补新增；按天推进，水位线往前 overlap 7 天，避免披露日期边界漏数据
OVERLAP_DAYS = 7
DATASETS = (
    ("financial_statement_items", "财报"),
    ("corporate_actions", "分红送转"),
    ("share_structure", "股本结构"),
    ("shareholder_counts", "股东户数"),
)
STAGES = [f"ds:{key}" for key, _ in DATASETS] + ["views", "snapshot"]


def _read() -> dict:
    try:
        obj = json.loads(STATE.read_text("utf-8"))
        return obj if isinstance(obj, dict) else {}
    except Exception:
        return {}


def _write(**kw) -> None:
    cur = _read()
    cur.update(kw)
    STATE.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE.with_suffix(".tmp")
    tmp.write_text(json.dumps(cur, ensure_ascii=False, indent=2), "utf-8")
    os.replace(tmp, STATE)


def _env_start(current: dict) -> str:
    last = current.get("last_success")
    if last:
        try:
            d = dt.date.fromisoformat(last[:10]) - dt.timedelta(days=OVERLAP_DAYS)
            return max(d, dt.date(2025, 1, 1)).isoformat()
        except ValueError:
            pass
    return os.environ.get("FUNDAMENTALS_START", "2025-01-01")


def _cne_cmd() -> list[str]:
    """cnequity 的命令行入口是 console script `cne`（= cnequity.cli.main:cli）。

    ⚠️ 不能写 `python -m cnequity.cli`：cnequity.cli 是个包、没有 __main__.py，
    会报 "No module named cnequity.cli.__main__"（线上第一次点按钮就是这么挂的）。
    pip 把 `cne` 装在 sys.executable 同目录（venv 是 .venv/bin/cne，容器里是
    /usr/local/bin/cne）；找不到时退回 `python -c "from ... import cli; cli()"`。
    """
    exe = Path(sys.executable).parent / "cne"
    if exe.exists():
        return [str(exe)]
    return [sys.executable, "-c", "from cnequity.cli.main import cli; cli()"]


def _runtime_config(src: Path) -> Path:
    """把配置里的 [data].root 改成本机/容器实际的数据根，写一份运行期配置。

    ⚠️ 仓库里的 configs/cnequity.demo.toml 写的是生成它的 Mac 的绝对路径
    （/Users/hina/.../data/cnequity-demo）。容器里没有这个目录，如果直接把
    原配置传给 `cne backfill`，它会在容器自己的 /Users/... 下新建一个没人
    挂载的湖 —— 命令"成功"了，但 /app/data 里的湖一条新数据都没有。
    所以必须在运行时把 root 指到 ROOT/data/cnequity-demo（Mac 上就是原路径，
    容器里是 /app/data/cnequity-demo，和 compose 挂载的 ./data:/app/data 一致）。
    duckdb 路径等派生字段 load_config 会按新的 root 重新算。
    """
    text = src.read_text("utf-8")
    out: list[str] = []
    in_data = False
    found = False
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("["):
            in_data = stripped == "[data]"
        elif in_data and stripped.split("=", 1)[0].strip() == "root":
            line = f'root = "{DATA_ROOT}"'
            found = True
        out.append(line)
    if not found:
        raise RuntimeError(f"配置 {src} 里找不到 [data].root")
    dest = STATE.parent / "cnequity.runtime.toml"
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".tmp")
    tmp.write_text("\n".join(out) + "\n", "utf-8")
    os.replace(tmp, dest)
    return dest


def main() -> int:
    if not CONFIG.exists():
        _write(state="failed", error=f"找不到 cnequity 配置：{CONFIG}", finished_at=dt.datetime.now().isoformat(timespec="seconds"))
        return 1
    started = dt.datetime.now().isoformat(timespec="seconds")
    start = _env_start(_read())
    _write(state="running", stage=None, stage_index=None, stages=list(STAGES),
           started_at=started, finished_at=None, error=None, message="开始更新低频数据",
           from_date=start, completed=[])
    try:
        runtime_config = _runtime_config(CONFIG)
    except Exception as exc:  # noqa: BLE001 - 后台任务必须把错误写进状态文件
        _write(state="failed", error=f"生成运行期配置失败：{exc}", finished_at=dt.datetime.now().isoformat(timespec="seconds"))
        return 1
    env = dict(os.environ, CNE_CONFIG=str(runtime_config))
    t0 = time.monotonic()
    try:
        for i, (key, label) in enumerate(DATASETS):
            _write(stage=key, stage_index=i, message=f"正在更新{label}（{start} 起）")
            cmd = _cne_cmd() + ["backfill", key, "--config", str(runtime_config), "--start", start]
            r = subprocess.run(cmd, cwd=str(ROOT), env=env, capture_output=True, text=True)
            if r.returncode != 0:
                tail = (r.stderr or r.stdout or "").strip()[-500:]
                raise RuntimeError(f"{label}回填失败（exit {r.returncode}）：{tail}")
            done = _read().get("completed") or []
            done.append(key)
            _write(completed=done)

        _write(stage="views", stage_index=len(DATASETS), message="刷新湖视图")
        from cnequity.config import load_config
        from cnequity.query.views import ensure_duckdb_views
        cfg = load_config(str(runtime_config))
        ensure_duckdb_views(cfg, force=True)

        _write(stage="snapshot", stage_index=len(DATASETS) + 1, message="重建快照")
        snap = ROOT / "scripts/sync_prices.py"
        if snap.exists():
            # sync_prices.py 没有 --snapshot-only：--skip-quotes --skip-tail
            # 就是「只重建快照」（它第三步 build() 照跑）。
            r = subprocess.run([sys.executable, str(snap), "--skip-quotes", "--skip-tail"],
                               cwd=str(ROOT), env=env, capture_output=True, text=True)
            if r.returncode != 0:
                # 快照失败不吞 —— 页面会继续显示旧数据，要明确告诉用户
                raise RuntimeError("快照重建失败：" + (r.stderr or r.stdout or "")[-500:])

        finished = dt.datetime.now().isoformat(timespec="seconds")
        _write(state="done", stage=None, stage_index=None, finished_at=finished,
               last_success=finished[:10], elapsed_s=round(time.monotonic() - t0, 1),
               message="低频数据更新完成")
        return 0
    except Exception as exc:  # noqa: BLE001 - 后台任务必须把错误写进状态文件
        _write(state="failed", error=str(exc)[:1000],
               finished_at=dt.datetime.now().isoformat(timespec="seconds"),
               elapsed_s=round(time.monotonic() - t0, 1), message="更新失败")
        return 1


if __name__ == "__main__":
    sys.exit(main())
