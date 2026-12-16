# 选股系统 —— 网页服务镜像（绿联 DH4300 Plus / ARM64）
#
# 装两套依赖：
#   1. requirements-web.txt —— 网页 + 「更新股价」按钮（duckdb/fastapi/...）
#   2. requirements.txt 的采集部分 —— 「更新基本面」按钮要在容器里跑 cne backfill
#      （akshare / cnequity / pandas / polars / mini-racer ...）
#
# 镜像由 GitHub Actions 构建（.github/workflows/docker.yml，ubuntu-24.04-arm
# 原生 arm64），推到 ghcr.io/lengbuding1991/xuan-gu:latest，NAS 只拉不构建。
# NAS 的 UGOS Pro 图形界面没有 `docker compose build`，所以别指望在 NAS 上构建。
#
# 本地想试可以（Mac 是 arm64，架构对得上）：
#   docker build --build-arg XG_SHA=local --build-arg BUILD_DATE=local -t xuan-gu:latest .
# 注意 base 镜像必须能拉到，docker.io 在国内常超时。
#
# ⚠️ 采集依赖里 mini-racer 带原生二进制，arm64 wheel 已在 PyPI 查证存在
# （manylinux_2_27_aarch64），用 python:3.12-slim-bookworm（glibc 2.36）能装。
# 若某天 PyPI 上该 wheel 消失导致构建失败，退路是只装 cnequity+akshare 的
# 纯 Python 依赖、把 mini-racer 从 requirements 里摘掉（akshare 只在很少几个
# 接口用到页面内 JS，本项目抓财报/分红/股本/股东户数不走那条路）。

FROM python:3.12-slim-bookworm

# 版本标记由 GitHub Actions 传进来（见 .github/workflows/docker.yml）。
# 默认值是本地 docker build 时的占位，线上永远是真实 sha。
# ⚠️ 声明成全局 ARG 后，后面用到它的地方不用再声明一次（只有多 stage 才需要）。
ARG XG_SHA=dev
ARG BUILD_DATE=unknown

# 时区：日志和快照的 built_at 要和本地一致（湖里的时间戳是 UTC，页面自己 +8，
# 但「今天」这个判断在容器里用容器时区，别让它跑成 UTC）。
#
# ⚠️ TZ=Asia/Shanghai 光设环境变量不够：python:3.12-slim 不保证带
# /usr/share/zoneinfo，缺了 libc 会静默回退成 UTC —— 那 build_tail.py 里的
# date.today() 在北京时间 00:00~08:00 会算出「昨天」，当天那根 K 线就补不上。
# 所以显式装 tzdata。
ENV TZ=Asia/Shanghai \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    SCREENER_PORT=8765

RUN apt-get update \
    && apt-get install -y --no-install-recommends tzdata \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# 网页依赖先装（层缓存命中率高，改采集代码不用重装网页包）。
COPY requirements-web.txt ./
RUN pip install --no-cache-dir -r requirements-web.txt

# 采集依赖：cnequity / akshare / pandas / polars / mini-racer 全在这一份里。
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# cnequity 0.27.0 的 SetupCmd3 握手会把会话标成「无行情权限」，导致 K 线取不到。
# scripts/patch_cnequity.py 幂等地把它注释掉（升级 cnequity 后要重跑，这里在构建时跑）。
COPY scripts/ ./scripts/
RUN python scripts/patch_cnequity.py

# 湖的采集配置：data.root 会被 scripts/refresh_fundamentals.py 在运行时
# 强制改成 /app/data/cnequity-demo（和 compose 挂进来的卷一致），文件里写死的
# Mac 路径不影响容器。
COPY configs/ ./configs/

COPY web/ ./web/
COPY docker-entrypoint.sh /usr/local/bin/

RUN chmod 755 /usr/local/bin/docker-entrypoint.sh

# 版本标记写进文件，不走环境变量：NAS 图形界面里手工加的同名环境变量会盖掉
# 镜像 ENV，那时 /api/health 报的版本和实际跑的代码就不是一份了，
# 「到底更新上没有」会被这个假版本带偏。文件在镜像层里，谁也改不了。
# 两行：第 1 行 commit sha，第 2 行构建时间（/api/health 按这个格式读）。
RUN printf '%s\n%s\n' "${XG_SHA}" "${BUILD_DATE}" > /app/VERSION

EXPOSE 8765

# ⚠️ 这里绑 0.0.0.0，不是 run.sh 里的 127.0.0.1 ——
# 容器里绑回环地址，NAS 上从外面访问不到。
ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
CMD ["python", "-m", "uvicorn", "web.app:app", \
     "--host", "0.0.0.0", "--port", "8765", "--log-level", "warning"]
