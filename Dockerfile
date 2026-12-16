# 选股系统 —— 网页服务镜像（绿联 DH4300 Plus / ARM64）
#
# 只装 requirements-web.txt：网页 + 「更新股价」按钮需要的包。
# 采集链路（akshare / pandas / cnequity / mini-racer）不在镜像里 —— 容器不跑回填。
#
# 镜像由 GitHub Actions 构建（.github/workflows/docker.yml，ubuntu-24.04-arm
# 原生 arm64），推到 ghcr.io/lengbuding1991/xuan-gu:latest，NAS 只拉不构建。
# NAS 的 UGOS Pro 图形界面没有 `docker compose build`，所以别指望在 NAS 上构建。
#
# 本地想试可以（Mac 是 arm64，架构对得上）：
#   docker build --build-arg XG_SHA=local --build-arg BUILD_DATE=local -t xuan-gu:latest .
# 注意 base 镜像必须能拉到，docker.io 在国内常超时。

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

# 全部 15 个依赖在 PyPI 上都有 linux-aarch64 wheel（实测查过），
# 所以不需要 gcc / build-essential。
WORKDIR /app

COPY requirements-web.txt ./
RUN pip install --no-cache-dir -r requirements-web.txt

# 只拷代码。data/ 靠 compose 的 volume 挂进来（1.6 GB，不进镜像）。
# 不拷 configs/：web/ 和 scripts/*.py 里没有任何代码读它（只有 cne 命令行用），
# 容器里不跑回填。
COPY web/ ./web/
COPY scripts/ ./scripts/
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
