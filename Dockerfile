# 使用轻量级 Python 镜像
FROM python:3.11-slim-bookworm

# 是否把 OCR 依赖打包进镜像；需要轻量镜像时使用 --build-arg WITH_OCR=false
ARG WITH_OCR=true

# 设置工作目录
WORKDIR /app

# 设置环境变量以加速构建
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# 第一阶段：安装最小化系统依赖
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# 第二阶段：安装核心 Python 依赖
COPY requirements.txt requirements-ocr.txt ./

RUN pip install --upgrade pip setuptools wheel && \
    pip install --no-cache-dir -r requirements.txt

# 第三阶段：按需安装 OCR 依赖及其系统库
RUN if [ "$WITH_OCR" = "true" ]; then \
        apt-get update && apt-get install -y --no-install-recommends \
            libgl1 \
            libglib2.0-0 \
            libsm6 \
            libxext6 \
            libgomp1 \
        && rm -rf /var/lib/apt/lists/* \
        && pip install --no-cache-dir -r requirements-ocr.txt; \
    fi

# 复制项目代码到工作目录
COPY . .

# 创建运行时目录
RUN mkdir -p /app/downloads /app/data /app/logs

# 清理缓存和临时文件
RUN find /usr/local/lib -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true && \
    find /usr/local/lib -type f -name "*.pyc" -delete

# 定义容器启动时执行的命令
CMD ["python", "telegram_bot.py"]
