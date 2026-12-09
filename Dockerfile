FROM python:3.11-slim

# 纯标准库实现，无需 pip 安装任何依赖
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    MAILBOX_DATA_DIR=/data \
    MAILBOX_HOST=0.0.0.0 \
    MAILBOX_PORT=8080

WORKDIR /app

COPY server.py /app/server.py

# 命名卷挂载点；预先归还给非 root 用户，命名卷首次初始化会保留该属主
RUN useradd --create-home --uid 10001 mailbox \
    && mkdir -p /data \
    && chown -R mailbox:mailbox /data /app

USER mailbox
VOLUME ["/data"]
EXPOSE 8080

HEALTHCHECK --interval=5s --timeout=5s --start-period=3s --retries=12 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=4).status == 200 else 1)"

# -I 隔离模式：不读取 PYTHONPATH / 用户 site-packages，只依赖标准库与 /app/server.py
CMD ["python", "-I", "/app/server.py"]
