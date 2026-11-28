#!/usr/bin/env bash
# QFO 后端启动（默认允许局域网访问）
# ============================================================================
# 为什么优先用 .venv311 而不是 .venv(python3.14)：
#   macOS 26 的「本地网络」隐私权限（TCC）会把 Homebrew 构建的 python3.11/3.14
#   静默拦截——TCP 能三次握手，但回包被丢弃，客户端表现为「连接超时 / 打不开」。
#   venv311 基于 uv 托管的 cpython-3.11 运行时，实测局域网访问正常（200）。
#   若想继续用 python3.14：系统设置 → 隐私与安全性 → 本地网络，给对应 python 打开开关。
# 用法：
#   ./run_server.sh              # 0.0.0.0:18002
#   API_PORT=8000 ./run_server.sh
# ============================================================================
set -euo pipefail
cd "$(dirname "$0")"

PY="./.venv311/bin/python"
if [ ! -x "$PY" ]; then
    PY="./.venv/bin/python"
    echo "⚠️  .venv311 不存在，回退 .venv（若为 Homebrew python，局域网可能被 macOS 拦截）"
fi

export API_HOST="${API_HOST:-0.0.0.0}"
export API_PORT="${API_PORT:-18002}"

echo "▶ QFO backend: http://${API_HOST}:${API_PORT}  (pid $$, python: $PY)"
exec "$PY" -m uvicorn main:app --host "$API_HOST" --port "$API_PORT"
