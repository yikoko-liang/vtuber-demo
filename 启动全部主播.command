#!/bin/zsh

unsetopt BG_NICE

ROOT="$(cd "$(dirname "$0")" && pwd)"
PY="$ROOT/server/.venv/bin/python"
PIDS=()

fail() {
  echo ""
  echo "❌ $1"
  echo ""
  echo "按任意键关闭窗口..."
  read -k 1
  exit 1
}

cleanup() {
  trap - INT TERM EXIT
  if (( ${#PIDS[@]} )); then
    echo ""
    echo "正在停止全部本地服务..."
    for pid in ${PIDS[@]}; do
      kill -TERM "$pid" 2>/dev/null || true
    done
    for pid in ${PIDS[@]}; do
      wait "$pid" 2>/dev/null || true
    done
  fi
}

port_busy() {
  lsof -nP -iTCP:"$1" -sTCP:LISTEN >/dev/null 2>&1
}

echo "════════════════════════════════════"
echo "  Virtual Studio · 启动全部主播"
echo "════════════════════════════════════"

command -v python3 >/dev/null 2>&1 || fail "未找到 Python 3"
command -v node >/dev/null 2>&1 || fail "未找到 Node.js（需要 Node.js 18 或更高版本）"

NODE_MAJOR="$(node -p "Number(process.versions.node.split('.')[0])")"
(( NODE_MAJOR >= 18 )) || fail "Node.js 版本过低：$(node --version)，需要 18 或更高版本"

for spec in "3000:主播入口" "8000:凑企鹅直播服务" "3070:Vidu S1 互动服务" "3080:Vidu S1 直播服务"; do
  port="${spec%%:*}"
  name="${spec#*:}"
  port_busy "$port" && fail "端口 $port 已被占用（$name）。请先关闭旧服务再重试"
done

if [[ ! -x "$PY" ]]; then
  echo "[准备] 创建 RingRing Python 虚拟环境..."
  python3 -m venv "$ROOT/server/.venv" || fail "Python 虚拟环境创建失败"
fi

if ! "$PY" -c "import fastapi, uvicorn, httpx, openai, websockets, fastembed, jieba" >/dev/null 2>&1; then
  echo "[准备] 安装 RingRing 依赖（首次约 1–2 分钟）..."
  "$PY" -m pip install -r "$ROOT/server/requirements.txt" || fail "Python 依赖安装失败"
fi

[[ -f "$ROOT/streamers/vidus1/demo/config.local.json" ]] || \
  fail "缺少 streamers/vidus1/demo/config.local.json"
[[ -f "$ROOT/streamers/vidus1/live/config.json" ]] || \
  fail "缺少 streamers/vidus1/live/config.json"

trap cleanup INT TERM EXIT

echo "[1/4] 启动凑企鹅直播服务       http://localhost:8000"
cd "$ROOT/server" || fail "找不到 server 目录"
"$PY" main.py &
PIDS+=("$!")

echo "[2/4] 启动铃铃互动服务         http://localhost:3070"
cd "$ROOT/streamers/vidus1/demo" || fail "找不到 Vidu S1 服务目录"
node server.js &
PIDS+=("$!")

echo "[3/4] 启动铃铃虚拟人直播       http://localhost:3080"
cd "$ROOT/streamers/vidus1/live" || fail "找不到 Vidu S1 直播模块"
node server.js &
PIDS+=("$!")

echo "[4/4] 启动主播选择入口         http://localhost:3000"
cd "$ROOT/portal" || fail "找不到 portal 目录"
node server.js &
PORTAL_PID="$!"
PIDS+=("$PORTAL_PID")

sleep 1
for pid in ${PIDS[@]}; do
  kill -0 "$pid" 2>/dev/null || fail "有服务启动失败，请查看上方日志"
done

for _ in {1..30}; do
  curl -fsS http://127.0.0.1:3000/api/services >/dev/null 2>&1 && break
  sleep 0.2
done

echo ""
echo "✅ 全部本地服务已启动"
echo "   统一入口：http://localhost:3000"
echo "   按 Ctrl+C 可一次停止全部服务"
echo ""
command -v open >/dev/null 2>&1 && open "http://localhost:3000"

wait "$PORTAL_PID"
