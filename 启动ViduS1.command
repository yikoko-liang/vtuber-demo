#!/bin/zsh

unsetopt BG_NICE

ROOT="$(cd "$(dirname "$0")" && pwd)"
DEMO="$ROOT/streamers/vidus1/demo"
LIVE="$ROOT/streamers/vidus1/live"
PIDS=()

fail() {
  echo "❌ $1"
  echo "按任意键关闭窗口..."
  read -k 1
  exit 1
}

cleanup() {
  trap - INT TERM EXIT
  if (( ${#PIDS[@]} )); then
    echo ""
    echo "正在停止铃铃的全部服务..."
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

command -v node >/dev/null 2>&1 || fail "未找到 Node.js（需要 Node.js 18 或更高版本）"

NODE_MAJOR="$(node -p "Number(process.versions.node.split('.')[0])")"
(( NODE_MAJOR >= 18 )) || fail "Node.js 版本过低：$(node --version)，需要 18 或更高版本"

[[ -f "$DEMO/config.local.json" ]] || fail "缺少 $DEMO/config.local.json"
[[ -f "$LIVE/config.json" ]] || fail "缺少 $LIVE/config.json"

port_busy 3070 && fail "端口 3070 已被占用，请先关闭旧的铃铃服务"
port_busy 3080 && fail "端口 3080 已被占用，请先关闭旧的虚拟人直播服务"

trap cleanup INT TERM EXIT

echo "═══ 铃铃 Vidu S1 实时互动服务 ═══"
echo "[1/2] 互动模块：http://localhost:3070"
cd "$DEMO" || fail "找不到 Vidu S1 互动模块"
node server.js &
DEMO_PID="$!"
PIDS+=("$DEMO_PID")

echo "[2/2] 虚拟人直播：http://localhost:3080"
cd "$LIVE" || fail "找不到虚拟人直播模块"
node server.js &
PIDS+=("$!")

sleep 1
for pid in ${PIDS[@]}; do
  kill -0 "$pid" 2>/dev/null || fail "有服务启动失败，请查看上方日志"
done

( until curl -fsS http://127.0.0.1:3070/ >/dev/null 2>&1; do sleep 0.3; done
  open "http://localhost:3070" 2>/dev/null
) &

echo "按 Ctrl+C 可同时停止铃铃的两个服务"
wait "$DEMO_PID"
