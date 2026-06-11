#!/bin/zsh
# 结束旧的 RingRing 服务并重新启动(代码更新后用这个)
echo "停止旧服务(按端口 8000 查找)..."
lsof -ti :8000 | xargs kill -9 2>/dev/null
sleep 1
exec "$(dirname "$0")/启动RingRing.command"
