#!/bin/zsh
# RingRing 虚拟主播 一键启动(venv 版,绕开 PEP 668)
cd "$(dirname "$0")/server" || exit 1
echo "═══ RingRing 启动中 ═══"
if [ ! -d .venv ]; then
  echo "[1/3] 创建虚拟环境..."
  python3 -m venv .venv
fi
source .venv/bin/activate
echo "[2/3] 安装依赖(首次约1分钟)..."
pip install -r requirements.txt --quiet --disable-pip-version-check
echo "[3/3] 启动服务中..."
echo "  浏览器请打开并【保持】这一个标签: http://localhost:8000"
echo "  (不再自动新开标签 —— 避免重复标签导致音频未解锁;重启后端时这个标签会自动重连、声音不断)"
exec python main.py
