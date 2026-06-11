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
echo "[3/3] 启动服务,就绪后将自动打开浏览器..."
( until curl -s -o /dev/null http://127.0.0.1:8000; do sleep 1; done; open "http://localhost:8000" ) &
exec python main.py
