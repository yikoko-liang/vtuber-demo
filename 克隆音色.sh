#!/usr/bin/env bash
# 用 server/moli_daily.wav 在 CosyVoice3 上克隆音色,然后自动重启服务 (Linux 版)
cd "$(dirname "$0")/server" || exit 1
echo "═══ CosyVoice3 声音复刻 ═══"
[ -d .venv ] || python3 -m venv .venv
source .venv/bin/activate
pip install -q -r requirements.txt --disable-pip-version-check
python clone_voice.py "$@" || { echo "(按 Enter 关闭)"; read; exit 1; }
echo ""
echo "重启服务以启用克隆音色..."
exec "$(cd "$(dirname "$0")" && pwd)/重启RingRing.sh"
