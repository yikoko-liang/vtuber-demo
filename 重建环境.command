#!/bin/zsh
# 重建 server/.venv —— 修复"文件夹改名后 venv 旧路径失效"的问题,并装上新依赖(fastembed/jieba)。
# venv 里只有第三方包、无你的代码,删了重建完全安全。
cd "$(dirname "$0")/server" || { echo "❌ 找不到 server 目录"; read -k 1; exit 1; }
echo "═══ 重建 Python 环境 ═══"
echo "目录: $(pwd)"

echo "[1/3] 删除旧 venv(路径已失效)..."
rm -rf .venv

echo "[2/3] 新建虚拟环境..."
python3 -m venv .venv || { echo "❌ 创建失败:请确认已安装 python3(brew install python@3.13)"; read -k 1; exit 1; }

echo "[3/3] 安装依赖(含 fastembed/jieba,首次约 1-2 分钟)..."
# 用 venv 自带 python 跑 pip,绕开 activate / 控制台脚本,最稳
.venv/bin/python -m pip install --upgrade pip --quiet
if .venv/bin/python -m pip install -r requirements.txt; then
  echo ""
  echo "✅ 完成。现在可以:"
  echo "   · 双击 启动RingRing.command 启动直播"
  echo "   · 或跑阈值标定: .venv/bin/python tune_thresholds.py"
  echo "   · 或跑记忆回归: .venv/bin/python eval_memory.py"
else
  echo "❌ 依赖安装失败(见上方报错)。常见:无网络,或 onnxruntime 在你的架构上暂无 wheel。"
fi
echo "(按任意键关闭)"
read -k 1
