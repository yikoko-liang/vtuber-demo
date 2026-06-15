#!/bin/zsh
# 凑企鹅 · 曲库 ASR 转写:把 downloaded-audio/歌曲/*.mp3 的歌词识别出来,
# 写入 server/song_lyrics.json(main.py 启动读取,弹幕命中歌词片段→触发点歌)。
cd "$(dirname "$0")/server" || { echo "找不到 server 目录"; read "?按回车关闭"; exit 1; }
echo "═══ 凑企鹅 · 转写曲库(ASR) ═══"
echo "工作目录: $(pwd)"

if [ ! -d .venv ]; then
  echo "[1/3] 创建虚拟环境…"
  python3 -m venv .venv || { echo "✗ venv 创建失败"; read "?按回车关闭"; exit 1; }
fi

PY="$PWD/.venv/bin/python"
if [ ! -x "$PY" ]; then
  echo "✗ 虚拟环境不完整: $PY 不存在"
  read "?按回车关闭"
  exit 1
fi

echo "[2/3] 安装 dashscope(显示完整输出)…"
"$PY" -m pip install dashscope --disable-pip-version-check
"$PY" -c "import dashscope; print('  dashscope: OK')" || {
  echo "✗ dashscope 没装上(看上面 pip 报错,多半是网络/代理)"; read "?按回车关闭"; exit 1; }

echo "[3/3] 开始转写…"
"$PY" transcribe_songs.py
code=$?

echo ""
if [ -f song_lyrics.json ]; then
  echo "✓ 已生成 server/song_lyrics.json:"
  cat song_lyrics.json
else
  echo "✗ 没有生成 song_lyrics.json(退出码 $code),把上面的报错发我。"
fi
echo ""
read "?完成。重启后端即生效。按回车关闭本窗口。"
