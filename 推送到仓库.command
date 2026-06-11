#!/bin/zsh
# 把 vtuber demo 推送到 git.bilibili.co/liangyihuang/vtuber-demo
cd "$(dirname "$0")" || exit 1
echo "═══ 推送 vtuber-demo ═══"

# 1. 忽略敏感与生成文件(api key 绝不入库)
cat > .gitignore <<'EOF'
api key
keys.env
.DS_Store
server/.venv/
server/memory.db
server/__pycache__/
*.pyc
EOF

# 2. 初始化仓库(已存在则跳过)
if [ ! -d .git ]; then
  git init -b main 2>/dev/null || git init
fi

# 3. 提交
git add -A
git commit -m "AI VTuber demo: DeepSeek-v4-pro + qwen3-tts 流式 | 记忆图谱RAG | Live2D | VIP身份与事件流 | debug面板" || echo "(没有新改动可提交)"

# 4. 远端与推送
REMOTE="https://git.bilibili.co/liangyihuang/vtuber-demo.git"
git remote get-url origin >/dev/null 2>&1 && git remote set-url origin "$REMOTE" || git remote add origin "$REMOTE"

echo "推送中(如提示输入账号密码,请直接在本窗口输入)..."
if git push -u origin HEAD; then
  echo "✅ 推送成功: https://git.bilibili.co/liangyihuang/vtuber-demo"
else
  echo "❌ 推送失败。常见原因:"
  echo "  1) 远端已有提交(如自带README) → 执行: git pull --rebase origin main && git push -u origin HEAD"
  echo "  2) HTTPS 认证失败 → 改用 SSH: git remote set-url origin git@git.bilibili.co:liangyihuang/vtuber-demo.git && git push -u origin HEAD"
fi
echo "(按任意键关闭)"
read -k 1
