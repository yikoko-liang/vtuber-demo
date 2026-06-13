#!/bin/zsh
# 把 vtuber demo 推送到 git.bilibili.co/liangyihuang/vtuber-demo(自动合并远端已有提交)
cd "$(dirname "$0")" || exit 1
echo "═══ 推送 vtuber-demo ═══"

# 清理可能残留的 git 锁文件(避免 "index.lock exists" 阻塞)
rm -f .git/*.lock .git/objects/maintenance.lock 2>/dev/null
find .git/objects -name 'tmp_obj_*' -delete 2>/dev/null

cat > .gitignore <<'EOF'
api key
keys.env
.DS_Store
server/.venv/
server/memory.db
server/memory.db.bak_*
server/__pycache__/
*.pyc
Hiyori_backup/
/gugugaga.WAV
EOF

[ -d .git ] || git init -b main 2>/dev/null || git init
git add -A
git commit -m "凑企鹅 AI 虚拟主播:抽象人设(认知OS)+ gugugaga企鹅Live2D与克隆音色 + 微动作/情绪联动 + 点歌(粉丝等级响应率/糊弄)+ 口头禅预制音频 + 弹幕去重扩展 + 字幕按回复音频同步 + 音频解锁修复" 2>/dev/null || echo "(没有新改动)"

REMOTE="https://git.bilibili.co/liangyihuang/vtuber-demo.git"
git remote get-url origin >/dev/null 2>&1 && git remote set-url origin "$REMOTE" || git remote add origin "$REMOTE"

# 远端默认分支
BR=$(git remote show origin 2>/dev/null | sed -n 's/.*HEAD branch: //p')
[ -z "$BR" ] && BR=main
echo "远端默认分支: $BR"

if git push -u origin "HEAD:$BR" 2>/dev/null; then
  echo "✅ 推送成功"
else
  echo "远端已有提交,合并后重推..."
  git pull --rebase origin "$BR" --allow-unrelated-histories || { echo "❌ rebase 冲突,需手动处理"; read -k 1; exit 1; }
  if git push -u origin "HEAD:$BR"; then
    echo "✅ 推送成功"
  else
    echo "❌ 仍失败,可尝试 SSH: git remote set-url origin git@git.bilibili.co:liangyihuang/vtuber-demo.git"
  fi
fi
echo "仓库地址: https://git.bilibili.co/liangyihuang/vtuber-demo"
echo "(按任意键关闭)"
read -k 1
