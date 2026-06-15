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
git commit -m "feat: 点歌歌词/歌名触发(ASR曲库)+按句并行TTS(信号量限并发)+弹幕后台预生成+记忆/梗降权+口头禅降频;附06-15梗数据与曲库歌词" || echo "(没有新改动)"

REMOTE="https://git.bilibili.co/liangyihuang/vtuber-demo.git"
git remote get-url origin >/dev/null 2>&1 && git remote set-url origin "$REMOTE" || git remote add origin "$REMOTE"

# 远端默认分支
BR=$(git remote show origin 2>/dev/null | sed -n 's/.*HEAD branch: //p')
[ -z "$BR" ] && BR=main
echo "远端默认分支: $BR"

echo "── 推送到 $BR ──"
if git push -u origin "HEAD:$BR"; then
  echo "✅ 推送成功"
else
  echo "❌ 推送失败(见上方报错)。不做 rebase/自动合并。"
  echo "   常见原因:未连内网/VPN,或远端有新提交需手动处理后重推。"
fi
echo "仓库地址: https://git.bilibili.co/liangyihuang/vtuber-demo"
echo "(按任意键关闭)"
read -k 1
