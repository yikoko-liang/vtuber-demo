#!/bin/zsh
# 拉取远端并对比 本地 main vs 远端 origin/main(只读,不改工作区)
cd "$(dirname "$0")" || exit 1
echo "═══ 对比 本地 main 与 远端 origin/main ═══"
rm -f .git/*.lock .git/objects/maintenance.lock 2>/dev/null
echo "[1] git fetch ..."
git fetch origin 2>&1 || { echo "❌ fetch 失败(检查 VPN/网络)"; echo "(按任意键关闭)"; read -k 1; exit 1; }
echo ""
echo "── 本地 main 最近3条 ──"; git log --oneline -3 main
echo "── 远端 origin/main 最近3条 ──"; git log --oneline -3 origin/main
echo ""
LA=$(git rev-list --count origin/main..main 2>/dev/null)
RA=$(git rev-list --count main..origin/main 2>/dev/null)
echo "本地领先远端: ${LA:-?} 个提交 ；远端领先本地: ${RA:-?} 个提交"
echo ""
echo "── 本地有、远端没有 ──"; git log --oneline origin/main..main
echo "── 远端有、本地没有 ──"; git log --oneline main..origin/main
echo ""
echo "── 文件差异(本地 vs 远端)──"; git diff --stat main origin/main
echo ""
if [ "${LA:-0}" = "0" ] && [ "${RA:-0}" = "0" ]; then echo "✅ 完全一致,无需 pull。"
elif [ "${RA:-0}" != "0" ] && [ "${LA:-0}" = "0" ]; then echo "↓ 远端更新,可安全:git pull --ff-only origin main"
elif [ "${LA:-0}" != "0" ] && [ "${RA:-0}" = "0" ]; then echo "↑ 本地更新(远端落后),不需 pull。"
else echo "⇅ 两边分叉,pull 需谨慎。"; fi
echo "(按任意键关闭)"; read -k 1
