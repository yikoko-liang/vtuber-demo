#!/bin/zsh
# 每日自动:把凑企鹅梗更新提交并推送到仓库(无人值守,结果写 push_last.log;失败直接报错,不 rebase)
cd "$(dirname "$0")" || exit 1
{
echo "=== $(date '+%F %T') 每日推送凑企鹅梗 ==="
git add -A
git commit -m "chore: 每日凑企鹅梗更新 $(date +%F)" || echo "(没有新改动)"
git remote get-url origin >/dev/null 2>&1 || git remote add origin "https://git.bilibili.co/liangyihuang/vtuber-demo.git"
if git push origin HEAD:main; then
  echo "PUSH_OK"
else
  echo "PUSH_FAIL (见上方报错;多半 VPN/内网未连,或远端有新提交需手动处理)"
fi
echo "=== done $(date '+%T') ==="
} > push_last.log 2>&1
