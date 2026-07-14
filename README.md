# Virtual Studio 虚拟主播 Demo

这个仓库包含一个统一主播入口和两套彼此独立的虚拟人服务：

| 入口 | 技术链路 | 本地地址 |
| --- | --- | --- |
| 主播选择页 | Node.js 零依赖入口服务 | http://localhost:3000 |
| 凑企鹅直播间 | FastAPI + Live2D + DeepSeek + Qwen/CosyVoice + 记忆 RAG | http://localhost:8000 |
| 铃铃实时互动 | Vidu S1 + 阿里云 ARTC + Fun-ASR | http://localhost:3070 |
| 铃铃虚拟人直播 | Vidu S1 + 自动弹幕/事件 + 翻牌调度 + 实时字幕 | http://localhost:3080 |

## 一键启动

在 Finder 中双击 `启动全部主播.command`，或在终端执行：

```bash
cd /Users/yikoliang/Desktop/vtuber
./启动全部主播.command
```

脚本会启动四个本地服务并自动打开 http://localhost:3000。终端中按 `Ctrl+C` 会一起停止全部服务。

环境要求：

- Python 3（RingRing 使用仓库内的 `server/.venv`）
- Node.js 18 或更高版本（Vidu S1 与统一入口均为零依赖 Node 服务）
- 可访问 DeepSeek、阿里云百炼和 Vidu API 的网络

## 单独启动

只启动凑企鹅直播间：

```bash
./启动RingRing.command
```

只启动铃铃实时互动：

```bash
./启动ViduS1.command
```

只启动主播选择入口：

```bash
node portal/server.js
```

## 目录

```text
vtuber/
├── portal/                         # 一级主播选择入口（端口 3000）
├── server/                         # 凑企鹅 FastAPI 后端（端口 8000）
├── vtuber-demo.html                # 凑企鹅直播前端
├── streamers/vidus1/
│   ├── demo/server.js              # Vidu S1 后端（端口 3070）
│   ├── demo/public/                # 模块首页 / 视频通话 / 游戏陪玩 / 一起看
│   ├── demo/config.example.json    # 可提交的配置示例
│   ├── demo/config.local.json      # 本机密钥配置（Git 忽略）
│   └── live/                       # 虚拟人直播前后端（端口 3080，共用上述密钥）
└── 启动全部主播.command
```

## 密钥安全

- RingRing 从项目根目录的 `api key` 或环境变量读取 DeepSeek / DashScope Key。
- 铃铃的互动服务与虚拟人直播共同从 `streamers/vidus1/demo/config.local.json` 或环境变量 `VIDU_API_KEY` 读取同一个 Vidu Key。
- 两个密钥文件均已加入 `.gitignore`，不要将密钥复制到浏览器端代码或提交到 Git。
- Vidu S1 实时会话上线后会消耗积分；只打开选择页或模块首页不会创建会话。

更详细的故障排查见 [启动说明.md](./启动说明.md) 和 [Vidu S1 说明](./streamers/vidus1/demo/README.md)。
