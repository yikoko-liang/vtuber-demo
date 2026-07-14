# ringring · Vidu S1 实时互动数字人 Demo

四个独立子模块，共用一套 Vidu S1 Key：

| 模块 | 页面 | 输入 | 说明 |
| --- | --- | --- | --- |
| 模块一 · 虚拟人直播 | `http://localhost:3080` | 自动/手动弹幕与房间事件 | 数字人直播、翻牌、语音动作回应 |
| 模块二 · 视频通话 | `/call.html` | 电脑摄像头 + 麦克风 | 与数字人面对面实时视频互动 |
| 模块三 · 游戏陪玩 | `/play.html` | 屏幕共享画面 + 麦克风 | 数字人实时"看"你的游戏画面陪玩互动 |
| 模块四 · 一起看 | `/watch.html` | 本地视频画面 + 声音 | 数字人实时看视频并陪伴吐槽 |

角色素材来自上级目录：`ringring.jpg`（形象）、`人设.txt`（人设，已按官方推荐模板整理）、`voice.wav`（音色克隆备用）。

## 快速开始

环境要求：**Node.js ≥ 18，零依赖直接运行**（`node -v` 查看；没有的话去 nodejs.org 安装 LTS 版）

```bash
cd /Users/yikoliang/Desktop/vtuber
./启动ViduS1.command
```

脚本同时启动模块首页/互动服务（3070）与虚拟人直播（3080）。浏览器打开 **http://localhost:3070** 选择模块；也可以从统一入口 **http://localhost:3000** 进入。

## 架构

```
浏览器（call.html / play.html + 阿里云 ARTC Web SDK 7.1.9）
 │  摄像头/屏幕画面 + 麦克风  ⇅  数字人音视频流        （ARTC RTC 频道，走阿里云 GRTN）
 │  REST + SSE（不含任何密钥）
 ▼
本地 Node 服务 server.js（API key 只在这里）
 │  POST /live/v1/lives           创建会话
 │  WSS  /live/ws/live/connect    控制信令：conn_init / NOT_READY 指数退避重试 / 心跳 / 挂断
 │  GET  /live/v1/lives/{id}      账单查询
 ▼
Vidu S1 开放平台（api.vidu.cn / api.vidu.com，启动时自动探测）
```

- **key 不进浏览器**：文档要求 WebSocket 鉴权走 query 参数，容易泄漏 token，所以信令 WebSocket 由服务端托管，浏览器只通过 SSE 收状态。
- **NOT_READY 重试**：video 模式必然出现，服务端按官方建议 2s→4s→8s… 指数退避自动重连。
- **游戏陪玩的实现**：Web 版 ARTC SDK 无自定义视频源接口，demo 在 SDK 采集前替换 `getUserMedia`，把 `getDisplayMedia` 拿到的屏幕轨作为"摄像头"推流，数字人即可实时看到游戏画面；麦克风正常采集。

## 计费提醒（重要）

- 数字人上线（页面显示"已上线"）那一刻开始计费：**3 积分 / 2 秒**，每 6 秒扣一次。
- 单次会话上限 **600 秒**，到时或积分清零会被服务端主动断开。
- 创建会话要求账户至少 45 积分。
- 服务端在进程退出（Ctrl+C）时会尽量帮所有活跃会话发送挂断，避免空烧积分。

## 音色

当前默认系统音色 **Tina（甜甜治愈音）**，与人设"甜甜的治愈音"契合；页面上可切换其他系统音色。

想用 `voice.wav` 克隆 ringring 专属音色（每次 899 积分，**前 10 次免费**）：

1. 把 `voice.wav` 传到任意可公网访问的地址（接口要求 `audio_url` 可被 Vidu 服务器下载，mp3/wav）。
2. 调用本地代理接口：
   ```bash
   curl -X POST http://localhost:3070/api/voice/clone \
     -H 'Content-Type: application/json' \
     -d '{"audio_url":"https://你的公网地址/voice.wav","voice":"ringring01","language":"zh"}'
   ```
3. 返回 `{"voice":"ringring01"}` 后，在页面「自定义音色 ID」填 `ringring01` 再开始通话。
4. `GET http://localhost:3070/api/voices` 可查询已克隆的音色列表。

## 实时字幕（Fun-ASR）

Vidu S1 的控制 WebSocket 不返回识别文字（已核对文档），字幕通过阿里云百炼 **fun-asr-realtime** 实现：

- 通话中自动开启：你的麦克风与数字人的语音分别经本地服务 `/asr` 桥接到 DashScope 实时识别，以气泡展示（你=右侧紫色，ringring=左侧）。
- 配置在 `config.local.json` 的 `dashscopeApiKey` 与 `asr` 字段；识别按音频时长计费（阿里云百炼侧）。
- 若字幕不出现，看调试日志中 `字幕(...)` 行的报错（常见：DashScope key 无效 / 未开通模型）。

## 人设与形象

- 人设 prompt 持久化在 `demo/persona_call.txt`（视频通话）与 `demo/persona_play.txt`（游戏陪玩），直接改文件或在页面"设置→保存为默认"均可，重启不丢。
- 形象图优先使用 `viduS1/ringring_new.png`（全身立绘，利于肢体动作表现），删除该文件则回退 `ringring.jpg`。
- 肢体动作：API 无独立"动作控制"参数；动作由模型按 persona 的"动作习惯"段落 + 通话中的**语音指令**实时生成（可直接对她说"比个心""转个圈"）。

## 会话机制说明

Vidu S1 没有"持久数字人实体"：每次通话 = 一次 live 会话（`POST /live/v1/lives`），形象/人设/音色随请求传入，挂断即销毁、按时长计费。因此没有"保存数字人"的服务端功能；可复用的只有克隆音色 voice ID。本 demo 把所有配置（key、形象图、人设、音色选择）都持久化在本地文件里，重启服务不需要任何重新配置。密钥保存在 Git 忽略的 `config.local.json`，`config.example.json` 只保留无密钥示例。

## 常见问题

- **一直"等待 ringring 上线"**：video 模式 NOT_READY 重试属正常，一般十几秒到一分钟；重试 12 次仍失败会提示重新开始（也可能是积分不足，见启动日志/账单）。
- **HTTP 401/403**：检查 `config.local.json` 的 apiKey；403 常见于换了 key 查旧会话。
- **听不到声音 / 数字人听不到你**：确认浏览器授权了麦克风；页面需保持前台；确认没点静音。
- **屏幕共享选哪种**：推荐"窗口"选游戏窗口；选"整个屏幕"也可以。共享浏览器标签页时请选有画面的标签。
- **端口冲突**：改 `config.local.json` 里的 `port`。
- **接入点**：默认自动探测国内/国际域名；也可把 `config.local.json` 的 `host` 固定为 `api.vidu.cn` 或 `api.vidu.com`。

## 目录结构

```
demo/
├── server.js          # 本地服务：静态页面 + REST 代理 + WS 信令托管 + SSE
├── config.example.json # 无密钥配置示例
├── config.local.json   # 本机 apiKey / host / port（Git 忽略）
├── package.json       # 依赖：ws
└── public/
    ├── index.html     # 首页（模块入口 + 连通状态）
    ├── call.html      # 模块二：视频通话
    ├── play.html      # 模块三：游戏陪玩
    ├── watch.html     # 模块四：一起看
    ├── app.js         # 共享前端逻辑（RTC 入会/推流、SSE、屏幕替换摄像头等）
    └── style.css
```
