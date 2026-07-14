# ringring · Vidu S1 虚拟人直播

这是铃铃首页的「模块一 · 虚拟人直播」，由原 `Desktop/vtuber-vidus1` 项目并入。

## 能力

- DeepSeek 持续生成多类型观众弹幕
- 模拟进房、关注、礼物事件与粉丝身份
- 手动弹幕、语音弹幕和房间事件
- 按身份、礼物和手动优先级进行翻牌调度
- 弹幕积压时自动聚合话题，冷场时主动找话题
- Qwen TTS 语音弹幕触发数字人动作
- Fun-ASR 实时转写数字人的回复
- 下播、关闭页面或停止服务时主动挂断，避免继续计费

## 启动

推荐从项目根目录启动铃铃整套服务：

```bash
cd /Users/yikoliang/Desktop/vtuber
./启动ViduS1.command
```

模块首页：`http://localhost:3070`

虚拟人直播：`http://localhost:3080`

也可以单独运行：

```bash
cd /Users/yikoliang/Desktop/vtuber/streamers/vidus1/live
node server.js
```

## 配置与密钥

- `live/config.json` 只保存端口、模型和调度参数，不包含密钥。
- Vidu Key、DashScope Key 和默认音色读取 `../demo/config.local.json`。
- DeepSeek Key 和 TTS 兜底读取仓库根目录的 `api key`，也可由环境变量提供。
- 所有 Key 只在服务端读取，不会下发浏览器。

可调参数：

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `sendIntervalMs` | 5000 | 向数字人发送消息的最小间隔 |
| `queueMax` | 12 | 待回复池上限 |
| `genIntervalMs` | 2500 | 自动弹幕生成基础间隔 |
| `danmakuProvider` | deepseek | `deepseek` 或 `dashscope` |
| `danmakuModel` | deepseek-v4-pro | 弹幕生成模型 |

## 计费

数字人上线后按 Vidu S1 规则计费，当前页面提示为 3 积分 / 2 秒，单场上限 600 秒。仅打开页面不会创建会话；点击「开始直播」并上线后才开始计费。
