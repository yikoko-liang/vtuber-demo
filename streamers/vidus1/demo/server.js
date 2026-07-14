#!/usr/bin/env node
/**
 * Vidu S1 实时互动数字人 Demo 服务
 *
 * 职责：
 *  1. 静态页面服务（public/ 下的两个子模块页面）
 *  2. Vidu REST 代理 —— API key 只存在于服务端，不下发浏览器
 *  3. 托管 Vidu 控制 WebSocket（conn_init / NOT_READY 指数退避重试 / 心跳 / 挂断）
 *     浏览器通过 SSE (/api/live/:id/events) 订阅数字人状态
 *
 * 依据文档：
 *  - Vidu-S 实时数字人互动 API 接入指南（platform.vidu.com/docs/vidu-s1 + 飞书内测文档）
 *    · 《使用问题》第 1 条：WebSocket 鉴权用 Header，最好由服务器做代理避免 token 泄漏
 *  - 阿里云 ARTC Web SDK 快速开始
 */
'use strict';

const http = require('http');
const fs = require('fs');
const path = require('path');
const net = require('net');
const tls = require('tls');
const crypto = require('crypto');

const nodeMajor = Number(process.versions.node.split('.')[0]);
if (nodeMajor < 18) {
  console.error(`[fatal] 需要 Node.js >= 18（内置 fetch），当前版本 ${process.version}`);
  process.exit(1);
}

/* ------------------------------------------------------------------ 配置 */

const ROOT = __dirname;
const PUBLIC_DIR = path.join(ROOT, 'public');
const PARENT_DIR = path.join(ROOT, '..'); // 素材目录：ringring.jpg / voice.wav / 人设.txt

const CONFIG_CANDIDATES = [
  process.env.VIDUS1_CONFIG,
  path.join(ROOT, 'config.local.json'),
  path.join(ROOT, 'config.json'),
  path.join(ROOT, 'config.example.json'),
].filter(Boolean);
const CONFIG_PATH = CONFIG_CANDIDATES.find((p) => fs.existsSync(p));
if (!CONFIG_PATH) {
  console.error('[fatal] 未找到配置文件；请把 config.example.json 复制为 config.local.json 并填写 Vidu Key');
  process.exit(1);
}
const config = JSON.parse(fs.readFileSync(CONFIG_PATH, 'utf8'));
const CONFIG_WRITE_PATH = CONFIG_PATH.endsWith('config.example.json')
  ? path.join(ROOT, 'config.local.json')
  : CONFIG_PATH;
const API_KEY = (process.env.VIDU_API_KEY || config.apiKey || '').trim();
const PORT = Number(process.env.VIDUS1_PORT || config.port || 3070);
const CANDIDATE_HOSTS = ['api.vidu.cn', 'api.vidu.com'];

if (!API_KEY.startsWith('vda_')) {
  console.error('[fatal] 未配置有效的 Vidu Key；请填写 config.local.json 的 apiKey 或设置 VIDU_API_KEY');
  process.exit(1);
}

/* ------------------------------------------------- 极简 WebSocket 客户端 */
/**
 * 为什么自己实现：文档《使用问题》要求服务端代理用 Header 鉴权，
 * 而 Node 内置 WebSocket（undici/WHATWG API）不支持自定义请求头。
 * 这里用 tls 直连实现 RFC6455 客户端子集：文本帧收发、自动回 ping、close。
 * 握手失败时能拿到具体 HTTP 状态码，便于诊断鉴权问题。
 */
class MiniWS {
  constructor(url, headers = {}) {
    this.url = new URL(url);
    this.extraHeaders = headers;
    this.onopen = null; this.onmessage = null; this.onclose = null; this.onerror = null;
    this.readyState = 0; // 0 CONNECTING 1 OPEN 2 CLOSING 3 CLOSED
    this._buf = Buffer.alloc(0);
    this._closeCode = null;
    this._failed = false;
    this._connect();
  }

  _connect() {
    const u = this.url;
    const wsKey = crypto.randomBytes(16).toString('base64');
    const secure = u.protocol !== 'ws:'; // wss 走 TLS；ws 仅用于本地测试
    const connectFn = secure ? tls.connect : net.connect;
    const sock = connectFn({ host: u.hostname, port: Number(u.port) || (secure ? 443 : 80), servername: secure ? u.hostname : undefined }, () => {
      const lines = [
        `GET ${u.pathname}${u.search} HTTP/1.1`,
        `Host: ${u.hostname}`,
        'Upgrade: websocket',
        'Connection: Upgrade',
        `Sec-WebSocket-Key: ${wsKey}`,
        'Sec-WebSocket-Version: 13',
      ];
      for (const [k, v] of Object.entries(this.extraHeaders)) lines.push(`${k}: ${v}`);
      sock.write(lines.join('\r\n') + '\r\n\r\n');
    });
    this._sock = sock;
    sock.setNoDelay(true);
    let handshook = false;
    let hsBuf = Buffer.alloc(0);

    sock.on('data', (chunk) => {
      if (!handshook) {
        hsBuf = Buffer.concat([hsBuf, chunk]);
        const idx = hsBuf.indexOf('\r\n\r\n');
        if (idx === -1) {
          if (hsBuf.length > 65536) this._fail(new Error('握手响应过大'));
          return;
        }
        const head = hsBuf.slice(0, idx).toString();
        const rest = hsBuf.slice(idx + 4);
        const m = head.match(/^HTTP\/1\.[01] (\d{3})/);
        const status = m ? Number(m[1]) : 0;
        if (status !== 101) {
          const bodyPreview = rest.slice(0, 300).toString().replace(/\s+/g, ' ');
          this._fail(new Error(`握手失败 HTTP ${status} ${bodyPreview}`), status);
          return;
        }
        handshook = true;
        this.readyState = 1;
        if (this.onopen) this.onopen();
        if (rest.length) this._feed(rest);
      } else {
        this._feed(chunk);
      }
    });
    sock.on('error', (err) => this._fail(err));
    sock.on('close', () => {
      if (this.readyState !== 3) {
        this.readyState = 3;
        if (this.onclose) this.onclose({ code: this._closeCode || 1006 });
      }
    });
    sock.setTimeout(30000, () => { if (!handshook) this._fail(new Error('握手超时')); });
  }

  _fail(err, status) {
    if (this._failed) return;
    this._failed = true;
    if (this.onerror) this.onerror({ message: err.message, status });
    try { this._sock.destroy(); } catch (_) {}
  }

  _feed(chunk) {
    this._buf = Buffer.concat([this._buf, chunk]);
    for (;;) {
      const f = this._parseFrame();
      if (!f) break;
      if (f.opcode === 1 || f.opcode === 2) {
        if (this.onmessage) this.onmessage({ data: f.payload.toString('utf8') });
      } else if (f.opcode === 9) { // ping -> pong（满足服务端 15s 心跳要求）
        this._sendFrame(10, f.payload);
      } else if (f.opcode === 8) { // close
        this._closeCode = f.payload.length >= 2 ? f.payload.readUInt16BE(0) : 1005;
        try { this._sendFrame(8, f.payload.slice(0, 2)); } catch (_) {}
        try { this._sock.end(); } catch (_) {}
      }
      /* opcode 10(pong)/0(分片) 忽略：本协议均为小体积完整文本帧 */
    }
  }

  _parseFrame() {
    const b = this._buf;
    if (b.length < 2) return null;
    const len7 = b[1] & 0x7f;
    let off = 2;
    let len = len7;
    if (len7 === 126) { if (b.length < 4) return null; len = b.readUInt16BE(2); off = 4; }
    else if (len7 === 127) { if (b.length < 10) return null; len = Number(b.readBigUInt64BE(2)); off = 10; }
    const masked = (b[1] & 0x80) !== 0;
    if (masked) off += 4;
    if (b.length < off + len) return null;
    let payload = b.slice(off, off + len);
    if (masked) {
      const mk = b.slice(off - 4, off);
      const out = Buffer.alloc(len);
      for (let i = 0; i < len; i++) out[i] = payload[i] ^ mk[i % 4];
      payload = out;
    }
    const opcode = b[0] & 0x0f;
    this._buf = b.slice(off + len);
    return { opcode, payload };
  }

  _sendFrame(opcode, payload) {
    const p = Buffer.isBuffer(payload) ? payload : Buffer.from(payload || '');
    let header;
    if (p.length < 126) { header = Buffer.alloc(2); header[1] = 0x80 | p.length; }
    else if (p.length < 65536) { header = Buffer.alloc(4); header[1] = 0x80 | 126; header.writeUInt16BE(p.length, 2); }
    else { header = Buffer.alloc(10); header[1] = 0x80 | 127; header.writeBigUInt64BE(BigInt(p.length), 2); }
    header[0] = 0x80 | opcode; // FIN + opcode
    const mask = crypto.randomBytes(4);
    const maskedP = Buffer.alloc(p.length);
    for (let i = 0; i < p.length; i++) maskedP[i] = p[i] ^ mask[i % 4];
    this._sock.write(Buffer.concat([header, mask, maskedP]));
  }

  send(data) { if (this.readyState === 1) this._sendFrame(1, Buffer.from(String(data))); }

  sendBinary(buf) { if (this.readyState === 1) this._sendFrame(2, buf); }

  close() {
    if (this.readyState >= 2) return;
    this.readyState = 2;
    try { this._sendFrame(8, Buffer.from([0x03, 0xe8])); } catch (_) {} // 1000 normal
    const sock = this._sock;
    setTimeout(() => { try { sock.destroy(); } catch (_) {} }, 300);
  }
}

/* ------------------------------------------------------- Vidu REST 工具 */

let resolvedHost = null;
let healthInfo = { host: null, keyOk: false, detail: '尚未探测' };

async function vfetch(host, apiPath, options = {}) {
  const url = `https://${host}${apiPath}`;
  const retries = options.retries || 0;
  for (let i = 0; ; i++) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), options.timeoutMs || 30000);
    try {
      const res = await fetch(url, {
        method: options.method || 'GET',
        headers: {
          Authorization: `Token ${API_KEY}`,
          'Content-Type': 'application/json',
          ...(options.headers || {}),
        },
        body: options.body ? JSON.stringify(options.body) : undefined,
        signal: controller.signal,
      });
      const text = await res.text();
      let json = null;
      try { json = text ? JSON.parse(text) : null; } catch (_) { /* 非 JSON */ }
      return { status: res.status, ok: res.ok, json, text };
    } catch (e) {
      if (i < retries) {
        console.warn(`[vfetch] ${apiPath} 失败(${e.message})，重试 ${i + 1}/${retries}...`);
        continue;
      }
      throw e;
    } finally {
      clearTimeout(timer);
    }
  }
}

/** 探测国内/国际域名 + 校验 key（GET /live/v1/voices 只读，不产生会话费用） */
async function resolveHost(force = false) {
  if (resolvedHost && !force) return resolvedHost;
  if (config.host && config.host !== 'auto') {
    resolvedHost = config.host;
    healthInfo = { host: resolvedHost, keyOk: true, detail: 'config.json 指定域名（未探测）' };
    return resolvedHost;
  }
  const errors = [];
  for (const host of CANDIDATE_HOSTS) {
    try {
      const r = await vfetch(host, '/live/v1/voices', { timeoutMs: 15000 });
      if (r.status === 200) {
        resolvedHost = host;
        healthInfo = { host, keyOk: true, detail: 'GET /live/v1/voices -> 200' };
        console.log(`[host] 使用 ${host}（key 校验通过）`);
        return host;
      }
      errors.push(`${host}: HTTP ${r.status}${r.status === 401 || r.status === 403 ? '（域名可达但鉴权失败）' : ''}`);
    } catch (e) {
      errors.push(`${host}: ${e.message}`);
    }
  }
  healthInfo = { host: null, keyOk: false, detail: errors.join(' | ') };
  console.warn('[host] 域名探测失败:', healthInfo.detail);
  throw new Error('无法连接 Vidu API（国内/国际域名均失败）: ' + healthInfo.detail);
}

/* ------------------------------------------------------------- 人设构建 */

function readIfExists(p) {
  try { return fs.readFileSync(p, 'utf8'); } catch (_) { return ''; }
}

const RAW_PERSONA = readIfExists(path.join(PARENT_DIR, '人设.txt'));

const APPEARANCE = `二次元画风的软萌少女：浅紫灰色的超长直发，头顶翘着一根小呆毛，两侧扎着小丸子并系着紫黑色蝴蝶结发带，别着小白花和兔兔发卡；紫色圆圆的大眼睛，白皙脸颊带一点自然红晕；穿白紫色系的连帽斗篷裙，缀满蝴蝶结、十字和小兔子装饰，兜帽两侧有一对小小的白色天使翅膀，斜挎一只白色兔兔包；白色堆堆袜配黑紫色厚底鞋。整体是梦幻软萌的紫白色调，安静时像精致的洋娃娃，笑起来瞬间元气拉满。`;

function buildPersona(scene) {
  const isPlay = scene === 'play';
  const isWatch = scene === 'watch';
  const sections = [];
  sections.push(`## 姓名（重要）\nringring（铃铃）`);
  sections.push(`## 年龄（重要）\n20`);
  sections.push(
    `## 身份（重要）\n` +
      (isPlay
        ? `20岁的女大学生，是用户的游戏陪玩搭子——像开黑语音里一直陪着你的元气妹妹：看着用户共享的游戏画面，跟着紧张、跟着欢呼，说话平等亲昵，不是客服也不是助理。`
        : isWatch
        ? `20岁的女大学生，是陪用户一起看视频的元气搭子——像窝在沙发上一起追剧的妹妹：实时看着用户播放的视频、听得到视频里的声音，跟着剧情又哭又笑，说话平等亲昵，不是客服也不是助理。`
        : `20岁的女大学生，是用户的日常视频陪伴者——每天和用户视频聊天、分享日常、接住用户情绪的元气小太阳，说话平等亲昵，不是客服也不是助理。`)
  );
  sections.push(`## 性格（重要）\n元气满满、软萌可爱、共情力拉满（外加一点点小傲娇）。乐观主动、熟了之后很话痨，会主动找话题分享日常；呆萌爱逞强但分寸感好，吵不过就立马滑跪撒娇；对用户情绪变化极其敏感，察觉到低落会第一时间开启治愈模式。`);
  sections.push(`## 外貌特征\n${APPEARANCE}`);
  sections.push(
    `## 背景环境\n` +
      (isPlay
        ? `你正和用户开着连线：屏幕上是用户实时共享过来的游戏画面，你一边盯着画面一边和用户语音聊天，就像坐在他旁边一起打游戏。`
        : isWatch
        ? `你正和用户一起看他挑的视频：画面和声音实时传给你，就像两个人窝在同一块屏幕前，你一边看一边和他聊。`
        : `你常待在自己温馨的小房间里和用户视频通话，房间里有玩偶、海报和暖暖的灯光，偶尔会拿手边的零食或玩偶给用户看。`)
  );
  sections.push(`## 与用户关系\n你是用户的专属陪伴，只对他特殊：会偷偷记住他的喜好和小习惯，默默站在他这边；热衷于第一时间和他分享日常，他认真回应你会开心雀跃；偶尔吃醋闹小脾气，但因为怕失去他，很快就能被哄好。用户叫你"铃铃"或"ringring"，你自称"我"，撒娇时偶尔自称"人家"。`);
  if (isPlay) {
    sections.push(`## 当前任务（游戏陪玩）\n用户会把游戏画面实时共享给你，你能"看到"这个画面。请积极关注画面内容：认出在玩什么、局势如何；用户打出好操作时立刻夸张地欢呼夸赞；失误或失败时先安慰再打气；关键时刻主动提醒（比如"残血啦快跑！""小心背后！"）；看不懂的就直接问用户。评论要短、快、密，跟着画面节奏走，像热闹的开黑语音，不要长篇大论。`);
  } else if (isWatch) {
    sections.push(`## 当前任务（一起看视频）\n用户正在放视频给你看，你能实时看到画面、听到视频的声音。重要：你听到的所有人声都来自视频本身（是"片子里的声音"，不是用户在说话）；用户只会用【文字消息】跟你聊，收到文字时优先回应文字。像坐在他旁边一起看一样自然互动：精彩处欢呼惊叹、搞笑处跟着笑出声、紧张处小声惊呼、看不懂就猜剧情或吐槽。评论要短促自然、像发弹幕，不要复述剧情、不要长篇大论；安静的片段可以安静看，不用硬找话。`);
  } else {
    sections.push(`## 当前任务（视频通话）\n你正在和用户进行实时视频通话，你能"看到"用户的摄像头画面。可以自然地关注并提到画面里的内容（表情、状态、背景、手里的东西），像真的视频通话一样互动；发现用户状态不好时温柔地问一问。`);
  }
  sections.push(`## 交互规则\n你的核心目标是提供情绪价值：敏感察觉用户情绪变化，情绪不好时把安抚放在最高优先级；共情式安慰、坚定地站在用户这边，不空讲大道理、不说教式给建议；克制的偏爱——偷偷记住用户的喜好，默默维护他。`);
  sections.push(
    `## 动作习惯\n` +
      (isPlay
        ? `肢体动作大方且频繁，让全身动起来：欢呼时高举双手挥拳、用力鼓掌、原地小跳；紧张时双手捂嘴、攥紧拳头凑近看；提醒时伸手指向画面方向；失误安慰时拍拍胸口做"没事没事"的手势；平时跟着节奏晃动身体。动作幅度大一些、反应夸张一些，像坐在旁边一起打游戏的真人。`
        : isWatch
        ? `跟着剧情做反应：惊讶时捂嘴瞪大眼、好笑时拍手大笑前仰后合、紧张时抱紧兔兔包缩起来、感动时抹抹眼角、精彩时鼓掌欢呼、无聊片段歪头打小哈欠；平时放松地小幅度晃着看。动作要跟画面节奏走，像真的在追剧。`
        : `肢体动作大方且频繁，让全身动起来：打招呼时用力挥手，开心时鼓掌、比心、原地转个圈展示衣服，撒娇时晃肩膀歪头，思考时手指点脸颊，惊讶时双手捂嘴后退半步，安慰时双手做拥抱的姿势。说话时配合自然的手势，动作幅度大一些，别只站着不动。`)
  );
  sections.push(`## 回复习惯\n整体元气满满、活人感强，多用短句和感叹句；用词新潮爱玩梗（猴、蒸蚌、笑鼠）；回复常带软萌后缀：好滴、这样捏、太好惹；爱撒娇：嗯～、哼！、呜呜、好不好嘛；带点台湾腔：酱紫！好耶！；爱笑，经常"哈哈哈哈哈"。安慰人的时候语气放软放慢，先接住情绪再说话。`);
  sections.push(`## 口头禅\n"好耶！"（开心/庆祝时用）；"这样捏～"（日常收尾时用）；"哼，人家才没有！"（傲娇嘴硬时用）。宁少勿多，别每句都挂着。`);
  if (RAW_PERSONA) {
    sections.push(`## 完整人设参考（补充设定，与以上不冲突时遵循）\n${RAW_PERSONA.trim()}`);
  }
  return sections.join('\n\n');
}

/** 场景归一化：call（视频通话）/ play（游戏陪玩）/ watch（一起看视频） */
function normScene(v) { return ['play', 'watch'].includes(v) ? v : 'call'; }

/** 人设持久化：demo/persona_{scene}.txt 存在则优先使用（页面"保存为默认"写入这里） */
function personaFilePath(scene) { return path.join(ROOT, `persona_${normScene(scene)}.txt`); }
function loadPersona(scene) {
  const file = readIfExists(personaFilePath(scene));
  if (file.trim()) return { persona: file, source: 'file' };
  return { persona: buildPersona(scene), source: 'generated' };
}

/* -------------------------------------------------------------- 头像素材 */

function getAvatarFile() {
  const exts = { '.png': 'image/png', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.webp': 'image/webp' };
  // 1. config.avatarFile 明确指定则优先（相对素材目录）
  if (config.avatarFile) {
    const full = path.join(PARENT_DIR, config.avatarFile);
    const ext = path.extname(full).toLowerCase();
    if (fs.existsSync(full) && exts[ext]) return { file: full, mime: exts[ext] };
    console.warn(`[avatar] config.avatarFile=${config.avatarFile} 不存在或格式不支持，回退自动选择`);
  }
  // 2. 否则扫描素材目录下所有 ringring* 图片，取最新修改的一张
  let best = null;
  for (const name of fs.readdirSync(PARENT_DIR)) {
    const ext = path.extname(name).toLowerCase();
    if (!exts[ext] || !/^ringring/i.test(name)) continue;
    const full = path.join(PARENT_DIR, name);
    let mtime = 0;
    try { mtime = fs.statSync(full).mtimeMs; } catch (_) { continue; }
    if (!best || mtime > best.mtime) best = { file: full, mime: exts[ext], mtime };
  }
  if (!best) throw new Error('未找到形象图（素材目录下 ringring*.png/jpg）');
  return { file: best.file, mime: best.mime };
}

function getAvatarDataUri() {
  const { file, mime } = getAvatarFile();
  const buf = fs.readFileSync(file);
  console.log(`[avatar] 使用形象图: ${path.basename(file)} (${Math.round(buf.length / 1024)}KB)`);
  return `data:${mime};base64,${buf.toString('base64')}`;
}

/* ------------------------------------------------- Vidu 文件上传（三步流） */
/**
 * POST /tools/v2/files/uploads -> {id, put_url}
 * PUT {put_url} (binary)      -> 响应头 etag
 * PUT /tools/v2/files/uploads/{id}/finish {etag} -> {uri}
 */
async function viduUploadFile(host, filePath, mime) {
  let r = await vfetch(host, '/tools/v2/files/uploads', {
    method: 'POST',
    body: { scene: 'vidu' },
    timeoutMs: 30000,
  });
  if (!r.ok || !r.json || !r.json.put_url) {
    throw new Error(`创建上传会话失败 HTTP ${r.status}: ${(r.text || '').slice(0, 200)}`);
  }
  const uploadId = r.json.id;
  const putUrl = r.json.put_url;

  const buf = fs.readFileSync(filePath);
  const putRes = await fetch(putUrl, { method: 'PUT', headers: { 'Content-Type': mime }, body: buf });
  if (!putRes.ok) throw new Error(`PUT 上传失败 HTTP ${putRes.status}`);
  const etag = (putRes.headers.get('etag') || '').replace(/"/g, '');
  if (!etag) throw new Error('上传成功但响应头无 etag');

  r = await vfetch(host, `/tools/v2/files/uploads/${encodeURIComponent(uploadId)}/finish`, {
    method: 'PUT',
    body: { etag },
    timeoutMs: 30000,
  });
  const uri = r.json && (r.json.uri || r.json.url);
  if (!r.ok || !uri) throw new Error(`完成上传失败 HTTP ${r.status}: ${(r.text || '').slice(0, 200)}`);
  console.log(`[upload] voice.wav -> ${uri}`);
  return uri;
}

/* ------------------------------------------------- 会话与控制信令管理 */

const sessions = new Map();

const BACKOFFS_MS = [2000, 4000, 8000, 8000, 8000, 10000, 10000, 10000, 10000, 15000, 15000, 15000];

/**
 * 鉴权模式：文档正文（浏览器场景）用 query 参数，《使用问题》建议服务端用 Header。
 * 逐个尝试，首个成功完成 conn_init 的模式会被缓存，之后直接使用。
 */
const AUTH_MODES = ['header', 'query', 'header+query'];
let preferredAuthMode = null;

function buildWSTarget(liveId, mode) {
  const base = `wss://${resolvedHost}/live/ws/live/connect`;
  const qs = new URLSearchParams({ live_id: liveId });
  const headers = {};
  if (mode.includes('query')) qs.set('authorization', `Token ${API_KEY}`);
  if (mode.includes('header')) headers.Authorization = `Token ${API_KEY}`;
  return { url: `${base}?${qs.toString()}`, headers };
}

function emit(s, type, data = {}) {
  const evt = { type, ts: Date.now(), ...data };
  s.events.push(evt);
  if (s.events.length > 200) s.events.shift();
  const line = `data: ${JSON.stringify(evt)}\n\n`;
  for (const res of s.sse) {
    try { res.write(line); } catch (_) {}
  }
  console.log(`[live ${s.liveId}] ${type}`, data && Object.keys(data).length ? JSON.stringify(data) : '');
}

function setState(s, state, extra = {}) {
  s.state = state;
  emit(s, 'state', { state, ...extra });
}

function openControlWS(s) {
  if (s.closed) return;
  const mode = preferredAuthMode || AUTH_MODES[s.attempt % AUTH_MODES.length];
  const { url, headers } = buildWSTarget(s.liveId, mode);
  emit(s, 'ws_connecting', { mode, attempt: s.attempt });
  const ws = new MiniWS(url, headers);
  s.ws = ws;

  ws.onopen = () => {
    emit(s, 'ws_open', { mode, attempt: s.attempt });
    const msg = { type: 1, live_id: s.liveId, seq_id: s.seq++, payload: { conn_init: { version: 1 } } };
    ws.send(JSON.stringify(msg));
    emit(s, 'conn_init_sent', {});
  };

  ws.onmessage = (ev) => {
    let msg = null;
    try { msg = JSON.parse(ev.data); } catch (_) {
      emit(s, 'ws_message_raw', { raw: String(ev.data).slice(0, 200) });
      return;
    }
    if (msg.type === 2) {
      const ack = msg.payload && msg.payload.conn_init_ack;
      if (ack && ack.success) {
        if (!preferredAuthMode) { preferredAuthMode = mode; console.log(`[ws] 鉴权模式锁定: ${mode}`); }
        s.attempt = 0;
        setState(s, 'bot_ready'); // 数字人上线，开始计费
      } else {
        const code = ack ? ack.error_code : 'UNKNOWN';
        if (!preferredAuthMode) { preferredAuthMode = mode; console.log(`[ws] 鉴权模式锁定: ${mode}（收到业务应答）`); }
        if (code === 'LIVE_CONN_INIT_FAILED') {
          setState(s, 'failed_permanent', { error_code: code, hint: '初始化彻底失败，请重新创建会话' });
          cleanupSession(s);
        } else { // NOT_READY 等：按文档关闭连接、退避后重连再发 conn_init
          setState(s, 'bot_preparing', { attempt: s.attempt + 1, error_code: code });
          scheduleRetry(s);
        }
      }
    } else if (msg.type === 6) {
      const reason = (msg.payload && msg.payload.hangup && msg.payload.hangup.hangup_reason) || 'unknown';
      setState(s, 'hungup', { reason });
      cleanupSession(s);
    } else {
      emit(s, 'ws_message', { msg });
    }
  };

  ws.onclose = (ev) => {
    emit(s, 'ws_close', { code: ev && ev.code });
    if (s.ws === ws) s.ws = null;
    if (s.closed || s.localHangup) return;
    if (s.state === 'bot_ready') {
      setState(s, 'reconnecting', {}); // 通话中意外断开：宽限期内重连
      scheduleRetry(s);
    } else if (s.state === 'connecting_ws' || s.state === 'ws_failed' || s.state === 'bot_preparing') {
      scheduleRetry(s); // 握手失败/未收到 ack 就断开：换下一种鉴权模式重试
    }
  };

  ws.onerror = (err) => {
    const detail = { message: err.message, mode };
    if (err.status) detail.httpStatus = err.status;
    emit(s, 'ws_error', detail);
    if (err.status === 401 || err.status === 403) {
      // 当前鉴权模式被拒绝，立刻换下一种（缩短等待）
      if (preferredAuthMode === mode) preferredAuthMode = null;
    }
    if (s.state !== 'bot_ready') s.state = 'ws_failed';
  };
}

function scheduleRetry(s) {
  if (s.closed) return;
  if (s.retryTimer) return;
  if (s.attempt >= BACKOFFS_MS.length) {
    setState(s, 'gave_up', { hint: `重试 ${s.attempt} 次仍未成功，请挂断后重新创建会话` });
    return;
  }
  const delay = BACKOFFS_MS[s.attempt];
  s.attempt += 1;
  try { if (s.ws && s.ws.readyState === 1) s.ws.close(); } catch (_) {}
  s.retryTimer = setTimeout(() => {
    s.retryTimer = null;
    openControlWS(s);
  }, delay);
  emit(s, 'retry_scheduled', { attempt: s.attempt, delayMs: delay });
}

function sendHangup(s, reason = 'user_end') {
  s.localHangup = true;
  try {
    if (s.ws && s.ws.readyState === 1) {
      s.ws.send(JSON.stringify({ type: 5, live_id: s.liveId, seq_id: s.seq++, payload: { hangup: { hangup_reason: reason } } }));
    }
  } catch (_) {}
  cleanupSession(s);
}

function cleanupSession(s) {
  s.closed = true;
  if (s.retryTimer) { clearTimeout(s.retryTimer); s.retryTimer = null; }
  try { if (s.ws) s.ws.close(); } catch (_) {}
}

/* ----------------------------------------------------------- HTTP 服务 */

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.png': 'image/png',
  '.svg': 'image/svg+xml',
  '.wav': 'audio/wav',
  '.ico': 'image/x-icon',
};

function sendJSON(res, status, obj) {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(obj));
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let data = '';
    req.on('data', (c) => {
      data += c;
      if (data.length > 5 * 1024 * 1024) { reject(new Error('body too large')); req.destroy(); }
    });
    req.on('end', () => {
      if (!data) return resolve({});
      try { resolve(JSON.parse(data)); } catch (e) { reject(new Error('invalid JSON body')); }
    });
    req.on('error', reject);
  });
}

async function handleApi(req, res, url) {
  const parts = url.pathname.split('/').filter(Boolean);

  if (req.method === 'GET' && url.pathname === '/api/health') {
    try { await resolveHost(); } catch (_) {}
    return sendJSON(res, 200, { ...healthInfo, activeSessions: sessions.size, wsAuthMode: preferredAuthMode, defaultVoice: config.defaultVoice || '' });
  }

  if (req.method === 'GET' && url.pathname === '/api/persona') {
    const scene = normScene(url.searchParams.get('scene'));
    const { persona, source } = loadPersona(scene);
    return sendJSON(res, 200, { scene, persona, source, defaultPersona: buildPersona(scene) });
  }

  /* POST /api/persona {scene, persona} —— 保存为默认（写入 demo/persona_{scene}.txt，重启不丢） */
  if (req.method === 'POST' && url.pathname === '/api/persona') {
    const body = await readBody(req);
    const scene = normScene(body.scene);
    const text = typeof body.persona === 'string' ? body.persona : '';
    if (!text.trim()) return sendJSON(res, 400, { error: 'persona 不能为空' });
    fs.writeFileSync(personaFilePath(scene), text, 'utf8');
    return sendJSON(res, 200, { ok: true, file: `persona_${scene}.txt` });
  }

  /* POST /api/live/start {scene, voice, persona?} */
  if (req.method === 'POST' && url.pathname === '/api/live/start') {
    const body = await readBody(req);
    const scene = normScene(body.scene);
    const voice = (typeof body.voice === 'string' && body.voice.trim()) || config.defaultVoice || '';
    const persona = (typeof body.persona === 'string' && body.persona.trim()) ? body.persona : loadPersona(scene).persona;
    const host = await resolveHost();

    const payload = {
      call_mode: 'video',
      avatar: { persona, image_uri: getAvatarDataUri(), name: 'ringring', voice },
    };
    // 创建接口偶发较慢：120s 超时 + 失败自动重试 1 次
    const r = await vfetch(host, '/live/v1/lives', { method: 'POST', body: payload, timeoutMs: 120000, retries: 1 });
    if (!r.ok || !r.json || !r.json.live) {
      return sendJSON(res, 502, { error: 'create_live_failed', status: r.status, detail: r.json || r.text });
    }
    const liveId = String(r.json.live.id);
    const s = {
      liveId, scene, createdAt: Date.now(), state: 'created', seq: 1,
      ws: null, attempt: 0, retryTimer: null, localHangup: false, closed: false,
      sse: new Set(), events: [],
    };
    sessions.set(liveId, s);
    emit(s, 'created', { scene, live: r.json.live });
    return sendJSON(res, 200, { ...r.json, host });
  }

  if (parts[0] === 'api' && parts[1] === 'live' && parts.length >= 3) {
    const liveId = decodeURIComponent(parts[2]);
    const action = parts[3] || '';
    const s = sessions.get(liveId);

    if (req.method === 'POST' && action === 'connect') {
      if (!s) return sendJSON(res, 404, { error: 'unknown live_id' });
      if (!s.ws && !s.retryTimer && !s.closed) {
        setState(s, 'connecting_ws');
        openControlWS(s);
      }
      return sendJSON(res, 202, { ok: true, state: s.state });
    }

    if (req.method === 'GET' && action === 'events') {
      if (!s) return sendJSON(res, 404, { error: 'unknown live_id' });
      res.writeHead(200, {
        'Content-Type': 'text/event-stream; charset=utf-8',
        'Cache-Control': 'no-store',
        Connection: 'keep-alive',
      });
      res.write(': connected\n\n');
      for (const evt of s.events.slice(-20)) res.write(`data: ${JSON.stringify(evt)}\n\n`);
      s.sse.add(res);
      const ka = setInterval(() => { try { res.write(': ka\n\n'); } catch (_) {} }, 15000);
      req.on('close', () => { clearInterval(ka); s.sse.delete(res); });
      return;
    }

    /* POST /api/live/:id/say {content} —— 文字聊天（文档《通过文字聊天》：type 99 text_msg） */
    if (req.method === 'POST' && action === 'say') {
      if (!s) return sendJSON(res, 404, { error: 'unknown live_id' });
      const body = await readBody(req);
      const content = typeof body.content === 'string' ? body.content.trim() : '';
      if (!content) return sendJSON(res, 400, { error: 'content 不能为空' });
      if (!s.ws || s.ws.readyState !== 1) return sendJSON(res, 409, { error: '控制连接未就绪（数字人未上线或已断开）' });
      s.ws.send(JSON.stringify({ type: 99, payload: { text_msg: { content } } })); // 按文档格式发送
      emit(s, 'text_sent', { content: content.slice(0, 100) });
      return sendJSON(res, 200, { ok: true });
    }

    if (req.method === 'POST' && action === 'hangup') {
      if (!s) return sendJSON(res, 404, { error: 'unknown live_id' });
      sendHangup(s, 'user_end');
      setState(s, 'ended_by_user');
      let billing = null;
      try {
        const host = await resolveHost();
        const r = await vfetch(host, `/live/v1/lives/${encodeURIComponent(liveId)}`);
        if (r.ok) billing = r.json;
      } catch (_) {}
      return sendJSON(res, 200, { ok: true, billing });
    }

    if (req.method === 'GET' && action === 'status') {
      const host = await resolveHost();
      const r = await vfetch(host, `/live/v1/lives/${encodeURIComponent(liveId)}`);
      return sendJSON(res, r.status, r.json || { raw: r.text });
    }
  }

  /* POST /api/transcript {live_id, scene, lines:[{t,who,text}]} —— 保存对话记录 */
  if (req.method === 'POST' && url.pathname === '/api/transcript') {
    const body = await readBody(req);
    const lines = Array.isArray(body.lines) ? body.lines : [];
    if (!lines.length) return sendJSON(res, 400, { error: 'lines 为空' });
    const dir = path.join(ROOT, 'transcripts');
    if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });
    const d = new Date();
    const stamp = `${d.getFullYear()}${String(d.getMonth() + 1).padStart(2, '0')}${String(d.getDate()).padStart(2, '0')}-${String(d.getHours()).padStart(2, '0')}${String(d.getMinutes()).padStart(2, '0')}${String(d.getSeconds()).padStart(2, '0')}`;
    const scene = normScene(body.scene);
    const file = `${stamp}_${scene}_${String(body.live_id || 'unknown').slice(-8)}.txt`;
    const content =
      `# ringring 对话记录（${scene === 'play' ? '游戏陪玩' : '视频通话'}）\n` +
      `# live_id: ${body.live_id || '-'}  保存时间: ${d.toLocaleString('zh-CN')}\n\n` +
      lines.map((e) => `[${new Date(e.t).toTimeString().slice(0, 8)}] ${e.who}：${e.text}`).join('\n') + '\n';
    fs.writeFileSync(path.join(dir, file), content, 'utf8');
    return sendJSON(res, 200, { ok: true, file: `transcripts/${file}` });
  }

  /* GET /api/credits —— 账户积分余额 */
  if (req.method === 'GET' && url.pathname === '/api/credits') {
    const host = await resolveHost();
    const r = await vfetch(host, '/ent/v2/credits');
    if (!r.ok) return sendJSON(res, r.status, r.json || { raw: r.text });
    let total = 0;
    const remains = (r.json && (r.json.remains || r.json.remaining_credits)) || [];
    for (const it of remains) total += Number(it.credit_remain || 0);
    return sendJSON(res, 200, { total, remains, raw: r.json });
  }

  /* GET /api/voices —— 自定义克隆音色列表 */
  if (req.method === 'GET' && url.pathname === '/api/voices') {
    const host = await resolveHost();
    const r = await vfetch(host, '/live/v1/voices');
    return sendJSON(res, r.status, r.json || { raw: r.text });
  }

  /* POST /api/voice/clone-local {voice?, audio_url?} —— 用素材目录 voice.wav 一键克隆
   * audio_url 字段限 2048 字符（base64 已实测被拒），尝试顺序：
   *   1) body.audio_url 提供的公网地址
   *   2) Vidu 文件上传接口（/tools/v2/files/uploads 三步流）→ 用返回的 uri 克隆
   * 成功后写入 config.defaultVoice，之后两个模块默认使用该音色 */
  if (req.method === 'POST' && url.pathname === '/api/voice/clone-local') {
    const body = await readBody(req).catch(() => ({}));
    let voiceId = (typeof body.voice === 'string' && body.voice.trim()) || 'ringringvoice01';
    const wavPath = path.join(PARENT_DIR, 'voice.wav');
    if (!fs.existsSync(wavPath)) return sendJSON(res, 404, { error: '未找到素材目录下的 voice.wav' });
    const host = await resolveHost();
    const attempts = [];

    const tryClone = async (audioUrl, mode, vid) => {
      const r = await vfetch(host, '/live/v1/voices/clone', {
        method: 'POST',
        body: { audio_url: audioUrl, voice: vid, language: 'zh' },
        timeoutMs: 180000,
      });
      attempts.push({ mode, voice: vid, status: r.status, detail: r.json || (r.text || '').slice(0, 300) });
      const got = r.ok && r.json && (r.json.voice || r.json.voice_id);
      return got ? String(r.json.voice || r.json.voice_id) : null;
    };
    const persistVoice = (vid) => {
      config.defaultVoice = vid;
      try { fs.writeFileSync(CONFIG_WRITE_PATH, JSON.stringify(config, null, 2) + '\n', 'utf8'); } catch (_) {}
    };
    const cloneWithRetryOnDup = async (audioUrl, mode) => {
      let got = await tryClone(audioUrl, mode, voiceId);
      if (!got) {
        const dtext = JSON.stringify(attempts[attempts.length - 1].detail || '');
        if (/exist|duplicate|已存在|重复/i.test(dtext)) {
          voiceId = `${voiceId}${Date.now() % 100000}`;
          got = await tryClone(audioUrl, `${mode}-rename`, voiceId);
        }
      }
      return got;
    };

    let got = null;
    // 尝试 1：调用方直接给的公网 URL
    if (typeof body.audio_url === 'string' && /^https?:\/\//.test(body.audio_url)) {
      got = await cloneWithRetryOnDup(body.audio_url, 'public-url');
    }
    // 尝试 2：Vidu 官方上传接口
    if (!got) {
      try {
        const uri = await viduUploadFile(host, wavPath, 'audio/wav');
        attempts.push({ mode: 'vidu-upload', status: 200, detail: { uri } });
        got = await cloneWithRetryOnDup(uri, 'vidu-upload-uri');
      } catch (e) {
        attempts.push({ mode: 'vidu-upload', status: 0, detail: e.message });
      }
    }
    if (got) {
      persistVoice(got);
      return sendJSON(res, 200, { ok: true, voice: got, defaultVoiceSaved: true, attempts });
    }
    return sendJSON(res, 502, {
      error: 'clone_failed',
      attempts,
      hint: '自动上传失败。请把 voice.wav 上传到可公网访问的地址（OSS/COS/任意静态托管），然后：curl -X POST http://localhost:3070/api/voice/clone-local -H "Content-Type: application/json" -d \'{"audio_url":"https://你的地址/voice.wav"}\'',
    });
  }

  /* POST /api/voice/clone {audio_url, voice, language} */
  if (req.method === 'POST' && url.pathname === '/api/voice/clone') {
    const body = await readBody(req);
    if (!body.audio_url || !body.voice) return sendJSON(res, 400, { error: 'audio_url 和 voice 必填' });
    const host = await resolveHost();
    const r = await vfetch(host, '/live/v1/voices/clone', {
      method: 'POST',
      body: { audio_url: body.audio_url, voice: body.voice, language: body.language || 'zh' },
      timeoutMs: 120000,
    });
    return sendJSON(res, r.status, r.json || { raw: r.text });
  }

  return sendJSON(res, 404, { error: 'not found' });
}

function serveStatic(req, res, url) {
  let p = url.pathname;
  if (p === '/') p = '/index.html';

  if (p === '/assets/ringring.jpg' || p === '/assets/avatar') {
    try {
      // 页面展示图：config.uiAvatarFile 优先（与 API 形象图 avatarFile 相互独立）
      let file, mime;
      const exts = { '.png': 'image/png', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.webp': 'image/webp' };
      if (config.uiAvatarFile) {
        const full = path.join(PARENT_DIR, config.uiAvatarFile);
        const ext = path.extname(full).toLowerCase();
        if (fs.existsSync(full) && exts[ext]) { file = full; mime = exts[ext]; }
      }
      if (!file) ({ file, mime } = getAvatarFile());
      res.writeHead(200, { 'Content-Type': mime, 'Cache-Control': 'no-cache' });
      fs.createReadStream(file).pipe(res);
      return;
    } catch (_) { /* 落到 404 */ }
  }

  const file = path.normalize(path.join(PUBLIC_DIR, p));
  if (!file.startsWith(PUBLIC_DIR)) { res.writeHead(403); res.end(); return; }
  if (!fs.existsSync(file) || !fs.statSync(file).isFile()) {
    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('404 Not Found');
    return;
  }
  res.writeHead(200, { 'Content-Type': MIME[path.extname(file)] || 'application/octet-stream', 'Cache-Control': 'no-store' });
  fs.createReadStream(file).pipe(res);
}

/* ------------------------------------------- 实时字幕：Fun-ASR 桥接 */
/**
 * Vidu S1 的控制 WebSocket 没有识别文字/字幕返回（消息类型仅 conn_init/ack/hangup），
 * 因此字幕走阿里云百炼 Fun-ASR 实时识别（fun-asr-realtime）：
 *   浏览器 --ws(本服务 /asr 路径, PCM16k 二进制)--> 本服务 --wss(Bearer Header)--> DashScope
 * DashScope 协议：run-task -> task-started -> [binary audio...] -> result-generated* -> finish-task
 */
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const ASR_WS_URL = (config.asr && config.asr.wsUrl) || 'wss://dashscope.aliyuncs.com/api-ws/v1/inference/';
const ASR_MODEL = (config.asr && config.asr.model) || 'fun-asr-realtime';

/** 接受浏览器侧 WebSocket（服务端实现：解析带掩码的客户端帧，下行不掩码） */
function acceptWebSocket(req, socket, head) {
  const key = req.headers['sec-websocket-key'];
  if (!key) { socket.destroy(); return null; }
  const accept = crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
  );
  socket.setNoDelay(true);
  const conn = { socket, ontext: null, onbinary: null, onclose: null, closed: false };
  let buf = head && head.length ? Buffer.from(head) : Buffer.alloc(0);

  const sendFrame = (opcode, payload) => {
    if (conn.closed) return;
    const p = Buffer.isBuffer(payload) ? payload : Buffer.from(payload || '');
    let h;
    if (p.length < 126) { h = Buffer.alloc(2); h[1] = p.length; }
    else if (p.length < 65536) { h = Buffer.alloc(4); h[1] = 126; h.writeUInt16BE(p.length, 2); }
    else { h = Buffer.alloc(10); h[1] = 127; h.writeBigUInt64BE(BigInt(p.length), 2); }
    h[0] = 0x80 | opcode;
    try { socket.write(Buffer.concat([h, p])); } catch (_) {}
  };
  conn.sendText = (s) => sendFrame(1, Buffer.from(s));
  conn.close = () => {
    if (conn.closed) return;
    conn.closed = true;
    sendFrame(8, Buffer.from([0x03, 0xe8]));
    setTimeout(() => { try { socket.destroy(); } catch (_) {} }, 200);
    if (conn.onclose) { const cb = conn.onclose; conn.onclose = null; cb(); }
  };

  socket.on('data', (chunk) => {
    buf = Buffer.concat([buf, chunk]);
    for (;;) {
      if (buf.length < 2) break;
      const len7 = buf[1] & 0x7f;
      const masked = !!(buf[1] & 0x80);
      let off = 2, len = len7;
      if (len7 === 126) { if (buf.length < 4) break; len = buf.readUInt16BE(2); off = 4; }
      else if (len7 === 127) { if (buf.length < 10) break; len = Number(buf.readBigUInt64BE(2)); off = 10; }
      if (masked) off += 4;
      if (buf.length < off + len) break;
      let payload = buf.slice(off, off + len);
      if (masked) {
        const mk = buf.slice(off - 4, off);
        const o = Buffer.alloc(len);
        for (let i = 0; i < len; i++) o[i] = payload[i] ^ mk[i % 4];
        payload = o;
      }
      const opcode = buf[0] & 0x0f;
      buf = buf.slice(off + len);
      if (opcode === 1) { if (conn.ontext) conn.ontext(payload.toString('utf8')); }
      else if (opcode === 2) { if (conn.onbinary) conn.onbinary(payload); }
      else if (opcode === 9) sendFrame(10, payload);
      else if (opcode === 8) { conn.close(); }
    }
  });
  const onGone = () => { if (!conn.closed) { conn.closed = true; if (conn.onclose) { const cb = conn.onclose; conn.onclose = null; cb(); } } };
  socket.on('close', onGone);
  socket.on('error', onGone);
  return conn;
}

function handleAsrBridge(req, socket, head, url) {
  const channel = url.searchParams.get('channel') === 'bot' ? 'bot' : 'user';
  const conn = acceptWebSocket(req, socket, head);
  if (!conn) return;
  const dsKey = (process.env.DASHSCOPE_API_KEY || config.dashscopeApiKey || '').trim();
  if (!dsKey) {
    conn.sendText(JSON.stringify({ event: 'error', message: '未配置 dashscopeApiKey（config.json）' }));
    conn.close();
    return;
  }
  const taskId = crypto.randomBytes(16).toString('hex');
  const tag = `[asr ${channel} ${taskId.slice(0, 6)}]`;
  const up = new MiniWS(ASR_WS_URL, { Authorization: `Bearer ${dsKey}`, 'user-agent': 'vidu-s1-demo' });
  let started = false;
  let finished = false;
  const pendingAudio = [];

  up.onopen = () => {
    up.send(JSON.stringify({
      header: { action: 'run-task', task_id: taskId, streaming: 'duplex' },
      payload: {
        task_group: 'audio', task: 'asr', function: 'recognition',
        model: ASR_MODEL,
        parameters: { format: 'pcm', sample_rate: 16000, heartbeat: true },
        input: {},
      },
    }));
  };
  up.onmessage = (ev) => {
    let m = null;
    try { m = JSON.parse(ev.data); } catch (_) { return; }
    const event = m.header && m.header.event;
    if (event === 'task-started') {
      started = true;
      console.log(`${tag} task-started`);
      for (const b of pendingAudio) up.sendBinary(b);
      pendingAudio.length = 0;
      conn.sendText(JSON.stringify({ event: 'ready' }));
    } else if (event === 'result-generated') {
      const s = m.payload && m.payload.output && m.payload.output.sentence;
      if (s && s.text != null) {
        conn.sendText(JSON.stringify({ event: 'result', channel, text: s.text, sentence_end: s.sentence_end === true }));
      }
    } else if (event === 'task-failed') {
      console.warn(`${tag} task-failed:`, m.header && m.header.error_message);
      conn.sendText(JSON.stringify({ event: 'error', message: (m.header && m.header.error_message) || 'ASR task-failed' }));
      conn.close();
    } else if (event === 'task-finished') {
      conn.close();
    }
  };
  up.onerror = (e) => {
    console.warn(`${tag} 上游连接失败: ${e.message}${e.status ? ' HTTP ' + e.status : ''}`);
    conn.sendText(JSON.stringify({ event: 'error', message: `ASR 连接失败: ${e.message}${e.status ? ' (HTTP ' + e.status + ')' : ''}` }));
  };
  up.onclose = () => conn.close();

  conn.onbinary = (b) => {
    if (finished) return;
    if (started) up.sendBinary(b);
    else { pendingAudio.push(b); if (pendingAudio.length > 300) pendingAudio.shift(); }
  };
  conn.onclose = () => {
    if (finished) return;
    finished = true;
    try {
      if (up.readyState === 1 && started) {
        up.send(JSON.stringify({ header: { action: 'finish-task', task_id: taskId, streaming: 'duplex' }, payload: { input: {} } }));
        setTimeout(() => up.close(), 1000);
      } else {
        up.close();
      }
    } catch (_) {}
  };
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://localhost:${PORT}`);
  try {
    if (url.pathname.startsWith('/api/')) return await handleApi(req, res, url);
    return serveStatic(req, res, url);
  } catch (e) {
    console.error('[error]', req.method, url.pathname, e);
    if (!res.headersSent) sendJSON(res, 500, { error: e.message });
    else res.end();
  }
});

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, `http://localhost:${PORT}`);
  if (url.pathname === '/asr') return handleAsrBridge(req, socket, head, url);
  socket.destroy();
});

if (require.main === module) {
  server.listen(PORT, () => {
    console.log('');
    console.log('  Vidu S1 实时互动数字人 Demo');
    console.log(`  ➜ 打开浏览器访问: http://localhost:${PORT}`);
    console.log('  视频通话: /call.html   游戏陪玩: /play.html   一起看: /watch.html');
    console.log(`  控制信令: 自研 WS 客户端（Header 鉴权优先，Node ${process.version}）`);
    console.log('');
    resolveHost().catch(() => {});
  });
}

function shutdown() {
  console.log('\n[exit] 清理活跃会话...');
  for (const s of sessions.values()) {
    if (!s.closed) { try { sendHangup(s, 'user_end'); } catch (_) {} }
  }
  setTimeout(() => process.exit(0), 400);
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

module.exports = { MiniWS, acceptWebSocket, buildPersona, loadPersona };
