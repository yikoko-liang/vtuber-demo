#!/usr/bin/env node
/**
 * vtuber-vidus1 · ringring 直播间雏形
 *
 * 形态参考 vtuber-demo（LLM 生成观众弹幕 → 调度 → 数字人回复），
 * 数字人由 Vidu S1 实时会话驱动，弹幕以文字（控制 WS type 99 text_msg）输入。
 *
 * 零依赖，Node ≥ 18。启动：node server.js → http://localhost:3080
 *
 * 链路：
 *   浏览器(直播间页) ──REST/SSE──> 本服务 ──REST/WS──> Vidu S1
 *        └─ ARTC SDK 只拉流（看/听数字人），不推本地音视频
 *   弹幕引擎(qwen via DashScope) → 弹幕队列(≤QUEUE_MAX) → 每 SEND_INTERVAL 发 1 条给数字人
 */

'use strict';

const fs = require('fs');
const path = require('path');
const http = require('http');
const net = require('net');
const tls = require('tls');
const crypto = require('crypto');

/* ------------------------------------------------------------- 配置加载 */

const ROOT = __dirname;
const PUBLIC_DIR = path.join(ROOT, 'public');
const REPO_ROOT = path.resolve(ROOT, '..', '..', '..');
const config = JSON.parse(fs.readFileSync(path.join(ROOT, 'config.json'), 'utf8'));

const SHARED_CONFIG_CANDIDATES = [
  process.env.VIDUS1_CONFIG,
  path.join(ROOT, '..', 'demo', 'config.local.json'),
  path.join(ROOT, '..', 'demo', 'config.json'),
  path.join(ROOT, '..', 'demo', 'config.example.json'),
].filter(Boolean);
const SHARED_CONFIG_PATH = SHARED_CONFIG_CANDIDATES.find((p) => fs.existsSync(p));
const sharedConfig = SHARED_CONFIG_PATH
  ? JSON.parse(fs.readFileSync(SHARED_CONFIG_PATH, 'utf8'))
  : {};

function loadRepoKeys() {
  let deepseek = process.env.DEEPSEEK_API_KEY || '';
  let dashscope = process.env.DASHSCOPE_API_KEY || '';
  const keyFile = path.join(REPO_ROOT, 'api key');
  if (!fs.existsSync(keyFile)) return { deepseek, dashscope };
  let section = '';
  for (const raw of fs.readFileSync(keyFile, 'utf8').split(/\r?\n/)) {
    const line = raw.trim();
    if (line.startsWith('##')) section = line.toLowerCase();
    const match = line.match(/(sk-[A-Za-z0-9]+)/);
    if (!match) continue;
    if (section.includes('deepseek') && !deepseek) deepseek = match[1];
    if ((section.includes('qwen') || section.includes('tts')) && !dashscope) dashscope = match[1];
  }
  return { deepseek, dashscope };
}

const repoKeys = loadRepoKeys();
const API_KEY = (process.env.VIDU_API_KEY || sharedConfig.apiKey || sharedConfig.viduApiKey || '').trim();
const DASH_KEY = (process.env.DASHSCOPE_API_KEY || sharedConfig.dashscopeApiKey || repoKeys.dashscope || '').trim();
const DS_KEY = (process.env.DEEPSEEK_API_KEY || repoKeys.deepseek || '').trim();
const PORT = Number(process.env.VIDUS1_LIVE_PORT || config.port || 3080);
const VOICE = (process.env.VIDUS1_VOICE || sharedConfig.defaultVoice || config.voice || '').trim();
const DM_PROVIDER = config.danmakuProvider || 'deepseek'; // deepseek | dashscope
const DM_MODEL = config.danmakuModel || (DM_PROVIDER === 'deepseek' ? 'deepseek-v4-pro' : 'qwen-plus');
const DM_API = DM_PROVIDER === 'dashscope'
  ? { url: 'https://dashscope.aliyuncs.com/compatible-mode/v1/chat/completions', key: DASH_KEY }
  : { url: 'https://api.deepseek.com/v1/chat/completions', key: DS_KEY };
const TTS_KEY = (process.env.DASHSCOPE_API_KEY || sharedConfig.dashscopeApiKey || repoKeys.dashscope || '').trim(); // 语音弹幕 qwen-tts
const SEND_INTERVAL = Math.max(500, config.sendIntervalMs || 5000); // 发给数字人的最小间隔
const QUEUE_MAX = Math.max(1, config.queueMax || 12);              // 待回复池上限（vtuber PENDING_MAX）
const GEN_INTERVAL = Math.max(600, config.genIntervalMs || 2500);  // 弹幕上屏基础节奏（+0~2s 抖动）
const DM_MAX_AGE = 60000;      // 弹幕时效：入池 60s 未轮到直接过期（"主播没看到"，vtuber 机制）
const TOPIC_THRESHOLD = 4;     // 铁粉/新粉弹幕积压 ≥4 → 话题聚合统一回复（vtuber 机制）
const TOPIC_BATCH = 8;         // 单次聚合最多取 8 条
const PATIENCE = 45000;        // 闲场：45s 没发过任何东西且池空 → 主动找话题（Neuro/vtuber 机制）
const CANDIDATE_HOSTS = ['api.vidu.cn', 'api.vidu.com'];

if (!API_KEY.startsWith('vda_')) {
  console.error('[fatal] 未找到有效 Vidu Key；直播模块与 demo/config.local.json 共用 apiKey');
  process.exit(1);
}
if (!DM_API.key) console.warn(`[warn] 未配置 ${DM_PROVIDER} key，弹幕引擎将使用内置兜底弹幕`);

const PERSONA = fs.readFileSync(path.join(ROOT, 'persona.txt'), 'utf8');

function getAvatarDataUri() {
  const file = path.join(ROOT, 'ringring_new.png');
  const buf = fs.readFileSync(file);
  console.log(`[avatar] 形象图 ringring_new.png (${Math.round(buf.length / 1024)}KB)`);
  return `data:image/png;base64,${buf.toString('base64')}`;
}

/* ------------------------------------------------- 极简 WebSocket 客户端 */
/* Node 内置 WebSocket 不支持自定义请求头，而 Vidu 服务端代理建议 Header 鉴权，
 * 故用 tls 直连实现 RFC6455 客户端子集（文本帧、自动回 ping、close）。 */
class MiniWS {
  constructor(url, headers = {}) {
    this.url = new URL(url);
    this.extraHeaders = headers;
    this.onopen = null; this.onmessage = null; this.onclose = null; this.onerror = null;
    this.readyState = 0;
    this._buf = Buffer.alloc(0);
    this._closeCode = null;
    this._failed = false;
    this._connect();
  }

  _connect() {
    const u = this.url;
    const wsKey = crypto.randomBytes(16).toString('base64');
    const secure = u.protocol !== 'ws:';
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
        if (idx === -1) { if (hsBuf.length > 65536) this._fail(new Error('握手响应过大')); return; }
        const head = hsBuf.slice(0, idx).toString();
        const rest = hsBuf.slice(idx + 4);
        const m = head.match(/^HTTP\/1\.[01] (\d{3})/);
        const status = m ? Number(m[1]) : 0;
        if (status !== 101) {
          this._fail(new Error(`握手失败 HTTP ${status} ${rest.slice(0, 300).toString().replace(/\s+/g, ' ')}`), status);
          return;
        }
        handshook = true;
        this.readyState = 1;
        if (this.onopen) this.onopen();
        if (rest.length) this._feed(rest);
      } else this._feed(chunk);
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
      } else if (f.opcode === 9) {
        this._sendFrame(10, f.payload);
      } else if (f.opcode === 8) {
        this._closeCode = f.payload.length >= 2 ? f.payload.readUInt16BE(0) : 1005;
        try { this._sendFrame(8, f.payload.slice(0, 2)); } catch (_) {}
        try { this._sock.end(); } catch (_) {}
      }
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
    header[0] = 0x80 | opcode;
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
    try { this._sendFrame(8, Buffer.from([0x03, 0xe8])); } catch (_) {}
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
        headers: { Authorization: `Token ${API_KEY}`, 'Content-Type': 'application/json' },
        body: options.body ? JSON.stringify(options.body) : undefined,
        signal: controller.signal,
      });
      const text = await res.text();
      let json = null;
      try { json = text ? JSON.parse(text) : null; } catch (_) {}
      return { status: res.status, ok: res.ok, json, text };
    } catch (e) {
      if (i < retries) { console.warn(`[vfetch] ${apiPath} 失败(${e.message})，重试 ${i + 1}/${retries}...`); continue; }
      throw e;
    } finally { clearTimeout(timer); }
  }
}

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
      errors.push(`${host}: HTTP ${r.status}`);
    } catch (e) { errors.push(`${host}: ${e.message}`); }
  }
  healthInfo = { host: null, keyOk: false, detail: errors.join(' | ') };
  throw new Error('无法连接 Vidu API: ' + healthInfo.detail);
}

/* ------------------------------------------------- 会话与控制信令管理 */

const sessions = new Map();
const BACKOFFS_MS = [2000, 4000, 8000, 8000, 8000, 10000, 10000, 10000, 10000, 15000, 15000, 15000];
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
  if (s.events.length > 300) s.events.shift();
  const line = `data: ${JSON.stringify(evt)}\n\n`;
  for (const res of s.sse) { try { res.write(line); } catch (_) {} }
  if (!['danmaku', 'tick'].includes(type)) {
    console.log(`[live ${s.liveId}] ${type}`, Object.keys(data).length ? JSON.stringify(data).slice(0, 160) : '');
  }
}

function setState(s, state, extra = {}) {
  s.state = state;
  emit(s, 'state', { state, ...extra });
  if (state === 'bot_ready' && !s.onAirAt) {
    s.onAirAt = Date.now();
    startLoops(s);
  }
}

function openControlWS(s) {
  if (s.closed) return;
  const mode = preferredAuthMode || AUTH_MODES[s.attempt % AUTH_MODES.length];
  const { url, headers } = buildWSTarget(s.liveId, mode);
  emit(s, 'ws_connecting', { mode, attempt: s.attempt });
  const ws = new MiniWS(url, headers);
  s.ws = ws;

  ws.onopen = () => {
    emit(s, 'ws_open', { mode });
    ws.send(JSON.stringify({ type: 1, live_id: s.liveId, seq_id: s.seq++, payload: { conn_init: { version: 1 } } }));
  };

  ws.onmessage = (ev) => {
    let msg = null;
    try { msg = JSON.parse(ev.data); } catch (_) { return emit(s, 'ws_message_raw', { raw: String(ev.data).slice(0, 200) }); }
    if (msg.type === 2) {
      const ack = msg.payload && msg.payload.conn_init_ack;
      if (ack && ack.success) {
        if (!preferredAuthMode) preferredAuthMode = mode;
        s.attempt = 0;
        setState(s, 'bot_ready'); // 数字人上线，开始计费
      } else {
        const code = ack ? ack.error_code : 'UNKNOWN';
        if (!preferredAuthMode) preferredAuthMode = mode;
        if (code === 'LIVE_CONN_INIT_FAILED') {
          setState(s, 'failed_permanent', { error_code: code, hint: '初始化彻底失败，请重新开播' });
          cleanupSession(s);
        } else {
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
    if (s.state === 'bot_ready') { setState(s, 'reconnecting'); scheduleRetry(s); }
    else if (['connecting_ws', 'ws_failed', 'bot_preparing'].includes(s.state)) scheduleRetry(s);
  };

  ws.onerror = (err) => {
    emit(s, 'ws_error', { message: err.message, mode, httpStatus: err.status });
    if ((err.status === 401 || err.status === 403) && preferredAuthMode === mode) preferredAuthMode = null;
    if (s.state !== 'bot_ready') s.state = 'ws_failed';
  };
}

function scheduleRetry(s) {
  if (s.closed || s.retryTimer) return;
  if (s.attempt >= BACKOFFS_MS.length) {
    setState(s, 'gave_up', { hint: `重试 ${s.attempt} 次仍未成功，请下播后重新开播` });
    return;
  }
  const delay = BACKOFFS_MS[s.attempt];
  s.attempt += 1;
  try { if (s.ws && s.ws.readyState === 1) s.ws.close(); } catch (_) {}
  s.retryTimer = setTimeout(() => { s.retryTimer = null; openControlWS(s); }, delay);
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
  for (const t of ['genTimer', 'evtTimer', 'sendTimer', 'tickTimer']) {
    if (s[t]) { clearInterval(s[t]); s[t] = null; }
  }
  try { if (s.ws) s.ws.close(); } catch (_) {}
}

/* ------------------------------------------- 语音弹幕 TTS（qwen3-tts-flash 流式） */
/**
 * 与 vtuber-demo QwenTTS 同款协议：HTTP POST + X-DashScope-SSE，SSE 逐块返回
 * output.audio.data（base64 PCM 24kHz/16bit/mono）。服务端拼成 WAV 缓存，
 * 前端取回后经"发布音轨"说给数字人听（官方语音控制通道），同时支持点击试听。
 */
const TTS_URL = 'https://dashscope.aliyuncs.com/api/v1/services/aigc/multimodal-generation/generation';
const TTS_VOICES = ['Cherry', 'Serena', 'Ethan', 'Chelsie']; // 仅标准普通话音色（Dylan/Jada/Sunny 是方言，不用）
const ACTS = ['比心', '挥手', '转个圈', '鼓掌', '歪头卖萌', '捂嘴笑', '竖大拇指', '双手比大心']; // 升格注入用动作池
const voiceStore = new Map(); // key -> wav Buffer（上限 60，FIFO 淘汰）

function pcmToWav(pcm, sampleRate = 24000) {
  const h = Buffer.alloc(44);
  h.write('RIFF', 0); h.writeUInt32LE(36 + pcm.length, 4); h.write('WAVE', 8);
  h.write('fmt ', 12); h.writeUInt32LE(16, 16); h.writeUInt16LE(1, 20); h.writeUInt16LE(1, 22);
  h.writeUInt32LE(sampleRate, 24); h.writeUInt32LE(sampleRate * 2, 28); h.writeUInt16LE(2, 32); h.writeUInt16LE(16, 34);
  h.write('data', 36); h.writeUInt32LE(pcm.length, 40);
  return Buffer.concat([h, pcm]);
}

async function synthVoice(text, voice) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 20000);
  try {
    const res = await fetch(TTS_URL, {
      method: 'POST',
      headers: { Authorization: `Bearer ${TTS_KEY}`, 'Content-Type': 'application/json', 'X-DashScope-SSE': 'enable' },
      body: JSON.stringify({ model: 'qwen3-tts-flash', input: { text, voice, language_type: 'Chinese' } }),
      signal: controller.signal,
    });
    if (!res.ok) throw new Error(`tts HTTP ${res.status}: ${(await res.text()).slice(0, 150)}`);
    const reader = res.body.getReader();
    const dec = new TextDecoder();
    let acc = '';
    const chunks = [];
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      acc += dec.decode(value, { stream: true });
      let i;
      while ((i = acc.indexOf('\n')) >= 0) {
        const line = acc.slice(0, i).trim();
        acc = acc.slice(i + 1);
        if (!line.startsWith('data:')) continue;
        const raw = line.slice(5).trim();
        if (!raw) continue;
        try {
          const obj = JSON.parse(raw);
          const b64 = obj.output && obj.output.audio && obj.output.audio.data;
          if (b64) chunks.push(Buffer.from(b64, 'base64'));
        } catch (_) {}
      }
    }
    if (!chunks.length) throw new Error('tts 无音频块');
    return pcmToWav(Buffer.concat(chunks));
  } finally { clearTimeout(timer); }
}

/** Realtime WebSocket 流式合成（几百毫秒级；官方 WS API）
 *  流程：连接 → session.update → input_text_buffer.append → commit → session.finish，
 *  音频分片在 response.audio.delta（base64 PCM 24k），session.finished 收尾。 */
function synthVoiceRealtime(text, voice) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let settled = false;
    const settle = (fn, v) => { if (!settled) { settled = true; clearTimeout(timer); try { ws.close(); } catch (_) {} fn(v); } };
    const ws = new MiniWS('wss://dashscope.aliyuncs.com/api-ws/v1/realtime?model=qwen3-tts-flash-realtime',
      { Authorization: `Bearer ${TTS_KEY}`, 'user-agent': 'vtuber-vidus1' });
    const timer = setTimeout(() => settle(reject, new Error('realtime tts 超时(15s)')), 15000);
    ws.onopen = () => {
      ws.send(JSON.stringify({ type: 'session.update', session: { mode: 'server_commit', voice, response_format: 'pcm', sample_rate: 24000 } }));
      ws.send(JSON.stringify({ type: 'input_text_buffer.append', text }));
      ws.send(JSON.stringify({ type: 'input_text_buffer.commit' }));
      ws.send(JSON.stringify({ type: 'session.finish' }));
    };
    ws.onmessage = (ev) => {
      let m; try { m = JSON.parse(ev.data); } catch (_) { return; }
      if (m.type === 'response.audio.delta' && m.delta) chunks.push(Buffer.from(m.delta, 'base64'));
      else if (m.type === 'session.finished') {
        chunks.length ? settle(resolve, pcmToWav(Buffer.concat(chunks))) : settle(reject, new Error('realtime tts 无音频'));
      } else if (m.type === 'error') {
        settle(reject, new Error('realtime tts: ' + JSON.stringify(m).slice(0, 160)));
      }
    };
    ws.onerror = (e) => settle(reject, new Error(`realtime ws: ${e.message}${e.status ? ' HTTP ' + e.status : ''}`));
    ws.onclose = () => {
      if (!settled) chunks.length ? settle(resolve, pcmToWav(Buffer.concat(chunks))) : settle(reject, new Error('连接关闭且无音频'));
    };
  });
}

/** 入池后台合成：优先 Realtime WS，失败回退 HTTP+SSE；再失败降级文本弹幕。
 *  合成耗时通过 tts_stat 推给前端调试面板（终端 [tts] 行页面上看不到）。 */
async function prepareVoice(s, item) {
  const voiceName = TTS_VOICES[Math.floor(Math.random() * TTS_VOICES.length)];
  const t0 = Date.now();
  let wav = null, via = 'realtime';
  try {
    wav = await synthVoiceRealtime(item.text, voiceName);
  } catch (e) {
    console.warn(`[tts] #${item.id} realtime 失败(${e.message})，回退 SSE`);
    via = 'sse';
    try { wav = await synthVoice(item.text, voiceName); } catch (e2) {
      console.warn(`[tts] #${item.id} 合成失败，降级文本:`, e2.message);
      emit(s, 'tts_stat', { id: item.id, ms: Date.now() - t0, via: 'failed' });
      item.voice = false;
      return;
    }
  }
  const key = `${s.liveId}_${item.id}`;
  voiceStore.set(key, wav);
  if (voiceStore.size > 60) voiceStore.delete(voiceStore.keys().next().value);
  item.voiceUrl = `/api/voice/${key}.wav`;
  item.voiceReady = true;
  const ms = Date.now() - t0;
  console.log(`[tts] #${item.id} ${voiceName}/${via}「${item.text}」${wav.length >> 10}KB ${ms}ms`);
  emit(s, 'tts_stat', { id: item.id, ms, via, kb: wav.length >> 10 });
  emit(s, 'voice_ready', { id: item.id, url: item.voiceUrl });
}

/* --------------------------------------------------- 弹幕引擎（qwen 生成） */

const DM_SYSTEM = `你是直播间观众弹幕模拟器。主播是「ringring（小铃铛）」：20岁元气软萌的女大学生虚拟主播，紫白色调兔兔装扮，说话软萌新潮（好滴/酱紫/好耶），爱撒娇、爱分享日常、会满足观众的动作请求。
**最重要：内容丰富多样、尽量不重复，12 条混搭不同类型、不要扎堆。**
生成 12 条真实感观众弹幕，类型从下面【混搭】：
  ① 问日常、提问（会被翻牌回答，约占 1/3）；
  ② 接主播刚说的话，顺势追问或抛个新话题；
  ③ 夸可爱、夸声音、彩虹屁（别太重复）；
  ④ 玩梗、抽象、颜文字、刷屏词（点到为止）；
  ⑤ 求互动动作（必带 act 字段，且**把动作请求自然融进弹幕文本**，如"你今天真美，能比个心吗？""转个圈看看嘛！"）；
  ⑥ 观众唠自己的日常（下班了/在吃饭/刚下课）；
  ⑦ 轻微抬杠、阴阳怪气、起哄（无恶意，可被软萌反杀）。
要求：
- 口语化、每条≤22字；昵称 2~6 字有网感、尽量各不相同，避免"用户123"
- 约 1/3 的弹幕带 "act" 字段：从【比心/挥手/转个圈/鼓掌/歪头卖萌/捂嘴笑/竖大拇指/双手比大心】中选；只有⑤带，且动作请求必须已写在 text 里
- 与「最近弹幕」不重复、不雷同
输出 JSON：{"danmaku":[{"user":"昵称","text":"内容","act":"比心（可选字段，大多数没有）"}]}，只输出 JSON。`;

const FALLBACK_DM = [
  { user: '路过的兔兔', text: '铃铃今天也好可爱！' },
  { user: '紫毛收藏家', text: '主播比个心看看' },
  { user: '夜宵怪', text: '今天吃了什么好吃的' },
  { user: '摸鱼中', text: '刚下课就来看你了' },
  { user: '小呆毛观察员', text: '呆毛在发光哈哈哈哈' },
  { user: '气泡水', text: '铃铃转个圈！' },
  { user: '午睡失败', text: '声音好治愈啊' },
  { user: '柠檬糖', text: '这周末去哪玩了呀' },
  { user: '隔壁老观众', text: '来了来了每天打卡' },
  { user: '兔兔骑士', text: '挥挥手呀铃铛' },
];

const VIP = { top1: '摇铃第一人', topn: ['兔兔骑士团长', '紫发同好会', '白桃乌龙'] };
const TIER_LABEL = { top1: '榜一', topn: '榜单', iron: '铁粉', new: '' };

function rollTier() {
  const r = Math.random();
  if (r < 0.03) return 'top1';
  if (r < 0.12) return 'topn';
  if (r < 0.5) return 'iron';
  return 'new';
}

/* 房间事件模拟（参考 vtuber-demo：进房/关注/送礼，身份差异化） */
const GIFTS_SMALL = ['小心心×10', '棒棒糖', '奶茶', '蛋糕'];
const GIFTS_BIG = ['火箭', '超级火箭', '星之守护'];
const EVENT_NAMES = ['摇铃第一人', '兔兔骑士团长', '紫发同好会', '白桃乌龙', '星野同学',
                     '糖霜曲奇', '凌晨四点半', '路过的旅人', '章鱼小丸子', '呆毛观察员'];
const userTiers = new Map([['摇铃第一人', 'top1'], ['兔兔骑士团长', 'topn'], ['紫发同好会', 'topn']]);
function tierOf(user) {
  if (!userTiers.has(user)) userTiers.set(user, Math.random() < 0.3 ? 'iron' : 'new');
  return userTiers.get(user);
}

/** 带状态的房间事件模拟：具名观众有「在场/已关注」状态，保证事件链合理——
 *  必须先进房，才可能送礼；「关注」只会来自在场且未关注的新粉
 * （榜一/榜单/铁粉是老粉丝，早就关注过了，不会再触发关注事件）。 */
function makeRoomEvent(s) {
  const room = s.room;
  // 静默离场：普通观众 8% 概率悄悄走人（不打扰她），让进房事件能循环起来
  if (Math.random() < 0.08) {
    const commons = EVENT_NAMES.filter((u) => room.present.has(u) && tierOf(u) !== 'top1' && tierOf(u) !== 'topn');
    if (commons.length) room.present.delete(commons[Math.floor(Math.random() * commons.length)]);
  }
  const notPresent = EVENT_NAMES.filter((u) => !room.present.has(u));
  const present = EVENT_NAMES.filter((u) => room.present.has(u));
  const r = Math.random();
  let et = r < 0.45 ? 'enter' : r < 0.7 ? 'follow' : 'gift';
  // 类型修正：场上没人 → 只能是进房；都到齐了 → 不再进房
  if (et !== 'enter' && !present.length) et = 'enter';
  if (et === 'enter' && !notPresent.length) et = present.length ? 'gift' : null;
  if (!et) return null;
  // 礼物冷却：60s 内最多一次（避免刷礼物刷屏，她光顾着谢礼）
  if (et === 'gift' && Date.now() - (room.lastGiftAt || 0) < 60000) return null;

  if (et === 'enter') {
    // VIP 进房概率加权 ×2（榜一"回家"名场面尽早出现）
    const weighted = notPresent.flatMap((u) => (tierOf(u) === 'top1' || tierOf(u) === 'topn') ? [u, u] : [u]);
    const user = weighted[Math.floor(Math.random() * weighted.length)];
    const tier = tierOf(user);
    room.present.add(user);
    // 普通进房不打扰她（只欢迎榜一/榜单和 20% 铁粉）
    if (!(tier === 'top1' || tier === 'topn' || (tier === 'iron' && Math.random() < 0.2))) return null;
    return { kind: 'enter', user, tier, text: '进入直播间' };
  }
  if (et === 'follow') {
    const cands = present.filter((u) => tierOf(u) === 'new' && !room.followed.has(u));
    if (!cands.length) return null; // 在场的新粉都已转粉
    const user = cands[Math.floor(Math.random() * cands.length)];
    room.followed.add(user);
    if (Math.random() > 0.7) return null; // 关注 70% 回应
    return { kind: 'follow', user, tier: 'new', text: '关注了主播' };
  }
  // gift：只有在场的人会送；榜上送礼概率 ×3 且送大礼，铁粉/新粉送小礼
  const weighted = present.flatMap((u) => { const t = tierOf(u); return (t === 'top1' || t === 'topn') ? [u, u, u] : [u]; });
  const user = weighted[Math.floor(Math.random() * weighted.length)];
  const tier = tierOf(user);
  const big = tier === 'top1' || tier === 'topn';
  const pool = big ? GIFTS_BIG : GIFTS_SMALL;
  const gift = pool[Math.floor(Math.random() * pool.length)];
  room.lastGiftAt = Date.now();
  return { kind: 'gift', user, tier, gift, text: `送出了「${gift}」` };
}

const dmState = { pool: [], recent: [], refilling: false };
const recentBotSpeech = [];   // 她最近说的话（ASR 桥捕获），供弹幕引擎"接话"

/** 通用 JSON 补全（弹幕生成 / 话题聚合共用） */
async function llmJson(system, user, maxTokens = 1200) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 25000);
  try {
    const res = await fetch(DM_API.url, {
      method: 'POST',
      headers: { Authorization: `Bearer ${DM_API.key}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({
        model: DM_MODEL,
        messages: [{ role: 'system', content: system }, { role: 'user', content: user }],
        temperature: 1.0, max_tokens: maxTokens,
        response_format: { type: 'json_object' },
        // v4-pro 是混合推理模型：不关 thinking 会把 token 全花在 reasoning_content，content 返回空
        thinking: { type: 'disabled' },
      }),
      signal: controller.signal,
    });
    const j = await res.json();
    const msg = j.choices && j.choices[0] && j.choices[0].message;
    let content = msg && msg.content;
    if (!content && msg && msg.reasoning_content) {
      const m = msg.reasoning_content.match(/\{[\s\S]*\}/); // 兜底：从思考文本里抠 JSON
      if (m) content = m[0];
    }
    if (!content) throw new Error('empty completion: ' + JSON.stringify(j).slice(0, 200));
    return JSON.parse(content);
  } finally { clearTimeout(timer); }
}

async function refillPool() {
  if (dmState.refilling || !DM_API.key) return;
  dmState.refilling = true;
  try {
    const said = recentBotSpeech.slice(-4).join(' / ') || '刚开播，还没说话';
    const parsed = await llmJson(DM_SYSTEM,
      `主播刚说的话（类型②接这里）：${said}\n最近弹幕（别重复这些）：${dmState.recent.slice(-24).join(' / ') || '（无）'}\n生成下一批【尽量不同、不重复】的弹幕 JSON`);
    const list = Array.isArray(parsed.danmaku) ? parsed.danmaku : [];
    const clean = list
      .filter((d) => d && typeof d.user === 'string' && typeof d.text === 'string' && d.text.trim())
      .map((d) => ({
        user: d.user.trim().slice(0, 12), text: d.text.trim().slice(0, 40),
        act: (typeof d.act === 'string' && d.act.trim()) ? d.act.trim().slice(0, 16) : null,
      }));
    if (!clean.length) throw new Error('no valid danmaku in: ' + JSON.stringify(parsed).slice(0, 120));
    dmState.pool.push(...clean);
    console.log(`[dm] 弹幕池补充 ${clean.length} 条（剩 ${dmState.pool.length}）`);
  } catch (e) {
    console.warn('[dm] 生成失败，使用兜底弹幕:', e.message);
    dmState.pool.push(...FALLBACK_DM.map((d) => ({ ...d })));
  } finally {
    dmState.refilling = false;
  }
}

function nextDanmaku(s) {
  if (dmState.pool.length < 6) refillPool(); // 提前异步补池
  const d = dmState.pool.shift() || FALLBACK_DM[Math.floor(Math.random() * FALLBACK_DM.length)];
  let tier = rollTier();
  let user = d.user;
  // VIP 弹幕只在其"进房"之后出现（与房间事件状态联动）
  if (tier === 'top1' && s.room.present.has(VIP.top1)) user = VIP.top1;
  else if (tier === 'topn') {
    const ins = VIP.topn.filter((u) => s.room.present.has(u));
    if (ins.length) user = ins[Math.floor(Math.random() * ins.length)];
    else tier = 'iron'; // 榜单大哥还没来，降级为铁粉弹幕
  } else if (tier === 'top1') tier = 'iron';
  dmState.recent.push(d.text);
  if (dmState.recent.length > 40) dmState.recent.shift();
  // 语音弹幕 = 求互动类（必带动作指令）；普通弹幕走文本
  // 榜一/榜单加权：无动作的 VIP 弹幕 25% 升格为语音并注入动作请求
  // （LLM 带 act ≈1/3，1/3 + 2/3×0.25 = 1/2 → VIP 弹幕约一半是语音）
  let act = d.act || null;
  let voice = !!TTS_KEY && !!act;
  if (!!TTS_KEY && !voice && (tier === 'top1' || tier === 'topn') && Math.random() < 0.25) {
    act = ACTS[Math.floor(Math.random() * ACTS.length)];
    voice = true;
  }
  let text = d.text;
  if (voice && act) {
    // 兜底：动作请求必须融合在语音文本里（LLM 通常已写进去；升格注入的必然走这里拼接）
    const core = act.replace(/^(双手|单手|开心地|原地)/, '').slice(0, 2);
    const hasAct = text.includes(core) ||
      (core.length === 2 && text.includes(core[0] + '个' + core[1])); // "比心"→"比个心"
    if (!hasAct) {
      const tpl = [`，给我们${act}一下嘛～`, `，想看你${act}！`, `，来${act}一个呗！`];
      text = text.replace(/[！!。~～\s]+$/, '') + tpl[Math.floor(Math.random() * tpl.length)];
    }
  }
  return { kind: 'dm', user, text, tier, act: voice ? act : null, voice };
}

/* --------------------------------------------- 待回复池 + 调度（vtuber 形态）
 * 弹幕持续上屏营造氛围；是否进"待回复池"按身份概率（榜一/榜单必进，铁粉50%，
 * 新粉35%，提问+30%）。发送端：≥SEND_INTERVAL 且她说完才翻牌下一条，
 * 优先级 手动 > 礼物(按身份) > 身份等级+先到先得；60s 过期；积压→话题聚合。 */

const TIER_RANK = { top1: 0, topn: 1, iron: 2, new: 3 };

function enqueue(s, item, wantQueue = true) {
  item.id = ++s.dmSeq;
  item.ts = Date.now();
  let queued = false;
  if (wantQueue) {
    if (s.queue.length >= QUEUE_MAX) {
      const idx = s.queue.findIndex((q) => !q.manual && q.kind !== 'gift');
      if (idx >= 0) { const drop = s.queue.splice(idx, 1)[0]; emit(s, 'dropped', { user: drop.user, text: drop.text }); }
      else if (item.manual) s.queue.shift();
    }
    if (s.queue.length < QUEUE_MAX || item.manual) { s.queue.push(item); queued = true; }
  }
  if (!queued) item.voice = false; // 没入池的不用合成
  emit(s, 'danmaku', {
    id: item.id, kind: item.kind || 'dm', user: item.user, text: item.text,
    tier: item.tier, gift: item.gift || null, act: item.act || null,
    voice: !!item.voice, manual: !!item.manual, queued, pool: s.queue.length,
  });
  if (item.voice && queued) prepareVoice(s, item); // 后台合成，不阻塞
  return queued;
}

/** 组装喂给数字人的文字（含身份标签与偶发动作提示） */
function buildContent(item) {
  const label = TIER_LABEL[item.tier] ? `${TIER_LABEL[item.tier]}·` : '';
  let body;
  if (item.kind === 'gift') body = `【送礼】${label}${item.user} 送出了「${item.gift}」！`;
  else if (item.kind === 'follow') body = `【关注】${item.user} 关注了你`;
  else if (item.kind === 'enter') body = `【进房】${label}${item.user} 进入直播间`;
  else if (item.kind === 'topic') body = `【弹幕热点】好多观众都在刷「${item.topic}」（约${item.count}条，比如"${item.samples[0] || ''}"）。请围绕这个话题整体回应一次，一两句话，禁止逐条回复每条弹幕。`;
  else if (item.kind === 'idle') body = `【闲场】弹幕有点少，主动聊聊：${item.text}`;
  else body = `【弹幕】${label}${item.user}：${item.text}`;
  return body; // 文本通道不带动作提示（动作提示会被读出来；动作走语音弹幕通道）
}

/** 实际发送一条文字给数字人（乐观置忙 + 等她开口） */
function deliver(s, item, now) {
  const content = buildContent(item);
  try {
    s.ws.send(JSON.stringify({ type: 99, payload: { text_msg: { content } } }));
    s.sentCount += 1;
    s.lastSentAt = now;
    // 乐观置"在说话"；并要求先观察到她开口，才恢复"静音即放行"的判定（防打断）
    s.botTalking = true; s.talkingChangedAt = now; s.talkingSeenAt = now;
    s.awaitReply = true; s.awaitSince = now;
    emit(s, 'sent', {
      id: item.id, kind: item.kind || 'dm', user: item.user, text: item.text,
      tier: item.tier, gift: item.gift || null, act: item.act || null,
      topic: item.topic || null, count: item.count || null, samples: item.samples || null,
      voice: false, manual: !!item.manual, total: s.sentCount,
    });
  } catch (e) {
    emit(s, 'ws_error', { message: '发送失败: ' + e.message });
  }
}

/** 发送一条语音弹幕：通知前端把 TTS 音频经发布音轨"说"给她听（官方语音控制通道） */
function deliverVoice(s, item, now) {
  s.sentCount += 1;
  s.lastSentAt = now;
  s.voiceBusy = true;
  s.voiceBusyUntil = now + 20000; // 安全上限：前端失联也最多阻塞 20s
  s.botTalking = true; s.talkingChangedAt = now; s.talkingSeenAt = now;
  s.awaitReply = true; s.awaitSince = now;
  emit(s, 'sent', {
    id: item.id, kind: 'dm', user: item.user, text: item.text, tier: item.tier,
    act: item.act || null, voice: true, url: item.voiceUrl, manual: !!item.manual, total: s.sentCount,
  });
  emit(s, 'voice_play', { id: item.id, url: item.voiceUrl, user: item.user, text: item.text, tier: item.tier });
}

/* 话题聚合（vtuber 机制）：普通弹幕积压时 LLM 聚类，统一回应一次 */
const TOPIC_SYSTEM = `你是直播间弹幕话题聚合器。把这批弹幕聚类，选出讨论人数最多的一个话题。
要求：
- topic 必须具体（如"今天吃了什么"、"求转圈"、"夸声音好听"），禁止"大家刷的弹幕"、"主播相关互动"这类空泛概括
- count 只统计真正属于该话题的弹幕；samples 只放属于该话题的弹幕原文
- 如果弹幕彼此无关，就挑出现最多的一小类，其余忽略
输出 JSON: {"topic":"不超过10字的话题名","count":属于该话题的弹幕条数,"samples":["代表弹幕1","代表弹幕2","代表弹幕3"]}
只输出 JSON。`;

async function aggregateTopic(s, batch) {
  s.topicBusy = true;
  for (const b of batch) { const i = s.queue.indexOf(b); if (i >= 0) s.queue.splice(i, 1); }
  let topic = '大家刷的弹幕', count = batch.length, samples = batch.slice(0, 3).map((b) => b.text);
  try {
    const r = await llmJson(TOPIC_SYSTEM, batch.map((b) => `${b.user}: ${b.text}`).join('\n'), 300);
    topic = String(r.topic || topic).slice(0, 16);
    count = Math.max(1, Math.min(Number(r.count) || count, batch.length));
    samples = (Array.isArray(r.samples) && r.samples.length ? r.samples : samples).map((x) => String(x).slice(0, 40)).slice(0, 3);
  } catch (e) { console.warn('[topic] 聚合失败，降级直发:', e.message); }
  emit(s, 'topic', { topic, count, total: batch.length, samples, ids: batch.map((b) => b.id) });
  if (!s.closed && s.ws && s.ws.readyState === 1) {
    deliver(s, { id: ++s.dmSeq, kind: 'topic', user: '弹幕热点', tier: 'new', text: `「${topic}」`, topic, count, samples, manual: false }, Date.now());
  }
  s.topicBusy = false;
}

/* 闲场话题池（vtuber 的 PATIENCE 机制；记忆图谱换成固定话题池） */
const IDLE_TOPICS = [
  '今天上课发生的搞笑事', '最近新买的小玩意', '昨晚做的奇怪的梦', '最近在追的番剧',
  '今天食堂吃到的神秘料理', '周末想去哪里玩', '最近学会的新技能', '房间里新添的玩偶',
  '最近单曲循环的歌', '减肥又失败的经历', '和室友的沙雕日常', '小时候的糗事',
];

function sendIdle(s, now) {
  const t = IDLE_TOPICS[Math.floor(Math.random() * IDLE_TOPICS.length)];
  emit(s, 'idle_topic', { topic: t });
  deliver(s, { id: ++s.dmSeq, kind: 'idle', user: 'ringring', tier: 'new', text: t, manual: false }, now);
}

function startLoops(s) {
  // ① 弹幕上屏（持续滚屏营造氛围，节奏带抖动）；按身份概率决定是否进待回复池
  //    榜一/榜单必进，铁粉 50%，新粉 35%，提问 +30%（vtuber 入队策略）
  const genLoop = () => {
    if (s.closed) return;
    try {
      if (s.state === 'bot_ready' && s.engineOn) {
        const d = nextDanmaku(s);
        const isQ = /[?？]|吗$|什么|为什么|怎么|多少|几点|哪/.test(d.text);
        const base = (d.tier === 'top1' || d.tier === 'topn') ? 1 : d.tier === 'iron' ? 0.5 : 0.35;
        // 软背压：池满时只上屏不入池（回复吞吐 ~15s/条，硬塞只会过期浪费）
        const wantQueue = s.queue.length < QUEUE_MAX && Math.random() < Math.min(base + (isQ ? 0.3 : 0), 1);
        enqueue(s, { ...d, manual: false }, wantQueue);
      }
    } finally {
      s.genTimer = setTimeout(genLoop, GEN_INTERVAL + Math.random() * 2000);
    }
  };
  s.genTimer = setTimeout(genLoop, 1500);

  // ①b 房间事件：平均约每 15~20s 一个（进房/关注/送礼，差异化决定是否喂给数字人）
  s.evtTimer = setInterval(() => {
    if (s.closed || s.state !== 'bot_ready' || !s.engineOn) return;
    if (Math.random() > 0.35) return;
    const ev = makeRoomEvent(s);
    if (ev) enqueue(s, { ...ev, manual: false });
  }, 6000);

  // ② 翻牌调度（并发1）：距上次发送 ≥ SEND_INTERVAL 且她说完（静音1s）才发下一条
  //    "在说话"由前端监听她的音频电平上报（/talking）；上报失联 >6s 退化为纯间隔节流
  //    优先级：手动 > 礼物(按身份) > 身份等级+先到先得；60s 过期；积压 → 话题聚合；池空过久 → 闲场
  s.sendTimer = setInterval(() => {
    if (s.closed || s.state !== 'bot_ready' || s.topicBusy) return;
    if (!s.ws || s.ws.readyState !== 1) return;
    const now = Date.now();
    // 弹幕时效：过期丢弃（"主播没看到"是合理人设）；已合成的语音弹幕不过期（合成有成本，必播）
    const before = s.queue.length;
    s.queue = s.queue.filter((q) => q.manual || q.kind === 'gift' || q.voiceReady || now - q.ts <= DM_MAX_AGE);
    if (s.queue.length < before) emit(s, 'expired', { count: before - s.queue.length });

    if (now - s.lastSentAt < SEND_INTERVAL) return;
    if (s.voiceBusy && now < s.voiceBusyUntil) return; // 语音弹幕播放中，等前端回执
    // 防打断：发出后必须先观察到她开口（最多等 8s），否则"听完→思考→开口"的
    // 静音空档会被误判为"说完了"，下一条恰好打断她刚出口的回复
    if (s.awaitReply) {
      if (now - s.awaitSince < 8000) return;
      s.awaitReply = false; // 8s 没开口视为不回复这条，继续
    }
    const fresh = now - s.talkingSeenAt < 6000;
    if (fresh && (s.botTalking || now - s.talkingChangedAt < 1600)) return; // 等说完+静音1.6s

    if (!s.queue.length) {
      // 闲场：45s 没发过任何东西 → 主动找话题（弹幕引擎关闭时也生效）
      if (now - Math.max(s.lastSentAt, s.onAirAt || 0) > PATIENCE) sendIdle(s, now);
      return;
    }
    // 翻牌优先级：① 手动 → ② 礼物(按身份) → ③ 语音弹幕(已合成) → ④ 话题聚合(积压≥4) → ⑤ 身份等级+先到先得
    const mi = s.queue.findIndex((q) => q.manual && (!q.voice || q.voiceReady)); // 手动语音弹幕等合成完
    if (mi >= 0) {
      const it = s.queue.splice(mi, 1)[0];
      if (it.voice) deliverVoice(s, it, now); else deliver(s, it, now);
      return;
    }
    const gifts = s.queue.filter((q) => q.kind === 'gift')
      .sort((a, b) => (TIER_RANK[a.tier] - TIER_RANK[b.tier]) || (a.ts - b.ts));
    if (gifts.length) {
      s.queue.splice(s.queue.indexOf(gifts[0]), 1);
      deliver(s, gifts[0], now);
      return;
    }
    const vReady = s.queue.filter((q) => q.voice && q.voiceReady).sort((a, b) => a.ts - b.ts)[0];
    if (vReady) {
      s.queue.splice(s.queue.indexOf(vReady), 1);
      deliverVoice(s, vReady, now);
      return;
    }
    // 未合成完的语音弹幕先跳过（不参与聚合与普通翻牌，等它就绪）
    const plain = s.queue.filter((q) => q.kind === 'dm' && !q.voice && (q.tier === 'iron' || q.tier === 'new'));
    if (plain.length >= TOPIC_THRESHOLD) { aggregateTopic(s, plain.slice(0, TOPIC_BATCH)); return; }
    const cands = s.queue.filter((q) => !q.voice);
    if (!cands.length) return;
    const pick = cands.sort((a, b) => (TIER_RANK[a.tier] - TIER_RANK[b.tier]) || (a.ts - b.ts))[0];
    s.queue.splice(s.queue.indexOf(pick), 1);
    deliver(s, pick, now);
  }, 500);

  // ③ 计费心跳（含说话状态，前端做"说话中"指示）
  s.tickTimer = setInterval(() => {
    if (s.closed || !s.onAirAt) return;
    const aliveSec = Math.floor((Date.now() - s.onAirAt) / 1000);
    emit(s, 'tick', { aliveSec, estCredits: Math.ceil(aliveSec / 2) * 3, maxDuration: s.maxDuration,
                      queued: s.queue.length, sent: s.sentCount, talking: !!s.botTalking });
  }, 2000);

  refillPool(); // 预热弹幕池
}

/* ------------------------------------------- 实时字幕：Fun-ASR 桥接 */
/**
 * Vidu 控制 WS 不返回识别文字，她的回复文字通过 DashScope fun-asr-realtime 转写：
 *   浏览器 --ws(/asr, PCM16k 二进制)--> 本服务 --wss(Bearer)--> DashScope
 * 协议：run-task -> task-started -> [binary audio...] -> result-generated* -> finish-task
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
  const conn = acceptWebSocket(req, socket, head);
  if (!conn) return;
  if (!DASH_KEY) {
    conn.sendText(JSON.stringify({ event: 'error', message: '未配置 dashscopeApiKey（config.json）' }));
    conn.close();
    return;
  }
  const taskId = crypto.randomBytes(16).toString('hex');
  const tag = `[asr ${taskId.slice(0, 6)}]`;
  const up = new MiniWS(ASR_WS_URL, { Authorization: `Bearer ${DASH_KEY}`, 'user-agent': 'vtuber-vidus1' });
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
      const sen = m.payload && m.payload.output && m.payload.output.sentence;
      if (sen && sen.text != null) {
        conn.sendText(JSON.stringify({ event: 'result', text: sen.text, sentence_end: sen.sentence_end === true }));
        if (sen.sentence_end === true && String(sen.text).trim()) {
          recentBotSpeech.push(String(sen.text).trim().slice(0, 48)); // 弹幕引擎"接话"素材
          if (recentBotSpeech.length > 8) recentBotSpeech.shift();
        }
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

/* ----------------------------------------------------------- HTTP 服务 */

const MIME = {
  '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8', '.json': 'application/json; charset=utf-8',
  '.png': 'image/png', '.jpg': 'image/jpeg', '.svg': 'image/svg+xml', '.ico': 'image/x-icon',
};

function sendJSON(res, status, obj) {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(obj));
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let data = '';
    req.on('data', (c) => { data += c; if (data.length > 1024 * 1024) { reject(new Error('body too large')); req.destroy(); } });
    req.on('end', () => { if (!data) return resolve({}); try { resolve(JSON.parse(data)); } catch (_) { reject(new Error('invalid JSON body')); } });
    req.on('error', reject);
  });
}

async function handleApi(req, res, url) {
  const parts = url.pathname.split('/').filter(Boolean);

  if (req.method === 'GET' && url.pathname === '/api/health') {
    try { await resolveHost(); } catch (_) {}
    return sendJSON(res, 200, {
      ...healthInfo, voice: VOICE, dmProvider: DM_PROVIDER, danmakuModel: DM_MODEL, dmKeyOk: !!DM_API.key,
      ttsKeyOk: !!TTS_KEY,
      sendIntervalMs: SEND_INTERVAL, queueMax: QUEUE_MAX, genIntervalMs: GEN_INTERVAL,
      activeSessions: sessions.size,
    });
  }

  /* 开播：创建 Vidu 会话（人设/形象/音色全部来自本文件夹） */
  if (req.method === 'POST' && url.pathname === '/api/live/start') {
    const host = await resolveHost();
    const payload = {
      call_mode: 'video',
      avatar: { persona: PERSONA, image_uri: getAvatarDataUri(), name: 'ringring', voice: VOICE },
    };
    const r = await vfetch(host, '/live/v1/lives', { method: 'POST', body: payload, timeoutMs: 120000, retries: 1 });
    if (!r.ok || !r.json || !r.json.live) {
      return sendJSON(res, 502, { error: 'create_live_failed', status: r.status, detail: r.json || r.text });
    }
    const liveId = String(r.json.live.id);
    const s = {
      liveId, createdAt: Date.now(), state: 'created', seq: 1,
      ws: null, attempt: 0, retryTimer: null, localHangup: false, closed: false,
      sse: new Set(), events: [],
      queue: [], dmSeq: 0, sentCount: 0, engineOn: true, onAirAt: null,
      maxDuration: (r.json.live.live_duration || 600),
      genTimer: null, evtTimer: null, sendTimer: null, tickTimer: null,
      lastSentAt: 0, botTalking: false, talkingChangedAt: 0, talkingSeenAt: 0,
      lastHadAct: false, topicBusy: false, voiceBusy: false, voiceBusyUntil: 0,
      awaitReply: false, awaitSince: 0,
      room: { present: new Set(), followed: new Set() }, // 房间状态：在场/已关注（事件链合理性）
    };
    sessions.set(liveId, s);
    emit(s, 'created', { live: r.json.live });
    return sendJSON(res, 200, { ...r.json, host });
  }

  /* 语音弹幕音频（WAV），前端播放/试听用 */
  if (req.method === 'GET' && parts[0] === 'api' && parts[1] === 'voice' && parts[2]) {
    const key = decodeURIComponent(parts[2]).replace(/\.wav$/i, '');
    const buf = voiceStore.get(key);
    if (!buf) return sendJSON(res, 404, { error: 'voice not found' });
    res.writeHead(200, { 'Content-Type': 'audio/wav', 'Cache-Control': 'max-age=600' });
    return res.end(buf);
  }

  if (parts[0] === 'api' && parts[1] === 'live' && parts.length >= 4) {
    const liveId = decodeURIComponent(parts[2]);
    const action = parts[3];
    const s = sessions.get(liveId);
    if (!s && action !== 'status') return sendJSON(res, 404, { error: 'unknown live_id' });

    if (req.method === 'POST' && action === 'connect') {
      if (!s.ws && !s.retryTimer && !s.closed) { setState(s, 'connecting_ws'); openControlWS(s); }
      return sendJSON(res, 202, { ok: true, state: s.state });
    }

    if (req.method === 'GET' && action === 'events') {
      res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8', 'Cache-Control': 'no-store', Connection: 'keep-alive' });
      res.write(': connected\n\n');
      for (const evt of s.events.slice(-30)) res.write(`data: ${JSON.stringify(evt)}\n\n`);
      s.sse.add(res);
      const ka = setInterval(() => { try { res.write(': ka\n\n'); } catch (_) {} }, 15000);
      req.on('close', () => { clearInterval(ka); s.sse.delete(res); });
      return;
    }

    /* 手动弹幕：入队（优先发送），与引擎弹幕走同一条调度链路 */
    if (req.method === 'POST' && action === 'danmaku') {
      const body = await readBody(req);
      const text = typeof body.text === 'string' ? body.text.trim().slice(0, 60) : '';
      const user = (typeof body.user === 'string' && body.user.trim()) ? body.user.trim().slice(0, 12) : '你';
      const tier = ['top1', 'topn', 'iron', 'new'].includes(body.tier) ? body.tier : 'iron';
      if (!text) return sendJSON(res, 400, { error: 'text 不能为空' });
      if (s.state !== 'bot_ready') return sendJSON(res, 409, { error: '数字人未上线' });
      const wantVoice = !!body.voice && !!TTS_KEY; // 手动语音弹幕：合成后经音频通道喂入
      enqueue(s, { kind: 'dm', user, text, tier, manual: true, voice: wantVoice });
      return sendJSON(res, 200, { ok: true, queued: s.queue.length, voice: wantVoice });
    }

    /* 手动房间事件：送礼/关注/进房（与引擎模拟事件同一条链路，manual 最优先） */
    if (req.method === 'POST' && action === 'event') {
      const body = await readBody(req);
      const ev = ['gift', 'follow', 'enter'].includes(body.event) ? body.event : null;
      if (!ev) return sendJSON(res, 400, { error: 'event 必须是 gift/follow/enter' });
      if (s.state !== 'bot_ready') return sendJSON(res, 409, { error: '数字人未上线' });
      const user = (typeof body.user === 'string' && body.user.trim()) ? body.user.trim().slice(0, 12) : '你';
      const tier = ['top1', 'topn', 'iron', 'new'].includes(body.tier) ? body.tier : 'iron';
      let item;
      if (ev === 'gift') {
        const gift = (typeof body.gift === 'string' && body.gift.trim()) ? body.gift.trim().slice(0, 12) : '小心心×10';
        item = { kind: 'gift', user, tier, gift, text: `送出了「${gift}」` };
      } else if (ev === 'follow') {
        item = { kind: 'follow', user, tier, text: '关注了主播' };
      } else {
        item = { kind: 'enter', user, tier, text: '进入直播间' };
      }
      enqueue(s, { ...item, manual: true });
      return sendJSON(res, 200, { ok: true, queued: s.queue.length });
    }

    /* 语音弹幕播放完毕回执：她刚听完，重置"等开口"计时（听完→思考→开口有数秒空档） */
    if (req.method === 'POST' && action === 'voice-done') {
      s.voiceBusy = false;
      s.botTalking = true; s.talkingChangedAt = Date.now(); s.talkingSeenAt = Date.now();
      s.awaitReply = true; s.awaitSince = Date.now();
      return sendJSON(res, 200, { ok: true });
    }

    /* 前端上报数字人说话状态（音频电平检测），用于"等她说完再发下一条" */
    if (req.method === 'POST' && action === 'talking') {
      const body = await readBody(req);
      s.botTalking = !!body.on;
      s.talkingChangedAt = Date.now();
      s.talkingSeenAt = Date.now();
      if (s.botTalking) s.awaitReply = false; // 她开口了，恢复"说完静音即放行"判定
      return sendJSON(res, 200, { ok: true });
    }

    /* 弹幕引擎开关 */
    if (req.method === 'POST' && action === 'engine') {
      const body = await readBody(req);
      s.engineOn = !!body.on;
      emit(s, 'engine', { on: s.engineOn });
      return sendJSON(res, 200, { ok: true, on: s.engineOn });
    }

    if (req.method === 'POST' && action === 'hangup') {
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

  return sendJSON(res, 404, { error: 'not found', path: url.pathname });
}

function serveStatic(req, res, url) {
  let p = decodeURIComponent(url.pathname);
  if (p === '/') p = '/index.html';
  if (p === '/assets/avatar') {
    const buf = fs.readFileSync(path.join(ROOT, 'ringring_new.png'));
    res.writeHead(200, { 'Content-Type': 'image/png', 'Cache-Control': 'no-store' });
    return res.end(buf);
  }
  const full = path.normalize(path.join(PUBLIC_DIR, p));
  if (!full.startsWith(PUBLIC_DIR) || !fs.existsSync(full) || !fs.statSync(full).isFile()) {
    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    return res.end('404');
  }
  res.writeHead(200, { 'Content-Type': MIME[path.extname(full).toLowerCase()] || 'application/octet-stream', 'Cache-Control': 'no-store' });
  res.end(fs.readFileSync(full));
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  try {
    if (url.pathname.startsWith('/api/')) return await handleApi(req, res, url);
    return serveStatic(req, res, url);
  } catch (e) {
    console.error('[http]', url.pathname, e);
    try { sendJSON(res, 500, { error: e.message }); } catch (_) {}
  }
});

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, `http://localhost:${PORT}`);
  if (url.pathname === '/asr') return handleAsrBridge(req, socket, head, url);
  socket.destroy();
});

function shutdown() {
  console.log('\n[exit] 正在为所有活跃会话发送挂断，避免空烧积分...');
  for (const s of sessions.values()) { if (!s.closed) sendHangup(s, 'server_shutdown'); }
  setTimeout(() => process.exit(0), 600);
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

server.listen(PORT, () => {
  console.log(`\n  ringring 直播间雏形 → http://localhost:${PORT}`);
  console.log(`  音色: ${VOICE || '(未配置)'} | 弹幕模型: ${DM_PROVIDER}/${DM_MODEL} | 发送节流: ${SEND_INTERVAL}ms | 队列上限: ${QUEUE_MAX}`);
  console.log(`  计费提醒: 数字人上线后 3积分/2秒，单场上限 600 秒，下播(Ctrl+C)自动挂断\n`);
  resolveHost().catch((e) => console.warn('[host] 预探测失败（开播时会重试）:', e.message));
});
