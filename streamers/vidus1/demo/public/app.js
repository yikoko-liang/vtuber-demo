/**
 * Vidu S1 实时互动数字人 Demo —— 共享前端逻辑
 * window.DEMO_MODE = 'call' | 'play'
 *   call: 微信风全屏视频通话（摄像头+麦克风，均可独立开关）
 *   play: 左侧共享游戏画面 + 右侧竖版数字人（屏幕画面+麦克风）
 *
 * 页面状态（body class）: precall -> connecting -> live -> (结束回到 precall)
 */
'use strict';

const MODE = ['play', 'watch'].includes(window.DEMO_MODE) ? window.DEMO_MODE : 'call';
const $ = (id) => document.getElementById(id);

const ui = {
  startBtn: $('startBtn'), hangupBtn: $('hangupBtn'),
  micBtn: $('micBtn'), micLabel: $('micLabel'),
  camBtn: $('camBtn'), camLabel: $('camLabel'),
  pickScreenBtn: $('pickScreenBtn'),
  botVideo: $('botVideo'), localPreview: $('localPreview'),
  pipWrap: $('pipWrap'), playGrid: $('playGrid'), screenPh: $('screenPh'),
  timer: $('timer'), credits: $('credits'),
  steps: $('steps'), logBox: $('logBox'), billing: $('billing'),
  voiceSel: $('voiceSel'), voiceCustom: $('voiceCustom'),
  personaText: $('personaText'), personaReset: $('personaReset'),
  healthBadge: $('healthBadge'), creditsBadge: $('creditsBadge'),
  errBox: $('errBox'),
  chatInput: $('chatInput'), chatSend: $('chatSend'),
};

const state = {
  engine: null, liveId: null, rtc: null, sse: null,
  micMuted: false, camOff: false,
  screenTrack: null,
  // watch 模式：本地视频作为输入源（不采集麦克风）
  videoReady: false, videoURL: null,
  customVideoTrack: null, customAudioTrack: null,
  videoAsrTrack: null, // 视频音轨的克隆，供字幕转写
  canvasTimer: null,   // canvas 供帧循环（保证等待期也持续有画面帧）
  autoResumeAt: null,  // 内部原因断线后自动重连的续播位置
  autoRecalls: 0,      // 本轮自动重连次数（防死循环）
  startedAt: 0, maxDuration: 600, timerHandle: null,
  running: false, remoteVideos: {}, defaultPersona: '',
  asr: [], // [{ws, ctx, src, proc}] 每个字幕通道一份
  botAsrTimer: null,
};

/* ------------------------------------------------------------- 小工具 */

function log(msg, cls = '') {
  const t = new Date().toTimeString().slice(0, 8);
  const div = document.createElement('div');
  const ts = document.createElement('span'); ts.className = 't'; ts.textContent = t;
  const body = document.createElement('span'); if (cls) body.className = cls; body.textContent = msg;
  div.appendChild(ts); div.appendChild(body);
  ui.logBox.appendChild(div);
  ui.logBox.scrollTop = ui.logBox.scrollHeight;
  console.log(`[demo ${t}]`, msg);
}

function setBody(phase) { // precall | connecting | live
  document.body.classList.remove('precall', 'connecting', 'live');
  document.body.classList.add(phase);
}

const STEP_DEFS = {
  play: [['create', '创建数字人会话'], ['rtc', '加入 RTC 频道并推流（屏幕+麦克风）'], ['bot', '等待 ringring 上线（自动重试）'], ['live', '陪玩进行中']],
  watch: [['create', '创建数字人会话'], ['rtc', '加入 RTC 频道并推流（视频画面+声音）'], ['bot', '等待 ringring 上线（自动重试）'], ['live', '就绪 · 点「开始陪看」播放']],
  call: [['create', '创建数字人会话'], ['rtc', '加入 RTC 频道并推流（摄像头+麦克风）'], ['bot', '等待 ringring 上线（自动重试）'], ['live', '通话进行中']],
}[MODE];

function renderSteps() {
  ui.steps.innerHTML = STEP_DEFS.map(([k, label]) =>
    `<div class="step" data-k="${k}"><span class="dot"></span><span>${label}</span></div>`).join('');
}
function setStep(k, cls) {
  const el = ui.steps.querySelector(`[data-k="${k}"]`);
  if (el) { el.classList.remove('doing', 'done', 'fail'); if (cls) el.classList.add(cls); }
}

function fmtDur(s) { return `${String(Math.floor(s / 60)).padStart(2, '0')}:${String(s % 60).padStart(2, '0')}`; }

async function api(path, opts = {}) {
  const res = await fetch(path, {
    method: opts.method || 'GET',
    headers: { 'Content-Type': 'application/json' },
    body: opts.body ? JSON.stringify(opts.body) : undefined,
  });
  const json = await res.json().catch(() => ({}));
  if (!res.ok) throw Object.assign(new Error(json.error || `HTTP ${res.status}`), { detail: json, status: res.status });
  return json;
}

/* --------------------------------------------------------- 错误人性化 */

function friendlyError(e) {
  const d = (e && e.detail) || {};
  const inner = d.detail || d; // /api/live/start 失败时: {error, status, detail:{code, reason, message}}
  const reason = inner && (inner.reason || inner.code);
  const message = (inner && inner.message) || '';
  if (reason === 'CreditInsufficient' || /insufficient credits/i.test(message)) {
    return '💰 账户积分不足：创建会话要求余额 ≥ 45 积分（计费 3 积分 / 2 秒）。请到 platform.vidu.cn 控制台充值或领取试用积分后重试（新用户可领 1000 试用积分，S1 内测用户请联系客户经理开通）。';
  }
  if (d.status === 401) return '🔑 API Key 无效或已过期（HTTP 401），请检查 demo/config.json 中的 apiKey。';
  if (d.status === 403) return '🚫 无权限（HTTP 403）：请确认使用的是创建会话的同一个 API Key。';
  if (d.status === 404) return '会话不存在或已过期（HTTP 404），请重新开始。';
  if (/aborted/i.test((e.message || '') + message)) return '⏱️ 请求 Vidu 接口超时（创建会话偶发较慢，服务端已自动重试）。请再点一次开始。';
  if (/fetch failed|network/i.test(e.message || '')) return '🌐 网络异常：本地服务无法连接 Vidu API，请检查网络。';
  return null;
}

function showError(e) {
  const friendly = friendlyError(e);
  const raw = e.detail ? JSON.stringify(e.detail).slice(0, 400) : (e.message || String(e));
  ui.errBox.innerHTML = '';
  const main = document.createElement('div');
  main.textContent = friendly || `启动失败：${e.message || e}`;
  ui.errBox.appendChild(main);
  const rawEl = document.createElement('div');
  rawEl.className = 'raw'; rawEl.textContent = raw;
  ui.errBox.appendChild(rawEl);
  ui.errBox.classList.add('show');
}
function clearError() { ui.errBox.classList.remove('show'); ui.errBox.innerHTML = ''; }

/* --------------------------------------------------------- 积分余额 */

async function refreshCredits() {
  try {
    const c = await api('/api/credits');
    const total = Number(c.total || 0);
    ui.creditsBadge.style.display = '';
    ui.creditsBadge.textContent = `积分余额 ${total}`;
    ui.creditsBadge.classList.remove('ok', 'warn', 'err');
    ui.creditsBadge.classList.add(total >= 45 ? 'ok' : 'err');
    ui.creditsBadge.title = total < 45 ? '创建会话需要 ≥45 积分' : '';
    return total;
  } catch (e) {
    ui.creditsBadge.style.display = 'none';
    return null;
  }
}

/* ------------------------------------------- play 模式：屏幕画面当摄像头 */
/**
 * Web 版 ARTC SDK（7.1.9）没有公开自定义视频源 API，
 * 这里在 SDK 采集之前替换 getUserMedia：凡请求视频轨，返回屏幕共享轨
 * （音频请求原样放行，仍采集真实麦克风）。推给数字人的"摄像头"即游戏画面。
 */
const originalGUM = navigator.mediaDevices.getUserMedia.bind(navigator.mediaDevices);

/* ---------------------------------------- WebRTC 层截获远端音频轨 */
/**
 * RTC SDK 可能用内部 WebAudio 播放远端音频（页面上没有可见的 <audio> 元素），
 * 因此在 RTCPeerConnection 层挂钩：所有入站音频轨（即数字人的声音）都会被记录，
 * 供字幕的 bot 通道使用。必须在 SDK 建连前安装（app.js 加载时即安装）。
 */
const remoteAudioTracks = new Set();
(function hookRTCPeerConnection() {
  const Orig = window.RTCPeerConnection;
  if (!Orig || Orig.__viduDemoHooked) return;
  function Hooked(...args) {
    const pc = new Orig(...args);
    pc.addEventListener('track', (ev) => {
      if (ev.track && ev.track.kind === 'audio') {
        remoteAudioTracks.add(ev.track);
        ev.track.addEventListener('ended', () => remoteAudioTracks.delete(ev.track));
        console.log('[demo] 截获远端音频轨:', ev.track.id);
      }
    });
    return pc;
  }
  Hooked.prototype = Orig.prototype;
  Object.setPrototypeOf(Hooked, Orig);
  Hooked.__viduDemoHooked = true;
  window.RTCPeerConnection = Hooked;
})();
/**
 * 自定义音视频源补丁（play/watch 模式共用）：
 *   - 视频请求：返回 state.customVideoTrack（play=屏幕轨 / watch=视频文件画面轨）
 *   - 音频请求：有 state.customAudioTrack 时返回它（watch=视频声音+麦克风混音），
 *               否则放行采集真实麦克风
 */
function installCustomAV() {
  navigator.mediaDevices.getUserMedia = async (constraints) => {
    const wantV = !!(constraints && constraints.video);
    const wantA = !!(constraints && constraints.audio);
    const customV = wantV && state.customVideoTrack && state.customVideoTrack.readyState === 'live';
    const customA = wantA && state.customAudioTrack && state.customAudioTrack.readyState === 'live';
    if (!customV && !customA) return originalGUM(constraints);
    const tracks = [];
    if (wantA) {
      if (customA) tracks.push(state.customAudioTrack);
      else {
        const a = await originalGUM({ audio: constraints.audio });
        tracks.push(...a.getAudioTracks());
      }
    }
    if (customV) tracks.push(state.customVideoTrack);
    log(`已向 RTC SDK 提供自定义源（${customV ? '视频画面' : ''}${customV && customA ? ' + ' : ''}${customA ? '混音音频' : ''}）`);
    return new MediaStream(tracks);
  };
}

/* --------------------------------- watch 模式：本地视频文件作为输入源 */

function loadVideoFile(f) {
  if (state.videoURL) { try { URL.revokeObjectURL(state.videoURL); } catch (_) {} }
  state.videoURL = URL.createObjectURL(f);
  const el = ui.localPreview;
  el.src = state.videoURL;
  el.loop = false;         // 播完即止，不循环
  el.muted = false;
  el.volume = 0.9;
  state.videoReady = true;
  if (ui.playGrid) ui.playGrid.classList.add('sharing');
  ui.startBtn.disabled = false;
  ui.startBtn.textContent = '📞 呼叫 ringring';
  log(`已选择视频：${f.name}（${(f.size / 1024 / 1024).toFixed(1)}MB）。可先用播放器预览；点「呼叫 ringring」建立会话，她就绪后再点「开始陪看」正式播放。`);
}

/**
 * 构建观影输入轨（与播放解耦，且保证信号永不断流）：
 *  - 画面：canvas.captureStream 持续供帧 —— 待机期画首帧+提示字（Vidu 侧长时间无帧
 *    会触发输入饥饿保护、以 ai_output_closed 掐掉会话），播放后逐帧绘制视频画面
 *  - 声音：视频自身音轨（需短暂"点火"播放以生成轨道，随后立刻暂停归零）
 *  - 不采集麦克风；音轨另克隆一份给字幕转写
 */
async function setupWatchAV() {
  const el = ui.localPreview;
  el.muted = false;
  await el.play(); // 点击链路内，满足手势要求（点火取音轨，随后立刻暂停）
  const cap = el.captureStream ? el.captureStream() : (el.mozCaptureStream && el.mozCaptureStream());
  if (!cap) throw new Error('当前浏览器不支持 captureStream，请使用 Chrome');
  for (let i = 0; i < 20 && !cap.getAudioTracks().length && !cap.getVideoTracks().length; i++) {
    await new Promise((r) => setTimeout(r, 100));
  }
  el.pause();
  try { el.currentTime = 0; } catch (_) {}
  const aTrack = cap.getAudioTracks()[0] || null;
  if (!aTrack) log('该视频没有音轨：她只能看到画面，听不到声音', 'err');

  // canvas 供帧：15fps 持续输出，不受播放器暂停/拖动影响
  const vw = el.videoWidth || 1280;
  const vh = el.videoHeight || 720;
  const scale = Math.min(1280 / vw, 720 / vh, 1);
  const canvas = document.createElement('canvas');
  canvas.width = Math.round(vw * scale) || 1280;
  canvas.height = Math.round(vh * scale) || 720;
  const g = canvas.getContext('2d');
  if (state.canvasTimer) clearInterval(state.canvasTimer);
  state.canvasTimer = setInterval(() => {
    try {
      g.fillStyle = '#000';
      g.fillRect(0, 0, canvas.width, canvas.height);
      if (el.readyState >= 2) g.drawImage(el, 0, 0, canvas.width, canvas.height);
      if (el.paused && state.running) { // 静帧提示（保持供帧不断流，避免会话被输入保护掐掉）
        const text = el.ended ? '视频已播完' : (el.currentTime < 0.1 ? '视频即将开始…' : '已暂停');
        g.fillStyle = 'rgba(0,0,0,.45)';
        g.fillRect(0, canvas.height / 2 - 30, canvas.width, 60);
        g.fillStyle = '#fff';
        g.font = `${Math.round(canvas.height / 22)}px sans-serif`;
        g.textAlign = 'center';
        g.fillText(text, canvas.width / 2, canvas.height / 2 + 8);
      }
    } catch (_) {}
  }, 66);
  const canvasStream = canvas.captureStream(15);

  state.customVideoTrack = canvasStream.getVideoTracks()[0];
  state.customAudioTrack = aTrack; // 只推视频自身声音，不混麦克风
  state.videoAsrTrack = aTrack ? aTrack.clone() : null;
  log(`观影输入就绪：canvas 持续供帧${aTrack ? ' + 视频声音' : ''}（不采集麦克风）`, 'ok');
}

async function pickScreen() {
  const stream = await navigator.mediaDevices.getDisplayMedia({
    video: { frameRate: { ideal: 15, max: 30 }, width: { max: 1920 }, height: { max: 1080 } },
    audio: false,
  });
  const track = stream.getVideoTracks()[0];
  try { track.contentHint = 'detail'; } catch (_) {}
  if (state.screenTrack) { try { state.screenTrack.stop(); } catch (_) {} }
  state.screenTrack = track;
  state.customVideoTrack = track; // 供自定义源补丁使用
  ui.localPreview.srcObject = new MediaStream([track]);
  ui.localPreview.play().catch(() => {});
  ui.playGrid.classList.add('sharing');
  ui.startBtn.disabled = false;
  ui.startBtn.textContent = '🎮 开始陪玩';
  track.addEventListener('ended', () => {
    log('屏幕共享已被停止', 'err');
    if (state.running) hangup('屏幕共享停止');
    else {
      state.screenTrack = null;
      ui.playGrid.classList.remove('sharing');
      ui.startBtn.disabled = true;
      ui.startBtn.textContent = '🎮 开始陪玩（先选共享画面）';
    }
  });
  log(`已选择共享画面：${track.label || '(未知来源)'}`);
}

/* ------------------------------------------------------- 实时字幕气泡 */
/**
 * Vidu S1 控制 WebSocket 无识别文字返回（已核对文档，消息类型仅 conn_init/ack/hangup），
 * 字幕通过本地服务 /asr 桥接阿里云百炼 Fun-ASR 实时识别：
 *   user 通道：单独采集一路麦克风 -> PCM16k -> /asr?channel=user
 *   bot  通道：从页面上数字人音频轨截流       -> /asr?channel=bot
 */
const chatState = { els: { user: null, bot: null, media: null }, lastTs: 0 }; // 进行中的句子气泡（partial 原地更新）
const transcript = []; // 对话记录 [{t, who, text}]

/** 实时字幕落进右侧对话面板：说话中半透明，整句落定变实并计入记录 */
function bubbleUpdate(channel, text, isFinal) {
  if (!text) return;
  const list = $('chatList');
  if (list) {
    const empty = $('chatEmpty');
    if (empty) empty.remove();
    if (Date.now() - chatState.lastTs > 3 * 60 * 1000) { // 时间分隔条
      const chip = document.createElement('div');
      chip.className = 'chat-time';
      chip.textContent = new Date().toLocaleTimeString('zh-CN', { hour: '2-digit', minute: '2-digit' });
      list.appendChild(chip);
      chatState.lastTs = Date.now();
    }
    let el = chatState.els[channel];
    if (!el) {
      el = document.createElement('div');
      el.className = `cbubble ${channel === 'user' ? 'me' : channel === 'media' ? 'media' : 'bot'}`;
      list.appendChild(el);
      chatState.els[channel] = el;
    }
    el.textContent = text;
    el.classList.toggle('partial', !isFinal);
    if (isFinal) { chatState.els[channel] = null; chatState.lastTs = Date.now(); } // 下一句开新气泡
    list.scrollTop = list.scrollHeight;
  }
  if (isFinal) transcriptAdd(channel, text);
}

/* ------------------------------------------------------------ 对话记录 */

function transcriptAdd(channel, text) {
  const who = channel === 'user' ? '我' : channel === 'media' ? '视频' : 'ringring';
  const entry = { t: Date.now(), who, text };
  transcript.push(entry);
  const count = $('tsCount');
  if (count) count.textContent = `(${transcript.length})`;
}

function transcriptText() {
  const head = `# ringring 对话记录（${MODE === 'play' ? '游戏陪玩' : '视频通话'}）\n# 导出时间：${new Date().toLocaleString('zh-CN')}\n\n`;
  return head + transcript.map(e => `[${new Date(e.t).toTimeString().slice(0, 8)}] ${e.who}：${e.text}`).join('\n') + '\n';
}

function transcriptExport() {
  if (!transcript.length) { log('对话记录为空'); return; }
  const blob = new Blob([transcriptText()], { type: 'text/plain;charset=utf-8' });
  const a = document.createElement('a');
  a.href = URL.createObjectURL(blob);
  const d = new Date();
  a.download = `ringring对话_${MODE}_${d.getFullYear()}${String(d.getMonth() + 1).padStart(2, '0')}${String(d.getDate()).padStart(2, '0')}-${String(d.getHours()).padStart(2, '0')}${String(d.getMinutes()).padStart(2, '0')}.txt`;
  a.click();
  URL.revokeObjectURL(a.href);
}

/** 文字聊天：经服务端走控制 WebSocket 发 type 99 text_msg（文档《通过文字聊天》） */
async function sendTextMsg() {
  if (!ui.chatInput) return;
  const content = ui.chatInput.value.trim();
  if (!content || !state.running || !state.liveId) return;
  ui.chatInput.value = '';
  // 立即上屏为独立气泡并计入记录（不干扰进行中的语音 partial 气泡）
  const inFlight = chatState.els.user;
  chatState.els.user = null;
  bubbleUpdate('user', `⌨️ ${content}`, true);
  chatState.els.user = inFlight;
  try {
    await api(`/api/live/${state.liveId}/say`, { method: 'POST', body: { content } });
  } catch (e) {
    log(`文字消息发送失败: ${e.message}`, 'err');
  }
}

function setChatInputEnabled(on) {
  if (ui.chatInput) ui.chatInput.disabled = !on;
  if (ui.chatSend) ui.chatSend.disabled = !on;
}

/** 挂断时把本次记录存到服务端 demo/transcripts/ 下（重启不丢） */
async function transcriptSaveServer() {
  if (!transcript.length || !state.liveId) return;
  try {
    const r = await api('/api/transcript', { method: 'POST', body: { live_id: state.liveId, scene: MODE, lines: transcript } });
    log(`对话记录已保存: ${r.file}`, 'ok');
  } catch (e) { log(`对话记录保存失败: ${e.message}`, 'err'); }
}

function startAsrChannel(channel, track, ownedStream) {
  try {
    const ws = new WebSocket(`ws://${location.host}/asr?channel=${channel}`);
    ws.binaryType = 'arraybuffer';
    ws.onmessage = (ev) => {
      let m; try { m = JSON.parse(ev.data); } catch (_) { return; }
      if (m.event === 'result') bubbleUpdate(channel, m.text, m.sentence_end);
      else if (m.event === 'ready') log(`字幕通道已就绪（${channel === 'user' ? '我' : 'ringring'}）`, 'ok');
      else if (m.event === 'error') log(`字幕(${channel}): ${m.message}`, 'err');
    };
    ws.onerror = () => log(`字幕(${channel}) 连接错误`, 'err');

    const stream = new MediaStream([track]);
    let dummyEl = null;
    if (channel === 'bot') {
      // Chrome 特性：远端音频轨需挂在媒体元素上，WebAudio 才能取到数据（静音不外放，不影响 SDK 播放）
      dummyEl = new Audio();
      dummyEl.srcObject = stream;
      dummyEl.muted = true;
      dummyEl.play().catch(() => {});
    }
    const ctx = new (window.AudioContext || window.webkitAudioContext)({ sampleRate: 16000 });
    const src = ctx.createMediaStreamSource(stream);
    const proc = ctx.createScriptProcessor(4096, 1, 1);
    const mute = ctx.createGain();
    mute.gain.value = 0;
    src.connect(proc); proc.connect(mute); mute.connect(ctx.destination);
    proc.onaudioprocess = (e) => {
      if (ws.readyState !== 1) return;
      if (channel === 'user' && state.micMuted) return; // 静音时同步暂停本侧转写
      const f = e.inputBuffer.getChannelData(0);
      const i16 = new Int16Array(f.length);
      for (let i = 0; i < f.length; i++) {
        const s = Math.max(-1, Math.min(1, f[i]));
        i16[i] = s < 0 ? s * 0x8000 : s * 0x7fff;
      }
      ws.send(i16.buffer);
    };
    state.asr.push({ channel, ws, ctx, src, proc, ownedStream, dummyEl });
    log(`字幕采集已启动（${channel}，${track.label || track.id || 'audio track'}）`);
  } catch (e) {
    log(`字幕(${channel}) 启动失败: ${e.message}`, 'err');
  }
}

/** 找数字人音频轨：优先 WebRTC 层截获的入站音频轨，其次页面媒体元素 */
function findBotAudioTrack() {
  // 1. RTCPeerConnection 钩子截获的远端音频（最可靠：只要能听到她就有）
  for (const t of remoteAudioTracks) {
    if (t.readyState === 'live') return t;
  }
  // 2. botVideo 的媒体流
  const so = ui.botVideo.srcObject;
  if (so && typeof so.getAudioTracks === 'function' && so.getAudioTracks().length) {
    return so.getAudioTracks()[0];
  }
  // 3. SDK 创建的其他媒体元素
  for (const el of document.querySelectorAll('audio, video')) {
    if (el === ui.localPreview) continue;
    const s = el.srcObject;
    if (s && s.getAudioTracks && s.getAudioTracks().length) return s.getAudioTracks()[0];
  }
  return null;
}

async function startSubtitles() {
  if (state.asr.length || state.botAsrTimer) return; // 幂等
  log('启动实时字幕...');
  if (MODE === 'watch') {
    // watch 模式：转写源是视频自身的音轨（media 通道，不采集麦克风）
    if (state.videoAsrTrack) startAsrChannel('media', state.videoAsrTrack);
    else log('字幕：视频无音轨，跳过片源转写');
  } else {
    // call/play：单独采集一路麦克风（与 RTC 采集互不影响）
    try {
      const mic = await originalGUM({ audio: { echoCancellation: true, noiseSuppression: true } });
      startAsrChannel('user', mic.getAudioTracks()[0], mic);
    } catch (e) {
      log(`字幕：麦克风采集失败 ${e.name} ${e.message}`, 'err');
    }
  }
  // 数字人侧：音频轨在数字人上线后才出现，轮询查找（最多 90 秒）
  let tries = 0;
  state.botAsrTimer = setInterval(() => {
    const track = findBotAudioTrack();
    if (track) {
      clearInterval(state.botAsrTimer); state.botAsrTimer = null;
      startAsrChannel('bot', track);
    } else if (++tries > 90) {
      clearInterval(state.botAsrTimer); state.botAsrTimer = null;
      log('字幕：未找到数字人音频轨，仅显示你这一侧的字幕', 'err');
    }
  }, 1000);
}

function stopSubtitles() {
  if (state.botAsrTimer) { clearInterval(state.botAsrTimer); state.botAsrTimer = null; }
  for (const a of state.asr) {
    try { a.proc.disconnect(); a.src.disconnect(); } catch (_) {}
    try { a.ctx.close(); } catch (_) {}
    try { a.ws.close(); } catch (_) {}
    if (a.dummyEl) { try { a.dummyEl.pause(); a.dummyEl.srcObject = null; } catch (_) {} }
    if (a.ownedStream) { try { a.ownedStream.getTracks().forEach(t => t.stop()); } catch (_) {} }
  }
  state.asr = [];
  // 未落定的半句：转正并计入记录（对话内容保留在面板里，不清空）
  for (const ch of ['user', 'bot', 'media']) {
    const el = chatState.els[ch];
    if (el) {
      el.classList.remove('partial');
      if (el.textContent) transcriptAdd(ch, el.textContent);
      chatState.els[ch] = null;
    }
  }
}

/* --------------------------------------------------------------- RTC */

function setupEngine() {
  const AliRtcEngine = window.AliRtcEngine;
  AliRtcEngine.setLogLevel(2);
  const engine = AliRtcEngine.getInstance();
  state.engine = engine;

  engine.on('remoteUserOnLineNotify', (userId, elapsed) => log(`远端用户上线: ${userId}（${elapsed}s）`, 'ok'));
  engine.on('remoteUserOffLineNotify', (userId, reason) => log(`远端用户下线: ${userId}，原因码 ${reason}`));
  engine.on('bye', (code) => log(`已离开频道（bye, code=${code}）`));
  engine.on('videoSubscribeStateChanged', (userId, oldState, newState) => {
    log(`视频订阅状态: ${userId} ${oldState} -> ${newState}`);
    if (newState === 3) attachRemote(userId, 1);
    else if (newState === 1) detachRemote(userId);
  });
  engine.on('screenShareSubscribeStateChanged', (userId, oldState, newState) => {
    log(`屏幕流订阅状态: ${userId} ${oldState} -> ${newState}`);
    if (newState === 3) attachRemote(userId, 2);
    else if (newState === 1) detachRemote(userId);
  });
  engine.on('authInfoExpired', () => log('RTC 鉴权过期', 'err'));
  return engine;
}

/** 数字人画面可能来自 live-video-push-* / live-bot-*，优先渲染 video-push */
function attachRemote(userId, streamType) {
  state.remoteVideos[userId] = streamType;
  const preferred = Object.keys(state.remoteVideos).sort((a, b) => {
    const pa = a.startsWith('live-video-push') ? 0 : 1;
    const pb = b.startsWith('live-video-push') ? 0 : 1;
    return pa - pb;
  })[0];
  state.engine.setRemoteViewConfig(ui.botVideo, preferred, state.remoteVideos[preferred]);
  log(`渲染数字人画面: ${preferred}（type=${state.remoteVideos[preferred]}）`, 'ok');
}
function detachRemote(userId) {
  delete state.remoteVideos[userId];
  const rest = Object.keys(state.remoteVideos);
  if (rest.length) attachRemote(rest[0], state.remoteVideos[rest[0]]);
  else { try { state.engine.setRemoteViewConfig(null, userId, 1); } catch (_) {} }
}

/* --------------------------------------------------------------- 主流程 */

async function start() {
  ui.startBtn.disabled = true;
  clearError();
  ui.billing.textContent = '挂断后显示本次计费时长';
  renderSteps();
  let phase = 'create';
  try {
    const check = await window.AliRtcEngine.isSupported();
    if (!check.support) throw new Error('当前浏览器不支持 ARTC，请使用最新版 Chrome/Edge');

    if (MODE === 'play') {
      if (!(state.screenTrack && state.screenTrack.readyState === 'live')) await pickScreen();
      state.customVideoTrack = state.screenTrack;
      installCustomAV();
    } else if (MODE === 'watch') {
      if (!state.videoReady) throw new Error('请先选择要一起看的视频文件');
      await setupWatchAV();
      installCustomAV();
    }
    setBody('connecting');

    // 1. 创建会话
    setStep('create', 'doing');
    log('创建数字人会话...');
    const voice = ui.voiceCustom.value.trim() || ui.voiceSel.value;
    const created = await api('/api/live/start', {
      method: 'POST',
      body: { scene: MODE, voice, persona: ui.personaText.value },
    });
    state.liveId = String(created.live.id);
    state.rtc = created.rtc;
    state.maxDuration = created.live.live_duration || 600;
    setStep('create', 'done');
    log(`会话已创建 live_id=${state.liveId}，时长上限 ${state.maxDuration}s，接入点 ${created.host}`, 'ok');

    // 2. 加入 RTC 频道并推流
    phase = 'rtc';
    setStep('rtc', 'doing');
    const engine = setupEngine();
    await engine.joinChannel(state.rtc.token, state.rtc.user_id); // Base64 Token 单参数入会（Vidu 文档方式）
    log(`已加入频道，user_id=${state.rtc.user_id}`, 'ok');
    await engine.publishLocalAudioStream(true);  // 必推麦克风
    await engine.publishLocalVideoStream(true);  // call=摄像头 / play=屏幕画面
    if (MODE === 'call') engine.setLocalViewConfig(ui.localPreview, 1);
    setStep('rtc', 'done');

    // 推流就绪即启动字幕（不等 bot_ready：用户侧字幕立即可用，bot 侧音轨自动轮询）
    startSubtitles();

    // 3+4. 服务端托管 WS 信令，SSE 等待就绪
    phase = 'bot';
    setStep('bot', 'doing');
    await api(`/api/live/${state.liveId}/connect`, { method: 'POST' });
    openSSE();

    state.running = true;
    ui.hangupBtn.disabled = false;
  } catch (e) {
    console.error(e);
    log(`启动失败: ${e.message}`, 'err');
    showError(e);
    setStep(phase, 'fail');
    await teardown();
    setBody('precall');
    ui.startBtn.disabled = MODE === 'play' && !state.screenTrack;
  }
}

function openSSE() {
  const sse = new EventSource(`/api/live/${state.liveId}/events`);
  state.sse = sse;
  sse.onmessage = (ev) => {
    let evt; try { evt = JSON.parse(ev.data); } catch (_) { return; }
    handleServerEvent(evt);
  };
  sse.onerror = () => log('SSE 连接中断（浏览器会自动重连）');
}

function handleServerEvent(evt) {
  switch (evt.type) {
    case 'state':
      switch (evt.state) {
        case 'bot_preparing':
          setStep('bot', 'doing');
          log(`数字人准备中（video 模式必经流程），第 ${evt.attempt} 次重试...`);
          break;
        case 'bot_ready':
          setStep('bot', 'done'); setStep('live', 'doing');
          setBody('live');
          startTimer();
          if (!state.asr.length) startSubtitles(); // 双向实时字幕
          setChatInputEnabled(true); // 文字聊天可用
          log('ringring 已上线！（此刻开始计费）', 'ok');
          if (MODE === 'watch' && state.autoResumeAt != null) { // 自动重连后从断点续播
            const at = state.autoResumeAt;
            state.autoResumeAt = null;
            const el = ui.localPreview;
            try {
              el.currentTime = at;
              el.play().then(() => {
                const ptb = $('playTogetherBtn');
                if (ptb) ptb.style.display = 'none';
                log(`已自动续播（${fmtDur(Math.floor(at))} 处）`, 'ok');
              }).catch((e) => log(`续播失败，请手动点播放器: ${e.message}`, 'err'));
            } catch (e) { log(`续播失败: ${e.message}`, 'err'); }
          }
          break;
        case 'reconnecting':
          log('控制连接断开，服务端重连中...', 'err');
          break;
        case 'hungup': {
          log(`会话被服务端结束，原因: ${evt.reason}`, 'err');
          const INTERNAL = ['ai_output_closed', 'owner_taken_over', 'owner_lease_lost', 'provider_closed', 'sip_closed', 'prepared_sip_disconnected'];
          if (MODE === 'watch' && INTERNAL.includes(evt.reason) && state.autoRecalls < 3) {
            state.autoRecalls += 1;
            state.autoResumeAt = ui.localPreview.currentTime || 0;
            try { ui.localPreview.pause(); } catch (_) {}
            log(`Vidu 内部原因断开（${evt.reason}），2 秒后自动重连并从 ${fmtDur(Math.floor(state.autoResumeAt))} 续播（第 ${state.autoRecalls}/3 次）...`, 'err');
            finished(`内部断开，自动重连中（${evt.reason}）`, false);
            setTimeout(() => { if (!state.running) start(); }, 2000);
          } else {
            finished(`服务端结束会话（${evt.reason}）`, evt.reason !== 'user_end');
          }
          break;
        }
        case 'failed_permanent':
          log('初始化彻底失败（LIVE_CONN_INIT_FAILED）', 'err');
          finished('初始化失败，请重新开始', true);
          break;
        case 'gave_up':
          log(evt.hint || '多次重试仍未就绪', 'err');
          finished('等待数字人上线超时，请重新开始', true);
          break;
      }
      break;
    case 'retry_scheduled':
      log(`${evt.delayMs / 1000}s 后进行第 ${evt.attempt} 次重连（指数退避）`);
      break;
    case 'ws_error':
      log(`控制连接错误: ${evt.message}`, 'err');
      break;
    default:
      break;
  }
}

function startTimer() {
  if (state.timerHandle) return; // SSE 补发 bot_ready 时不重复启动
  state.startedAt = Date.now();
  state.timerHandle = setInterval(() => {
    const sec = Math.floor((Date.now() - state.startedAt) / 1000);
    ui.timer.textContent = fmtDur(sec);
    ui.credits.textContent = `≈ ${Math.ceil(sec / 2) * 3} 积分 · 上限 ${fmtDur(state.maxDuration)}`;
  }, 1000);
}

async function hangup(reasonText) {
  ui.hangupBtn.disabled = true;
  log(`挂断中...${reasonText ? '（' + reasonText + '）' : ''}`);
  transcriptSaveServer(); // 保存本次对话记录
  const id = state.liveId;
  try {
    const r = await api(`/api/live/${id}/hangup`, { method: 'POST' });
    if (r.billing) showBilling(r.billing);
  } catch (e) {
    log(`挂断请求失败: ${e.message}`, 'err');
  }
  finished('已挂断', false);
  setTimeout(async () => { // 结算可能有延迟，稍后再拉一次账单
    try { const b = await api(`/api/live/${id}/status`); showBilling(b); refreshCredits(); } catch (_) {}
  }, 3000);
}

function showBilling(b) {
  if (!b || !b.status) return;
  ui.billing.innerHTML =
    `状态 <b>${b.status}</b> ｜ 计费时长 <b>${b.billed_seconds ?? '-'}s</b>` +
    (b.billed_seconds ? ` ｜ 消耗 ≈ <b>${Math.ceil(Number(b.billed_seconds) / 2) * 3}</b> 积分` : '');
}

async function teardown() {
  stopSubtitles();
  if (state.sse) { state.sse.close(); state.sse = null; }
  if (state.timerHandle) { clearInterval(state.timerHandle); state.timerHandle = null; }
  const engine = state.engine;
  state.engine = null;
  state.remoteVideos = {};
  if (engine) {
    try { await engine.stopPreview(); } catch (_) {}
    try { await engine.leaveChannel(); } catch (_) {}
    try { engine.destroy(); } catch (_) {}
  }
  if (MODE === 'play') {
    navigator.mediaDevices.getUserMedia = originalGUM; // 还原
    if (state.screenTrack) { try { state.screenTrack.stop(); } catch (_) {} state.screenTrack = null; }
    state.customVideoTrack = null;
    ui.localPreview.srcObject = null;
    if (ui.playGrid) ui.playGrid.classList.remove('sharing');
  } else if (MODE === 'watch') {
    navigator.mediaDevices.getUserMedia = originalGUM; // 还原
    if (state.canvasTimer) { clearInterval(state.canvasTimer); state.canvasTimer = null; }
    if (state.customVideoTrack) { try { state.customVideoTrack.stop(); } catch (_) {} }
    if (state.customAudioTrack) { try { state.customAudioTrack.stop(); } catch (_) {} }
    if (state.videoAsrTrack) { try { state.videoAsrTrack.stop(); } catch (_) {} }
    state.customVideoTrack = null; state.customAudioTrack = null; state.videoAsrTrack = null;
    try { ui.localPreview.pause(); } catch (_) {} // 视频文件保留，可直接再次开始
    const ptb = $('playTogetherBtn');
    if (ptb) ptb.style.display = ''; // 复位，下次会话再次显示
  } else if (ui.localPreview) {
    ui.localPreview.srcObject = null;
  }
}

function finished(msg, abnormal) {
  state.running = false;
  teardown();
  setChatInputEnabled(false);
  setBody('precall');
  ui.hangupBtn.disabled = true;
  state.micMuted = false; state.camOff = false;
  updateMicUI(); updateCamUI();
  ui.timer.textContent = '00:00'; ui.credits.textContent = '';
  setStep('live', abnormal ? 'fail' : 'done');
  if (MODE === 'play') {
    ui.startBtn.disabled = true;
    ui.startBtn.textContent = '🎮 开始陪玩（先选共享画面）';
  } else if (MODE === 'watch') {
    ui.startBtn.disabled = !state.videoReady; // 视频文件还在，可直接再开
    ui.startBtn.textContent = state.videoReady ? '📞 呼叫 ringring' : '📞 呼叫 ringring（先选视频文件）';
  } else {
    ui.startBtn.disabled = false;
  }
  if (abnormal) showError(new Error(msg));
  log(msg, abnormal ? 'err' : 'ok');
}

/* ------------------------------------------------------- 麦克风/摄像头 */

function updateMicUI() {
  if (!ui.micBtn) return;
  ui.micBtn.classList.toggle('off', state.micMuted);
  if (ui.micLabel) ui.micLabel.textContent = state.micMuted ? '麦克风关' : '麦克风开';
}
function updateCamUI() {
  if (!ui.camBtn) return;
  ui.camBtn.classList.toggle('off', state.camOff);
  if (ui.camLabel) ui.camLabel.textContent = state.camOff ? '摄像头关' : '摄像头开';
  if (ui.pipWrap) ui.pipWrap.classList.toggle('cam-off', state.camOff);
}

/* --------------------------------------------------------------- 初始化 */

async function init() {
  renderSteps();
  setBody('precall');

  try {
    const h = await api('/api/health');
    if (h.keyOk) { ui.healthBadge.textContent = `✓ ${h.host}`; ui.healthBadge.classList.add('ok'); }
    else { ui.healthBadge.textContent = 'API 连接失败'; ui.healthBadge.classList.add('err'); ui.healthBadge.title = h.detail || ''; }
    if (h.defaultVoice) { // 已克隆的专属音色 -> 置顶并默认选中
      const opt = document.createElement('option');
      opt.value = h.defaultVoice;
      opt.textContent = `🔔 ringring 专属克隆音色（${h.defaultVoice}）`;
      ui.voiceSel.insertBefore(opt, ui.voiceSel.firstChild);
      ui.voiceSel.value = h.defaultVoice;
      log(`默认音色：克隆音色 ${h.defaultVoice}`);
    }
  } catch (_) {
    ui.healthBadge.textContent = '服务未连接'; ui.healthBadge.classList.add('err');
  }
  refreshCredits();

  try {
    const p = await api(`/api/persona?scene=${MODE}`);
    state.defaultPersona = p.defaultPersona || p.persona;
    ui.personaText.value = p.persona;
    if (p.source === 'file') log(`人设已从 persona_${MODE}.txt 加载（你保存过的版本）`);
  } catch (_) {}
  ui.personaReset.addEventListener('click', () => { ui.personaText.value = state.defaultPersona; });
  const saveBtn = $('personaSave');
  if (saveBtn) {
    saveBtn.addEventListener('click', async () => {
      try {
        const r = await api('/api/persona', { method: 'POST', body: { scene: MODE, persona: ui.personaText.value } });
        log(`人设已保存到 ${r.file}（重启不丢，之后默认使用）`, 'ok');
        saveBtn.textContent = '✓ 已保存';
        setTimeout(() => { saveBtn.textContent = '保存为默认'; }, 1500);
      } catch (e) { log(`保存失败: ${e.message}`, 'err'); }
    });
  }
  const fitBtn = $('fitBtn');
  if (fitBtn) { // 模块一：完整显示（contain，默认）⇄ 铺满裁切（cover）
    fitBtn.addEventListener('click', () => {
      const cover = ui.botVideo.classList.toggle('fit-cover');
      fitBtn.textContent = cover ? '画面：铺满' : '画面：完整';
    });
  }

  // 模块一：拖拽分隔条调节 视频/对话 宽度（记忆到 localStorage）
  const dragHandle = $('dragHandle');
  if (dragHandle) {
    const videopane = document.querySelector('.videopane');
    const saved = localStorage.getItem('callSplitPercent');
    if (saved && videopane) videopane.style.flexBasis = `${Math.min(75, Math.max(30, Number(saved)))}%`;
    let dragging = false;
    dragHandle.addEventListener('mousedown', (e) => {
      dragging = true;
      dragHandle.classList.add('dragging');
      document.body.style.userSelect = 'none';
      e.preventDefault();
    });
    window.addEventListener('mousemove', (e) => {
      if (!dragging || !videopane) return;
      const pct = Math.min(75, Math.max(30, (e.clientX / window.innerWidth) * 100));
      videopane.style.flexBasis = `${pct}%`;
    });
    window.addEventListener('mouseup', (e) => {
      if (!dragging) return;
      dragging = false;
      dragHandle.classList.remove('dragging');
      document.body.style.userSelect = '';
      const pct = Math.min(75, Math.max(30, (e.clientX / window.innerWidth) * 100));
      localStorage.setItem('callSplitPercent', String(Math.round(pct)));
    });
  }

  ui.startBtn.addEventListener('click', () => {
    state.autoRecalls = 0;      // 手动开始时重置自动重连计数
    state.autoResumeAt = null;
    start();
  });
  ui.hangupBtn.addEventListener('click', () => hangup());

  if (ui.micBtn) ui.micBtn.addEventListener('click', async () => {
    if (!state.engine) return;
    state.micMuted = !state.micMuted;
    try { await state.engine.muteLocalMic(state.micMuted); } catch (e) { log(`切换麦克风失败: ${e.message}`, 'err'); }
    updateMicUI();
    log(state.micMuted ? '麦克风已关闭' : '麦克风已打开');
  });

  if (ui.camBtn) { // 仅 call 模式：独立开关摄像头
    ui.camBtn.addEventListener('click', async () => {
      if (!state.engine) return;
      state.camOff = !state.camOff;
      try {
        await state.engine.publishLocalVideoStream(!state.camOff); // 关闭=停止推视频流，数字人看不到你
      } catch (e) { log(`切换摄像头失败: ${e.message}`, 'err'); }
      updateCamUI();
      log(state.camOff ? '摄像头已关闭（停止推流）' : '摄像头已打开（恢复推流）');
    });
  }

  if (ui.pickScreenBtn) {
    ui.pickScreenBtn.addEventListener('click', async () => {
      try { await pickScreen(); } catch (e) { log(`选择屏幕失败/已取消: ${e.message}`, 'err'); }
    });
  }

  // watch 模式：选择本地视频文件 + 「开始陪看」（与会话创建解耦）
  const pickVideoBtn = $('pickVideoBtn');
  const videoFile = $('videoFile');
  if (pickVideoBtn && videoFile) {
    pickVideoBtn.addEventListener('click', () => videoFile.click());
    videoFile.addEventListener('change', () => {
      const f = videoFile.files && videoFile.files[0];
      if (f) loadVideoFile(f);
    });
    ui.localPreview.addEventListener('ended', () => {
      if (!state.running) return;
      log('视频播放完毕：片源输入已自动停止（画面停在结尾静帧）。可以继续和她聊观后感，或点挂断结束。', 'ok');
      // 关闭片源转写通道（片子没声音了，省 ASR 用量）；进行中的半句转正
      for (const a of state.asr.filter((x) => x.channel === 'media')) {
        try { a.proc.disconnect(); a.src.disconnect(); } catch (_) {}
        try { a.ctx.close(); } catch (_) {}
        try { a.ws.close(); } catch (_) {}
      }
      state.asr = state.asr.filter((x) => x.channel !== 'media');
      const mEl = chatState.els.media;
      if (mEl) {
        mEl.classList.remove('partial');
        if (mEl.textContent) transcriptAdd('media', mEl.textContent);
        chatState.els.media = null;
      }
    });
  }
  const playTogetherBtn = $('playTogetherBtn');
  if (playTogetherBtn) {
    playTogetherBtn.addEventListener('click', async () => {
      const el = ui.localPreview;
      try {
        if (el.currentTime > 0.05) el.currentTime = 0; // 避免无谓 seek 造成轨道抖动
        await el.play();
        playTogetherBtn.style.display = 'none';
        log('🎬 开始陪看！画面和声音正实时推给 ringring（播放器可随时暂停/拖动）', 'ok');
      } catch (e) {
        log(`播放失败: ${e.message}`, 'err');
      }
    });
  }

  if (ui.chatSend) ui.chatSend.addEventListener('click', sendTextMsg);
  if (ui.chatInput) ui.chatInput.addEventListener('keydown', (e) => {
    if (e.key === 'Enter' && !e.isComposing) { e.preventDefault(); sendTextMsg(); } // 中文输入法组词回车不误发
  });

  const tsExport = $('tsExport');
  if (tsExport) tsExport.addEventListener('click', transcriptExport);
  const tsClear = $('tsClear');
  if (tsClear) tsClear.addEventListener('click', () => {
    transcript.length = 0;
    chatState.els.user = null; chatState.els.bot = null; chatState.lastTs = 0;
    const list = $('chatList');
    if (list) list.innerHTML = '<div class="chat-empty" id="chatEmpty">记录已清空</div>';
    const count = $('tsCount'); if (count) count.textContent = '';
  });

  window.addEventListener('beforeunload', () => {
    if (state.running && state.liveId) navigator.sendBeacon(`/api/live/${state.liveId}/hangup`, '{}');
  });
}

init();
