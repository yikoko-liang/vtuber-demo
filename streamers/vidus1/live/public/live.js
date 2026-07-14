/* ringring 直播间 · 前端 v2
 * - ARTC 入会并推「静默合成音视频」（复刻 viduS1 可用链路，修复只拉流时收不到画面）
 * - RTCPeerConnection 钩子截获她的音频轨 → ①音频电平上报（等她说完再发下一条）
 *                                        ②PCM16k → /asr → fun-asr 转写她的回复
 * - 小黑板展示：正在回应的弹幕 + 她的实时回复文字；回复完整句进弹幕列表
 * 本页不接触任何 API key。 */
'use strict';

const $ = (id) => document.getElementById(id);
const moduleHomeLink = $('moduleHomeLink');
if (moduleHomeLink) moduleHomeLink.href = `http://${location.hostname}:3070/`;
const ui = {
  stateBadge: $('stateBadge'), timer: $('timer'), credits: $('credits'),
  startBtn: $('startBtn'), hangupBtn: $('hangupBtn'), engineToggle: $('engineToggle'),
  botVideo: $('botVideo'), placeholder: $('placeholder'), phText: $('phText'),
  danmakuLayer: $('danmakuLayer'),
  board: $('board'), btWho: $('btWho'), btText: $('btText'), brText: $('brText'),
  chatList: $('chatList'), queueInfo: $('queueInfo'),
  tierSel: $('tierSel'), typeSel: $('typeSel'), nickInput: $('nickInput'), textInput: $('textInput'), sendBtn: $('sendBtn'),
  logList: $('logList'), chipLlm: $('chipLlm'),
};

const state = {
  liveId: null, engine: null, sse: null, running: false,
  remoteVideos: {}, attached: false, boundUid: null, rows: new Map(), maxDuration: 600,
  asr: null, audioCtx: null, botMonTimer: null,
  talking: false, talkReported: null, lastVoiceAt: 0, talkPingTimer: null,
  partialRow: null,
};

const TIER_BADGE = { top1: ['🏆榜一', 'b-top1'], topn: ['💎榜单', 'b-topn'], iron: ['⚡铁粉', 'b-iron'], new: ['🌱新粉', 'b-new'] };
const KIND_ICON = { gift: '🎁', follow: '💗', enter: '🚪', topic: '🔥', idle: '💤' };
const STATE_TEXT = {
  created: ['会话已创建', 'wait'], connecting_ws: ['连接信令…', 'wait'],
  bot_preparing: ['ringring 准备中…', 'wait'], reconnecting: ['重连中…', 'wait'],
  bot_ready: ['直播中', 'on'], hungup: ['已下播', 'off'], ended_by_user: ['已下播', 'off'],
  failed_permanent: ['启动失败', 'err'], gave_up: ['多次重试失败', 'err'], ws_failed: ['信令失败', 'err'],
};

function log(msg, cls = '') {
  const el = document.createElement('div');
  el.className = `logline ${cls}`;
  el.textContent = `[${new Date().toTimeString().slice(0, 8)}] ${msg}`;
  ui.logList.appendChild(el);
  while (ui.logList.children.length > 400) ui.logList.firstChild.remove();
  ui.logList.scrollTop = ui.logList.scrollHeight;
}

function setBadge(stateName) {
  const [text, cls] = STATE_TEXT[stateName] || [stateName, 'wait'];
  ui.stateBadge.textContent = (cls === 'on' ? '● ' : '') + text;
  ui.stateBadge.className = `badge ${cls}`;
}

async function api(path, opts = {}) {
  const res = await fetch(path, {
    method: opts.method || 'GET',
    headers: { 'Content-Type': 'application/json' },
    body: opts.body ? JSON.stringify(opts.body) : undefined,
  });
  const j = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(j.error ? `${j.error}${j.detail ? ' ' + JSON.stringify(j.detail).slice(0, 120) : ''}` : `HTTP ${res.status}`);
  return j;
}

function esc(s) {
  return String(s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}

/* -------------------------------------- WebRTC 层截获远端音频轨（她的声音） */
const remoteAudioTracks = new Set();
(function hookRTCPeerConnection() {
  const Orig = window.RTCPeerConnection;
  if (!Orig || Orig.__hooked) return;
  function Hooked(...args) {
    const pc = new Orig(...args);
    pc.addEventListener('track', (ev) => {
      if (ev.track && ev.track.kind === 'audio') {
        remoteAudioTracks.add(ev.track);
        ev.track.addEventListener('ended', () => remoteAudioTracks.delete(ev.track));
      }
    });
    return pc;
  }
  Hooked.prototype = Orig.prototype;
  Object.setPrototypeOf(Hooked, Orig);
  Hooked.__hooked = true;
  window.RTCPeerConnection = Hooked;
})();

/* ---------------------------- 静默合成音视频源（替换 getUserMedia 供 SDK 采集） */
/* 观众页无需摄像头/麦克风，但推流路径与 viduS1 可用链路保持一致，保证互通。 */
const originalGUM = navigator.mediaDevices.getUserMedia.bind(navigator.mediaDevices);
let silent = null;

function makeSilentTracks() {
  if (silent) return silent;
  const actx = new (window.AudioContext || window.webkitAudioContext)();
  const dst = actx.createMediaStreamDestination();
  const osc = actx.createOscillator();
  const gain = actx.createGain();
  gain.gain.value = 0; // 完全静音
  osc.connect(gain); gain.connect(dst); osc.start();
  const canvas = document.createElement('canvas');
  canvas.width = 64; canvas.height = 36;
  const c2d = canvas.getContext('2d');
  c2d.fillStyle = '#1a1626'; c2d.fillRect(0, 0, 64, 36);
  setInterval(() => { c2d.fillRect(0, 0, 64, 36); }, 1000); // 保持帧活性
  const vs = canvas.captureStream(2);
  // dst 保留引用：语音弹幕的 TTS 音频接到这里 = 经发布音轨"说"给数字人听
  silent = { audio: dst.stream.getAudioTracks()[0], video: vs.getVideoTracks()[0], actx, dst };
  return silent;
}

/** 语音弹幕：TTS 音频只送发布音轨（数字人听），本地不外放——只听她的回复；播完回执服务端 */
async function playVoiceToBot(url, id) {
  const done = () => fetch(`/api/live/${state.liveId}/voice-done`, {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{}',
  }).catch(() => {});
  try {
    const t = makeSilentTracks();
    if (t.actx.state === 'suspended') await t.actx.resume();
    const ab = await (await fetch(url)).arrayBuffer();
    const buf = await t.actx.decodeAudioData(ab);
    const src = t.actx.createBufferSource();
    src.buffer = buf;
    src.connect(t.dst); // → 仅 RTC 发布音轨（她听到）；想听内容点弹幕行试听
    src.onended = done;
    src.start();
    log(`🎙️ 语音弹幕已送入（${Math.round(buf.duration * 10) / 10}s，本地静音）`, 'ok');
  } catch (e) {
    log(`语音弹幕送入失败: ${e.message}`, 'err');
    done(); // 失败也要放行调度
  }
}

function installSilentAV() {
  navigator.mediaDevices.getUserMedia = async (constraints) => {
    const t = makeSilentTracks();
    const wantV = !!(constraints && constraints.video);
    const wantA = !!(constraints && constraints.audio);
    if (!wantV && !wantA) return originalGUM(constraints);
    const tracks = [];
    if (wantA) tracks.push(t.audio.clone());
    if (wantV) tracks.push(t.video.clone());
    return new MediaStream(tracks);
  };
}

/* ------------------------------------------------------------- 弹幕渲染 */

function addChatRow(evt) {
  const row = document.createElement('div');
  const isEvent = evt.kind && evt.kind !== 'dm';
  row.className = 'chat-row' + (evt.manual ? ' manual' : '') + (isEvent ? ` event k-${evt.kind}` : '')
    + (evt.voice ? ' voice' : '') + (!isEvent && !evt.manual && evt.queued === false ? ' nq' : '');
  const [btext, bcls] = TIER_BADGE[evt.tier] || ['', ''];
  row.innerHTML =
    (isEvent ? `<span class="ki">${KIND_ICON[evt.kind] || ''}</span>` : '') +
    (evt.voice ? `<span class="vico" title="语音弹幕">🎙️</span>` : '') +
    (btext ? `<span class="tb ${bcls}">${btext}</span>` : '') +
    `<span class="cu${isEvent ? ' nc' : ''}">${esc(evt.user)}</span><span class="ct">${esc(evt.text)}</span>` +
    (evt.voice && evt.act ? `<span class="act">动作·${esc(evt.act)}</span>` : '') +
    `<span class="mark"></span>`;
  appendRow(row);
  state.rows.set(evt.id, row);
  floatDanmaku(evt);
}

/** 语音弹幕合成完毕：行内变为可点击试听 */
function markVoiceReady(evt) {
  const row = state.rows.get(evt.id);
  if (!row) return;
  row.classList.add('vready');
  row.title = '点击播放这条语音弹幕';
  row.addEventListener('click', () => {
    const a = new Audio(evt.url);
    a.play().catch((e) => log(`试听失败: ${e.message}`, 'err'));
  });
}

function addHerRow(text) {
  const row = document.createElement('div');
  row.className = 'chat-row her';
  row.innerHTML = `<img class="her-ava" src="/assets/avatar"><span class="cu">ringring</span><span class="ct">${esc(text)}</span>`;
  appendRow(row);
}

function addSysRow(text) {
  const row = document.createElement('div');
  row.className = 'chat-row sys';
  row.innerHTML = `<span class="cu">系统</span><span class="ct">${esc(text)}</span>`;
  appendRow(row);
}

function appendRow(row) {
  ui.chatList.appendChild(row);
  while (ui.chatList.children.length > 150) ui.chatList.firstChild.remove();
  ui.chatList.scrollTop = ui.chatList.scrollHeight;
}

function markSent(evt) {
  const row = state.rows.get(evt.id);
  if (row) { row.classList.add('sent'); row.querySelector('.mark').textContent = '✓'; }
  // 小黑板：换新的回应对象，清掉上一条回复文字
  ui.board.classList.remove('hidden');
  const [btext] = TIER_BADGE[evt.tier] || [''];
  if (evt.kind === 'topic') {
    ui.btWho.textContent = '🔥 弹幕热点';
    ui.btText.textContent = `「${evt.topic}」×${evt.count}条`;
  } else if (evt.kind === 'idle') {
    ui.btWho.textContent = '💤 闲场找话题';
    ui.btText.textContent = evt.text;
  } else {
    ui.btWho.textContent = (evt.voice ? '🎙️ ' : '') + (evt.kind !== 'dm' ? (KIND_ICON[evt.kind] || '') + ' ' : '') + (btext && evt.tier !== 'new' ? btext.slice(2) + '·' : '') + evt.user;
    ui.btText.textContent = evt.text + (evt.voice ? '（语音喊话）' : '');
  }
  ui.brText.textContent = '';
}

function floatDanmaku(evt) {
  const el = document.createElement('div');
  const isEvent = evt.kind && evt.kind !== 'dm';
  el.className = 'fly' + (evt.manual ? ' fly-manual' : '') + (isEvent ? ' fly-event' : '');
  el.textContent = (isEvent ? `${KIND_ICON[evt.kind] || ''} ` : '') + `${evt.user}${isEvent ? ' ' : ': '}${evt.text}`;
  el.style.top = `${5 + Math.random() * 55}%`;
  el.style.animationDuration = `${9 + Math.random() * 5}s`;
  ui.danmakuLayer.appendChild(el);
  el.addEventListener('animationend', () => el.remove());
}

/* --------------------------------------------------------------- RTC */

function setupEngine() {
  const AliRtcEngine = window.AliRtcEngine;
  AliRtcEngine.setLogLevel(2);
  const engine = AliRtcEngine.getInstance();
  state.engine = engine;
  engine.on('remoteUserOnLineNotify', (userId) => {
    log(`远端用户上线: ${userId}`, 'ok');
    // 兜底：10s 后仍未渲染则直接尝试挂相机流（个别环境订阅回调不触发）
    setTimeout(() => { if (!state.attached && state.engine) attachRemote(userId, 1); }, 10000);
  });
  engine.on('remoteUserOffLineNotify', (userId, reason) => log(`远端用户下线: ${userId} (${reason})`));
  engine.on('videoSubscribeStateChanged', (userId, oldS, newS) => {
    log(`视频订阅: ${userId} ${oldS}->${newS}`);
    if (newS === 3) attachRemote(userId, 1);
    else if (newS === 1) detachRemote(userId);
  });
  engine.on('screenShareSubscribeStateChanged', (userId, oldS, newS) => {
    if (newS === 3) attachRemote(userId, 2);
    else if (newS === 1) detachRemote(userId);
  });
  engine.on('bye', (code) => log(`已离开频道 (code=${code})`));
  return engine;
}

function attachRemote(userId, streamType) {
  state.remoteVideos[userId] = streamType;
  const preferred = Object.keys(state.remoteVideos).sort((a, b) => {
    const pa = a.startsWith('live-video-push') ? 0 : 1;
    const pb = b.startsWith('live-video-push') ? 0 : 1;
    return pa - pb;
  })[0];
  try {
    // 换绑前先解绑旧用户，避免渲染器占用
    if (state.boundUid && state.boundUid !== preferred) {
      try { state.engine.setRemoteViewConfig(null, state.boundUid, state.remoteVideos[state.boundUid] || 1); } catch (_) {}
    }
    state.engine.setRemoteViewConfig(ui.botVideo, preferred, state.remoteVideos[preferred]);
    state.boundUid = preferred;
    state.attached = true;
    ui.placeholder.style.display = 'none';
    log(`绑定数字人画面: ${preferred}（type=${state.remoteVideos[preferred]}）`, 'ok');
    setTimeout(() => verifyVideo(preferred, 1), 2000);
  } catch (e) { log(`画面绑定失败: ${e.message}`, 'err'); }
}

/** 绑定后自检：无帧则自动重绑，最多 2 次；仍失败给出手动恢复提示 */
function verifyVideo(uid, attempt) {
  if (!state.engine || state.boundUid !== uid) return;
  const w = ui.botVideo.videoWidth || 0;
  log(`画面诊断: ${w}x${ui.botVideo.videoHeight || 0} readyState=${ui.botVideo.readyState} paused=${ui.botVideo.paused}`, w > 0 ? 'ok' : 'err');
  if (ui.botVideo.paused) ui.botVideo.play().catch(() => {});
  if (w > 0) return;
  if (attempt <= 2) {
    log(`画面无帧，重新绑定（第 ${attempt} 次）…`);
    try { state.engine.setRemoteViewConfig(null, uid, state.remoteVideos[uid] || 1); } catch (_) {}
    setTimeout(() => {
      try {
        state.engine.setRemoteViewConfig(ui.botVideo, uid, state.remoteVideos[uid] || 1);
        ui.botVideo.play().catch(() => {});
      } catch (_) {}
      setTimeout(() => verifyVideo(uid, attempt + 1), 2000);
    }, 300);
  } else {
    log('画面仍无帧：点击页面任意处尝试恢复；仍黑屏请把调试日志发我', 'err');
    document.addEventListener('click', () => ui.botVideo.play().catch(() => {}), { once: true });
  }
}

function detachRemote(userId) {
  delete state.remoteVideos[userId];
  if (state.boundUid === userId) {
    state.boundUid = null;
    state.attached = false;
    try { state.engine.setRemoteViewConfig(null, userId, 1); } catch (_) {}
  }
  const rest = Object.keys(state.remoteVideos);
  if (rest.length) attachRemote(rest[0], state.remoteVideos[rest[0]]);
}

/* ---------------------------- 她的音频：电平上报（等说完）+ ASR 转写（回复上屏） */

function findBotAudioTrack() {
  for (const t of remoteAudioTracks) { if (t.readyState === 'live') return t; }
  for (const el of document.querySelectorAll('audio, video')) {
    const s = el.srcObject;
    if (s && s.getAudioTracks && s.getAudioTracks().length) return s.getAudioTracks()[0];
  }
  return null;
}

function startBotAudio(track) {
  // Chrome 特性：远端轨需挂媒体元素，WebAudio 才有数据（静音不外放）
  const dummy = new Audio();
  dummy.srcObject = new MediaStream([track]);
  dummy.muted = true;
  dummy.play().catch(() => {});

  const ws = new WebSocket(`ws://${location.host}/asr`);
  ws.binaryType = 'arraybuffer';
  ws.onmessage = (ev) => {
    let m; try { m = JSON.parse(ev.data); } catch (_) { return; }
    if (m.event === 'result') {
      ui.board.classList.remove('hidden');
      ui.brText.textContent = m.text;
      if (m.sentence_end && m.text.trim()) addHerRow(m.text.trim());
    } else if (m.event === 'ready') log('回复转写通道已就绪（fun-asr）', 'ok');
    else if (m.event === 'error') log(`回复转写: ${m.message}`, 'err');
  };
  ws.onerror = () => log('回复转写连接错误', 'err');

  const ctx = new (window.AudioContext || window.webkitAudioContext)({ sampleRate: 16000 });
  const src = ctx.createMediaStreamSource(new MediaStream([track]));
  const proc = ctx.createScriptProcessor(4096, 1, 1);
  const mute = ctx.createGain();
  mute.gain.value = 0;
  src.connect(proc); proc.connect(mute); mute.connect(ctx.destination);

  proc.onaudioprocess = (e) => {
    const f = e.inputBuffer.getChannelData(0);
    // ① PCM16k → ASR
    if (ws.readyState === 1) {
      const i16 = new Int16Array(f.length);
      for (let i = 0; i < f.length; i++) {
        const v = Math.max(-1, Math.min(1, f[i]));
        i16[i] = v < 0 ? v * 0x8000 : v * 0x7fff;
      }
      ws.send(i16.buffer);
    }
    // ② 音频电平 → 说话状态（静音 800ms 判定说完）
    let sum = 0;
    for (let i = 0; i < f.length; i += 8) sum += f[i] * f[i];
    const rms = Math.sqrt(sum / (f.length / 8));
    const now = Date.now();
    if (rms > 0.012) state.lastVoiceAt = now;
    state.talking = now - state.lastVoiceAt < 800;
  };

  state.asr = { ws, ctx, src, proc, dummy };
  state.audioCtx = ctx;

  // 说话状态上报：变化即报 + 2.5s 心跳
  state.talkPingTimer = setInterval(() => {
    if (!state.running || !state.liveId) return;
    if (state.talkReported !== state.talking) reportTalking();
  }, 300);
  setInterval(() => { if (state.running && state.liveId) reportTalking(); }, 2500);
  log(`已接管她的音频轨（电平监测 + 转写）`, 'ok');
}

function reportTalking() {
  state.talkReported = state.talking;
  fetch(`/api/live/${state.liveId}/talking`, {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ on: state.talking }),
  }).catch(() => {});
}

function startBotMonitor() {
  if (state.botMonTimer) return;
  let tries = 0;
  state.botMonTimer = setInterval(() => {
    const track = findBotAudioTrack();
    if (track) {
      clearInterval(state.botMonTimer); state.botMonTimer = null;
      startBotAudio(track);
    } else if (++tries > 120) {
      clearInterval(state.botMonTimer); state.botMonTimer = null;
      log('未找到她的音频轨，转写与说话检测不可用（退化为固定间隔发送）', 'err');
    }
  }, 1000);
}

/* --------------------------------------------------------------- 主流程 */

async function start() {
  ui.startBtn.disabled = true;
  setBadge('created');
  try {
    const check = await window.AliRtcEngine.isSupported();
    if (!check.support) throw new Error('当前浏览器不支持 ARTC，请使用最新版 Chrome/Edge');

    installSilentAV();
    log('创建 Vidu S1 会话…');
    const created = await api('/api/live/start', { method: 'POST' });
    state.liveId = String(created.live.id);
    state.maxDuration = created.live.live_duration || 600;
    log(`会话已创建 live_id=${state.liveId}（接入点 ${created.host}）`, 'ok');

    log('加入 RTC 频道并推静默流…');
    const engine = setupEngine();
    await engine.joinChannel(created.rtc.token, created.rtc.user_id);
    await engine.publishLocalAudioStream(true);  // 静默音轨（合成，非麦克风）
    await engine.publishLocalVideoStream(true);  // 黑帧画面（合成，非摄像头）
    log(`已入会并推流 user_id=${created.rtc.user_id}`, 'ok');

    await api(`/api/live/${state.liveId}/connect`, { method: 'POST' });
    openSSE();
    startBotMonitor();

    state.running = true;
    ui.hangupBtn.disabled = false;
    ui.engineToggle.disabled = false;
    ui.textInput.disabled = false;
    ui.sendBtn.disabled = false;
    ui.phText.textContent = '等待 ringring 上线…（NOT_READY 自动重试属正常，一般十几秒到一分钟）';
  } catch (e) {
    console.error(e);
    log(`开播失败: ${e.message}`, 'err');
    setBadge('failed_permanent');
    await teardown();
  }
}

function openSSE() {
  const sse = new EventSource(`/api/live/${state.liveId}/events`);
  state.sse = sse;
  sse.onmessage = (ev) => {
    let evt; try { evt = JSON.parse(ev.data); } catch (_) { return; }
    handleEvent(evt);
  };
  sse.onerror = () => { if (state.running) log('SSE 连接波动…', 'err'); };
}

function handleEvent(evt) {
  switch (evt.type) {
    case 'state':
      setBadge(evt.state);
      if (evt.state === 'bot_ready') {
        ui.phText.textContent = '';
        addSysRow('🎥 ringring 已上线，直播开始！');
        log('已上线，开始计费（3积分/2秒）', 'ok');
      }
      if (['hungup', 'ended_by_user', 'failed_permanent', 'gave_up'].includes(evt.state)) {
        addSysRow(`直播结束（${evt.state}${evt.reason ? '·' + evt.reason : ''}）`);
        teardown();
      }
      break;
    case 'danmaku': addChatRow(evt); updateQueue(evt.pool); break;
    case 'sent': markSent(evt); break;
    case 'voice_ready': markVoiceReady(evt); break;
    case 'voice_play': playVoiceToBot(evt.url, evt.id); break;
    case 'tts_stat':
      log(`TTS #${evt.id} ${evt.via === 'failed' ? '合成失败(已降级文本)' : `合成 ${evt.ms}ms（${evt.via}${evt.kb ? '，' + evt.kb + 'KB' : ''}）`}`,
          evt.via === 'failed' ? 'err' : (evt.ms < 1500 ? 'ok' : ''));
      break;
    case 'topic':
      addSysRow(`🔥 弹幕热点「${evt.topic}」（${evt.count}/${evt.total}条）统一回应：${(evt.samples || []).join(' / ')}`);
      (evt.ids || []).forEach((id) => {
        const row = state.rows.get(id);
        if (row) { const mk = row.querySelector('.mark'); mk.textContent = '🔥'; mk.classList.add('agg'); }
      });
      break;
    case 'idle_topic': addSysRow(`💤 没人说话，ringring 主动聊「${evt.topic}」`); break;
    case 'dropped': log(`池满，挤掉: ${evt.user}: ${evt.text}`); break;
    case 'expired': log(`过期丢弃 ${evt.count} 条（>60s 没轮到）`); break;
    case 'engine': ui.engineToggle.checked = !!evt.on; addSysRow(`弹幕引擎${evt.on ? '开启' : '暂停'}`); break;
    case 'tick': {
      const m = String(Math.floor(evt.aliveSec / 60)).padStart(2, '0');
      const s = String(evt.aliveSec % 60).padStart(2, '0');
      ui.timer.textContent = `${m}:${s}` + (evt.talking ? ' 🗣' : '');
      ui.credits.textContent = `≈${evt.estCredits} 积分`;
      updateQueue(evt.queued);
      break;
    }
    case 'retry_scheduled': log(`第 ${evt.attempt} 次重试（${evt.delayMs}ms 后）…`); break;
    case 'ws_error': log(`信令: ${evt.message}${evt.httpStatus ? ' HTTP ' + evt.httpStatus : ''}`, 'err'); break;
    case 'created': case 'ws_connecting': case 'ws_open': case 'ws_close': case 'ws_message': case 'ws_message_raw':
      log(`${evt.type} ${JSON.stringify(evt).slice(0, 140)}`); break;
    default: break;
  }
}

function updateQueue(n) {
  if (typeof n === 'number') ui.queueInfo.textContent = `待回复 ${n}`;
}

async function hangup() {
  ui.hangupBtn.disabled = true;
  try {
    const r = await api(`/api/live/${state.liveId}/hangup`, { method: 'POST' });
    const dur = r.billing && r.billing.live && r.billing.live.duration;
    log(`已下播${dur != null ? `，本场计费时长 ${dur}s（≈${Math.ceil(dur / 2) * 3} 积分）` : ''}`, 'ok');
  } catch (e) { log(`下播请求失败: ${e.message}`, 'err'); }
  await teardown();
}

async function teardown() {
  state.running = false;
  if (state.sse) { state.sse.close(); state.sse = null; }
  if (state.botMonTimer) { clearInterval(state.botMonTimer); state.botMonTimer = null; }
  if (state.talkPingTimer) { clearInterval(state.talkPingTimer); state.talkPingTimer = null; }
  if (state.asr) {
    try { state.asr.ws.close(); } catch (_) {}
    try { state.asr.proc.disconnect(); state.asr.src.disconnect(); } catch (_) {}
    try { state.asr.ctx.close(); } catch (_) {}
    state.asr = null;
  }
  if (state.engine) { try { await state.engine.leaveChannel(); } catch (_) {} try { state.engine.destroy(); } catch (_) {} state.engine = null; }
  navigator.mediaDevices.getUserMedia = originalGUM;
  state.remoteVideos = {};
  state.attached = false;
  state.boundUid = null;
  try { ui.botVideo.srcObject = null; } catch (_) {}
  ui.startBtn.disabled = false;
  ui.hangupBtn.disabled = true;
  ui.engineToggle.disabled = true;
  ui.textInput.disabled = true;
  ui.sendBtn.disabled = true;
  ui.board.classList.add('hidden');
  ui.placeholder.style.display = '';
  ui.phText.textContent = '点击「开始直播」创建 Vidu S1 会话（上线后 3积分/2秒 计费）';
}

async function sendManual(text) {
  if (!state.liveId) return;
  const user = ui.nickInput.value.trim() || '你';
  const tier = ui.tierSel.value;
  const type = text ? 'danmaku' : ui.typeSel.value; // 快捷按钮固定发文本弹幕
  try {
    if (type !== 'danmaku' && type !== 'voice') {
      // 送礼/关注/进房：无需文本，直接触发（manual 最优先翻牌）
      const [ev, gift] = type.split(':');
      await api(`/api/live/${state.liveId}/event`, { method: 'POST', body: { user, tier, event: ev, gift } });
      return;
    }
    const t = (text || ui.textInput.value).trim();
    if (!t) return;
    if (!text) ui.textInput.value = '';
    // voice=true：服务端 qwen-tts 合成后经发布音轨喂给数字人（语音通道，可触发动作）
    await api(`/api/live/${state.liveId}/danmaku`, { method: 'POST', body: { user, text: t, tier, voice: type === 'voice' } });
  } catch (e) { log(`发送失败: ${e.message}`, 'err'); }
}

/* 类型切换：弹幕/语音弹幕需要文本框，事件类不需要 */
ui.typeSel.addEventListener('change', () => {
  const needText = ui.typeSel.value === 'danmaku' || ui.typeSel.value === 'voice';
  ui.textInput.style.display = needText ? '' : 'none';
  ui.textInput.placeholder = ui.typeSel.value === 'voice' ? '说给她听（转语音，可带动作请求）' : '发条弹幕（手动优先送达）';
  ui.sendBtn.textContent = needText ? '发送' : ui.typeSel.options[ui.typeSel.selectedIndex].text.slice(0, 2) + ' 触发';
});

/* 数字人/弹幕区宽度调节：拖动分隔条，宽度记忆在本地 */
(function initSplitter() {
  const sp = $('splitter');
  const panel = $('chatPanel');
  try { const w = parseInt(localStorage.getItem('chatW')); if (w >= 260 && w <= 680) panel.style.width = w + 'px'; } catch (_) {}
  let dragging = false;
  sp.addEventListener('mousedown', (e) => { dragging = true; sp.classList.add('drag'); document.body.style.userSelect = 'none'; e.preventDefault(); });
  window.addEventListener('mousemove', (e) => {
    if (!dragging) return;
    const w = Math.min(680, Math.max(260, window.innerWidth - e.clientX - 24));
    panel.style.width = w + 'px';
  });
  window.addEventListener('mouseup', () => {
    if (!dragging) return;
    dragging = false;
    sp.classList.remove('drag');
    document.body.style.userSelect = '';
    try { localStorage.setItem('chatW', parseInt(panel.style.width) || 340); } catch (_) {}
  });
})();

ui.startBtn.addEventListener('click', start);
ui.hangupBtn.addEventListener('click', hangup);
ui.sendBtn.addEventListener('click', () => sendManual());
ui.textInput.addEventListener('keydown', (e) => { if (e.key === 'Enter') sendManual(); });
document.querySelectorAll('.qk').forEach((b) => b.addEventListener('click', () => sendManual(b.textContent)));
ui.engineToggle.addEventListener('change', () => {
  if (state.liveId) api(`/api/live/${state.liveId}/engine`, { method: 'POST', body: { on: ui.engineToggle.checked } }).catch(() => {});
});
window.addEventListener('beforeunload', () => {
  if (state.running && state.liveId) navigator.sendBeacon(`/api/live/${state.liveId}/hangup`, '{}');
});

api('/api/health').then((h) => {
  ui.chipLlm.textContent = h.danmakuModel;
  log(`服务就绪 · 接入点 ${h.host || '待探测'} · 音色 ${h.voice} · 弹幕 ${h.dmProvider}/${h.danmakuModel}${h.dmKeyOk ? '' : '（无 key，用兜底弹幕）'}`, 'ok');
  log(`调度：≥${h.sendIntervalMs / 1000}s/条 且 等她说完（静音1s），队列上限 ${h.queueMax}`);
}).catch((e) => log(`服务异常: ${e.message}`, 'err'));
