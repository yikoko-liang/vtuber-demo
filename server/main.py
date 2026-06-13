"""RingRing AI 虚拟主播后端
启动: cd server && pip install -r requirements.txt && python main.py
浏览器打开 http://localhost:8000
Key 读取: 自动解析上级目录的 `api key` 文件(或环境变量 DEEPSEEK_API_KEY / DASHSCOPE_API_KEY)
"""
import asyncio
import json
import os
import random
import re
import time
from pathlib import Path

import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from providers import DeepSeekLLM, QwenTTS, CosyVoiceTTS, Embedder
from memory import MemoryStore

ROOT = Path(__file__).resolve().parent          # server/
BASE = ROOT.parent                              # vtuber/

# ---------- Key 解析 ----------
def load_keys():
    ds = os.environ.get("DEEPSEEK_API_KEY", "")
    qw = os.environ.get("DASHSCOPE_API_KEY", "")
    f = BASE / "api key"
    if f.exists():
        section = ""
        for line in f.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line.startswith("##"):
                section = line.lower()
            m = re.search(r"(sk-[A-Za-z0-9]+)", line)
            if m:
                if "deepseek" in section and not ds:
                    ds = m.group(1)
                elif ("qwen" in section or "tts" in section) and not qw:
                    qw = m.group(1)
    if not ds or not qw:
        raise SystemExit("未找到 API Key:请确认 vtuber/api key 文件或环境变量")
    return ds, qw

DS_KEY, QW_KEY = load_keys()
llm = DeepSeekLLM(DS_KEY)
embedder = Embedder(QW_KEY)

# TTS:有克隆音色(voice_id.txt,由 clone_voice.py 生成)→ CosyVoice3 复刻音色
#     没有 → 回退 qwen3-tts 系统音色 Cherry
VOICE_FILE = ROOT / "voice_id.txt"
if VOICE_FILE.exists() and VOICE_FILE.read_text(encoding="utf-8").strip():
    _vid = VOICE_FILE.read_text(encoding="utf-8").strip()
    tts = CosyVoiceTTS(QW_KEY, voice=_vid)
    print(f"[tts] CosyVoice3 克隆音色: {_vid}")
else:
    tts = QwenTTS(QW_KEY, voice="Cherry")
    print("[tts] 未发现 voice_id.txt,使用 qwen3-tts Cherry;运行 clone_voice.py 可克隆音色")

# ---------- 人设 ----------
def load_persona():
    f = BASE / "人设.md"
    base = f.read_text(encoding="utf-8") if f.exists() else "你是温柔的虚拟主播RingRing。"
    return (
        base
        + "\n\n你正在直播,观众的弹幕会以「[弹幕] 昵称: 内容」的形式出现。规则:"
          "\n1. 回复必须口语化,最多两个短句、全文不超过40个字,适合直接念出来;禁止书面语、表情符号、括号动作,禁止堆砌修饰词和生造词。"
          "\n2. 回复必须以情绪标签开头,格式: [情绪]回复内容,情绪只能取: 开心/惊讶/委屈/害羞/平静。"
          "\n3. 对辱骂弹幕委屈但好哄,不对骂;对刷屏弹幕轻巧带过。"
          "\n4. 如果下方给了「你记得的相关事情」,要自然地体现这些记忆,像记得老朋友的事,不要生硬复述。"
    )

PERSONA = load_persona()

# ---------- 全局状态 ----------
app = FastAPI()
clients: set[WebSocket] = set()
history: list[dict] = []          # 多轮上下文,自行拼接后传给无状态的 DeepSeek API
HISTORY_MAX = 24                  # 12 轮
live_on = False              # 直播开关:False 时不调用任何 LLM/TTS 接口
greeted = False              # 是否已说过开场白
status_cache = None          # 接口健康检查缓存
pending: list[dict] = []     # 待回复池 [{user,msg,manual,event,gift,tier,ts}]
PENDING_MAX = 12             # 池上限,超出丢最旧的非手动弹幕
TOPIC_THRESHOLD = 4          # 铁粉/新粉弹幕积压 ≥4 条 → 话题聚合统一回复
TOPIC_BATCH = 8              # 单次聚合最多取 8 条
REPLY_PROB = 0.35
DM_MAX_AGE = 60              # 弹幕时效(秒):超时未回复直接丢弃(Neuro机制)
MAX_DM_LEN = 80              # 超长弹幕忽略(防刷屏/prompt注入)
PATIENCE = 45                # 闲场机制:无互动N秒后主动找话题(Neuro机制)
last_active = time.time()
worker_busy = False

# ---------- VIP 身份体系 ----------
TIER_INFO = {"top1": {"label": "榜一", "rank": 0},
             "topn": {"label": "榜单", "rank": 1},
             "iron": {"label": "铁粉", "rank": 2},
             "new":  {"label": "新粉", "rank": 3}}
TOP1_USER = "夜风"
VIP_STYLE = {
    "top1": "对方是直播间榜一大哥,最重要的老朋友和金主,要超级热情、撒娇、表现独一无二的偏爱,可以提他的旧事。",
    "topn": "对方是打赏榜上的大哥,要很热情,带着感谢和重视。",
    "iron": "对方是常来的铁粉,像老朋友一样亲切熟稔,可以互相开玩笑。",
    "new":  "对方是新来的粉丝,温柔友好地欢迎,让TA有归属感,顺势邀请常来。",
}
users: dict[str, str] = {"系统": "iron", "你": "iron"}

def tier_of(user: str) -> str:
    if user not in users:
        if user == TOP1_USER:
            users[user] = "top1"
        else:
            r = random.random()
            users[user] = "topn" if r < 0.08 else ("iron" if r < 0.33 else "new")
    return users[user]

memory = MemoryStore(str(ROOT / "memory.db"), llm, embedder,
                     on_event=lambda p: broadcast(p))

async def broadcast(payload: dict):
    dead = []
    for ws in clients:
        try:
            await ws.send_text(json.dumps(payload, ensure_ascii=False))
        except Exception:
            dead.append(ws)
    for ws in dead:
        clients.discard(ws)

# ---------- Debug 事件:每一步调用情况广播给前端面板 ----------
DEBUG_SEQ = 0

async def dbg(step: str, detail: str = "", ms=None, level: str = "info"):
    global DEBUG_SEQ
    DEBUG_SEQ += 1
    await broadcast({"type": "debug", "seq": DEBUG_SEQ,
                     "t": time.strftime("%H:%M:%S"),
                     "step": step, "detail": str(detail)[:140],
                     "ms": int(ms) if ms is not None else None, "level": level})

def dbg_bg(step, detail="", ms=None, level="info"):
    try:
        asyncio.get_running_loop().create_task(dbg(step, detail, ms, level))
    except Exception:
        pass

# ---------- 回复流水线 ----------
SENT_SPLIT = re.compile(r"([。!?!?~…]+)")
EMO_RE = re.compile(r"^\s*[\[【](开心|惊讶|委屈|害羞|平静)[\]】]\s*")

async def reply_worker():
    global worker_busy, last_active
    while True:
        await asyncio.sleep(0.2)
        if not live_on:          # 暂停中:清空待回复池,不发起任何调用
            if pending:
                pending.clear()
            continue
        # 弹幕时效:超过60s未轮到的非手动项直接丢弃(主播"没看到"是合理人设)
        now = time.time()
        expired = [p for p in pending if not p["manual"] and now - p["ts"] > DM_MAX_AGE]
        for p in expired:
            pending.remove(p)
        if expired:
            await dbg("调度", f"丢弃过期弹幕 {len(expired)} 条(>{DM_MAX_AGE}s)")
        if not pending:
            continue
        worker_busy = True
        try:
            manual = next((p for p in pending if p["manual"]), None)
            gifts = sorted([p for p in pending if p["event"] == "gift"],
                           key=lambda p: (TIER_INFO[p["tier"]]["rank"], p["ts"]))
            if manual:                                   # 手动最高优先
                pending.remove(manual)
                await dbg("调度", f"手动优先 | 池内剩 {len(pending)}")
                await asyncio.wait_for(handle_item(manual), 90)
            elif gifts:                                  # 礼物答谢次优先(按身份排序)
                pick = gifts[0]
                pending.remove(pick)
                await dbg("调度", f"礼物答谢 {TIER_INFO[pick['tier']]['label']} @{pick['user']}")
                await asyncio.wait_for(handle_item(pick), 90)
            else:
                plain = [p for p in pending if p["event"] == "danmaku"
                         and p["tier"] in ("iron", "new")]
                if len(plain) >= TOPIC_THRESHOLD:        # 普通弹幕积压 → 话题聚合
                    batch = plain[:TOPIC_BATCH]
                    for b in batch:
                        pending.remove(b)
                    await dbg("调度", f"积压{len(batch)}条 → 话题聚合")
                    await asyncio.wait_for(handle_topic(batch), 90)
                    last_active = time.time()
                    worker_busy = False
                    continue
                # 按 VIP 身份优先级挑选:榜一 > 榜单 > 铁粉 > 新粉,同级先到先回
                pick = sorted(pending, key=lambda p: (TIER_INFO[p["tier"]]["rank"], p["ts"]))[0]
                pending.remove(pick)
                await dbg("调度", f"{TIER_INFO[pick['tier']]['label']} @{pick['user']} "
                                  f"({pick['event']}) | 池内剩 {len(pending)}")
                await asyncio.wait_for(handle_item(pick), 90)
            last_active = time.time()
        except asyncio.TimeoutError:
            await dbg("错误", "回复流水线超时(90s),已跳过该条", level="error")
            await broadcast({"type": "reply_error", "msg": "回复超时,已跳过"})
            await broadcast({"type": "state", "value": "idle"})
        except Exception as e:
            print("[reply] error:", e)
            await dbg("错误", f"流水线异常: {e}", level="error")
            await broadcast({"type": "reply_error", "msg": str(e)[:200]})
            await broadcast({"type": "state", "value": "idle"})
        finally:
            worker_busy = False

async def handle_item(p: dict):
    """统一处理弹幕/送礼/关注/进房/闲场,差异化 prompt 注入(模块化 Injection)"""
    user, msg, tier, event = p["user"], p["msg"], p["tier"], p["event"]
    tlabel = TIER_INFO[tier]["label"]
    vip_inj = f"【观众身份】{tlabel} {user}。{VIP_STYLE[tier]}"
    scene = ""
    if event == "gift":
        uc = f"[送礼] {tlabel} {user} 送出了「{p.get('gift')}」!"
        scene = "【场景】答谢礼物,热情程度按身份来,榜一要惊喜爆棚但不油腻。"
    elif event == "follow":
        uc = f"[关注] {user} 刚刚关注了你"
        scene = "【场景】对方刚点了关注,自然表示开心,顺口邀请常来。"
    elif event == "enter":
        uc = f"[进房] {tlabel} {user} 进入了直播间"
        scene = "【场景】重要观众进房,像看到熟人来了一样打招呼。"
    elif event == "idle":
        uc = f"[闲场] 弹幕有点少,主动聊聊:{msg}"
        scene = "【场景】没人说话,你主动找话题,像自言自语又像逗观众,可以抛个问题引弹幕。"
        vip_inj = ""
    elif user == "系统":
        uc = f"[系统] {msg}"
        vip_inj = ""
    else:
        uc = f"[弹幕] {tlabel} {user}: {msg}"
    await _generate(
        mem_query=f"{user}: {msg}",
        user_content=uc,
        meta={"mode": "event" if event in ("gift", "follow", "enter")
              else ("idle" if event == "idle" else "danmaku"),
              "reply_to": user, "tier": tier, "event": event, "gift": p.get("gift"),
              "items": [{"user": user, "text": msg if event == "danmaku" else uc,
                         "tier": tier}]},
        record=(user, msg if event == "danmaku" else uc),
        injections=[(30, vip_inj), (40, scene)])

TOPIC_SYSTEM = """你是直播间弹幕话题聚合器。把这批弹幕聚类,选出讨论人数最多的一个话题。
输出 JSON: {"topic":"不超过10字的话题名","count":属于该话题的弹幕条数,"samples":["代表弹幕1","代表弹幕2","代表弹幕3"]}
只输出 JSON。"""

async def handle_topic(batch: list[dict]):
    lines = [f"{p['user']}: {p['msg']}" for p in batch]
    topic, count, samples = "大家刷的弹幕", len(batch), lines[:3]
    t0 = time.time()
    try:
        r = await llm.complete_json(TOPIC_SYSTEM, "\n".join(lines))
        topic = str(r.get("topic") or topic)[:16]
        count = max(1, min(int(r.get("count") or count), len(batch)))
        samples = [str(s)[:40] for s in (r.get("samples") or samples)][:3]
        await dbg("话题聚合", f"「{topic}」{count}/{len(batch)}条", (time.time() - t0) * 1000)
    except Exception as e:
        print("[topic] aggregate error:", e)
        await dbg("话题聚合", f"失败,降级直回: {e}", (time.time() - t0) * 1000, level="error")
    await broadcast({"type": "topic_agg", "topic": topic,
                     "count": count, "total": len(batch)})
    await _generate(
        mem_query=f"话题 {topic}: " + " ".join(samples),
        user_content=(f"[弹幕热点] 弹幕有点多,大家集中在聊「{topic}」(约{count}条),代表弹幕: "
                      + " / ".join(samples)
                      + "。请面向全体观众统一回应这个话题,可以先感叹一下弹幕好多。"),
        meta={"mode": "topic", "reply_to": topic, "count": count,
              "items": [{"user": p["user"], "text": p["msg"], "tier": p["tier"]}
                        for p in batch]},
        record=("直播间观众", f"(热点话题「{topic}」) " + " / ".join(samples)))

async def _generate(mem_query: str, user_content: str, meta: dict, record: tuple,
                    injections: list = None):
    await broadcast({"type": "state", "value": "thinking"})
    t_all = time.time()

    # ① 记忆 RAG 检索(预算内,失败降级)
    t0 = time.time()
    mem_block = await memory.retrieve(mem_query, timeout=1.5)
    await dbg("记忆检索", f"命中{mem_block.count(chr(10))-1}条" if mem_block else "未命中/超时降级",
              (time.time() - t0) * 1000)

    # ② 模块化 Injection 组装 system(Neuro机制:各模块按优先级注入)
    #    0=人设  30=VIP身份  40=场景  50=记忆 —— 数字越大越靠近末尾(越靠近当前输入)
    inj = [(0, PERSONA)]
    inj += [x for x in (injections or []) if x and x[1]]
    if mem_block:
        inj.append((50, mem_block))
    system = "\n\n".join(t for _, t in sorted(inj, key=lambda x: x[0]))
    messages = ([{"role": "system", "content": system}]
                + history[-HISTORY_MAX:]
                + [{"role": "user", "content": user_content}])

    # ③ LLM 流式 → 分句 → 逐句 TTS 流式(生产者/消费者并行,句序保证)
    sent_q: asyncio.Queue = asyncio.Queue()

    async def tts_worker():
        seq = 0
        while True:
            try:
                item = await asyncio.wait_for(sent_q.get(), 120)   # 防孤儿任务泄漏
            except asyncio.TimeoutError:
                break
            if item is None:
                break
            s, emo = item                       # (句子, 情绪) —— 情绪驱动 TTS 韵律
            # 剥掉句中混入的情绪标签(如 [温柔]),避免 TTS 把标签念出来/字幕显示标签
            s = re.sub(r"[\[【][^\]】]{1,6}[\]】]", "", s).strip()
            if not s:
                continue
            ts = time.time()
            first = True
            try:
                async for b64 in tts.stream(s, emo):
                    seq += 1
                    if first:
                        first = False
                        await dbg("TTS首块", s[:16], (time.time() - ts) * 1000)
                    await broadcast({"type": "audio_chunk", "seq": seq,
                                     "data": b64, "text": s, "sr": 24000})
            except Exception as e:
                print("[tts] error:", repr(e))
                await dbg("TTS", f"合成失败: {repr(e)[:80]}", (time.time() - ts) * 1000, level="error")
        await broadcast({"type": "audio_end"})

    tw = asyncio.create_task(tts_worker())

    full, buf, emotion, started = "", "", "平静", False
    first_sentence_sent = False
    t_llm = time.time()
    first_token = True
    await dbg("LLM请求", f"{llm.model} | 上下文{len(messages)}条")
    async for delta in llm.stream_chat(messages):
        if first_token:
            first_token = False
            await dbg("LLM首字", delta[:10], (time.time() - t_llm) * 1000)
        full += delta
        if not started:
            m = EMO_RE.match(full)
            if m:
                emotion = m.group(1)
                started = True
                await broadcast({"type": "reply_start", **meta, "emotion": emotion})
                rest = full[m.end():]
                if rest:
                    buf += rest
                    await broadcast({"type": "reply_delta", "text": rest})
            elif len(full) > 12:   # 模型没按格式给标签,直接开播
                started = True
                await broadcast({"type": "reply_start", **meta, "emotion": emotion})
                buf += full
                await broadcast({"type": "reply_delta", "text": full})
            continue
        buf += delta
        await broadcast({"type": "reply_delta", "text": delta})
        # 分句送 TTS:首句允许逗号切分抢首响
        parts = SENT_SPLIT.split(buf)
        if len(parts) >= 3:
            for i in range(0, len(parts) - 1, 2):
                s = (parts[i] + parts[i + 1]).strip()
                if s:
                    sent_q.put_nowait((s, emotion))
                    first_sentence_sent = True
            buf = parts[-1]
        elif not first_sentence_sent and len(buf) >= 14 and ("," in buf or "," in buf):
            cut = max(buf.rfind(","), buf.rfind(","))
            s = buf[:cut + 1].strip()
            if s:
                sent_q.put_nowait((s, emotion))
                first_sentence_sent = True
            buf = buf[cut + 1:]

    if not started:
        m = EMO_RE.match(full)
        text_only = full[m.end():] if m else full
        if m:
            emotion = m.group(1)
        await broadcast({"type": "reply_start", **meta, "emotion": emotion})
        await broadcast({"type": "reply_delta", "text": text_only})
        buf = text_only
    if buf.strip():
        sent_q.put_nowait((buf.strip(), emotion))
    sent_q.put_nowait(None)

    await dbg("LLM完成", f"{len(full)}字", (time.time() - t_llm) * 1000)
    text_clean = re.sub(r"[\[【][^\]】]{1,6}[\]】]", "", full).strip()  # 清掉所有情绪标签(含重复)
    await broadcast({"type": "reply_end", **meta, "emotion": emotion, "text": text_clean})
    await tw
    await dbg("回复完成", f"[{emotion}] {text_clean[:20]}…", (time.time() - t_all) * 1000)

    # ④ 上下文与记忆落账
    history.append({"role": "user", "content": user_content})
    history.append({"role": "assistant", "content": full})
    del history[:-HISTORY_MAX]
    memory.add_round(record[0], record[1], f"[{emotion}]{text_clean}")
    dbg_bg("记忆缓冲", f"{len(memory.buffer)}/4 轮" + (" → 触发抽取" if len(memory.buffer) >= 4 else ""))
    await memory.maybe_flush()
    await broadcast({"type": "state", "value": "idle"})

def enqueue(user, msg, manual=False, event="danmaku", gift=None):
    if not manual and len(str(msg)) > MAX_DM_LEN:   # 超长弹幕直接忽略(Neuro机制)
        dbg_bg("队列", f"忽略超长弹幕 @{user} ({len(str(msg))}字)")
        return
    if not manual and len(pending) >= PENDING_MAX:
        for i, p in enumerate(pending):       # 丢最旧的非手动弹幕
            if not p["manual"]:
                pending.pop(i)
                break
        else:
            return
    pending.append({"user": user, "msg": str(msg)[:MAX_DM_LEN], "manual": manual,
                    "event": event, "gift": gift, "tier": tier_of(user),
                    "ts": time.time()})

# ---------- LLM 实时生成弹幕 ----------
DM_SYSTEM = """你是直播间观众弹幕模拟器。主播是RingRing:软萌温柔的甜妹虚拟主播,ISFJ,爱撒娇,老二次元。
生成12条真实感观众弹幕,输出 JSON: {"danmaku":[{"user":"昵称","text":"内容"}]}
要求:昵称多样(二次元/网感风,2-8字);内容6-20字,口语化;混合类型:问候、提问(约1/3,会被主播回复)、
夸主播、玩梗、刷屏体、日常分享;允许少量重复刷屏;不要书面语。只输出 JSON。"""

dm_pool: list[dict] = []
FALLBACK_DM = [{"user": "路过的观众", "text": t} for t in
               ["来了来了", "RingRing好可爱", "今天播什么呀?", "前排打卡", "111111"]]

async def refill_dm_pool():
    global dm_pool
    t0 = time.time()
    try:
        recent = "、".join(h["content"][:30] for h in history[-4:] if h["role"] == "user") or "刚开播"
        result = await llm.complete_json(DM_SYSTEM, f"直播间最近话题: {recent}\n生成下一批弹幕 JSON")
        items = [d for d in result.get("danmaku", [])
                 if isinstance(d, dict) and d.get("user") and d.get("text")]
        if items:
            dm_pool.extend(items)
        await dbg("弹幕生成", f"补充{len(items)}条", (time.time() - t0) * 1000)
    except Exception as e:
        print("[dm] refill error:", e)
        await dbg("弹幕生成", f"失败用兜底: {repr(e)[:60]}", (time.time() - t0) * 1000, level="error")
        dm_pool.extend(random.sample(FALLBACK_DM, 3))

bot_enabled = True

# 房间事件模拟:进房 / 关注 / 送礼(随机生成,差异化回复策略)
GIFTS = ["小心心x10", "棒棒糖", "奶茶", "蛋糕", "火箭", "超级火箭", "星之守护"]
EVENT_NAMES = ["夜风", "糖霜曲奇", "星野同学", "乌龙茶", "咕咕鸽", "白桃气泡",
               "小蛋糕", "章鱼烧", "路过的旅人", "凌晨四点半"]

async def emit_room_event():
    et = random.choices(["enter", "follow", "gift"], weights=[0.5, 0.3, 0.2])[0]
    user = random.choice(EVENT_NAMES)
    tier = tier_of(user)
    gift = None
    if et == "gift":
        gift = random.choice(GIFTS[3:]) if tier in ("top1", "topn") else random.choice(GIFTS[:4])
    await broadcast({"type": "room_event", "event": et, "user": user,
                     "tier": tier, "tier_label": TIER_INFO[tier]["label"], "gift": gift})
    # 差异化回复策略:礼物必谢;关注大概率回应;进房只欢迎榜上和部分铁粉
    if et == "gift":
        enqueue(user, f"送出{gift}", event="gift", gift=gift)
    elif et == "follow":
        if random.random() < 0.7:
            enqueue(user, "关注了主播", event="follow")
    elif et == "enter":
        if tier in ("top1", "topn") or (tier == "iron" and random.random() < 0.2):
            enqueue(user, "进入直播间", event="enter")

async def bot_loop():
    await asyncio.sleep(2)
    while True:
        try:
            if bot_enabled and live_on and clients:
                if random.random() < 0.25:           # 25% 概率产生房间事件
                    await emit_room_event()
                else:
                    if len(dm_pool) < 3:
                        await refill_dm_pool()
                    if dm_pool:
                        d = dm_pool.pop(0)
                        await broadcast({"type": "danmaku", "user": d["user"],
                                         "text": d["text"], "tier": tier_of(d["user"])})
                        is_q = bool(re.search(r"[??]|吗|什么|为什么|怎么|几点", d["text"]))
                        t = tier_of(d["user"])
                        # 入队率按身份:榜一/榜单必进队(再由调度按优先级先回),铁粉50%,新粉35%
                        base = 1.0 if t in ("top1", "topn") else (0.5 if t == "iron" else REPLY_PROB)
                        prob = min(base + (0.3 if is_q else 0), 1.0)
                        if random.random() < prob:
                            enqueue(d["user"], d["text"])
        except Exception as e:
            print("[bot] error:", e)
        await asyncio.sleep(random.uniform(2.5, 5.5))

# PATIENCE 闲场机制(Neuro):无互动超过45s,从记忆图谱挑话题主动开口
async def idle_loop():
    while True:
        await asyncio.sleep(5)
        try:
            if not (live_on and clients) or pending or worker_busy:
                continue
            if time.time() - last_active < PATIENCE:
                continue
            nodes = [n for n in memory.graph_json()["nodes"] if n["id"] != "root"]
            if not nodes:
                continue
            n = random.choice(nodes)
            await dbg("闲场", f"{int(time.time()-last_active)}s无互动,主动聊「{n['title']}」")
            enqueue("系统", n["summary"], manual=True, event="idle")
        except Exception as e:
            print("[idle] error:", e)

# ---------- 接口健康检查 ----------
async def check_providers(force=False):
    """开播前探活:LLM 发 1 token 请求,TTS 合成两个字取首块。结果缓存 60 秒。"""
    global status_cache
    if status_cache and not force and time.time() - status_cache["t"] < 60:
        return status_cache

    async def chk_llm():
        t0 = time.time()
        try:
            await asyncio.wait_for(
                llm.client.chat.completions.create(
                    model=llm.model,
                    messages=[{"role": "user", "content": "hi"}],
                    max_tokens=1,
                    extra_body={"thinking": {"type": "disabled"}}),
                timeout=10)
            return {"ok": True, "latency_ms": int((time.time() - t0) * 1000), "model": llm.model}
        except Exception as e:
            return {"ok": False, "error": str(e)[:120], "model": llm.model}

    async def chk_tts():
        t0 = time.time()
        try:
            got = False

            async def run():
                nonlocal got
                async for _ in tts.stream("你好"):
                    got = True
                    break

            await asyncio.wait_for(run(), timeout=12)
            if got:
                return {"ok": True, "latency_ms": int((time.time() - t0) * 1000),
                        "model": tts.model, "voice": tts.voice}
            return {"ok": False, "error": "无音频数据返回", "model": tts.model}
        except Exception as e:
            return {"ok": False, "error": str(e)[:120], "model": tts.model}

    l, t = await asyncio.gather(chk_llm(), chk_tts())
    status_cache = {"t": time.time(), "llm": l, "tts": t}
    return status_cache

# ---------- 路由 ----------
@app.get("/")
async def index():
    return FileResponse(BASE / "vtuber-demo.html")

@app.get("/api/status")
async def api_status(force: int = 0):
    st = await check_providers(force=bool(force))
    return JSONResponse({"llm": st["llm"], "tts": st["tts"], "live": live_on})

@app.get("/ringring.jpg")
async def avatar():
    return FileResponse(BASE / "ringring.jpg")

@app.get("/api/memory/graph")
async def api_graph():
    return JSONResponse(memory.graph_json())

# ---- Live2D 模型托管:把模型文件夹放到 vtuber/live2d_model/ 即自动启用 ----
L2D_DIR = BASE / "live2d_model"
L2D_DIR.mkdir(exist_ok=True)
app.mount("/live2d", StaticFiles(directory=str(L2D_DIR)), name="live2d")

@app.get("/api/live2d/model")
async def api_l2d_model():
    """返回本地模型入口文件(优先 Cubism4 的 .model3.json,其次 Cubism2 的 .model.json)"""
    for pattern in ("*.model3.json", "*.model.json"):
        hits = sorted(L2D_DIR.rglob(pattern))
        if hits:
            rel = hits[0].relative_to(L2D_DIR).as_posix()
            return {"url": f"/live2d/{rel}"}
    return {"url": None}

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    global bot_enabled, live_on, greeted
    await ws.accept()
    clients.add(ws)
    await ws.send_text(json.dumps({"type": "hello", "llm": llm.model,
                                   "tts": tts.model, "mode": "server",
                                   "live": live_on},
                                  ensure_ascii=False))

    async def push_status():
        st = await check_providers()
        try:
            await ws.send_text(json.dumps({"type": "provider_status",
                                           "llm": st["llm"], "tts": st["tts"]},
                                          ensure_ascii=False))
        except Exception:
            pass
    asyncio.create_task(push_status())

    try:
        while True:
            data = json.loads(await ws.receive_text())
            if data.get("type") == "danmaku":
                if not live_on:
                    continue
                user = str(data.get("user", "你"))[:16]
                if data.get("tier") in TIER_INFO:
                    users[user] = data["tier"]
                text = str(data.get("text", ""))[:60]
                if text:
                    await broadcast({"type": "danmaku", "user": user, "text": text,
                                     "manual": True, "tier": tier_of(user)})
                    enqueue(user, text, manual=True)
            elif data.get("type") == "user_event":
                # 手动模拟:可指定身份(榜一/榜单/铁粉/新粉)与动作(送礼/关注/进房)
                if not live_on:
                    continue
                user = str(data.get("user", "你"))[:16]
                tier = data.get("tier")
                if tier in TIER_INFO:
                    users[user] = tier
                ev = data.get("event", "danmaku")
                gift = str(data.get("gift") or "")[:20] or None
                if ev in ("gift", "follow", "enter"):
                    await broadcast({"type": "room_event", "event": ev, "user": user,
                                     "tier": tier_of(user),
                                     "tier_label": TIER_INFO[tier_of(user)]["label"],
                                     "gift": gift})
                    msg = {"gift": f"送出{gift}", "follow": "关注了主播",
                           "enter": "进入直播间"}[ev]
                    enqueue(user, msg, manual=True, event=ev, gift=gift)
            elif data.get("type") == "bot_switch":
                bot_enabled = bool(data.get("on", True))
            elif data.get("type") == "live_switch":
                live_on = bool(data.get("on"))
                if not live_on:
                    pending.clear()
                await broadcast({"type": "live_state", "on": live_on})
                if live_on and not greeted:
                    greeted = True
                    enqueue("系统", "开播了,和大家打个招呼吧", manual=True)
    except WebSocketDisconnect:
        pass
    finally:
        clients.discard(ws)

@app.on_event("startup")
async def startup():
    asyncio.create_task(reply_worker())
    asyncio.create_task(bot_loop())
    asyncio.create_task(idle_loop())
    asyncio.create_task(memory.ensure_embeddings())
    asyncio.create_task(check_providers())   # 启动即预热健康检查缓存

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
