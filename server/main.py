"""凑企鹅 AI 虚拟主播后端
启动: cd server && pip install -r requirements.txt && python main.py
浏览器打开 http://localhost:8000
Key 读取: 自动解析上级目录的 `api key` 文件(或环境变量 DEEPSEEK_API_KEY / DASHSCOPE_API_KEY)
"""
import asyncio
import json
import os
import random
import re
import shutil
import sqlite3
import time
import traceback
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
    base = f.read_text(encoding="utf-8") if f.exists() else "你是抽象虚拟主播「凑企鹅」,一只咕咕嘎嘎、没心没肺、爱整活的企鹅。"
    return (
        base
        + "\n\n你正在直播,观众的弹幕会以「[弹幕] 昵称: 内容」的形式出现。规则:"
          "\n1. 回复必须口语大白话、短:最多两句、全文不超过50字,适合直接念出来;【一条回复只说一件事,最多用一个梗或一个口头禅,绝不要把好几个梗硬塞进一句】;可以蹦'咕咕嘎嘎/gugugaga/hey'当口头禅、被攻击或吃瘪时'呃啊'惨叫(核心拟声只有这些,没有单独的'嘎',也别自己造别的企鹅叫),但别整句只有拟声;禁止书面腔、长篇说教、表情符号、括号里的动作描写。"
          "\n2. 回复必须以情绪标签开头,格式: [情绪]回复内容,情绪只能取: 开心/惊讶/委屈/害羞/平静。"
          "\n3. 始终是那只抽象企鹅,不出戏、不解释自己在玩梗;答非所问、一本正经胡说反而很对味,但别真的丧、别卖惨。"
          "\n4. 对辱骂/黑粉:装傻咕咕带过、绝不对骂,顺手把对方'同化成凑企鹅';刷屏弹幕抽象带过。"
          "\n5. 下方若给了「你记得的相关事情」,只有当它跟当前这个人 / 这条弹幕真正相关时,才自然带一句;不相关就完全不要提——尤其别对每个人都重复某人的生日、约定之类。"
          "\n6.【口头禅·频率】本条优先级高于上文人设里任何'随时/乱入'的描述:"
          "【默认不带口头禅】,正常说人话本身就够好笑;只有情绪明显(收尾/生气/激动/被打吃瘪)时才蹦一个,"
          "大约【每五六条回复才出现一次】,一条最多一个。"
          "回复前先扫一眼上文你最近几条回复:只要前一两条里已经带过口头禅,这条就【一定不要】再带。拿不准就不带。"
          "确实要带时,按当下情绪挑【最贴的一个】,别老用同一个、尤其别老用'咕咕嘎嘎~':"
          "平静收尾→'咕咕嘎嘎';生气不满→'咕咕嘎嘎!';极度无语受不了→'咕咕嘎嘎!!!';超激动撒欢(少用)→'咕咕嘎嘎~';"
          "打招呼/得意嘚瑟→'hey';被打/吃瘪/被吓到→'呃啊';单纯卖萌口癖→'嘎嘎滴辣虾'。"
          "让它单独成句(用!、~或。断开),以便触发专属音效。"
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
    "top1": "对方是直播间榜一大哥,最重要的老朋友和金主,要超级热情、抽象整活、表现独一无二的偏爱,可以提他的旧事。",
    "topn": "对方是打赏榜上的大哥,要很热情,带着感谢和重视。",
    "iron": "对方是常来的铁粉,像老朋友一样熟稔,可以互相整活开玩笑。",
    "new":  "对方是新来的粉丝,用抽象的方式热情欢迎,顺势把TA也同化成凑企鹅。",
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

# ---------- 记忆存档(多套 memory.db 可切换) ----------
MEM_DIR = ROOT / "memories"
MEM_DIR.mkdir(exist_ok=True)
DEFAULT_PROFILE = "默认"


def _safe_profile(name: str) -> str:
    """存档名做文件名白名单清洗(中英文/数字/空格/横线下划线)。"""
    name = re.sub(r"[^\w一-龥 \-]", "", str(name or "")).strip()
    return name[:24]


def profile_path(name: str) -> Path:
    return MEM_DIR / f"{name}.db"


# 旧版单库 memory.db 迁移为「默认」存档
_legacy_db = ROOT / "memory.db"
if _legacy_db.exists() and not profile_path(DEFAULT_PROFILE).exists():
    shutil.copy(_legacy_db, profile_path(DEFAULT_PROFILE))

ACTIVE_PROFILE = DEFAULT_PROFILE
memory = MemoryStore(str(profile_path(DEFAULT_PROFILE)), llm, embedder,
                     on_event=lambda p: broadcast(p))


def _profiles_list():
    out = []
    for p in sorted(MEM_DIR.glob("*.db")):
        try:
            c = sqlite3.connect(str(p))
            n = c.execute("SELECT COUNT(*) FROM nodes WHERE status='active' AND id!='root'").fetchone()[0]
            c.close()
        except Exception:
            n = 0
        out.append({"name": p.stem, "count": n, "active": p.stem == ACTIVE_PROFILE})
    return out

async def broadcast(payload: dict):
    dead = []
    for ws in list(clients):
        try:
            await ws.send_text(json.dumps(payload, ensure_ascii=False))
        except Exception:
            dead.append(ws)
    for ws in dead:
        clients.discard(ws)

# ---------- Debug 事件:每一步调用情况广播给前端面板 ----------
DEBUG_SEQ = 0
REPLY_SEQ = 0          # 每条回复一个递增 id,前端据此把字幕/弹幕切换对齐到该回复音频的实际播放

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

# ---------- 每日凑企鹅新梗:读 梗子/ 最新 md → 灌入记忆梗库(type='梗')----------
MEME_DIR = BASE / "梗子"
_MEME_HEAD = re.compile(r"^#{2,4}\s*\d+[\.、]\s*(.+)$")

def parse_meme_md(text):
    # 解析每日梗 md:### N. 「梗名」 — 670赞 + 紧随的「解析」文本
    memes = []; cur = None
    for ln in text.splitlines():
        s = ln.strip()
        m = _MEME_HEAD.match(s)
        if m:
            if cur:
                memes.append(cur)
            rest = m.group(1).strip()
            hm = re.search(r"([0-9]+)\s*赞", rest)
            hot = float(hm.group(1)) if hm else 50.0
            title = re.split(r"\s*[—\-–]{1,}\s*", rest)[0].strip().strip("「」『』\"' ")[:40]
            cur = {"title": title, "hot": hot, "summary": ""}
        elif cur is not None and not cur["summary"]:
            body = s.lstrip("-*　 ")
            b2 = body.replace("*", "").strip()
            if b2.startswith("解析"):
                cur["summary"] = re.sub(r"^解析\s*[:：]\s*", "", b2)[:120]
    if cur:
        memes.append(cur)
    for x in memes:
        if not x["summary"]:
            x["summary"] = x["title"]
    return memes

async def load_today_memes():
    # 启动时(及以后定时任务)读取 梗子/ 下最新日期 md,灌入记忆梗库
    try:
        if not MEME_DIR.exists():
            return
        files = sorted(f for f in MEME_DIR.glob("*.md") if re.match(r"\d{4}-\d{2}-\d{2}", f.name))
        if not files:
            return
        latest = files[-1]
        memes = parse_meme_md(latest.read_text(encoding="utf-8"))
        if not memes:
            return
        n = memory.ingest_memes(memes)
        asyncio.create_task(memory.ensure_embeddings())
        await dbg("梗库", f"载入 {latest.name} 的 {n} 条凑企鹅梗")
    except Exception as e:
        print("[meme] load error:", e)


# ---------- 预制音频:歌曲 + 口头禅(放在 vtuber/downloaded-audio,经 /audio 提供) ----------
from urllib.parse import quote

SONGS = {  # 规范名: (相对路径, 时长秒)
    "我从南极来": ("歌曲/我从南极来.mp3", 19.0),
    "天空": ("歌曲/天空.mp3", 17.2),
    "企鹅英文歌": ("歌曲/企鹅英文歌.mp3", 19.1),
    "抠屁股": ("歌曲/抠屁股.mp3", 32.7),
    "灵感菇": ("歌曲/灵感菇.mp3", 8.4),
    "犯错": ("歌曲/犯错.mp3", 14.0),
}
SONG_ALIASES = {  # 弹幕关键词 → 规范名(匹配按长度优先,避免短词误命中)
    "我从南极来": "我从南极来", "南极": "我从南极来",
    "企鹅英文歌": "企鹅英文歌", "英文歌": "企鹅英文歌", "英文": "企鹅英文歌",
    "抠屁股": "抠屁股", "抠pp": "抠屁股", "屁股": "抠屁股",
    "灵感菇": "灵感菇", "蘑菇": "灵感菇",
    "天空": "天空", "犯错": "犯错",
}
SING_TRIGGER = re.compile(r"唱|点歌|来一?首|整一?首|献唱|歌回")
SONG_RATE = {"top1": 1.0, "topn": 0.9, "iron": 0.55, "new": 0.25}

SONG_LYRICS = {}   # 规范名 -> 歌词全文(由 转写曲库.command 跑 ASR 写入 song_lyrics.json)

def load_song_lyrics():
    global SONG_LYRICS
    f = ROOT / "song_lyrics.json"
    try:
        if f.exists():
            data = json.loads(f.read_text(encoding="utf-8"))
            SONG_LYRICS = {k: str(v) for k, v in data.items() if k in SONGS and v}
            print("[song] 已载入歌词:", list(SONG_LYRICS))
    except Exception as e:
        print("[song] 歌词加载失败:", repr(e))
    return SONG_LYRICS

load_song_lyrics()

def _song_norm(s: str) -> str:
    return re.sub(r"[\s,。!?、,.!?\-—…\"\'《》~～]", "", s or "").lower()

# 强歌名=独特、裸提及即可触发;弱歌名=常用词(天空/犯错等),需带"唱/点歌"才触发,避免误触
STRONG_SONG_KW = {"我从南极来", "企鹅英文歌", "英文歌", "灵感菇", "抠屁股", "抠pp"}

def detect_song(msg: str):
    """返回 (规范名, 命中方式);命中方式∈{'歌名强','歌名弱','歌词'};没命中→(None, None)。"""
    low = msg.lower()
    for kw in sorted(SONG_ALIASES, key=len, reverse=True):   # 歌名/别名,长词优先
        if kw.lower() in low:
            return SONG_ALIASES[kw], ("歌名强" if kw in STRONG_SONG_KW else "歌名弱")
    mq = _song_norm(msg)                                     # 歌词片段(双向子串,≥5字防误触)
    if len(mq) >= 5:
        for name, lyric in SONG_LYRICS.items():
            ln = _song_norm(lyric)
            if not ln:
                continue
            if mq in ln:
                return name, "歌词"
            for line in re.split(r"[\n,。!?、,.!?]", lyric):
                ll = _song_norm(line)
                if len(ll) >= 5 and ll in mq:
                    return name, "歌词"
    return None, None

def song_payload(name: str) -> dict:
    rel, dur = SONGS[name]
    return {"title": name, "url": "/audio/" + quote(rel), "duration": dur}

# 口头禅音频:回复里"整句基本就是某个口头禅"时,用预制 mp3 代替 TTS
SFX_FILES = {
    "超绝尾音": "口头禅/咕咕嘎嘎！！！（超绝尾音）.mp3",
    "愤怒": "口头禅/咕咕嘎嘎！（愤怒）.mp3",
    "原版": "口头禅/咕咕嘎嘎（原版）.mp3",
    "忍无可忍": "口头禅/咕！咕！嘎嘎！（忍无可忍）.mp3",
    "hey": "口头禅/hey.mp3",
    "辣虾": "口头禅/嘎嘎滴辣虾.mp3",
    "受击1": "口头禅/企鹅受击1.mp3",
    "受击2": "口头禅/企鹅受击2.mp3",
    "受击3": "口头禅/企鹅受击3.mp3",
}
def _sfx_url(key: str) -> str:
    return "/audio/" + quote(SFX_FILES[key])

def match_sfx(sentence: str):
    """整句基本只是某个口头禅时,返回 (url, 标签);否则 None。
    版本由 LLM 写出来的形式决定:
      咕咕嘎嘎      → 原版
      咕咕嘎嘎！     → 愤怒
      咕咕嘎嘎！！！   → 忍无可忍
      咕咕嘎嘎～     → 超绝尾音(拖长音)
      呃啊         → 企鹅受击(随机三选一)
    """
    s = sentence.strip()
    bang = s.count("！") + s.count("!")
    tilde = ("～" in s) or ("~" in s)
    core = re.sub(r"[！!。.~～…\s、,，]", "", s)
    if not core:
        return None
    low = core.lower()
    if core == "咕咕嘎嘎":
        if tilde:
            return _sfx_url("超绝尾音"), "超绝尾音"
        if bang >= 3:
            return _sfx_url("忍无可忍"), "忍无可忍"
        if bang >= 1:
            return _sfx_url("愤怒"), "愤怒"
        return _sfx_url("原版"), "原版"
    if low in ("hey", "嘿"):
        return _sfx_url("hey"), "hey"
    if "辣虾" in core and len(core) <= 7:
        return _sfx_url("辣虾"), "嘎嘎滴辣虾"
    if core[0] == "呃" or core in ("啊", "啊啊啊", "呜啊"):
        return _sfx_url(random.choice(("受击1", "受击2", "受击3"))), "受击"
    return None

# 句内口头禅 token(连带它后面的!/~):用于把口头禅从句子里切出来,单独走预制音频
SFX_TOKEN = re.compile(r"(咕[！!]咕[！!]嘎嘎[！!～~]*|咕咕嘎嘎[！!～~]*|嘎嘎滴辣虾|呃啊+[！!～~]*|hey[~～]*|嘿)",
                       re.IGNORECASE)

def segment_sentence(s: str):
    """把一句话切成有序片段:口头禅段 ('sfx',url,label) 用预制音频,其余 ('tts',文本) 走 TTS。"""
    segs = []
    last = 0
    for mt in SFX_TOKEN.finditer(s):
        if mt.start() > last:
            txt = s[last:mt.start()]
            if txt.strip():
                segs.append(("tts", txt))
        hit = match_sfx(mt.group(0))
        if hit:
            segs.append(("sfx", hit[0], hit[1]))
        else:
            segs.append(("tts", mt.group(0)))
        last = mt.end()
    if last < len(s):
        txt = s[last:]
        if txt.strip():
            segs.append(("tts", txt))
    return segs or [("tts", s)]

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
            traceback.print_exc()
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

    # 点歌:按粉丝等级响应率决定唱/糊弄(榜一100/榜单90/铁粉55/新粉25)
    song = None
    if event == "danmaku" and user != "系统":
        named, how = detect_song(msg)
        wants = bool(SING_TRIGGER.search(msg)) or how in ("歌词", "歌名强")   # 明确点歌 / 歌词片段 / 独特歌名
        if wants:
            thr = SONG_RATE.get(tier, 0.3)
            roll = random.random()
            will_sing = named is not None and roll < thr
            await dbg("点歌概率", TIER_INFO[tier]["label"] + "@" + user
                      + " 命中" + (how or "泛点歌")
                      + ("《" + named + "》" if named else "(未报歌名)")
                      + " 阈值%.2f 掷%.2f → %s" % (thr, roll, "唱" if will_sing else "糊弄"))
            if will_sing:
                song = named
                via = ("哼到了《%s》的词" % named) if how == "歌词" else ("点了《%s》" % named)
                scene = ("【点歌】" + tlabel + user + via + ",你答应唱!"
                         "先用一两句口语化、抽象的话热情答应+报幕(可带上对方身份),然后就准备开唱。"
                         "千万别把歌词念出来,只说答应的话,短一点。")
            else:
                scene = ("【点歌】有人想听歌,但你这次不唱。用抽象沙雕的方式巧妙糊弄过去——"
                         "装傻、转移话题、说'这首忘词了'、反问'你是谁呀',绝对别真的开唱,也别让人难堪。")

    await _generate(
        mem_query=f"{user}: {msg}",
        user_content=uc,
        meta={"mode": "event" if event in ("gift", "follow", "enter")
              else ("idle" if event == "idle" else "danmaku"),
              "reply_to": user, "tier": tier, "event": event, "gift": p.get("gift"),
              "items": [{"user": user, "text": msg if event == "danmaku" else uc,
                         "tier": tier}]},
        record=(user, msg if event == "danmaku" else uc),
        injections=[(30, vip_inj), (40, scene)],
        song=song)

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
                    injections: list = None, song: str = None):
    global REPLY_SEQ
    REPLY_SEQ += 1
    rid = REPLY_SEQ
    meta["rid"] = rid                # reply_start / reply_end 经 **meta 自动带上 rid
    await broadcast({"type": "state", "value": "thinking"})
    t_all = time.time()

    # ① 记忆 RAG 检索(预算内,失败降级)
    t0 = time.time()
    mem_block = await memory.retrieve(mem_query, timeout=1.5)
    await dbg("记忆检索", f"命中{mem_block.count(chr(10))-1}条" if mem_block else "未命中/超时降级",
              (time.time() - t0) * 1000)
    meme_block = await memory.retrieve_memes(mem_query)

    # ② 模块化 Injection 组装 system(Neuro机制:各模块按优先级注入)
    #    0=人设  30=VIP身份  40=场景  50=记忆 —— 数字越大越靠近末尾(越靠近当前输入)
    inj = [(0, PERSONA)]
    inj += [x for x in (injections or []) if x and x[1]]
    if mem_block:
        inj.append((50, mem_block))
    if meme_block:
        inj.append((48, meme_block))
    system = "\n\n".join(t for _, t in sorted(inj, key=lambda x: x[0]))
    messages = ([{"role": "system", "content": system}]
                + history[-HISTORY_MAX:]
                + [{"role": "user", "content": user_content}])

    # ③ LLM 流式 → 分句 → 逐句 TTS 流式(生产者/消费者并行,句序保证)
    sent_q: asyncio.Queue = asyncio.Queue()

    # 句级并行合成、句序播出:第 N+1 句的握手与第 N 句播放重叠,消除句间空档;
    # TTS_SEM 限制同时打开的 CosyVoice 连接数,避免触发账号并发/QPS 限流(Throttling)。
    TTS_SEM = asyncio.Semaphore(3)

    def synth_sentence(s_in, emo):
        """为一句话起后台合成任务,(口头禅/音频)事件按序写入它自己的队列。"""
        q: asyncio.Queue = asyncio.Queue()
        async def run():
            s2 = re.sub(r"[\[【][^\]】]{1,6}[\]】]", "", s_in).strip()
            if not s2:
                await q.put(None); return
            first_seg = True
            for seg in segment_sentence(s2):
                sub = s2 if first_seg else ""
                first_seg = False
                if seg[0] == "sfx":
                    await q.put(("sfx", seg[1], seg[2], sub)); continue
                txt = seg[1].strip()
                if not txt:
                    continue
                ts = time.time(); first = True
                try:
                    async with TTS_SEM:
                        async for b64 in tts.stream(txt, emo):
                            if first:
                                first = False
                                await q.put(("first", txt[:16], (time.time() - ts) * 1000))
                            await q.put(("audio", b64, sub))
                except Exception as e:
                    await q.put(("err", repr(e), (time.time() - ts) * 1000))
            await q.put(None)
        asyncio.create_task(run())
        return q

    order_q: asyncio.Queue = asyncio.Queue()   # 按句到达顺序排队的「每句事件队列」

    async def sent_reader():
        # 一拿到句子就并行起合成(由 TTS_SEM 限连接数),emitter 再按序播出
        while True:
            try:
                item = await asyncio.wait_for(sent_q.get(), 120)   # 防孤儿任务泄漏
            except asyncio.TimeoutError:
                item = None
            if item is None:
                await order_q.put(None); break
            order_q.put_nowait(synth_sentence(item[0], item[1]))

    async def tts_worker():
        seq = 0
        rd = asyncio.create_task(sent_reader())
        try:
            while True:
                q = await order_q.get()
                if q is None:
                    break
                while True:
                    ev = await q.get()
                    if ev is None:
                        break
                    if ev[0] == "sfx":
                        seq += 1
                        await broadcast({"type": "sfx", "seq": seq, "rid": rid,
                                         "url": ev[1], "text": ev[3], "label": ev[2]})
                        await dbg("口头禅", ev[2])
                    elif ev[0] == "first":
                        await dbg("TTS首块", ev[1], ev[2])
                    elif ev[0] == "audio":
                        seq += 1
                        await broadcast({"type": "audio_chunk", "seq": seq, "rid": rid,
                                         "data": ev[1], "text": ev[2], "sr": 24000})
                    elif ev[0] == "err":
                        print("[tts] error:", ev[1])
                        await dbg("TTS", f"合成失败: {ev[1][:80]}", ev[2], level="error")
        finally:
            rd.cancel()
        await broadcast({"type": "audio_end", "rid": rid})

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
                    await broadcast({"type": "reply_delta", "rid": rid, "text": rest})
            elif len(full) > 12:   # 模型没按格式给标签,直接开播
                started = True
                await broadcast({"type": "reply_start", **meta, "emotion": emotion})
                buf += full
                await broadcast({"type": "reply_delta", "rid": rid, "text": full})
            continue
        buf += delta
        await broadcast({"type": "reply_delta", "rid": rid, "text": delta})
        # 分句送 TTS:首句允许逗号切分抢首响
        parts = SENT_SPLIT.split(buf)
        if len(parts) >= 3:
            for i in range(0, len(parts) - 1, 2):
                s = (parts[i] + parts[i + 1]).strip()
                if s:
                    sent_q.put_nowait((s, emotion))
                    first_sentence_sent = True
            buf = parts[-1]
        elif not first_sentence_sent and len(buf) >= 8 and ("," in buf or "," in buf):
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
        await broadcast({"type": "reply_delta", "rid": rid, "text": text_only})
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

    # 答应唱歌:开场白说完后,切到预制歌曲文件播放,期间阻塞调度避免抢拍
    if song:
        pay = song_payload(song)
        await dbg("唱歌", f"{pay['title']} ~{pay['duration']}s")
        await broadcast({"type": "play_song", "rid": rid, **pay})
        await asyncio.sleep(pay["duration"] + 1.2)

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
DM_SYSTEM = """你是直播间观众弹幕模拟器。主播是「凑企鹅」:抽象梗"咕咕嘎嘎企鹅"(高松灯的脑袋+企鹅身子),没心没肺、整天咕咕嘎嘎、超级抽象。
**观众全是懂凑企鹅梗的老二次元**,弹幕要玩梗、对暗号、抽象对线,互动感强、好笑,不要正经商业互吹。
**最重要:内容要丰富多样、尽量不重复,别老围着那几个梗打转**——梗只是其中一类。
生成12条真实感观众弹幕,输出 JSON: {"danmaku":[{"user":"昵称","text":"内容"}]}
要求:
- 昵称:二次元/抽象/玩梗风,2-8字,尽量各不相同。
- 内容:6-20字,口语化。请从下面类型里【混搭、别扎堆同一类】:
  ① 凑企鹅梗(你是谁呀/同化/偷石头/曼波/康神/豆包/张雪峰——点到为止,别每条都这些);
  ② 接主播刚说的话、顺势抛个新话题;
  ③ 日常闲聊(吃了吗/今天干嘛/作业写完没/天气/困不困/上班累不累);
  ④ 突发奇想的抽象问题、脑洞、整活、考主播一个怪问题;
  ⑤ 点歌、催唱、求才艺(想触发唱歌就点【具体的歌】,歌名只能从这几首里选:我从南极来/天空/企鹅英文歌/抠屁股/灵感菇/犯错,例:'唱一首灵感菇!'、'求《我从南极来》'、'整首抠屁股呗');
  ⑥ 新梗/外语乱入/颜文字/谐音/刷数字;
  ⑦ 夸、调侃、起哄、玩笑、轻微抬杠。
- 约1/3是提问(会被翻牌);**12条尽量覆盖不同类型,不要连着好几条同一个梗**;别叫她"RingRing"或"甜妹"。
只输出 JSON。"""

dm_pool: list[dict] = []
recent_dm: list[str] = []        # 最近发过的弹幕文本,用于去重防重复
_dm_refilling = False            # 后台预生成守卫,避免并发重复触发
FALLBACK_DM = [{"user": "路过的观众", "text": t} for t in
               ["来了来了", "咕咕嘎嘎", "你是谁呀", "偷石头被发现了", "111111"]]

async def refill_dm_pool():
    global dm_pool, _dm_refilling
    if _dm_refilling:
        return
    _dm_refilling = True
    t0 = time.time()
    try:
        recent = "、".join(h["content"][:30] for h in history[-4:] if h["role"] == "user") or "刚开播"
        avoid = ("、".join(recent_dm[-12:]) or "无")
        hot = "、".join(memory.hot_memes(6)) or "无"
        result = await llm.complete_json(
            DM_SYSTEM,
            f"直播间最近话题: {recent}\n最近已经发过(别重复这些): {avoid}\n当下凑企鹅热梗(只让个别1条弹幕偶尔自然带一下就行,大多数弹幕别带梗): {hot}\n生成下一批【尽量不同、不重复】的弹幕 JSON")
        seen = set(recent_dm)
        items = []
        for d in result.get("danmaku", []):
            if isinstance(d, dict) and d.get("user") and d.get("text") and d["text"] not in seen:
                seen.add(d["text"])
                items.append(d)
        if items:
            dm_pool.extend(items)
        await dbg("弹幕生成", f"补充{len(items)}条(去重后)", (time.time() - t0) * 1000)
    except Exception as e:
        print("[dm] refill error:", e)
        await dbg("弹幕生成", f"失败用兜底: {repr(e)[:60]}", (time.time() - t0) * 1000, level="error")
        dm_pool.extend(random.sample(FALLBACK_DM, 3))
    finally:
        _dm_refilling = False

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
                    # 池子低于阈值就【后台】预生成,不阻塞、不等空,避免卡顿
                    if len(dm_pool) < 6 and not _dm_refilling:
                        asyncio.create_task(refill_dm_pool())
                    if dm_pool:
                        d = dm_pool.pop(0)
                        recent_dm.append(d["text"])
                        del recent_dm[:-60]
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


@app.get("/api/memory/profiles")
async def api_profiles():
    return JSONResponse({"active": ACTIVE_PROFILE, "profiles": _profiles_list()})


@app.post("/api/memory/switch")
async def api_memory_switch(name: str):
    """切换(或新建并切换到)记忆存档。不存在的名字会自动建库并灌种子。"""
    global memory, ACTIVE_PROFILE
    name = _safe_profile(name)
    if not name:
        return JSONResponse({"ok": False, "error": "存档名不能为空"}, status_code=400)
    if name == ACTIVE_PROFILE:
        return JSONResponse({"ok": True, "active": name, "created": False})
    created = not profile_path(name).exists()
    new_store = MemoryStore(str(profile_path(name)), llm, embedder,
                            on_event=lambda p: broadcast(p))
    old_store = memory
    memory, ACTIVE_PROFILE = new_store, name
    try:
        old_store.close()
    except Exception:
        pass
    await memory.ensure_embeddings()
    await broadcast({"type": "memory_profile", "active": ACTIVE_PROFILE, "profiles": _profiles_list()})
    await broadcast({"type": "memory_event", "new": False, "profile": ACTIVE_PROFILE,
                     "graph": memory.graph_json()})
    return JSONResponse({"ok": True, "active": name, "created": created})


@app.post("/api/memory/clear")
async def api_memory_clear(reseed: int = 0):
    """清空当前存档。reseed=1 恢复演示种子,否则清成空记忆(仅保留本体节点)。"""
    memory.clear_all(reseed=bool(reseed))
    await memory.ensure_embeddings()
    await broadcast({"type": "memory_profile", "active": ACTIVE_PROFILE, "profiles": _profiles_list()})
    await broadcast({"type": "memory_event", "new": False, "profile": ACTIVE_PROFILE,
                     "graph": memory.graph_json()})
    return JSONResponse({"ok": True, "reseed": bool(reseed)})


@app.post("/api/memory/consolidate")
async def api_memory_consolidate():
    """手动触发记忆固化(衰减重要度 + 归档陈旧低价值记忆)。"""
    archived = memory.consolidate()
    await broadcast({"type": "memory_event", "new": False, "profile": ACTIVE_PROFILE,
                     "graph": memory.graph_json()})
    return JSONResponse({"ok": True, "archived": archived})


@app.post("/api/memory/profile/delete")
async def api_memory_profile_delete(name: str):
    name = _safe_profile(name)
    if name == ACTIVE_PROFILE:
        return JSONResponse({"ok": False, "error": "不能删除当前使用中的存档"}, status_code=400)
    p = profile_path(name)
    if p.exists():
        p.unlink()
    await broadcast({"type": "memory_profile", "active": ACTIVE_PROFILE, "profiles": _profiles_list()})
    return JSONResponse({"ok": True})

# ---- Live2D 模型托管:把模型文件夹放到 vtuber/live2d_model/ 即自动启用 ----
L2D_DIR = BASE / "live2d_model"
L2D_DIR.mkdir(exist_ok=True)
app.mount("/live2d", StaticFiles(directory=str(L2D_DIR)), name="live2d")

# 预制音频(歌曲 + 口头禅)
AUDIO_DIR = BASE / "downloaded-audio"
if AUDIO_DIR.exists():
    app.mount("/audio", StaticFiles(directory=str(AUDIO_DIR)), name="audio")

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
                                   "live": live_on,
                                   "sfx_urls": [_sfx_url(k) for k in SFX_FILES]},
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

async def warmup_memory():
    """启动预热:① 立刻加载本地嵌入模型(否则首条回复要扛冷启动,会撞检索超时)
    ② 清理与当前模型维度不符的旧向量(换模型后自愈)③ 后台补齐缺失向量。"""
    t0 = time.time()
    vecs = await embedder.embed(["预热"])
    if not vecs:
        await dbg("嵌入预热", "本地与远程均不可用,记忆检索将降级为纯关键词", level="error")
        return
    dim = len(vecs[0])
    await dbg("嵌入预热", f"{embedder.backend} | dim={dim}", (time.time() - t0) * 1000)
    n = memory.purge_mismatched_vectors(dim)
    if n:
        await dbg("维度自愈", f"清理 {n} 条旧维度向量,重嵌中")
    await memory.ensure_embeddings()
    await dbg("记忆就绪", f"{len(memory.graph_json()['nodes'])} 个节点")


@app.on_event("startup")
async def startup():
    asyncio.create_task(reply_worker())
    asyncio.create_task(bot_loop())
    asyncio.create_task(idle_loop())
    asyncio.create_task(warmup_memory())      # 预热本地嵌入 + 维度自愈 + 补向量
    memory.consolidate()                      # 启动做一次记忆固化(衰减+归档陈旧低价值记忆)
    asyncio.create_task(check_providers())   # 启动即预热健康检查缓存
    asyncio.create_task(load_today_memes())   # 启动载入今日凑企鹅梗

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
