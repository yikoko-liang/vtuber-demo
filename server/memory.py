"""记忆图谱:三层存储(图/原文/向量) + GraphRAG 读写链路
- 图层: SQLite nodes/edges  原文层: dialogues  向量层: nodes.embedding(JSON)
- 写链路: 会话缓冲N轮 → LLM抽取(JSON) → 实体别名对齐 → 事件去重合并 → 落库+回调推送
- 读链路: 向量召回 + 实体/关键词召回 + 图1-hop扩展 → 融合打分 → 分层组装注入prompt
"""
import asyncio
import json
import hashlib
import math
import sqlite3
import time
import uuid
from datetime import datetime

from providers import cosine

HALF_LIFE_DAYS = 14
MERGE_TH = 0.62          # text-embedding-v4 余弦,事件去重阈值
TOP_K = 4
BUFFER_ROUNDS = 4
SIM_FLOOR = 0.42         # 向量召回最低相似度(低于此且无图命中则不召回)
MAX_INGEST_RETRY = 3     # 抽取失败重试次数(防对话批次丢失)
CONSOLIDATE_IDLE_DAYS = 21   # 闲置多久的低价值记忆可被归档
CONSOLIDATE_ARCHIVE_TH = 0.35

EXTRACT_SYSTEM = """你是直播记忆整理员。从主播与观众的对话中抽取"值得长期记住"的事件。
标准:涉及具体人物(观众昵称)、约定、喜好、重要事实、名场面。纯寒暄/刷屏/无信息量则跳过。
输出 JSON:
{"skip": false, "events": [{"title": "≤12字", "summary": "≤40字,须包含关键实体名",
  "type": "event|promise|preference|fan", "importance": 0.0到1.0,
  "entities": ["人名或话题"], "dialogue_idx": [对话序号]}]}
约定(promise)和观众个人信息 importance 不低于 0.7。无可记内容输出 {"skip": true, "events": []}。只输出 JSON。"""


def now_iso():
    return datetime.now().strftime("%Y-%m-%dT%H:%M:%S")


def short_t():
    return datetime.now().strftime("%m-%d %H:%M")


SEED_NODES = [
    ("root", "root", "凑企鹅", "主播本体节点,所有记忆由此展开。", 1.0),
    ("e_yefeng", "fan", '老粉"夜风"', "连续30天打卡的老粉夜风,被凑企鹅同化成功的第一只,生日是7月2日。", 0.85),
    ("e_horror", "promise", "约定:周五恐怖游戏回", "答应观众本周五一起玩恐怖游戏,被吓到就'呃啊'惨叫给大家听,谁先笑谁是杂鱼。", 0.8),
    ("e_food", "preference", "喜好:石头", "最爱偷石头、还想吃石头,吃不来香菜;曼波是死对头。", 0.6),
    ("e_song", "event", "5月歌回唱断气", "5月20日歌回唱到断气,弹幕玩梗'凑企鹅唱完断气了'。", 0.55),
]
SEED_EDGES = [
    ("root", "e_yefeng", "老粉"), ("root", "e_horror", "约定"),
    ("root", "e_food", "设定"), ("root", "e_song", "名场面"),
    ("e_yefeng", "e_song", "在场"),
]
SEED_DIALOGUES = {
    "e_yefeng": [
        ("06-02 20:14", "夜风", "凑企鹅还记得我吗", "[开心]记得!你是被我同化成功的第一只,你是谁呀?哦对,你也是凑企鹅。"),
        ("06-05 21:03", "夜风", "我生日快到了", "[开心]7月2号!到时候给你唱到断气,咕咕嘎嘎。"),
    ],
    "e_horror": [("06-08 21:40", "弹幕", "什么时候玩恐怖游戏", "[惊讶]周五!我被吓到就'呃啊'给你们听,不许笑。")],
    "e_food": [
        ("05-28 19:22", "弹幕", "凑企鹅喜欢吃什么", "[开心]石头!这石头不是我偷的,我就看看……好吧我吃。"),
        ("05-30 20:10", "弹幕", "吃香菜吗", "[委屈]呜,香菜不行,企鹅不吃那个。"),
    ],
    "e_song": [("05-20 21:55", "弹幕", "刚刚是不是唱断气了", "[害羞]那叫限定即兴版,凑企鹅唱完就断气,咕咕嘎嘎。")],
}
SEED_ALIASES = {"夜风": "e_yefeng", "榜一": "e_yefeng", "石头": "e_food", "香菜": "e_food",
                "恐怖游戏": "e_horror", "歌回": "e_song", "断气": "e_song"}


class MemoryStore:
    def __init__(self, db_path: str, llm, embedder, on_event=None):
        self.llm = llm
        self.embedder = embedder
        self.on_event = on_event          # async callback(payload) -> 推送给前端
        self.buffer = []                  # [{user,msg,reply,t}]
        self._vec_cache = {}              # node_id -> 解析后的向量(免去每次 json.loads)
        self._emb_running = False         # ensure_embeddings 并发去重标记
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._lock = asyncio.Lock()
        self._init_db()

    # ---------- 建库 / 种子 ----------
    def _init_db(self):
        c = self.conn
        c.executescript("""
        CREATE TABLE IF NOT EXISTS nodes(
          id TEXT PRIMARY KEY, type TEXT, title TEXT, summary TEXT,
          importance REAL DEFAULT 0.5, status TEXT DEFAULT 'active',
          created_at TEXT, updated_at TEXT, access_count INTEGER DEFAULT 0,
          embedding TEXT);
        CREATE TABLE IF NOT EXISTS edges(
          src TEXT, dst TEXT, relation TEXT, weight REAL DEFAULT 1.0,
          PRIMARY KEY(src,dst,relation));
        CREATE TABLE IF NOT EXISTS dialogues(
          id INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT, ts TEXT,
          user TEXT, ask TEXT, answer TEXT);
        CREATE TABLE IF NOT EXISTS aliases(alias TEXT PRIMARY KEY, node_id TEXT);
        CREATE INDEX IF NOT EXISTS idx_dlg_event ON dialogues(event_id);
        CREATE INDEX IF NOT EXISTS idx_nodes_status ON nodes(status);
        """)
        if not c.execute("SELECT 1 FROM nodes LIMIT 1").fetchone():
            self._seed()

    def _seed(self):
        """灌入种子记忆(凑企鹅本体 + 几条预设事件)。"""
        c = self.conn
        t = now_iso()
        for nid, typ, title, summary, imp in SEED_NODES:
            c.execute("INSERT OR IGNORE INTO nodes(id,type,title,summary,importance,created_at,updated_at) VALUES(?,?,?,?,?,?,?)",
                      (nid, typ, title, summary, imp, t, t))
        for s, d, rel in SEED_EDGES:
            c.execute("INSERT OR IGNORE INTO edges(src,dst,relation) VALUES(?,?,?)", (s, d, rel))
        for eid, ds in SEED_DIALOGUES.items():
            for ts, user, ask, ans in ds:
                c.execute("INSERT INTO dialogues(event_id,ts,user,ask,answer) VALUES(?,?,?,?,?)",
                          (eid, ts, user, ask, ans))
        for a, nid in SEED_ALIASES.items():
            c.execute("INSERT OR IGNORE INTO aliases(alias,node_id) VALUES(?,?)", (a, nid))
        c.commit()

    def clear_all(self, reseed=False):
        """清空当前存档的全部记忆。reseed=True 恢复演示种子,否则只保留本体 root 节点(空记忆)。"""
        self.buffer = []
        self._vec_cache.clear()
        c = self.conn
        c.executescript("DELETE FROM nodes; DELETE FROM edges; DELETE FROM dialogues; DELETE FROM aliases;")
        if reseed:
            self._seed()
        else:
            t = now_iso()
            c.execute("INSERT INTO nodes(id,type,title,summary,importance,created_at,updated_at) "
                      "VALUES('root','root','凑企鹅','主播本体节点,所有记忆由此展开。',1.0,?,?)", (t, t))
        c.commit()

    def close(self):
        try:
            self.conn.close()
        except Exception:
            pass

    def consolidate(self, idle_days=CONSOLIDATE_IDLE_DAYS, archive_th=CONSOLIDATE_ARCHIVE_TH):
        """记忆固化:重要度随闲置时间缓慢回落,长期闲置+低价值+几乎没被回忆的记忆归档(软删除)。
        约定(promise)与本体 root 不衰减、不归档。返回归档条数。"""
        now = time.time()
        c = self.conn
        archived = 0
        for r in c.execute("SELECT id,type,importance,updated_at,access_count "
                           "FROM nodes WHERE status='active' AND id!='root'"):
            if r["type"] == "promise":
                continue
            age = self._age_days(r["updated_at"], now)
            # 缓慢衰减(半衰期约 56 天),与查询时的 fresh 不同:这是落库的长期遗忘
            decayed = max(0.05, round(r["importance"] * math.exp(-age / (HALF_LIFE_DAYS * 4)), 4))
            if decayed < r["importance"]:
                c.execute("UPDATE nodes SET importance=? WHERE id=?", (decayed, r["id"]))
            if age > idle_days and decayed < archive_th and (r["access_count"] or 0) < 2:
                c.execute("UPDATE nodes SET status='archived' WHERE id=?", (r["id"],))
                self._vec_cache.pop(r["id"], None)
                archived += 1
        c.commit()
        return archived

    # ---------- 小工具 ----------
    @staticmethod
    def _age_days(ts, now):
        """节点年龄(天)。时间解析失败按"最旧"处理,避免坏数据被当成最新而过度加权。"""
        try:
            return max(0.0, (now - datetime.fromisoformat(ts).timestamp()) / 86400)
        except Exception:
            return 9999.0

    def _vec(self, nid, emb_json):
        """取节点向量:命中内存缓存则免去 json.loads(检索热路径上重复解析很费)。"""
        if not emb_json:
            return None
        v = self._vec_cache.get(nid)
        if v is None:
            try:
                v = json.loads(emb_json)
            except Exception:
                return None
            self._vec_cache[nid] = v
        return v

    async def ensure_embeddings(self):
        """为缺向量的节点补 embedding(网络失败则跳过,检索降级关键词)。并发调用自动去重。"""
        if self._emb_running:
            return
        rows = self.conn.execute("SELECT id,title,summary FROM nodes WHERE embedding IS NULL AND id!='root'").fetchall()
        if not rows:
            return
        self._emb_running = True
        try:
            vecs = await self.embedder.embed([f"{r['title']}:{r['summary']}" for r in rows])
            if not vecs:
                return
            for r, v in zip(rows, vecs):
                self.conn.execute("UPDATE nodes SET embedding=? WHERE id=?", (json.dumps(v), r["id"]))
                self._vec_cache[r["id"]] = v
            self.conn.commit()
        finally:
            self._emb_running = False

    # ---------- 对外查询(可视化 API) ----------
    def graph_json(self):
        nodes = []
        for r in self.conn.execute("SELECT * FROM nodes WHERE status='active'"):
            ds = [{"t": d["ts"], "q": f"{d['user']}:{d['ask']}", "a": d["answer"]}
                  for d in self.conn.execute(
                      "SELECT * FROM dialogues WHERE event_id=? ORDER BY id DESC LIMIT 20", (r["id"],))][::-1]
            nodes.append({"id": r["id"], "type": r["type"], "title": r["title"],
                          "summary": r["summary"], "importance": r["importance"],
                          "dialogues": ds})
        links = [{"a": e["src"], "b": e["dst"], "label": e["relation"]}
                 for e in self.conn.execute("SELECT * FROM edges")]
        return {"nodes": nodes, "links": links}

    # ---------- 梗库:每日凑企鹅新梗(复用同一套 RAG / 衰减归档)----------
    def ingest_memes(self, memes):
        # memes: [{"title","summary","hot"(0-100)}] → upsert 成 type='梗' 节点
        c = self.conn; t = now_iso(); n = 0
        for m in memes:
            title = (m.get("title") or "").strip()
            summ = (m.get("summary") or title).strip()
            if not title:
                continue
            imp = min(0.8, max(0.1, 0.28 + float(m.get("hot", 0)) / 5000.0))  # 降权:基线/上限下调
            nid = "geng_" + hashlib.md5(title.encode("utf-8")).hexdigest()[:10]
            row = c.execute("SELECT summary FROM nodes WHERE id=?", (nid,)).fetchone()
            if row:
                if row["summary"] != summ:   # 摘要变了 → 清空向量等待重嵌
                    c.execute("UPDATE nodes SET summary=?, importance=MAX(importance,?), updated_at=?, status='active', embedding=NULL WHERE id=?",
                              (summ, imp, t, nid)); self._vec_cache.pop(nid, None)
                else:
                    c.execute("UPDATE nodes SET importance=MAX(importance,?), updated_at=?, status='active' WHERE id=?",
                              (imp, t, nid))
            else:
                c.execute("INSERT INTO nodes(id,type,title,summary,importance,created_at,updated_at) VALUES(?,?,?,?,?,?,?)",
                          (nid, "梗", title, summ, imp, t, t))
            n += 1
        c.commit()
        return n

    def hot_memes(self, k=6):
        # 当下最热的梗(热度×新鲜度);给弹幕生成用,不依赖向量
        now = time.time(); scored = []
        for r in self.conn.execute("SELECT title,importance,updated_at FROM nodes WHERE status='active' AND type='梗'"):
            fresh = math.exp(-self._age_days(r["updated_at"], now) / HALF_LIFE_DAYS)
            scored.append((r["importance"] * (0.4 + 0.6 * fresh), r["title"]))
        scored.sort(key=lambda x: -x[0])
        return [title for _, title in scored[:k]]

    async def retrieve_memes(self, query, k=1):
        # 按当前语境召回 1~2 个能玩的梗(向量+新鲜度+热度);无向量则退化为最热最新
        rows = self.conn.execute("SELECT id,title,summary,importance,updated_at,embedding FROM nodes WHERE status='active' AND type='梗'").fetchall()
        if not rows:
            return ""
        now = time.time(); sims = {}
        try:
            vecs = await self.embedder.embed([query])
        except Exception:
            vecs = None
        if vecs:
            qv = vecs[0]
            for r in rows:
                rv = self._vec(r["id"], r["embedding"])
                if rv:
                    sims[r["id"]] = cosine(qv, rv)
        scored = []
        for r in rows:
            fresh = math.exp(-self._age_days(r["updated_at"], now) / HALF_LIFE_DAYS)
            score = 0.5 * sims.get(r["id"], 0.0) + 0.3 * fresh + 0.2 * r["importance"]
            scored.append((score, r))
        scored.sort(key=lambda x: -x[0])
        # 降权:只有语境与某梗"确有相关"(向量相似度过阈)才注入,最多1条;
        # 无向量/都不相关则不注入,避免每条回复都按热度新鲜度硬塞梗→"梗大杂烩"。
        MEME_FLOOR = 0.36
        picks = [r for _, r in scored[:k] if sims.get(r["id"], 0.0) >= MEME_FLOOR]
        if not picks:
            return ""
        lines = ["【最近大家在玩的凑企鹅梗(应景就自然玩一个,别硬塞、别堆)】"]
        for r in picks:
            lines.append(f"- {r['title']}:{r['summary']}")
        return "\n".join(lines)

    # ---------- 读链路 ----------
    async def retrieve(self, query: str, timeout=1.2) -> str:
        try:
            return await asyncio.wait_for(self._retrieve(query), timeout)
        except Exception:
            return ""   # 超时/出错降级:空记忆继续生成,不卡播

    async def _retrieve(self, query: str) -> str:
        rows = self.conn.execute(
            "SELECT * FROM nodes WHERE status='active' AND id!='root' AND type!='梗'").fetchall()
        if not rows:
            return ""
        # A. 向量召回(用缓存向量,避免每个节点重复 json.loads)
        sims = {}
        missing_vec = False
        vecs = await self.embedder.embed([query])
        if vecs:
            qv = vecs[0]
            for r in rows:
                rv = self._vec(r["id"], r["embedding"])
                if rv:
                    sims[r["id"]] = cosine(qv, rv)
                elif not r["embedding"]:
                    missing_vec = True
        # 有节点缺向量(此前 embed 失败)→ 后台惰性补,不阻塞本次检索
        if missing_vec:
            asyncio.create_task(self.ensure_embeddings())
        # B. 实体/关键词召回(别名表 + 标题包含,精确零延迟)
        seeds = set()
        for a in self.conn.execute("SELECT * FROM aliases"):
            if a["alias"] in query:
                seeds.add(a["node_id"])
        for r in rows:
            if any(k and k in query for k in [r["title"][:4], r["title"][-4:]]):
                seeds.add(r["id"])
        for nid in seeds:
            sims[nid] = max(sims.get(nid, 0), 1.0)
        # C. 图 1-hop 扩展
        hop = {}
        if seeds or sims:
            top_seed = set(list(seeds) + [k for k, _ in sorted(sims.items(), key=lambda x: -x[1])[:3]])
            for e in self.conn.execute("SELECT * FROM edges"):
                for s, d in ((e["src"], e["dst"]), (e["dst"], e["src"])):
                    if s in top_seed and d != "root" and d not in top_seed:
                        hop[d] = max(hop.get(d, 0), e["weight"])
        # 融合打分
        now = time.time()
        scored = []
        for r in rows:
            sim = sims.get(r["id"], 0.0)
            gb = 1.0 if r["id"] in seeds else (0.5 if r["id"] in hop else 0.0)
            if sim < SIM_FLOOR and gb == 0:   # 只召回真正相关的记忆,避免无关旧事被硬塞进每条回复
                continue
            age_days = self._age_days(r["updated_at"], now)
            fresh = 1.0 if (r["type"] == "promise" and r["status"] == "active") \
                else math.exp(-age_days / HALF_LIFE_DAYS)
            pop = min(1.0, (r["access_count"] or 0) / 5.0)   # 常被回忆的记忆更易再次召回
            score = 0.45 * sim + 0.2 * r["importance"] + 0.15 * fresh + 0.1 * gb + 0.1 * pop
            scored.append((score, sim, r))
        scored.sort(key=lambda x: -x[0])
        top = scored[:TOP_K]
        if not top:
            return ""
        # 命中强化
        for _, _, r in top:
            self.conn.execute(
                "UPDATE nodes SET access_count=access_count+1, importance=MIN(1.0,importance+0.02) WHERE id=?",
                (r["id"],))
        self.conn.commit()
        # 分层组装:摘要必带;top-1 相似度够高时附 2 条原话
        lines = ["【你记得的相关事情】"]
        for _, _, r in top:
            mark = " ⚠未兑现的约定" if r["type"] == "promise" and r["status"] == "active" else ""
            lines.append(f"- {r['summary']}{mark}")
        best_score, best_sim, best = top[0]
        if best_sim >= 0.45:
            ds = self.conn.execute(
                "SELECT * FROM dialogues WHERE event_id=? ORDER BY id DESC LIMIT 2", (best["id"],)).fetchall()
            if ds:
                lines.append("【相关原话】" + " / ".join(
                    f"{d['user']}:{d['ask']} → 你:{d['answer']}" for d in reversed(ds)))
        lines.append("要求:回复时自然体现记忆,像记得老朋友的事;不要生硬复述。")
        return "\n".join(lines)

    # ---------- 写链路 ----------
    def add_round(self, user: str, msg: str, reply: str):
        self.buffer.append({"user": user, "msg": msg, "reply": reply, "t": short_t()})

    async def maybe_flush(self):
        if len(self.buffer) < BUFFER_ROUNDS:
            return
        batch, self.buffer = self.buffer[:], []
        asyncio.create_task(self._ingest(batch))

    async def _ingest(self, batch, attempt=1):
        async with self._lock:
            try:
                await self._ingest_inner(batch)
            except Exception as e:
                print(f"[memory] ingest error (第{attempt}次):", e)
                if attempt < MAX_INGEST_RETRY:
                    # 抽取失败(LLM 超时/非 JSON 等)→ 退避重试,避免这批对话被直接丢弃
                    asyncio.create_task(self._retry_ingest(batch, attempt + 1))
                else:
                    print(f"[memory] 放弃抽取,丢弃 {len(batch)} 轮对话")

    async def _retry_ingest(self, batch, attempt):
        await asyncio.sleep(2 * (attempt - 1))   # 退避:2s、4s
        await self._ingest(batch, attempt)

    async def _ingest_inner(self, batch):
        transcript = "\n".join(
            f"{i+1}. {b['user']}: {b['msg']}\n   主播: {b['reply']}" for i, b in enumerate(batch))
        aliases = [a["alias"] for a in self.conn.execute("SELECT alias FROM aliases")]
        result = await self.llm.complete_json(
            EXTRACT_SYSTEM,
            f"已知实体别名表: {aliases}\n\n对话记录:\n{transcript}")
        if result.get("skip") or not result.get("events"):
            return
        # 先过滤出标题/摘要齐全的事件,再一次性批量取 embedding(原本逐条调用 = N 次网络往返)
        valid, texts = [], []
        for ev in result["events"][:3]:
            title = str(ev.get("title", ""))[:20]
            summary = str(ev.get("summary", ""))[:80]
            if title and summary:
                valid.append((ev, title, summary))
                texts.append(f"{title}:{summary}")
        if not valid:
            return
        vecs = await self.embedder.embed(texts) or [None] * len(valid)
        for (ev, title, summary), vec in zip(valid, vecs):
            await self._upsert_event(ev, batch, title, summary, vec)

    async def _upsert_event(self, ev, batch, title, summary, vec):
        etype = ev.get("type", "event")
        if etype not in ("event", "promise", "preference", "fan"):
            etype = "event"
        imp = min(1.0, max(0.0, float(ev.get("importance", 0.5))))
        ents = {str(e).strip() for e in (ev.get("entities") or []) if str(e).strip()}
        # 去重合并:取相似度最高、且实体有交集的已有事件(避免合并错对象 / 把不同观众并到一起)
        target_id = None
        if vec:
            alias_map = {}
            for a in self.conn.execute("SELECT alias,node_id FROM aliases"):
                alias_map.setdefault(a["node_id"], set()).add(a["alias"])
            best_sim = MERGE_TH
            for r in self.conn.execute(
                    "SELECT id,title,summary,embedding FROM nodes WHERE status='active' AND id!='root'"):
                rv = self._vec(r["id"], r["embedding"])
                if not rv:
                    continue
                sim = cosine(vec, rv)
                if sim < best_sim:
                    continue
                if ents:   # 有实体信息时要求交集(别名命中或标题/摘要包含),无则放宽为纯向量合并
                    text = (r["title"] or "") + (r["summary"] or "")
                    if not (ents & alias_map.get(r["id"], set())) and not any(e in text for e in ents):
                        continue
                target_id, best_sim = r["id"], sim
        t = now_iso()
        if target_id:
            self.conn.execute(
                "UPDATE nodes SET importance=MIN(1.0,MAX(importance,?)+0.05), updated_at=? WHERE id=?",
                (imp, t, target_id))
            nid, is_new = target_id, False
        else:
            nid, is_new = "evt_" + uuid.uuid4().hex[:8], True
            self.conn.execute(
                "INSERT INTO nodes(id,type,title,summary,importance,created_at,updated_at,embedding) "
                "VALUES(?,?,?,?,?,?,?,?)",
                (nid, etype, title, summary, imp, t, t, json.dumps(vec) if vec else None))
            if vec:
                self._vec_cache[nid] = vec
            self.conn.execute(
                "INSERT OR IGNORE INTO edges(src,dst,relation) VALUES('root',?,?)",
                (nid, {"promise": "约定", "preference": "设定", "fan": "老粉"}.get(etype, "事件")))
        # 挂原文对话
        idxs = ev.get("dialogue_idx") or list(range(1, len(batch) + 1))
        for i in idxs:
            if 1 <= int(i) <= len(batch):
                b = batch[int(i) - 1]
                self.conn.execute(
                    "INSERT INTO dialogues(event_id,ts,user,ask,answer) VALUES(?,?,?,?,?)",
                    (nid, b["t"], b["user"], b["msg"], b["reply"]))
        # 实体对齐:别名表维护 + 连边
        for ent in (ev.get("entities") or [])[:4]:
            ent = str(ent).strip()
            if not ent or ent in ("主播", "RingRing", "凑企鹅", "你"):
                continue
            row = self.conn.execute("SELECT node_id FROM aliases WHERE alias=?", (ent,)).fetchone()
            if row and row["node_id"] != nid:
                cur = self.conn.execute(
                    "SELECT weight FROM edges WHERE src=? AND dst=?", (row["node_id"], nid)).fetchone()
                if cur:
                    self.conn.execute("UPDATE edges SET weight=weight+1 WHERE src=? AND dst=?",
                                      (row["node_id"], nid))
                else:
                    self.conn.execute("INSERT OR IGNORE INTO edges(src,dst,relation) VALUES(?,?,'提及')",
                                      (row["node_id"], nid))
            else:
                self.conn.execute("INSERT OR IGNORE INTO aliases(alias,node_id) VALUES(?,?)", (ent, nid))
        self.conn.commit()
        if self.on_event:
            await self.on_event({"type": "memory_event", "new": is_new, "node_id": nid,
                                 "graph": self.graph_json()})
