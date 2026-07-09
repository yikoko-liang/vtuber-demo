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

# 关键词召回的停用词:剔除高频功能词/语气词,让"生日/恐怖游戏"这类实义词主导重合度,
# 既提升实义召回,又避免"的/了/吗/你/我"这类虚词造成的误召回。
STOPWORDS = set("的了吗呢吧啊呀哦嗯呃哈你我他她它们是在有和与也都就还又这那个啦嘛不没把被让给为之很太啥呀哇么")

# 中文分词:jieba 优先(关键词召回用),缺失时退化为中英文词/字切分,保证沙箱与缺依赖环境可跑
try:
    import jieba
    jieba.setLogLevel(20)
    def tokenize(s: str) -> set:
        return {w for w in (x.strip() for x in jieba.cut(s or "")) if w and w not in STOPWORDS}
except Exception:
    import re as _re
    def tokenize(s: str) -> set:
        # 退化:抓连续中日韩字 + 英文数字串;中文再补 2-gram 提升召回
        toks = set(_re.findall(r"[A-Za-z0-9]+", s or ""))
        han = [h for h in _re.findall(r"[一-鿿]", s or "")]
        toks.update(h for h in han if h not in STOPWORDS)
        toks.update(a + b for a, b in zip(han, han[1:]))
        return {t for t in toks if t}

HALF_LIFE_DAYS = 14
MERGE_TH = 0.54          # bge-small-zh 余弦,事件去重阈值(tune_thresholds.py 标定)
TOP_K = 4
BUFFER_ROUNDS = 4
SIM_FLOOR = 0.50         # 向量召回最低相似度(低于此且无关键词/图命中则不召回)
KW_FLOOR = 0.40          # 关键词召回最低重合度(混合检索的另一条腿)
MEME_FLOOR = 0.45        # 梗注入的向量阈,与主记忆对齐(梗是调味,略低于 SIM_FLOOR 留余量)
MEME_KW_FLOOR = 0.50     # 梗注入的关键词阈(精确点中梗名才注入)
MAX_INGEST_RETRY = 3     # 抽取失败重试次数(防对话批次丢失)
CONSOLIDATE_IDLE_DAYS = 21   # 闲置多久的低价值记忆可被归档
CONSOLIDATE_ARCHIVE_TH = 0.35

EXTRACT_SYSTEM = """你是直播记忆整理员。从主播与观众的对话中抽取"值得长期记住"的事件。
标准:涉及具体人物(观众昵称)、约定、喜好、重要事实、名场面。纯寒暄/刷屏/无信息量则跳过。

每个事件必须带 op 字段,表示这条记忆该怎么落库:
- "add": 新事实(默认)。
- "update": 修正/覆盖一条已有事实(如生日说错后更正、喜好改变),用 target_hint 指出要更新谁。
- "resolve": 一个旧约定已经被兑现/完成(如"今天真的唱了生日歌"),用 target_hint 指出兑现的是哪个约定。

输出 JSON:
{"skip": false, "events": [{"op": "add|update|resolve",
  "title": "≤12字", "summary": "≤40字,须包含关键实体名;resolve 可简述兑现情况",
  "type": "event|promise|preference|fan", "importance": 0.0到1.0,
  "entities": ["人名或话题"], "target_hint": "update/resolve 时:被更新或被兑现对象的名字/约定标题",
  "dialogue_idx": [对话序号]}]}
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
        # 兼容旧库:补「事实时态」两列(valid=是否现行有效;prev_summary=被覆盖的旧值,留痕不删)
        for ddl in ("valid INTEGER DEFAULT 1", "prev_summary TEXT"):
            try:
                c.execute(f"ALTER TABLE nodes ADD COLUMN {ddl}")
            except sqlite3.OperationalError:
                pass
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

    def purge_mismatched_vectors(self, dim: int) -> int:
        """清掉与当前嵌入模型维度不符的旧向量(换模型后自愈)。置空后由 ensure_embeddings 重嵌。"""
        bad = []
        for r in self.conn.execute("SELECT id,embedding FROM nodes WHERE embedding IS NOT NULL"):
            v = self._vec(r["id"], r["embedding"])
            if not v or len(v) != dim:
                bad.append(r["id"])
        if bad:
            self.conn.executemany("UPDATE nodes SET embedding=NULL WHERE id=?", [(x,) for x in bad])
            for x in bad:
                self._vec_cache.pop(x, None)
            self.conn.commit()
        return len(bad)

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

    def _keyword_scores(self, query: str, rows, alias_map=None) -> dict:
        """关键词召回:jieba 分词后,查询词项与节点(标题+摘要+别名)词项的长度归一重合度。
        别名精确出现在 query 里 → 强信号(精确点名)。返回 nid -> [0,1] 分数。"""
        qt = tokenize(query)
        if not qt:
            return {}
        out = {}
        for r in rows:
            nt = tokenize((r["title"] or "") + " " + (r["summary"] or ""))
            if alias_map:
                for al in alias_map.get(r["id"], ()):
                    nt |= tokenize(al)
            kw = 0.0
            if nt:
                inter = qt & nt
                if inter:
                    kw = min(1.0, len(inter) / (len(qt) ** 0.5 * len(nt) ** 0.5) * 1.3)
            if alias_map:
                for al in alias_map.get(r["id"], ()):
                    if al and al in query:
                        kw = max(kw, 0.9)
                        break
            if kw > 0:
                out[r["id"]] = kw
        return out

    async def retrieve_memes(self, query, k=1):
        # 按当前语境召回 1~2 个能玩的梗(向量+关键词+新鲜度+热度);无向量则退化为关键词/最热
        rows = self.conn.execute("SELECT id,title,summary,importance,updated_at,embedding FROM nodes WHERE status='active' AND type='梗'").fetchall()
        if not rows:
            return ""
        now = time.time(); vsim = {}; stale = []
        try:
            vecs = await self.embedder.embed([query])
        except Exception:
            vecs = None
        qv = vecs[0] if vecs else None
        if qv:
            for r in rows:
                rv = self._vec(r["id"], r["embedding"])
                if rv and len(rv) == len(qv):
                    vsim[r["id"]] = cosine(qv, rv)
                elif rv:
                    stale.append(r["id"])
        if stale:                                  # 旧模型维度残留 → 置空重嵌
            self.conn.executemany("UPDATE nodes SET embedding=NULL WHERE id=?", [(x,) for x in stale])
            for x in stale:
                self._vec_cache.pop(x, None)
            self.conn.commit()
            asyncio.create_task(self.ensure_embeddings())
        ksim = self._keyword_scores(query, rows)
        scored = []
        for r in rows:
            fresh = math.exp(-self._age_days(r["updated_at"], now) / HALF_LIFE_DAYS)
            v = vsim.get(r["id"], 0.0); kw = ksim.get(r["id"], 0.0)
            score = 0.4 * v + 0.2 * kw + 0.25 * fresh + 0.15 * r["importance"]
            scored.append((score, v, kw, r))
        scored.sort(key=lambda x: -x[0])
        # 应景才注入:向量或关键词确有相关,最多 k 条;否则不塞(避免"梗大杂烩")
        picks = [r for _, v, kw, r in scored[:k] if v >= MEME_FLOOR or kw >= MEME_KW_FLOOR]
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
        alias_map = {}
        for a in self.conn.execute("SELECT alias,node_id FROM aliases"):
            alias_map.setdefault(a["node_id"], set()).add(a["alias"])
        # A. 向量召回(语义,换说法也命中)。维度不符的旧向量就地置空 → 触发后台重嵌(维度自愈)
        vsim = {}; missing_vec = False; stale = []
        vecs = await self.embedder.embed([query])
        qv = vecs[0] if vecs else None
        for r in rows:
            rv = self._vec(r["id"], r["embedding"])
            if qv and rv:
                if len(rv) == len(qv):
                    vsim[r["id"]] = cosine(qv, rv)
                else:
                    stale.append(r["id"])
            elif not r["embedding"]:
                missing_vec = True
        if stale:
            self.conn.executemany("UPDATE nodes SET embedding=NULL WHERE id=?", [(x,) for x in stale])
            for x in stale:
                self._vec_cache.pop(x, None)
            self.conn.commit()
            missing_vec = True
        if missing_vec:
            asyncio.create_task(self.ensure_embeddings())
        # B. 关键词召回(jieba 分词 + 词项重合 + 别名精确点名),与向量分分开计权
        ksim = self._keyword_scores(query, rows, alias_map)
        # 种子:向量强命中 ∪ 关键词强命中(用于图扩展)
        seeds = {nid for nid, s in vsim.items() if s >= 0.55} | {nid for nid, s in ksim.items() if s >= 0.6}
        # C. 图 1-hop 扩展(保留图谱形态:提到人 → 带出与他的约定/相关事)
        hop = {}
        cand = set(seeds) | {k for k, _ in sorted(vsim.items(), key=lambda x: -x[1])[:3]}
        if cand:
            for e in self.conn.execute("SELECT * FROM edges"):
                for s, d in ((e["src"], e["dst"]), (e["dst"], e["src"])):
                    if s in cand and d != "root" and d not in cand:
                        hop[d] = max(hop.get(d, 0), e["weight"])
        # 融合打分:向量分 + 关键词分 分项加权
        now = time.time()
        scored = []
        for r in rows:
            v = vsim.get(r["id"], 0.0)
            kw = ksim.get(r["id"], 0.0)
            gb = 1.0 if r["id"] in seeds else (0.5 if r["id"] in hop else 0.0)
            # 候选门槛:向量/关键词/图 任一够强才进(不再像旧版那样无视关键词)
            if v < SIM_FLOOR and kw < KW_FLOOR and gb == 0:
                continue
            age_days = self._age_days(r["updated_at"], now)
            fresh = 1.0 if (r["type"] == "promise" and r["status"] == "active") \
                else math.exp(-age_days / HALF_LIFE_DAYS)
            pop = min(1.0, (r["access_count"] or 0) / 5.0)   # 常被回忆的记忆更易再次召回
            score = (0.35 * v + 0.25 * kw + 0.18 * r["importance"]
                     + 0.12 * fresh + 0.06 * gb + 0.04 * pop)
            scored.append((score, v, kw, r))
        scored.sort(key=lambda x: -x[0])
        top = scored[:TOP_K]
        if not top:
            return ""
        # 命中强化
        for _, _, _, r in top:
            self.conn.execute(
                "UPDATE nodes SET access_count=access_count+1, importance=MIN(1.0,importance+0.02) WHERE id=?",
                (r["id"],))
        self.conn.commit()
        # 分层组装:摘要必带;top-1 向量相似度够高时附 2 条原话
        lines = ["【你记得的相关事情】"]
        for _, _, _, r in top:
            mark = " ⚠未兑现的约定" if r["type"] == "promise" and r["status"] == "active" else ""
            lines.append(f"- {r['summary']}{mark}")
        best_v, best = top[0][1], top[0][3]
        if best_v >= 0.60:   # top-1 向量相似度够高才附原话(bge 标定)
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
        # 过滤:add/update 需标题+摘要齐全;resolve 只要能指认对象(target_hint 或标题)即可。
        # 一次性批量取 embedding(原本逐条调用 = N 次网络往返)。
        valid, texts = [], []
        for ev in result["events"][:4]:
            op = str(ev.get("op", "add")).lower()
            title = str(ev.get("title", ""))[:20]
            summary = str(ev.get("summary", ""))[:80]
            hint = str(ev.get("target_hint", "")).strip()
            if op == "resolve" and (hint or title):
                valid.append((ev, title, summary))
                texts.append(f"{title}:{summary}".strip(":") or hint or title)
            elif title and summary:
                valid.append((ev, title, summary))
                texts.append(f"{title}:{summary}")
        if not valid:
            return
        vecs = await self.embedder.embed(texts) or [None] * len(valid)
        for (ev, title, summary), vec in zip(valid, vecs):
            await self._upsert_event(ev, batch, title, summary, vec)

    # ---- 写链路小工具 ----
    def _attach_dialogues(self, nid, ev, batch):
        """把支撑该事件的原始对话挂到节点下(dialogue_idx 缺失则挂整批)。"""
        idxs = ev.get("dialogue_idx") or list(range(1, len(batch) + 1))
        for i in idxs:
            try:
                i = int(i)
            except Exception:
                continue
            if 1 <= i <= len(batch):
                b = batch[i - 1]
                self.conn.execute(
                    "INSERT INTO dialogues(event_id,ts,user,ask,answer) VALUES(?,?,?,?,?)",
                    (nid, b["t"], b["user"], b["msg"], b["reply"]))

    def _link_entities(self, ev, nid):
        """实体对齐:别名表维护 + 与同名已有节点连「提及」边(共现累加权重)。"""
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

    def _node_type(self, nid):
        r = self.conn.execute("SELECT type FROM nodes WHERE id=?", (nid,)).fetchone()
        return r["type"] if r else None

    def _find_target_id(self, hint, vec, ents, restrict_types=None):
        """为 update/resolve 定位已有节点:① target_hint 命中别名/标题/摘要 ② 向量+实体兜底。
        找不到返回 None(宁可不动,也不误改/误兑现别的记忆)。"""
        if hint:
            row = self.conn.execute("SELECT node_id FROM aliases WHERE alias=?", (hint,)).fetchone()
            if row and (not restrict_types or self._node_type(row["node_id"]) in restrict_types):
                return row["node_id"]
            for r in self.conn.execute(
                    "SELECT id,type FROM nodes WHERE status='active' AND id!='root' "
                    "AND (title LIKE ? OR summary LIKE ?)", (f"%{hint}%", f"%{hint}%")):
                if not restrict_types or r["type"] in restrict_types:
                    return r["id"]
        if vec:
            alias_map = {}
            for a in self.conn.execute("SELECT alias,node_id FROM aliases"):
                alias_map.setdefault(a["node_id"], set()).add(a["alias"])
            best_sim, best = MERGE_TH, None
            for r in self.conn.execute(
                    "SELECT id,type,title,summary,embedding FROM nodes WHERE status='active' AND id!='root'"):
                if restrict_types and r["type"] not in restrict_types:
                    continue
                rv = self._vec(r["id"], r["embedding"])
                if not rv or len(rv) != len(vec):   # 维度不符(旧模型残留)→ 跳过
                    continue
                sim = cosine(vec, rv)
                if sim < best_sim:
                    continue
                if ents:
                    text = (r["title"] or "") + (r["summary"] or "")
                    if not (ents & alias_map.get(r["id"], set())) and not any(e in text for e in ents):
                        continue
                best_sim, best = sim, r["id"]
            return best
        return None

    async def _upsert_event(self, ev, batch, title, summary, vec):
        op = str(ev.get("op", "add")).lower()
        ents = {str(e).strip() for e in (ev.get("entities") or []) if str(e).strip()}
        hint = str(ev.get("target_hint", "")).strip()
        # resolve:兑现某条旧约定 → 置 resolved(停掉 ⚠未兑现,任其自然衰减)
        if op == "resolve":
            tid = self._find_target_id(hint, vec, ents, restrict_types=("promise",))
            if not tid:
                return
            t = now_iso()
            self.conn.execute("UPDATE nodes SET status='resolved', updated_at=? WHERE id=?", (t, tid))
            self._attach_dialogues(tid, ev, batch)
            self.conn.commit()
            if self.on_event:
                await self.on_event({"type": "memory_event", "new": False, "resolved": True,
                                     "node_id": tid, "graph": self.graph_json()})
            return
        etype = ev.get("type", "event")
        if etype not in ("event", "promise", "preference", "fan"):
            etype = "event"
        imp = min(1.0, max(0.0, float(ev.get("importance", 0.5))))
        # update:覆盖某条旧事实 → 旧值进 prev_summary 留痕,id/边不变,重嵌向量
        if op == "update":
            tid = self._find_target_id(hint, vec, ents)
            if tid:
                t = now_iso()
                old = self.conn.execute("SELECT summary FROM nodes WHERE id=?", (tid,)).fetchone()
                self.conn.execute(
                    "UPDATE nodes SET summary=?, prev_summary=?, importance=MIN(1.0,MAX(importance,?)), "
                    "updated_at=?, valid=1, status='active', embedding=? WHERE id=?",
                    (summary, old["summary"] if old else None, imp, t,
                     json.dumps(vec) if vec else None, tid))
                if vec:
                    self._vec_cache[tid] = vec
                else:
                    self._vec_cache.pop(tid, None)
                self._attach_dialogues(tid, ev, batch)
                self._link_entities(ev, tid)
                self.conn.commit()
                if self.on_event:
                    await self.on_event({"type": "memory_event", "new": False, "updated": True,
                                         "node_id": tid, "graph": self.graph_json()})
                return
            # 找不到更新对象 → 退化为新增

        # add(或 update 未命中):去重合并最相近且实体有交集的旧事件,否则新建
        target_id = self._find_target_id(None, vec, ents) if vec else None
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
        self._attach_dialogues(nid, ev, batch)
        self._link_entities(ev, nid)
        self.conn.commit()
        if self.on_event:
            await self.on_event({"type": "memory_event", "new": is_new, "node_id": nid,
                                 "graph": self.graph_json()})
