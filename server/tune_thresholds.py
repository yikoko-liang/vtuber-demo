"""记忆检索阈值标定(离线)。
用本地 bge 嵌入,在一组带标注的「查询↔记忆」样本上量化:
  · 相关 vs 无关 的余弦分布(决定 SIM_FLOOR / 原话阈)
  · 网格扫描 SIM_FLOOR × KW_FLOOR 的 精确率/召回率/F1(决定召回门槛)
  · 同事实改写 vs 不同事实 的余弦(决定去重阈 MERGE_TH)
最后打印「建议值」及对应改哪儿。

跑法:
  cd server && source .venv/bin/activate && python tune_thresholds.py
  # 验证脚本逻辑(无需 fastembed): python tune_thresholds.py --stub
换模型/换语料后重跑即可重新定标。
"""
import asyncio
import sys

from providers import cosine
from memory import MemoryStore, tokenize   # tokenize 复用生产同款(含停用词)

# ── 标注语料:贴近凑企鹅直播的真实记忆与提问 ──
NODES = [
    ("n_ye",    "fan",        "夜风的生日",   "老粉夜风的生日是7月2日,约定唱生日歌", ["夜风"]),
    ("n_horror","promise",    "周五恐怖游戏", "答应观众周五一起玩恐怖游戏,被吓到就惨叫", ["恐怖游戏"]),
    ("n_stone", "preference", "喜好石头",     "最爱偷石头还想吃石头,吃不来香菜",       ["石头", "香菜"]),
    ("n_song",  "event",      "5月歌回断气",  "5月20日歌回唱到断气,弹幕玩梗唱完断气了", ["歌回"]),
    ("n_mango", "fan",        "曼波是对头",   "曼波是凑企鹅的死对头,见面就开撕",       ["曼波"]),
    ("n_study", "event",      "四级听力鸟叫", "裸考四级听力全是鸟叫,粉丝求六级版",     ["四级"]),
    ("g_zhishi","梗",         "芝士什么番",   "谐音这是什么番,万能追番暗号",           []),
    ("g_whoru", "梗",         "你是谁呀",     "凑企鹅同化梗,被同化后问你是谁呀",       []),
]
# (查询, 期望命中的节点集合)  空集合=无关查询,任何命中都算误召回
QUERIES = [
    ("你还记得我生日吗",       {"n_ye"}),
    ("夜风今天来了吗",         {"n_ye"}),
    ("周五一起玩游戏好不好",   {"n_horror"}),
    ("主播怕不怕鬼啊",         {"n_horror"}),
    ("凑企鹅爱吃什么",         {"n_stone"}),
    ("能吃香菜吗",             {"n_stone"}),
    ("上次唱歌怎么断气了",     {"n_song"}),
    ("曼波是谁",               {"n_mango"}),
    ("四级听力是不是全是鸟叫", {"n_study"}),
    ("芝士什么番",             {"g_zhishi"}),
    ("你是谁呀",               {"g_whoru"}),
    ("今天天气真好",           set()),
    ("几点下播啊",             set()),
    ("主播多大了",             set()),
]
# 去重阈标定:同一事实的不同说法(应合并) vs 不同事实(不应合并)
MERGE_SAME = [
    ("老粉夜风的生日是7月2日", "夜风的生日在七月二号"),
    ("最爱偷石头还想吃石头",   "凑企鹅超爱石头,见石头就想偷想啃"),
]
MERGE_DIFF = [
    ("老粉夜风的生日是7月2日", "曼波是凑企鹅的死对头"),
    ("5月歌回唱到断气",        "裸考四级听力全是鸟叫"),
]


class StubEmbedder:
    """--stub 用:字符二元组袋向量,仅验证脚本流程,不代表真实模型分布。"""
    DIM = 512
    async def embed(self, texts):
        import re
        out = []
        for t in texts:
            v = [0.0] * self.DIM
            han = re.findall(r"[一-鿿]", t or "")
            for x in list(t or "") + [a + b for a, b in zip(han, han[1:])]:
                v[hash(x) % self.DIM] += 1.0
            out.append(v)
        return out


def pct(xs, p):
    if not xs:
        return float("nan")
    xs = sorted(xs)
    i = max(0, min(len(xs) - 1, round(p / 100 * (len(xs) - 1))))
    return xs[i]


async def build_store(embedder):
    s = MemoryStore(":memory:", llm=None, embedder=embedder)
    s.clear_all(reseed=False)
    t = "2026-06-01T20:00:00"
    for nid, typ, title, summ, ents in NODES:
        s.conn.execute("INSERT INTO nodes(id,type,title,summary,importance,created_at,updated_at) "
                       "VALUES(?,?,?,?,?,?,?)", (nid, typ, title, summ, 0.7, t, t))
        for e in ents:
            s.conn.execute("INSERT OR IGNORE INTO aliases(alias,node_id) VALUES(?,?)", (e, nid))
    s.conn.commit()
    await s.ensure_embeddings()
    return s


async def collect(s, embedder):
    """返回每个 (query,node) 的 vsim/ksim,以及 gold 标注。"""
    rows = s.conn.execute("SELECT id,title,summary,embedding FROM nodes WHERE id!='root'").fetchall()
    alias_map = {}
    for a in s.conn.execute("SELECT alias,node_id FROM aliases"):
        alias_map.setdefault(a["node_id"], set()).add(a["alias"])
    nodevec = {r["id"]: s._vec(r["id"], r["embedding"]) for r in rows}
    data = []
    rel_v, irr_v = [], []
    for q, gold in QUERIES:
        qv = (await embedder.embed([q]))[0]
        ksim = s._keyword_scores(q, rows, alias_map)
        for r in rows:
            v = cosine(qv, nodevec[r["id"]]) if nodevec[r["id"]] else 0.0
            kw = ksim.get(r["id"], 0.0)
            isgold = r["id"] in gold
            data.append((q, r["id"], v, kw, isgold))
            (rel_v if isgold else irr_v).append(v)
    return data, rel_v, irr_v


def sweep(data):
    """网格扫描 (SIM_FLOOR, KW_FLOOR):节点入候选 = vsim>=sf 或 ksim>=kf。"""
    sfs = [round(0.20 + 0.025 * i, 3) for i in range(17)]   # 0.20..0.60
    kfs = [round(0.10 + 0.05 * i, 3) for i in range(8)]     # 0.10..0.45
    best = None
    grid = {}
    for sf in sfs:
        for kf in kfs:
            tp = fp = fn = 0
            for _, _, v, kw, gold in data:
                pred = (v >= sf) or (kw >= kf)
                if pred and gold:
                    tp += 1
                elif pred and not gold:
                    fp += 1
                elif (not pred) and gold:
                    fn += 1
            prec = tp / (tp + fp) if tp + fp else 1.0
            rec = tp / (tp + fn) if tp + fn else 1.0
            f1 = 2 * prec * rec / (prec + rec) if prec + rec else 0.0
            grid[(sf, kf)] = (prec, rec, f1)
            if best is None or f1 > best[3]:
                best = (sf, kf, prec, rec, f1)
    # 召回优先:精确率≥0.85 中取召回最高(并列取阈值更低的)
    hi = [(sf, kf, p, r, f) for (sf, kf), (p, r, f) in grid.items() if p >= 0.85]
    hi.sort(key=lambda x: (-x[3], x[0], x[1]))
    return best, (hi[0] if hi else None), grid, sfs, kfs


async def merge_stats(embedder):
    async def cos_pairs(pairs):
        out = []
        for a, b in pairs:
            va, vb = await embedder.embed([a, b])
            out.append(cosine(va, vb))
        return out
    return await cos_pairs(MERGE_SAME), await cos_pairs(MERGE_DIFF)


async def main():
    stub = "--stub" in sys.argv
    embedder = StubEmbedder() if stub else __import__("providers").Embedder("")
    s = await build_store(embedder)
    # 探测真实用的是哪个后端
    backend = "stub"
    if not stub:
        backend = "本地bge" if getattr(embedder, "_local", None) else "DashScope远程(本地未就绪!)"
    data, rel_v, irr_v = await collect(s, embedder)
    best, hirec, grid, sfs, kfs = sweep(data)
    same, diff = await merge_stats(embedder)

    print("=" * 64)
    print(f" 记忆检索阈值标定   后端={backend}   样本: {len(QUERIES)}问 × {len(NODES)}记忆")
    print("=" * 64)
    print("\n① 余弦分布(向量相似度)")
    print(f"   相关对  p10/p50/p90 = {pct(rel_v,10):.3f} / {pct(rel_v,50):.3f} / {pct(rel_v,90):.3f}")
    print(f"   无关对  p10/p50/p90 = {pct(irr_v,10):.3f} / {pct(irr_v,50):.3f} / {pct(irr_v,90):.3f}")
    print(f"   → SIM_FLOOR 建议取「无关p90 ~ 相关p10」之间: {pct(irr_v,90):.3f} ~ {pct(rel_v,10):.3f}")
    print(f"   → 原话阈(best_v)建议取相关p50 附近: {pct(rel_v,50):.3f}")

    print("\n② SIM_FLOOR × KW_FLOOR 网格 F1(行=sim, 列=kw)")
    print("        " + "  ".join(f"{kf:>5.2f}" for kf in kfs))
    for sf in sfs:
        print(f"  {sf:>5.3f} " + "  ".join(f"{grid[(sf,kf)][2]:>5.2f}" for kf in kfs))
    print(f"\n   最佳F1:  SIM_FLOOR={best[0]} KW_FLOOR={best[1]}  "
          f"(P={best[2]:.2f} R={best[3]:.2f} F1={best[4]:.2f})")
    if hirec:
        print(f"   召回优先(P≥0.85): SIM_FLOOR={hirec[0]} KW_FLOOR={hirec[1]}  "
              f"(P={hirec[2]:.2f} R={hirec[3]:.2f} F1={hirec[4]:.2f})")

    print("\n③ 去重阈 MERGE_TH")
    print(f"   同事实改写 余弦: {[round(x,3) for x in same]}  (应高)")
    print(f"   不同事实   余弦: {[round(x,3) for x in diff]}  (应低)")
    lo, hi2 = (max(diff) if diff else 0.0), (min(same) if same else 1.0)
    mid = (lo + hi2) / 2
    print(f"   → MERGE_TH 建议取二者之间: {lo:.3f} ~ {hi2:.3f}  (取中点 {mid:.3f})")

    rec_sf = hirec[0] if hirec else best[0]
    rec_kf = hirec[1] if hirec else best[1]
    print("\n" + "=" * 64)
    print(" 建议落库(memory.py):")
    print(f"   SIM_FLOOR = {rec_sf}            # 第~22行常量")
    print(f"   KW_FLOOR  = {rec_kf}            # 第~23行常量")
    print(f"   MERGE_TH  = {mid:.2f}            # 第~20行常量")
    print(f"   原话阈     = {pct(rel_v,50):.2f}            # _retrieve 内 'if best_v >= 0.45' 那行")
    print("=" * 64)
    if not stub and backend.startswith("DashScope"):
        print("⚠ 本地 bge 未就绪,以上是远程模型的分布。先 pip install fastembed 再重跑。")


if __name__ == "__main__":
    asyncio.run(main())
