"""记忆系统金标准回归测试。
不依赖网络/真实模型:用 StubEmbedder(字符袋向量) + 直接调用写链路,
专测本次改造的三块——混合检索(向量+关键词)、事实更新(update 覆盖)、约定兑现(resolve 闭环)、维度自愈。
跑法: cd server && python eval_memory.py   (退出码 0=全过)
"""
import asyncio
import json

import memory as M
from memory import MemoryStore

# StubEmbedder 的余弦尺度 ≠ 真实 bge,这里把召回门槛降到桩适配值,
# 用于离线验证「逻辑」(混合召回/事实更新/约定兑现),而非 bge 标定出的生产阈值
# (生产阈值见 memory.py 常量,由 tune_thresholds.py 标定)。
M.SIM_FLOOR = 0.25
M.KW_FLOOR = 0.20
M.MEME_FLOOR = 0.22
M.MEME_KW_FLOOR = 0.30


class StubEmbedder:
    """确定性字符袋向量:共享字符越多 cosine 越高。固定维度,可离线、可复现。"""
    DIM = 256

    async def embed(self, texts):
        out = []
        for t in texts:
            v = [0.0] * self.DIM
            for ch in (t or ""):
                v[hash(ch) % self.DIM] += 1.0
            out.append(v)
        return out


class StubLLM:
    async def complete_json(self, system, user):
        return {"skip": True, "events": []}


async def make_store(seed=False):
    store = MemoryStore(":memory:", StubLLM(), StubEmbedder())
    if not seed:
        store.clear_all(reseed=False)
    await store.ensure_embeddings()
    return store


async def add_event(store, op, title, summary, etype="event", ents=None, hint=None):
    ents = ents or []
    ev = {"op": op, "title": title, "summary": summary, "type": etype,
          "importance": 0.8, "entities": ents, "target_hint": hint, "dialogue_idx": [1]}
    batch = [{"user": ents[0] if ents else "弹幕", "msg": title, "reply": summary, "t": "06-01 20:00"}]
    vecs = await store.embedder.embed([f"{title}:{summary}"])
    await store._upsert_event(ev, batch, title[:20], summary[:80], vecs[0])
    await store.ensure_embeddings()


# ---------------- 用例 ----------------
async def case_recall_paraphrase():
    """换个说法也能想起来:存'夜风生日7月2日',问'你还记得我生日吗'。"""
    s = await make_store()
    await add_event(s, "add", "夜风的生日", "老粉夜风的生日是7月2日,约定唱生日歌", "fan", ["夜风"])
    out = await s.retrieve("你还记得我生日吗", timeout=5)
    return ("7月2日" in out, out)


async def case_recall_keyword_name():
    """精确点名命中:别名'夜风'出现在 query 里。"""
    s = await make_store()
    await add_event(s, "add", "夜风的生日", "老粉夜风的生日是7月2日", "fan", ["夜风"])
    out = await s.retrieve("夜风你还在吗", timeout=5)
    return ("夜风" in out, out)


async def case_fact_update():
    """事实更新:先存错(7月3日),update 覆盖为7月2日 → 答新值、不留旧值。"""
    s = await make_store()
    await add_event(s, "add", "夜风的生日", "老粉夜风的生日是7月3日", "fan", ["夜风"])
    await add_event(s, "update", "夜风的生日", "老粉夜风的生日是7月2日", "fan", ["夜风"], hint="夜风")
    out = await s.retrieve("夜风的生日是哪天", timeout=5)
    # 看「事实摘要」那条(原话历史保留旧对话是合理的,不应判错)
    fact_lines = [l for l in out.splitlines() if l.startswith("- ")]
    fact = fact_lines[0] if fact_lines else ""
    row = s.conn.execute("SELECT summary,prev_summary FROM nodes WHERE id IN "
                         "(SELECT node_id FROM aliases WHERE alias='夜风')").fetchone()
    ok = ("7月2日" in fact and "7月3日" not in fact
          and row and "7月2日" in (row["summary"] or "") and "7月3日" in (row["prev_summary"] or ""))
    return (ok, fact + f"  | prev={row['prev_summary'] if row else None}")


async def case_promise_resolve():
    """约定兑现:存承诺→检索带⚠;resolve 后→不再出现该承诺/⚠。"""
    s = await make_store()
    await add_event(s, "add", "周五恐怖游戏", "答应观众周五一起玩恐怖游戏被吓就惨叫", "promise", ["恐怖游戏"])
    before = await s.retrieve("周五玩什么", timeout=5)
    await add_event(s, "resolve", "兑现恐怖游戏", "今天真的玩了恐怖游戏还惨叫了", "promise", ["恐怖游戏"], hint="恐怖游戏")
    after = await s.retrieve("周五玩什么", timeout=5)
    st = s.conn.execute("SELECT status FROM nodes WHERE type='promise'").fetchone()
    ok = ("⚠" in before and "⚠" not in after and st and st["status"] == "resolved")
    return (ok, f"before有⚠={'⚠' in before} / after有⚠={'⚠' in after} / status={st['status'] if st else None}")


async def case_no_false_recall():
    """无关查询不硬塞:库里只有夜风/恐怖,问天气 → 空记忆。"""
    s = await make_store()
    await add_event(s, "add", "夜风的生日", "老粉夜风的生日是7月2日", "fan", ["夜风"])
    out = await s.retrieve("今天天气真好啊好热", timeout=5)
    return (out == "", repr(out))


async def case_dim_self_heal():
    """维度自愈:塞一个错维度向量,检索不崩,旧向量被置空。"""
    s = await make_store()
    await add_event(s, "add", "夜风的生日", "老粉夜风的生日是7月2日", "fan", ["夜风"])
    # 人为污染:把某节点向量改成长度 8(模拟换模型后的旧维度残留)
    nid = s.conn.execute("SELECT id FROM nodes WHERE id!='root' LIMIT 1").fetchone()["id"]
    s.conn.execute("UPDATE nodes SET embedding=? WHERE id=?", (json.dumps([0.1] * 8), nid))
    s.conn.commit()
    s._vec_cache.pop(nid, None)
    out = await s.retrieve("夜风生日", timeout=5)          # 不应抛异常
    healed = s.conn.execute("SELECT embedding FROM nodes WHERE id=?", (nid,)).fetchone()["embedding"]
    # 置空后 ensure_embeddings(被后台触发)可能已重嵌;只要不是那条 8 维脏数据即算自愈
    ok = healed is None or len(json.loads(healed)) == StubEmbedder.DIM
    return (ok and "夜风" in out, f"healed_len={None if healed is None else len(json.loads(healed))}")


async def case_meme_hybrid():
    """梗混合检索:灌一条梗,应景查询召回,无关查询不召回。"""
    s = await make_store()
    s.ingest_memes([{"title": "芝士什么番", "summary": "谐音'这是什么番',万能追番暗号", "hot": 800}])
    await s.ensure_embeddings()
    hit = await s.retrieve_memes("芝士什么番啊这是")
    miss = await s.retrieve_memes("夜风生日快乐")
    return ("芝士什么番" in hit and miss == "", f"hit={bool(hit)} miss={miss!r}")


CASES = [
    ("换说法也能召回(向量+关键词)", case_recall_paraphrase),
    ("精确点名召回(别名关键词)", case_recall_keyword_name),
    ("事实更新覆盖+留痕", case_fact_update),
    ("约定兑现闭环(resolve)", case_promise_resolve),
    ("无关查询不硬塞", case_no_false_recall),
    ("维度自愈不崩", case_dim_self_heal),
    ("梗混合检索", case_meme_hybrid),
]


async def main():
    print("=" * 56)
    print(" 记忆系统金标准回归  (tokenizer:",
          "jieba" if getattr(M, "jieba", None) else "fallback", ")")
    print("=" * 56)
    passed = 0
    for name, fn in CASES:
        try:
            ok, detail = await fn()
        except Exception as e:
            ok, detail = False, f"EXC {type(e).__name__}: {e}"
        print(f"[{'PASS' if ok else 'FAIL'}] {name}")
        if not ok:
            print(f"        ↳ {detail}")
        passed += ok
    print("-" * 56)
    print(f"{passed}/{len(CASES)} 通过")
    return 0 if passed == len(CASES) else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
