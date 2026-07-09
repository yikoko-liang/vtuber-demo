"""LLM / TTS / Embedding Provider 封装
- CosyVoiceTTS : cosyvoice-v3-flash (CosyVoice3), WebSocket duplex 流式, 支持复刻音色
- DeepSeekLLM : deepseek-v4-pro, OpenAI 兼容, 流式; 思考模式显式关闭(降首token延迟)
  注意: API 无状态, 多轮上下文由调用方自行拼接 messages (见 api-docs.deepseek.com/guides/multi_round_chat)
- QwenTTS     : qwen3-tts-flash, DashScope HTTP + X-DashScope-SSE 流式, 返回 base64 PCM 块
- Embedder    : DashScope text-embedding-v4 (OpenAI 兼容端点), 记忆 RAG 用
"""
import asyncio
import base64
import json
import os
import threading
import uuid
from pathlib import Path

import httpx
import websockets
from openai import AsyncOpenAI


class DeepSeekLLM:
    def __init__(self, api_key: str, model: str = "deepseek-v4-pro"):
        self.model = model
        # 必须设超时:SDK 默认 600s,一次挂起会卡死整条回复流水线
        # trust_env=False:不走系统代理(Clash等),国内直连服务过代理会导致SSE被缓冲卡死
        self.client = AsyncOpenAI(
            api_key=api_key, base_url="https://api.deepseek.com",
            timeout=httpx.Timeout(30.0, connect=10.0),
            http_client=httpx.AsyncClient(trust_env=False,
                                          timeout=httpx.Timeout(30.0, connect=10.0)))

    async def stream_chat(self, messages, max_tokens=80, temperature=0.8):
        """流式输出文本增量。thinking 关闭, 直出回答。"""
        stream = await self.client.chat.completions.create(
            model=self.model,
            messages=messages,
            stream=True,
            max_tokens=max_tokens,
            temperature=temperature,
            extra_body={"thinking": {"type": "disabled"}},
        )
        async for chunk in stream:
            if chunk.choices and chunk.choices[0].delta and chunk.choices[0].delta.content:
                yield chunk.choices[0].delta.content

    async def complete_json(self, system: str, user: str, max_tokens=900) -> dict:
        """非流式 JSON 输出(记忆抽取 / 弹幕生成用)。prompt 中必须含'JSON'字样。"""
        resp = await self.client.chat.completions.create(
            model=self.model,
            messages=[{"role": "system", "content": system},
                      {"role": "user", "content": user}],
            response_format={"type": "json_object"},
            max_tokens=max_tokens,
            extra_body={"thinking": {"type": "disabled"}},
        )
        return json.loads(resp.choices[0].message.content)


class QwenTTS:
    """qwen3-tts-flash 流式合成。
    HTTP POST + Header `X-DashScope-SSE: enable`,SSE 逐块返回 output.audio.data(base64)。
    流式块为 PCM(24kHz/16bit/mono);前端按此解码,若是 WAV 头会自动剥离。
    """
    URL = "https://dashscope.aliyuncs.com/api/v1/services/aigc/multimodal-generation/generation"

    TIMEOUT = httpx.Timeout(connect=10, read=20, write=10, pool=10)

    def __init__(self, api_key: str, model: str = "qwen3-tts-flash", voice: str = "Cherry"):
        self.api_key = api_key
        self.model = model
        self.voice = voice
        self._client = self._new_client()

    def _new_client(self):
        # trust_env=False:绕开系统代理,避免 SSE 被代理缓冲导致 ReadTimeout
        return httpx.AsyncClient(trust_env=False, timeout=self.TIMEOUT)

    async def _reset(self):
        try:
            await self._client.aclose()
        except Exception:
            pass
        self._client = self._new_client()

    async def _stream_once(self, text: str):
        payload = {
            "model": self.model,
            "input": {"text": text, "voice": self.voice, "language_type": "Chinese"},
        }
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
            "X-DashScope-SSE": "enable",
        }
        async with self._client.stream("POST", self.URL, json=payload, headers=headers) as r:
            if r.status_code != 200:
                body = await r.aread()
                raise RuntimeError(f"qwen3-tts {r.status_code}: {body[:300]!r}")
            async for line in r.aiter_lines():
                if not line.startswith("data:"):
                    continue
                raw = line[5:].strip()
                if not raw:
                    continue
                try:
                    obj = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                audio = (obj.get("output") or {}).get("audio") or {}
                b64 = audio.get("data")
                if b64:
                    yield b64

    async def stream(self, text: str, emotion: str = "平静"):
        """失败自动重试2次(换新连接);已出过音频块则不重试,避免重复播报。
        (qwen3-tts 流式不支持韵律参数,emotion 仅为统一接口签名,实际不生效。)"""
        last = None
        for attempt in range(3):
            got = False
            try:
                async for b in self._stream_once(text):
                    got = True
                    yield b
                return
            except Exception as e:
                if got:
                    raise
                last = e
                await self._reset()
        raise last

    async def close(self):
        await self._client.aclose()


class CosyVoiceTTS:
    """CosyVoice3 (cosyvoice-v3-flash) WebSocket 双工流式合成,支持复刻音色。
    协议: run-task → task-started → continue-task(文本) → finish-task → binary音频流 → task-finished
    输出 PCM 24kHz/16bit/mono(base64),与前端播放器一致。
    """
    WS_URL = "wss://dashscope.aliyuncs.com/api-ws/v1/inference"

    # 情绪 → 韵律。rate/pitch∈[0.5,2.0]、volume∈[0,100] 是 run-task 原生参数,
    # 复刻音色直接支持(无需 SSML,无 "SSML not supported" 风险)。
    EMO_PROSODY = {
        "开心": (1.12, 1.12, 56),
        "惊讶": (1.16, 1.20, 60),
        "委屈": (0.90, 0.94, 46),
        "害羞": (0.96, 1.08, 48),
        "平静": (1.00, 1.00, 50),
    }

    def __init__(self, api_key: str, voice: str, model: str = "cosyvoice-v3-flash"):
        self.api_key = api_key
        self.voice = voice
        self.model = model

    async def _stream_once(self, text: str, rate=1.0, pitch=1.0, volume=50):
        tid = uuid.uuid4().hex
        headers = {"Authorization": f"Bearer {self.api_key}"}
        async with websockets.connect(self.WS_URL, additional_headers=headers,
                                      proxy=None, max_size=None,
                                      open_timeout=10, close_timeout=5) as ws:
            await ws.send(json.dumps({
                "header": {"action": "run-task", "task_id": tid, "streaming": "duplex"},
                "payload": {
                    "task_group": "audio", "task": "tts", "function": "SpeechSynthesizer",
                    "model": self.model,
                    "parameters": {"text_type": "PlainText", "voice": self.voice,
                                   "format": "pcm", "sample_rate": 24000,
                                   "rate": rate, "pitch": pitch, "volume": volume,
                                   "language_hints": ["zh"]},
                    "input": {},
                }}))
            while True:
                msg = await asyncio.wait_for(ws.recv(), 20)
                if isinstance(msg, (bytes, bytearray)):
                    yield base64.b64encode(msg).decode()
                    continue
                ev = json.loads(msg)
                e = ev.get("header", {}).get("event")
                if e == "task-started":
                    await ws.send(json.dumps({
                        "header": {"action": "continue-task", "task_id": tid, "streaming": "duplex"},
                        "payload": {"input": {"text": text}}}))
                    await ws.send(json.dumps({
                        "header": {"action": "finish-task", "task_id": tid, "streaming": "duplex"},
                        "payload": {"input": {}}}))
                elif e == "task-finished":
                    return
                elif e == "task-failed":
                    raise RuntimeError(
                        f"cosyvoice {ev['header'].get('error_code')}: "
                        f"{ev['header'].get('error_message', '')[:200]}")

    async def stream(self, text: str, emotion: str = "平静"):
        """失败自动重试2次;已出过音频块则不重试,避免重复播报。
        emotion 映射到 rate/pitch/volume,让复刻音色带上情绪起伏。"""
        rate, pitch, volume = self.EMO_PROSODY.get(emotion, (1.0, 1.0, 50))
        last = None
        for _ in range(3):
            got = False
            try:
                async for b in self._stream_once(text, rate, pitch, volume):
                    got = True
                    yield b
                return
            except Exception as e:
                if got:
                    raise
                last = e
        raise last


LOCAL_FALLBACKS = ("BAAI/bge-small-zh-v1.5", "intfloat/multilingual-e5-small")


class Embedder:
    """文本嵌入:本地 fastembed(bge-small-zh) 优先,DashScope 远程兜底。
    - 本地把网络从检索热路径上摘掉(~10-30ms/CPU),不依赖 torch;首跑联网下一次模型,之后离线。
    - 本地加载/推理失败 → 自动回退 DashScope text-embedding-v4。
    - 全部失败返回 None(检索自动降级为纯关键词)。接口签名与旧版一致。
    注意:本地(512维)与远程(1024维)维度不同,换后端时旧向量需重嵌——由 memory 侧维度自愈处理。"""

    def __init__(self, api_key: str, model: str = "text-embedding-v4",
                 local_model: str = "BAAI/bge-small-zh-v1.5", prefer_local: bool = True):
        self.model = model
        self.local_model = local_model
        self.prefer_local = prefer_local
        self.api_key = api_key
        self._local = None              # fastembed TextEmbedding 实例
        self._local_tried = False       # 已尝试加载(失败本会话不再重试,直接走远程)
        self._lock = threading.Lock()   # 防并发首次加载重复构造
        self._client = None             # 远程兜底客户端:惰性构建(无 key 则纯本地运行,不报错)

    def _remote(self):
        if self._client is None:
            if not self.api_key:        # 没配 DashScope key → 跳过远程兜底
                return None
            self._client = AsyncOpenAI(
                api_key=self.api_key,
                base_url="https://dashscope.aliyuncs.com/compatible-mode/v1",
                timeout=15.0,
                http_client=httpx.AsyncClient(trust_env=False, timeout=15.0),
            )
        return self._client

    @property
    def backend(self) -> str:
        """当前实际生效的后端,供启动日志/诊断用。"""
        if self._local is not None:
            return f"本地 {self.local_model}"
        if self._local_tried:
            return f"DashScope远程 {self.model}"
        return "未加载"

    @staticmethod
    def _cache_dir() -> str:
        # fastembed 默认缓存在系统临时目录(macOS 的 /var/folders/.../T),会被系统清理
        # → 权重被删后报 NO_SUCHFILE。这里钉到持久目录,可用 FASTEMBED_CACHE 覆盖。
        d = os.environ.get("FASTEMBED_CACHE") or str(Path.home() / ".cache" / "fastembed")
        Path(d).mkdir(parents=True, exist_ok=True)
        return d

    def _load_local(self):
        with self._lock:
            if self._local_tried:
                return self._local
            self._local_tried = True
            try:
                from fastembed import TextEmbedding
            except Exception as e:
                print(f"[embed] 未安装 fastembed,回退 DashScope: {e}")
                self._local = None
                return None
            cache = self._cache_dir()
            # 首选中文小模型;若镜像缺 optimized onnx 等原因加载失败,退到多语言小模型
            cands = [self.local_model] + [m for m in LOCAL_FALLBACKS if m != self.local_model]
            for name in cands:
                try:
                    self._local = TextEmbedding(model_name=name, cache_dir=cache)
                    self.local_model = name
                    print(f"[embed] 本地嵌入就绪: {name}  (cache={cache})")
                    return self._local
                except Exception as e:
                    print(f"[embed] 本地模型 {name} 加载失败: {e}")
            print("[embed] 所有本地模型均不可用,回退 DashScope")
            self._local = None
            return None

    def _local_embed_sync(self, texts):
        # fastembed.embed 返回 numpy 数组生成器 → 统一成 list[list[float]]
        return [list(map(float, v)) for v in self._local.embed(texts)]

    async def embed(self, texts: list[str]) -> list[list[float]] | None:
        if not texts:
            return []
        if self.prefer_local:
            m = await asyncio.to_thread(self._load_local)
            if m is not None:
                try:
                    return await asyncio.to_thread(self._local_embed_sync, texts)
                except Exception as e:
                    print("[embed] 本地嵌入出错,回退 DashScope:", e)
        client = self._remote()
        if client is None:
            return None
        try:
            resp = await client.embeddings.create(model=self.model, input=texts)
            return [d.embedding for d in resp.data]
        except Exception:
            return None


def cosine(a: list[float], b: list[float]) -> float:
    s = na = nb = 0.0
    for x, y in zip(a, b):
        s += x * y
        na += x * x
        nb += y * y
    if na == 0 or nb == 0:
        return 0.0
    return s / (na ** 0.5 * nb ** 0.5)
