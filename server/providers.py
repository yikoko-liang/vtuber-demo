"""LLM / TTS / Embedding Provider 封装
- DeepSeekLLM : deepseek-v4-pro, OpenAI 兼容, 流式; 思考模式显式关闭(降首token延迟)
  注意: API 无状态, 多轮上下文由调用方自行拼接 messages (见 api-docs.deepseek.com/guides/multi_round_chat)
- QwenTTS     : qwen3-tts-flash, DashScope HTTP + X-DashScope-SSE 流式, 返回 base64 PCM 块
- Embedder    : DashScope text-embedding-v4 (OpenAI 兼容端点), 记忆 RAG 用
"""
import json
import httpx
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

    async def stream_chat(self, messages, max_tokens=96, temperature=0.75):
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

    async def stream(self, text: str):
        """失败自动重试2次(换新连接);已出过音频块则不重试,避免重复播报。"""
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


class Embedder:
    """DashScope text-embedding-v4,OpenAI 兼容端点。失败返回 None(检索自动降级为关键词)。"""

    def __init__(self, api_key: str, model: str = "text-embedding-v4"):
        self.model = model
        self.client = AsyncOpenAI(
            api_key=api_key,
            base_url="https://dashscope.aliyuncs.com/compatible-mode/v1",
            timeout=15.0,
            http_client=httpx.AsyncClient(trust_env=False, timeout=15.0),
        )

    async def embed(self, texts: list[str]) -> list[list[float]] | None:
        try:
            resp = await self.client.embeddings.create(model=self.model, input=texts)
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
