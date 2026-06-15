"""曲库 ASR 转写:对 downloaded-audio/歌曲/*.mp3 跑 DashScope 语音识别,
把歌词写入 server/song_lyrics.json。main.py 启动时读取,弹幕命中歌词片段即可触发点歌。

本机运行(需联网 + DashScope key):双击 vtuber/转写曲库.command,或:
    cd server && source .venv/bin/activate && python transcribe_songs.py
"""
import os
import re
import json
import shutil
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent          # server/
BASE = ROOT.parent                              # vtuber/
AUDIO = BASE / "downloaded-audio"
OUT = ROOT / "song_lyrics.json"

# 与 main.py 的 SONGS 对齐(规范名 -> 相对 downloaded-audio 的路径)
SONGS = {
    "我从南极来": "歌曲/我从南极来.mp3",
    "天空": "歌曲/天空.mp3",
    "企鹅英文歌": "歌曲/企鹅英文歌.mp3",
    "抠屁股": "歌曲/抠屁股.mp3",
    "灵感菇": "歌曲/灵感菇.mp3",
    "犯错": "歌曲/犯错.mp3",
}


def load_qw_key() -> str:
    qw = os.environ.get("DASHSCOPE_API_KEY", "")
    f = BASE / "api key"
    if f.exists():
        section = ""
        for line in f.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line.startswith("##"):
                section = line.lower()
            m = re.search(r"(sk-[A-Za-z0-9]+)", line)
            if m and ("qwen" in section or "tts" in section) and not qw:
                qw = m.group(1)
    if not qw:
        raise SystemExit("未找到 DashScope Key:确认 vtuber/api key 文件或环境变量 DASHSCOPE_API_KEY")
    return qw


def to_wav16k(src: Path) -> tuple[Path, str]:
    """有 ffmpeg 就转 16k 单声道 wav(ASR 最稳);否则直接用 mp3。返回 (路径, 格式)。"""
    if shutil.which("ffmpeg"):
        tmp = Path(tempfile.gettempdir()) / (src.stem + ".asr16k.wav")
        try:
            subprocess.run(
                ["ffmpeg", "-y", "-i", str(src), "-ac", "1", "-ar", "16000", str(tmp)],
                check=True, capture_output=True)
            return tmp, "wav"
        except Exception as e:
            print("  (ffmpeg 转码失败,改用 mp3 直传)", repr(e)[:80])
    return src, "mp3"


def transcribe(path: Path, fmt: str, key: str) -> str:
    import dashscope
    from dashscope.audio.asr import Recognition
    dashscope.api_key = key
    # 不同 SDK 版本对 language_hints 支持不一,带不上就退回不带
    try:
        rec = Recognition(model="paraformer-realtime-v2", format=fmt,
                          sample_rate=16000, language_hints=["zh"], callback=None)
    except TypeError:
        rec = Recognition(model="paraformer-realtime-v2", format=fmt,
                          sample_rate=16000, callback=None)
    result = rec.call(str(path))
    texts = []
    # 兼容不同 SDK 返回形态
    try:
        for sent in (result.get_sentence() or []):
            t = sent.get("text") if isinstance(sent, dict) else getattr(sent, "text", None)
            if t:
                texts.append(t)
    except Exception:
        pass
    if not texts:
        out = getattr(result, "output", None)
        if isinstance(out, dict):
            for s in (out.get("sentence") or out.get("sentences") or []):
                t = s.get("text") if isinstance(s, dict) else None
                if t:
                    texts.append(t)
    return "".join(texts).strip()


def main():
    import sys
    print("python:", sys.executable)
    try:
        import dashscope
        print("dashscope:", getattr(dashscope, "__version__", "?"))
    except Exception:
        raise SystemExit("✗ 这个 Python 环境没装 dashscope。先执行: pip install dashscope")
    key = load_qw_key()
    print("DashScope key:", key[:6] + "…" + key[-4:])
    lyrics = {}
    if OUT.exists():
        try:
            lyrics = json.loads(OUT.read_text(encoding="utf-8"))
        except Exception:
            lyrics = {}
    for name, rel in SONGS.items():
        src = AUDIO / rel
        if not src.exists():
            print(f"✗ {name}: 找不到文件 {src}")
            continue
        print(f"… 转写《{name}》 {src.name}")
        wav, fmt = to_wav16k(src)
        try:
            text = transcribe(wav, fmt, key)
        except Exception as e:
            import traceback
            print(f"✗ {name}: ASR 失败 {repr(e)[:120]}")
            traceback.print_exc()
            continue
        finally:
            if fmt == "wav" and wav != src and wav.exists():
                try:
                    wav.unlink()
                except Exception:
                    pass
        if text:
            lyrics[name] = text
            print(f"✓ {name}: {text[:40]}{'…' if len(text) > 40 else ''}")
        else:
            print(f"⚠ {name}: 没识别出文本(纯哼唱/抽象拟声很正常,可手动补到 song_lyrics.json)")
    OUT.write_text(json.dumps(lyrics, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n已写入 {OUT}  共 {len(lyrics)} 首有歌词")


if __name__ == "__main__":
    main()
