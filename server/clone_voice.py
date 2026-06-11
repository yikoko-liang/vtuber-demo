"""声音复刻:用 moli_daily.wav 在 CosyVoice3 上克隆音色,voice_id 写入 voice_id.txt
用法:
  python clone_voice.py              # 自动:临时上传本地 wav → 复刻
  python clone_voice.py <公网URL>     # 手动:直接用公网音频 URL 复刻
说明:
  - 复刻接口要求公网可访问的音频 URL;本脚本先尝试百炼"临时上传"拿 oss:// 链接
    (配合请求头 X-DashScope-OssResourceResolve: enable),失败则提示手动提供 URL
  - target_model 用 cosyvoice-v3-flash:流式快,复刻音色还支持 instruction 情感指令
"""
import json
import re
import sys
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent
BASE = ROOT.parent
AUDIO = ROOT / "moli_daily.wav"
TARGET_MODEL = "cosyvoice-v3-flash"
PREFIX = "ringring"

def load_key():
    f = BASE / "api key"
    section = ""
    for line in f.read_text(encoding="utf-8").splitlines():
        if line.strip().startswith("##"):
            section = line.lower()
        m = re.search(r"(sk-[A-Za-z0-9]+)", line)
        if m and ("qwen" in section or "tts" in section):
            return m.group(1)
    raise SystemExit("api key 文件里没找到 dashscope key")

KEY = load_key()
H = {"Authorization": f"Bearer {KEY}"}
client = httpx.Client(trust_env=False, timeout=60)

def temp_upload() -> str:
    """百炼临时上传:拿 policy → 表单传 OSS → 返回 oss:// 链接(48h有效)"""
    r = client.get("https://dashscope.aliyuncs.com/api/v1/uploads",
                   params={"action": "getPolicy", "model": "voice-enrollment"}, headers=H)
    r.raise_for_status()
    p = r.json()["data"]
    key = f"{p['upload_dir']}/moli_daily.wav"
    form = {
        "OSSAccessKeyId": p["oss_access_key_id"],
        "Signature": p["signature"],
        "policy": p["policy"],
        "key": key,
        "x-oss-object-acl": p["x_oss_object_acl"],
        "x-oss-forbid-overwrite": p["x_oss_forbid_overwrite"],
        "success_action_status": "200",
    }
    with open(AUDIO, "rb") as f:
        r2 = client.post(p["upload_host"], data=form,
                         files={"file": ("moli_daily.wav", f, "audio/wav")})
    r2.raise_for_status()
    return f"oss://{key}"

def create_voice(url: str, oss_mode: bool) -> str:
    headers = dict(H)
    headers["Content-Type"] = "application/json"
    if oss_mode:
        headers["X-DashScope-OssResourceResolve"] = "enable"
    body = {
        "model": "voice-enrollment",
        "input": {
            "action": "create_voice",
            "target_model": TARGET_MODEL,
            "prefix": PREFIX,
            "url": url,
            "language_hints": ["zh"],
            "max_prompt_audio_length": 30.0,   # 样本越长还原度越好
        },
    }
    r = client.post("https://dashscope.aliyuncs.com/api/v1/services/audio/tts/customization",
                    headers=headers, json=body)
    data = r.json()
    if r.status_code != 200 or "output" not in data:
        raise RuntimeError(f"create_voice 失败 {r.status_code}: {json.dumps(data, ensure_ascii=False)[:400]}")
    return data["output"]["voice_id"]

def main():
    if len(sys.argv) > 1:
        url, oss = sys.argv[1], sys.argv[1].startswith("oss://")
        print(f"使用提供的 URL 复刻: {url}")
    else:
        print(f"[1/2] 临时上传 {AUDIO.name} ({AUDIO.stat().st_size//1024}KB)...")
        url, oss = temp_upload(), True
        print(f"      上传成功: {url}")
    print("[2/2] 创建复刻音色(cosyvoice-v3-flash)...")
    vid = create_voice(url, oss)
    (ROOT / "voice_id.txt").write_text(vid, encoding="utf-8")
    print(f"✅ 复刻成功!voice_id = {vid}")
    print("已写入 server/voice_id.txt,重启服务后自动使用克隆音色。")

if __name__ == "__main__":
    main()
