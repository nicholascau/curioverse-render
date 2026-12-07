"""Curioverse: single private end-to-end preview, no publishing or schedules."""
import subprocess
import tempfile
import time
import uuid
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlparse

import imageio_ffmpeg
import requests
from PIL import Image, ImageOps
from prefect import flow
from prefect.blocks.system import Secret

API = "https://api.xkiro.com/v1"
UPLOAD = "https://curioverse-bot.ric-personal-ai.workers.dev/internal/preview-upload"
CHAT = "qwen/qwen3.8-max:free"
IMAGE = "sensenova/sensenova-u1.5-lite"
VOICE = "xkiro-voice"
MAX_VIDEO = 8 * 1024 * 1024


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def request(method, url, *, expected=(200,), **kwargs):
    # Never print credentials, response bodies, or retry generation automatically.
    try:
        r = requests.request(method, url, allow_redirects=False, **kwargs)
    except requests.RequestException:
        raise RuntimeError("Network error or timeout; no automatic retry.") from None
    if r.status_code not in expected:
        r.close()
        raise RuntimeError(f"Request failed: HTTP {r.status_code}; no automatic retry.")
    return r


def read_json(method, path, headers, body=None, expected=(200,), timeout=25):
    with request(method, API + path, headers=headers, json=body,
                 expected=expected, timeout=(10, timeout)) as r:
        return r.json()


def check_budget(headers):
    usage = read_json("GET", "/usage", headers)
    require("plan" in usage and usage["plan"] in (None, "free"), "Free plan not confirmed.")
    require("wallet" in usage, "Wallet status missing.")
    wallet = usage["wallet"]
    require(wallet is None or Decimal(str(wallet.get("balance_usd", "NaN"))) == 0,
            "Zero wallet balance not confirmed.")
    remaining = usage.get("free_tokens", {}).get("remaining")
    require(isinstance(remaining, int) and not isinstance(remaining, bool) and remaining >= 4096,
            "Insufficient or unverified free quota.")


def check_model(headers, modality, model):
    catalog = read_json("GET", "/models?modality=" + modality, headers)
    entry = next((x for x in catalog.get("data", []) if x.get("id") == model), None)
    require(entry is not None, "Required model not present: " + model)
    tier = entry.get("access_tier")
    require(tier == "free" if modality == "chat" else tier in (None, "free"),
            "Free access not confirmed: " + model)
    if modality != "chat":
        require(entry.get("modality") == modality, "Unexpected media modality.")
    pricing = entry.get("pricing") or {}
    require(isinstance(pricing, dict), "Unknown pricing format.")
    for key, value in pricing.items():
        if key in ("currency", "unit") or value is None:
            continue
        require(Decimal(str(value)) == 0, "Nonzero pricing detected: " + model)


def render(image_path, audio_path, output_path):
    ffmpeg = imageio_ffmpeg.get_ffmpeg_exe()
    # Crop without stretching, then use a gentle zoom. Audio determines duration.
    with Image.open(image_path) as source:
        source = ImageOps.exif_transpose(source).convert("RGB")
        source = ImageOps.fit(source, (720, 1280), Image.Resampling.LANCZOS)
        source.save(image_path.parent / "frame.jpg", quality=92)
    subprocess.run([
        ffmpeg, "-hide_banner", "-loglevel", "error", "-y",
        "-loop", "1", "-framerate", "24", "-i", str(image_path.parent / "frame.jpg"),
        "-i", str(audio_path),
        "-map", "0:v:0", "-map", "1:a:0",
        "-vf", "scale=1440:2560,zoompan=z='min(zoom+0.00025,1.10)':x='iw/2-iw/zoom/2':y='ih/2-ih/zoom/2':d=1:s=720x1280:fps=24,format=yuv420p",
        "-c:v", "libx264", "-preset", "veryfast", "-crf", "24", "-threads", "2",
        "-c:a", "aac", "-b:a", "96k", "-movflags", "+faststart",
        "-t", "35", "-shortest", str(output_path)
    ], check=True, timeout=100, capture_output=True)
    require(1024 < output_path.stat().st_size <= MAX_VIDEO, "Video size outside preview limits.")
    # Decode both streams to detect corrupt output before upload.
    subprocess.run([ffmpeg, "-v", "error", "-xerror", "-i", str(output_path),
                    "-map", "0:v:0", "-map", "0:a:0", "-f", "null", "-"],
                   check=True, timeout=60, capture_output=True)


@flow(name="curioverse-preview", log_prints=True, retries=0, timeout_seconds=550)
def preview_video():
    api_key = Secret.load("curioverse-xkiro").get()
    upload_key = Secret.load("curioverse-video-upload").get()
    auth = {"Authorization": "Bearer " + api_key}
    upload_auth = {"Authorization": "Bearer " + upload_key}
    # Do not generate content unless private storage is ready.
    with request("HEAD", UPLOAD, headers=upload_auth, expected=(204,), timeout=(10, 15)):
        pass
    check_budget(auth)
    for modality, model in (("chat", CHAT), ("image", IMAGE), ("tts", VOICE)):
        check_model(auth, modality, model)
    print("Free quota and private storage confirmed.")
    chat = read_json("POST", "/chat/completions", auth, {
        "model": CHAT, "stream": False, "max_tokens": 1024,
        "messages": [{"role": "system", "content": "Return only a natural English narration, 24 to 40 words. No markdown, no headings, no invented factual claims."},
                     {"role": "user", "content": "Write a short channel introduction for Curioverse Originals about science, space, technology and what-if questions. End with a simple invitation to explore."}]
    }, timeout=60)
    text = chat["choices"][0]["message"]["content"].strip()
    require(10 <= len(text.split()) <= 60 and len(text) <= 500, "Narration outside preview limits.")
    print("Narration ready:", text)
    check_budget(auth)
    job = read_json("POST", "/images/generations", auth, {
        "model": IMAGE, "n": 1, "size": "1024x1792",
        "prompt": "Original cinematic science illustration, planet Earth from orbit, blue atmosphere and sunrise, deep starry space, high contrast, vertical 9:16, no text, no logos"
    }, expected=(200, 202))
    job_id = str(uuid.UUID(job["id"]))
    print("Image job submitted:", job_id)
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        audio = root / "voice.mp3"
        picture = root / "picture.png"
        video = root / "curioverse-preview.mp4"
        # Image is generated asynchronously while narration is produced.
        with request("POST", API + "/audio/speech", headers=auth,
                     json={"model": VOICE, "input": text, "response_format": "mp3", "stream": False},
                     timeout=(10, 120)) as response:
            data = response.content
        require(128 < len(data) <= 2_000_000 and (data.startswith(b"ID3") or (data[0] == 255 and data[1] & 224 == 224)), "Invalid MP3 response.")
        audio.write_bytes(data)
        print("Narration audio ready.")
        deadline = time.monotonic() + 160
        while True:
            job = read_json("GET", "/images/generations/" + job_id, auth)
            require(job.get("id") == job_id and job.get("model") == IMAGE, "Image job identity mismatch.")
            state = job.get("status")
            if state == "succeeded":
                break
            require(state == "processing", "Image generation did not succeed: " + str(state))
            require(time.monotonic() < deadline, "Image generation timeout; no new generation submitted.")
            time.sleep(8)
        url = job["data"][0]["url"]
        parsed = urlparse(url)
        require(parsed.scheme == "https" and parsed.netloc == "cdn.xkiro.com", "Unverified image URL.")
        # No API key is sent to the CDN.
        with request("GET", url, timeout=(10, 30), stream=True) as response:
            count = 0
            with picture.open("wb") as handle:
                for chunk in response.iter_content(64 * 1024):
                    count += len(chunk)
                    require(count <= 15 * 1024 * 1024, "Image exceeds size limit.")
                    handle.write(chunk)
        print("Image ready. Rendering video.")
        render(picture, audio, video)
        with video.open("rb") as handle:
            with request("PUT", UPLOAD, headers={**upload_auth, "Content-Type": "video/mp4"},
                         data=handle, expected=(201,), timeout=(10, 30)):
                pass
        print("VIDEO COMPLETO SALVATO:", video.stat().st_size, "byte")
    return {"status": "preview_saved", "published": False}
