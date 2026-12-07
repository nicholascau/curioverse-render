"""Curioverse: three-scene private preview, no publishing or schedules."""
import json
import math
import re
import wave
import subprocess
import tempfile
import time
import uuid
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlparse

import imageio_ffmpeg
import requests
from PIL import Image, ImageOps, ImageDraw, ImageFont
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


WIDTH, HEIGHT, FPS = 1080, 1920, 24
SCENE_PROMPTS = [
    "Earth from orbit, blue atmosphere and sunrise, deep starry space",
    "A futuristic scientific observatory studying a luminous spiral galaxy, awe-inspiring scale",
    "A spacecraft silhouetted against a colorful distant nebula, cinematic discovery",
]


def run_ffmpeg(*args, timeout=100):
    subprocess.run([imageio_ffmpeg.get_ffmpeg_exe(), "-hide_banner", "-loglevel", "error", "-y", *map(str, args)],
                   check=True, timeout=timeout, capture_output=True)


def create_caption(text, index, path):
    canvas = Image.new("RGBA", (WIDTH, HEIGHT))
    draw = ImageDraw.Draw(canvas)
    def font(size):
        try:
            return ImageFont.truetype("DejaVuSans-Bold.ttf", size)
        except OSError:
            return ImageFont.load_default(size=size)
    label = font(38)
    draw.rounded_rectangle((64, 130, 635, 204), radius=22, fill=(9, 17, 32, 215))
    draw.text((94, 146), "CURIOVERSE ORIGINALS", font=label, fill=(226, 242, 255, 255))
    f = font(66)
    lines, line = [], ""
    for word in text.split():
        candidate = (line + " " + word).strip()
        if line and draw.textlength(candidate, font=f) > 840:
            lines.append(line); line = word
        else:
            line = candidate
    if line:
        lines.append(line)
    require(len(lines) <= 5, "Caption too long.")
    h = len(lines)*85+72
    top = 1510-h//2
    draw.rounded_rectangle((72, top, 1008, top+h), radius=32, fill=(5, 11, 23, 218))
    for i, line in enumerate(lines):
        draw.text((WIDTH//2, top+38+i*85), line, font=f, anchor="mt", fill=(255,255,255,255), stroke_width=1, stroke_fill=(5,11,23,255))
    for i in range(3):
        x=72+i*318
        draw.rounded_rectangle((x, 1730, x+300, 1741), radius=5, fill=(83,204,255,255) if i<=index else (220,230,240,100))
    canvas.save(path)


def render_scene(picture, audio, text, index, root):
    frame, overlay, wav, out = [root/f"{index}-{name}" for name in ("frame.jpg", "overlay.png", "voice.wav", "clip.mp4")]
    with Image.open(picture) as src:
        ImageOps.fit(ImageOps.exif_transpose(src).convert("RGB"), (WIDTH,HEIGHT), Image.Resampling.LANCZOS).save(frame, quality=92)
    create_caption(text, index, overlay)
    run_ffmpeg("-i", audio, "-vn", "-ac", "1", "-ar", "48000", "-c:a", "pcm_s16le", wav, timeout=30)
    with wave.open(str(wav), "rb") as w:
        seconds = w.getnframes()/w.getframerate()
    require(0.5 <= seconds <= 16, "Scene narration duration outside limits.")
    duration = math.ceil(seconds*FPS)/FPS
    zoom = "min(zoom+0.0007,1.15)" if index != 1 else "if(eq(on,0),1.13,max(1.0,zoom-0.00065))"
    graph = (f"[0:v]scale=2160:3840,zoompan=z='{zoom}':x='iw/2-iw/zoom/2':y='ih/2-ih/zoom/2':d=1:s={WIDTH}x{HEIGHT}:fps={FPS}[bg];"
             "[bg][1:v]overlay=0:0:format=auto,format=yuv420p[v]")
    run_ffmpeg("-filter_complex_threads", "2", "-loop", "1", "-framerate", str(FPS), "-i", frame,
               "-i", overlay, "-i", wav, "-filter_complex", graph, "-map", "[v]", "-map", "2:a:0",
               "-af", "apad", "-t", f"{duration:.6f}", "-c:v", "libx264", "-preset", "veryfast", "-crf", "25",
               "-maxrate", "1500k", "-bufsize", "3000k", "-threads", "2", "-c:a", "aac", "-b:a", "96k", out)
    return out


def join_scenes(clips, output):
    listing = output.parent / "clips.txt"
    listing.write_text("".join(f"file '{p.name}'\n" for p in clips))
    run_ffmpeg("-f", "concat", "-safe", "1", "-i", listing, "-c", "copy", "-movflags", "+faststart", output, timeout=30)
    require(1024 < output.stat().st_size <= MAX_VIDEO, "Video size outside preview limits.")
    run_ffmpeg("-v", "error", "-xerror", "-i", output, "-map", "0:v:0", "-map", "0:a:0", "-f", "null", "-", timeout=60)


def download_image(auth, job_id, path):
    deadline = time.monotonic() + 120
    while True:
        job = read_json("GET", "/images/generations/" + job_id, auth)
        require(job.get("id") == job_id and job.get("model") == IMAGE, "Image job identity mismatch.")
        state = job.get("status")
        if state == "succeeded":
            break
        require(state in ("processing", "pending", "queued"), "Image generation did not succeed: " + str(state))
        require(time.monotonic() < deadline, "Image timeout; no new generation submitted.")
        time.sleep(6)
    url = job["data"][0]["url"]
    parsed = urlparse(url)
    require(parsed.scheme == "https" and parsed.netloc == "cdn.xkiro.com", "Unverified image URL.")
    with request("GET", url, timeout=(10,30), stream=True) as response:
        count=0
        with path.open("wb") as handle:
            for chunk in response.iter_content(64*1024):
                count+=len(chunk)
                require(count<=15*1024*1024, "Image too large.")
                handle.write(chunk)


@flow(name="curioverse-preview-v2", log_prints=True, retries=0, timeout_seconds=550)
def preview_video():
    auth = {"Authorization": "Bearer " + Secret.load("curioverse-xkiro").get()}
    upload_auth = {"Authorization": "Bearer " + Secret.load("curioverse-video-upload").get()}
    with request("HEAD", UPLOAD, headers=upload_auth, expected=(204,), timeout=(10,15)):
        pass
    check_budget(auth)
    for modality, model in (("chat", CHAT), ("image", IMAGE), ("tts", VOICE)):
        check_model(auth, modality, model)
    print("Free quota and private storage preflight passed.")
    chat = read_json("POST", "/chat/completions", auth, {"model":CHAT, "stream":False, "max_tokens":1024,
        "messages":[{"role":"system", "content":"Return exactly one JSON array of three English narration strings, each 7 to 13 words, no markdown. Introduce a science channel, no unverified factual claims. Use an engaging hook, a middle sentence and a closing invitation."},
                    {"role":"user", "content":"Introduce Curioverse Originals: space, science, technology, and extraordinary what-if questions."}]}, timeout=60)
    raw=chat["choices"][0]["message"]["content"].strip()
    raw=re.sub(r"^```(?:json)?\s*|\s*```$", "", raw, flags=re.I)
    lines=json.loads(raw)
    require(isinstance(lines,list) and len(lines)==3 and all(isinstance(t,str) and 7<=len(t.split())<=13 and len(t)<=110 and t.isascii() for t in lines), "Invalid three-scene script.")
    print("Three-scene script ready.")
    jobs=[]
    for i,prompt in enumerate(SCENE_PROMPTS):
        check_budget(auth)
        check_model(auth, "image", IMAGE)
        job=read_json("POST", "/images/generations", auth, {"model":IMAGE,"n":1,"size":"1024x1792","prompt": "Original cinematic science illustration, "+prompt+", deep navy and cyan color palette, high contrast, vertical 9:16, no text, no logos"}, expected=(200,202))
        jobs.append(str(uuid.UUID(job["id"])))
        print(f"Scene {i+1}: image submitted.")
    with tempfile.TemporaryDirectory() as folder:
        root=Path(folder)
        clips=[]
        for i,text in enumerate(lines):
            check_budget(auth)
            check_model(auth, "tts", VOICE)
            audio=root/f"voice-{i}.mp3"
            with request("POST", API+"/audio/speech", headers=auth, json={"model":VOICE,"input":text,"response_format":"mp3","stream":False}, timeout=(10,90)) as response:
                data=response.content
            require(128<len(data)<=2_000_000 and (data.startswith(b"ID3") or (data[0]==255 and data[1]&224==224)), "Invalid MP3 response.")
            audio.write_bytes(data)
            picture=root/f"picture-{i}.png"
            download_image(auth,jobs[i],picture)
            clips.append(render_scene(picture,audio,text,i,root))
            print(f"Scene {i+1}/3 rendered.")
        video=root/"curioverse-preview.mp4"
        join_scenes(clips,video)
        with video.open("rb") as handle:
            with request("PUT", UPLOAD, headers={**upload_auth,"Content-Type":"video/mp4"},data=handle,expected=(201,),timeout=(10,30)):
                pass
        print("VIDEO V2 SALVATO:",video.stat().st_size,"byte")
    return {"status":"preview_saved","published":False,"scenes":3}
