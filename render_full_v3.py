"""Curioverse: three-scene V3 private preview, no publishing or schedules."""
import json
import os
import numpy as np
import soundfile as sf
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
ASSETS = "https://github.com/thewh1teagle/kokoro-onnx/releases/download/model-files-v1.1/"
VOICE = "am_michael"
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


def create_caption(words, index, active, path):
    canvas = Image.new("RGBA", (WIDTH, HEIGHT))
    draw = ImageDraw.Draw(canvas)
    def font(size):
        try:
            return ImageFont.truetype("DejaVuSans-Bold.ttf", size)
        except OSError:
            return ImageFont.load_default(size=size)
    draw.text((64, 128), "CURIOVERSE ORIGINALS", font=font(34), fill=(240,249,255,255), stroke_width=2, stroke_fill=(4,9,20,255))
    size=76
    while True:
        f=font(size)
        widths=[draw.textlength(w.upper(),font=f) for w in words]
        total=sum(widths)+24*(len(words)-1)
        if total<=900 or size<=34:
            break
        size-=4
    x=(WIDTH-total)/2
    for j,w in enumerate(words):
        draw.text((x,1475),w.upper(),font=f,fill=(107,231,255,255) if j==active else (255,255,255,255),stroke_width=5,stroke_fill=(5,10,20,255),anchor="lt")
        x+=widths[j]+24
    for i in range(3):
        x=72+i*318
        draw.rounded_rectangle((x,1660,x+300,1668),radius=4,fill=(83,204,255,255) if i<=index else (220,230,240,100))
    canvas.save(path)


def load_voice(root):
    os.environ['ONNX_PROVIDER']='CPUExecutionProvider'
    from kokoro_onnx import Kokoro
    for name in ('kokoro-v1.0.onnx','voices-v1.0.bin'):
        print('Downloading',name)
        with requests.get(ASSETS+name,stream=True,timeout=(15,60)) as response:
            response.raise_for_status()
            with (root/name).open('wb') as out:
                for chunk in response.iter_content(1024*1024):
                    out.write(chunk)
    return Kokoro(str(root/'kokoro-v1.0.onnx'),str(root/'voices-v1.0.bin'))


def render_scene(picture, audio, text, index, root):
    frame, wav, out = [root/f"{index}-{name}" for name in ("frame.jpg", "voice48.wav", "clip.mp4")]
    with Image.open(picture) as src:
        ImageOps.fit(ImageOps.exif_transpose(src).convert("RGB"),(WIDTH,HEIGHT),Image.Resampling.LANCZOS).save(frame,quality=92)
    run_ffmpeg("-i",audio,"-vn","-ac","1","-ar","48000","-c:a","pcm_s16le",wav,timeout=30)
    with wave.open(str(wav),"rb") as w:
        seconds=w.getnframes()/w.getframerate()
    require(0.5<=seconds<=20,"Scene narration duration outside limits.")
    duration=math.ceil(seconds*FPS)/FPS
    words=text.split()
    # Approximate timing, weighted by word length; not speech recognition.
    weights=[max(2,len(re.sub(r'[^A-Za-z0-9]','',word)))+2 for word in words]
    edges=np.r_[0,np.cumsum(weights)]/sum(weights)*seconds
    edges[-1]=duration
    overlays=[]
    listing=root/f"{index}-captions.ffconcat"
    lines=['ffconcat version 1.0']
    for i in range(len(words)):
        begin=(i//3)*3
        path=root/f"{index}-caption-{i:02}.png"
        create_caption(words[begin:begin+3],index,i-begin,path)
        overlays.append(path)
        lines.extend([f"file '{path.name}'",f"duration {edges[i+1]-edges[i]:.6f}"])
    lines.append(f"file '{overlays[-1].name}'")
    listing.write_text("\n".join(lines)+"\n")
    zoom="min(zoom+0.0011,1.22)" if index!=1 else "if(eq(on,0),1.18,max(1.0,zoom-0.0010))"
    graph=(f"[0:v]scale=2160:3840,zoompan=z='{zoom}':x='iw/2-iw/zoom/2':y='ih/2-ih/zoom/2':d=1:s={WIDTH}x{HEIGHT}:fps={FPS}[bg];"
           f"[1:v]fps={FPS},format=rgba[cap];[bg][cap]overlay=0:0:format=auto,format=yuv420p[v]")
    run_ffmpeg("-filter_complex_threads","2","-loop","1","-framerate",str(FPS),"-i",frame,
               "-f","concat","-safe","1","-i",listing,"-i",wav,"-filter_complex",graph,"-map","[v]","-map","2:a:0",
               "-af","apad","-t",f"{duration:.6f}","-c:v","libx264","-preset","veryfast","-crf","23",
               "-maxrate","2000k","-bufsize","4000k","-threads","2","-c:a","aac","-b:a","128k",out,timeout=150)
    return out,duration


def mix_original_audio(source, durations, output):
    # Original procedural ambient chords, gentle transition sweep and impact.
    rate=48000
    total=sum(durations)
    t=np.arange(math.ceil(total*rate),dtype=np.float64)/rate
    bed=np.zeros_like(t)
    for j,(freqs,begin) in enumerate(zip(((110,164.81,220,261.63),(98,146.83,196,233.08),(130.81,196,261.63,329.63)),np.r_[0,np.cumsum(durations)[:-1]])):
        local=t-begin
        env=np.clip(local/0.8,0,1)*np.clip((durations[j]-local)/0.8,0,1)
        for k,f in enumerate(freqs):
            bed+=0.012*env*(np.sin(2*np.pi*f*t+k)+0.25*np.sin(2*np.pi*f*2*t))* (0.8+0.2*np.sin(2*np.pi*0.19*t+k))
    rng=np.random.default_rng(42)
    for boundary in np.r_[0,np.cumsum(durations)[:-1]]:
        a=int(boundary*rate); b=min(len(t),a+int(0.45*rate)); u=np.arange(b-a)/rate
        bed[a:b]+=0.055*np.sin(2*np.pi*(82*u-48*u*u))*np.exp(-11*u)+0.012*rng.normal(0,1,len(u))*np.sin(np.pi*u/0.45)**2
    bed*=np.clip((total-t)/0.35,0,1)
    music=output.parent/'original-bed.wav'
    sf.write(music,bed,rate,subtype='PCM_16')
    run_ffmpeg("-i",source,"-i",music,"-filter_complex","[0:a]loudnorm=I=-16:TP=-2:LRA=7,aresample=48000[voice];[voice][1:a]amix=inputs=2:duration=first:normalize=0,alimiter=limit=0.89[a]","-map","0:v:0","-map","[a]","-c:v","copy","-c:a","aac","-b:a","160k","-movflags","+faststart",output,timeout=60)
    require(1024<output.stat().st_size<=MAX_VIDEO,"Video size outside preview limits.")
    run_ffmpeg("-xerror","-i",output,"-map","0:v:0","-map","0:a:0","-f","null","-",timeout=90)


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


@flow(name="curioverse-preview-v3", log_prints=True, retries=0, timeout_seconds=550)
def preview_video():
    auth = {"Authorization": "Bearer " + Secret.load("curioverse-xkiro").get()}
    upload_auth = {"Authorization": "Bearer " + Secret.load("curioverse-video-upload").get()}
    with request("HEAD", UPLOAD, headers=upload_auth, expected=(204,), timeout=(10,15)):
        pass
    check_budget(auth)
    for modality, model in (("chat", CHAT), ("image", IMAGE)):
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
        durations=[]
        model=load_voice(root)
        for i,text in enumerate(lines):
            audio=root/f"voice-{i}.wav"
            samples,rate=model.create(text,voice=VOICE,speed=1.0,lang="en-us")
            require(len(samples)>0 and rate>0 and np.all(np.isfinite(samples)),"Invalid Kokoro audio.")
            sf.write(audio,samples,rate,subtype="PCM_16")
            picture=root/f"picture-{i}.png"
            download_image(auth,jobs[i],picture)
            clip,duration=render_scene(picture,audio,text,i,root)
            clips.append(clip)
            durations.append(duration)
            print(f"Scene {i+1}/3 rendered.")
        video=root/"curioverse-preview.mp4"
        silent_bed=root/"joined.mp4"
        join_scenes(clips,silent_bed)
        mix_original_audio(silent_bed,durations,video)
        with video.open("rb") as handle:
            with request("PUT", UPLOAD, headers={**upload_auth,"Content-Type":"video/mp4"},data=handle,expected=(201,),timeout=(10,30)):
                pass
        print("VIDEO V3 SALVATO:",video.stat().st_size,"byte")
    return {"status":"preview_saved","published":False,"scenes":3}
