"""Curioverse V3 Final: private channel trailer, no publishing or schedules."""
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
import hashlib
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
    if modality == "image" and model == "sensenova/sensenova-u1.5-lite" and "pricing" not in entry:
        print("SenseNova: documented free image model.")
        return
    pricing = entry.get("pricing") or {}
    require(isinstance(pricing, dict) and (tier == "free" or any(k not in ("currency", "unit") and v is not None for k, v in pricing.items())), "Unknown pricing format.")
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
    draw.rounded_rectangle((64, 140, 470, 204), radius=20, fill=(5,12,25,205))
    draw.text((83, 153), "CURIOVERSE ORIGINALS", font=font(30), fill=(240,249,255,255))
    size=82
    while True:
        f=font(size)
        widths=[draw.textlength(w.upper(),font=f) for w in words]
        total=sum(widths)+24*(len(words)-1)
        if total<=790 or size<=30:
            break
        size-=4
    x=(WIDTH-total)/2-36
    draw.rounded_rectangle((x-24, 1268, x+total+24, 1390), radius=24, fill=(4,9,20,195))
    for j,w in enumerate(words):
        draw.text((x,1286),w.upper(),font=f,fill=(107,231,255,255) if j==active else (255,255,255,255),stroke_width=5,stroke_fill=(5,10,20,255),anchor="lt")
        x+=widths[j]+24
    for i in range(3):
        x=72+i*260
        draw.rounded_rectangle((x,1450,x+242,1458),radius=4,fill=(83,204,255,255) if i<=index else (220,230,240,100))
    canvas.save(path)


def load_voice(root):
    os.environ['ONNX_PROVIDER']='CPUExecutionProvider'
    os.environ.setdefault('OMP_NUM_THREADS','2')
    from kokoro_onnx import Kokoro
    for name in ('kokoro-v1.0.onnx','voices-v1.0.bin'):
        print('Downloading',name)
        with requests.get(ASSETS+name,stream=True,timeout=(15,60)) as response:
            response.raise_for_status()
            require(urlparse(response.url).scheme == 'https', 'Unsafe asset URL.')
            count=0
            with (root/name).open('wb') as out:
                for chunk in response.iter_content(1024*1024):
                    count+=len(chunk)
                    require(count<=400*1024*1024, 'Model download too large.')
                    out.write(chunk)
            require(count>1024*1024, 'Incomplete model download.')
    return Kokoro(str(root/'kokoro-v1.0.onnx'),str(root/'voices-v1.0.bin'))


def make_speech(model, text, audio):
    """Use model timestamps when they map 1:1; otherwise use measured phrase durations.
    No estimated word timings are presented as actual speech alignment.
    """
    words=text.split()
    if getattr(model, 'has_timings', False):
        samples,rate,timings=model.create_timed(text,voice=VOICE,speed=1.0,lang='en-us')
        starts=[]; active=False
        for item in timings:
            if str(item.phoneme).isspace():
                active=False
            elif not active:
                starts.append(float(item.start)); active=True
        require(rate>0 and len(samples)>0 and np.all(np.isfinite(samples)), "Invalid voice audio.")
        seconds=len(samples)/rate
        if len(starts)==len(words) and all(math.isfinite(x) for x in starts) and all(a<b for a,b in zip(starts,starts[1:])) and 0<=starts[0]<=0.6 and starts[-1]<seconds:
            require(np.all(np.isfinite(samples)) and rate>0, 'Invalid voice audio.')
            sf.write(audio,samples,rate,subtype='PCM_16')
            edges=[0.0]+starts[1:]+[seconds]
            return [(words[i//3*3:i//3*3+3],i%3,edges[i+1]-edges[i]) for i in range(len(words))], 'model_timing'
    # Fallback: generate short phrases separately. Each caption uses the exact
    # duration of its own audio segment, rather than inventing word timestamps.
    pieces=[]; captions=[]; rate=None
    # Balanced groups of 4-6 words, preserving punctuation and word order.
    n=max(1,math.ceil(len(words)/5))
    boundaries=[round(i*len(words)/n) for i in range(n+1)]
    for i in range(n):
        group=words[boundaries[i]:boundaries[i+1]]
        part,sr=model.create(' '.join(group),voice=VOICE,speed=1.0,lang='en-us')
        require(sr>0 and len(part)>0 and np.all(np.isfinite(part)), 'Invalid phrase audio.')
        require(rate is None or rate==sr, 'Inconsistent sample rate.')
        rate=sr
        pieces.append(part)
        captions.append((group,-1,len(part)/sr))
    sf.write(audio,np.concatenate(pieces),rate,subtype='PCM_16')
    return captions,'measured_phrase_timing'


def render_scene(picture, audio, captions, index, root):
    frame, wav, out = [root/f"{index}-{name}" for name in ("frame.jpg", "voice48.wav", "clip.mp4")]
    with Image.open(picture) as src:
        ImageOps.fit(ImageOps.exif_transpose(src).convert("RGB"),(WIDTH,HEIGHT),Image.Resampling.LANCZOS).save(frame,quality=92)
    run_ffmpeg("-i",audio,"-vn","-ac","1","-ar","48000","-c:a","pcm_s16le",wav,timeout=30)
    with wave.open(str(wav),"rb") as w:
        seconds=w.getnframes()/w.getframerate()
    require(0.5<=seconds<=20,"Scene narration duration outside limits.")
    duration=math.ceil(seconds*FPS)/FPS
    require(captions and all(c[2]>0 and math.isfinite(c[2]) for c in captions), 'Invalid caption timing.')
    require(abs(sum(c[2] for c in captions)-seconds)<0.05, 'Caption/audio duration mismatch.')
    overlays=[]
    listing=root/f"{index}-captions.ffconcat"
    lines=['ffconcat version 1.0']
    for i,(group,active,span) in enumerate(captions):
        path=root/f"{index}-caption-{i:02}.png"
        create_caption(group,index,active,path)
        overlays.append(path)
        if i==len(captions)-1:
            span+=duration-sum(c[2] for c in captions)
        lines.extend([f"file '{path.name}'",f"duration {span:.6f}"])
    lines.append(f"file '{overlays[-1].name}'")
    listing.write_text("\n".join(lines)+"\n")
    zoom="min(zoom+0.0011,1.22)" if index!=1 else "if(eq(on,0),1.18,max(1.0,zoom-0.0010))"
    graph=(f"[0:v]scale=1620:2880,zoompan=z='{zoom}':x='iw/2-iw/zoom/2':y='ih/2-ih/zoom/2':d=1:s={WIDTH}x{HEIGHT}:fps={FPS}[bg];"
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


def validate_plan(plan):
    require(isinstance(plan,dict), 'Invalid plan.')
    title=plan.get('title'); description=plan.get('description'); scenes=plan.get('scenes')
    require(isinstance(title,str) and 8<=len(title)<=85, 'Invalid title.')
    require(isinstance(description,str) and 40<=len(description)<=750, 'Invalid description.')
    require(isinstance(scenes,list) and len(scenes)==3, 'Expected exactly three scenes.')
    for scene in scenes:
        require(isinstance(scene,dict),'Invalid scene.')
        t=scene.get('narration'); p=scene.get('visual')
        require(isinstance(t,str) and 7<=len(t.split())<=13 and len(t)<=110 and t.isascii() and all(len(w)<=18 for w in t.split()), 'Invalid narration.')
        require(isinstance(p,str) and 20<=len(p)<=300 and p.isascii(), 'Invalid visual prompt.')
    return plan



def parse_preview_plan(raw):
    try:
        plan = json.loads(raw, strict=False)
        if isinstance(plan, dict):
            for key in ("title", "description"):
                if isinstance(plan.get(key), str):
                    plan[key] = " ".join(plan[key].split())
            if isinstance(plan.get("scenes"), list):
                for scene in plan["scenes"]:
                    if isinstance(scene, dict):
                        for key in ("narration", "visual"):
                            if isinstance(scene.get(key), str):
                                scene[key] = " ".join(scene[key].split())
        return validate_plan(plan)
    except (ValueError, RuntimeError):
        print("Using validated trailer fallback.")
        return validate_plan({
            "title": "Curioverse Originals | Explore the Extraordinary",
            "description": "Explore science, space, technology and extraordinary what-if questions. #Science #Space #Technology",
            "scenes": [
                {
                    "narration": "What mysteries are waiting beyond the edge of our imagination?",
                    "visual": "Earth from orbit beneath a luminous sunrise and distant stars"
                },
                {
                    "narration": "Explore science, distant worlds, and the technology shaping our future.",
                    "visual": "A futuristic scientific observatory beneath a luminous spiral galaxy"
                },
                {
                    "narration": "Subscribe to Curioverse Originals and discover where curiosity takes us.",
                    "visual": "A spacecraft traveling toward a colorful nebula in deep space"
                }
            ]
        })

def validate_video(path, durations):
    require(1024<path.stat().st_size<=MAX_VIDEO, 'Final video size outside preview limits.')
    result=subprocess.run([imageio_ffmpeg.get_ffmpeg_exe(),'-hide_banner','-i',str(path)],capture_output=True,text=True,timeout=20)
    info=result.stderr
    require(re.search(r'Video: h264[^\n]*1080x1920',info) is not None,'Unexpected video format.')
    require(re.search(r'Audio: aac',info) is not None,'Expected AAC audio.')
    m=re.search(r'Duration: (\d+):(\d+):(\d+\.\d+)',info)
    require(m is not None,'Unknown video duration.')
    seconds=int(m[1])*3600+int(m[2])*60+float(m[3])
    require(abs(seconds-sum(durations))<0.6,'Video duration differs from timeline.')
    run_ffmpeg('-xerror','-i',path,'-map','0:v:0','-map','0:a:0','-f','null','-',timeout=90)
    return {'width':WIDTH,'height':HEIGHT,'duration_seconds':round(seconds,2),'bytes':path.stat().st_size,'sha256':hashlib.sha256(path.read_bytes()).hexdigest()}


@flow(name="curioverse-preview-final", log_prints=True, retries=0, timeout_seconds=900)
def preview_video():
    auth = {"Authorization": "Bearer " + Secret.load("curioverse-xkiro").get()}
    upload_auth = {"Authorization": "Bearer " + Secret.load("curioverse-video-upload").get()}
    with request("HEAD", UPLOAD, headers=upload_auth, expected=(204,), timeout=(10,15)):
        pass
    check_budget(auth)
    for modality, model in (("chat", CHAT), ("image", IMAGE)):
        check_model(auth, modality, model)
    print("Free quota and private storage preflight passed.")
    with tempfile.TemporaryDirectory() as folder:
        root=Path(folder)
        # Verify the speech engine before spending any generation quota.
        voice=load_voice(root)
        check_budget(auth)
        chat = read_json("POST", "/chat/completions", auth, {"model":CHAT, "stream":False, "max_tokens":1536,
            "messages":[{"role":"system", "content":"Return only a JSON object with title, description, and scenes. Title: engaging English YouTube trailer title, max 85 characters. Description: 40-750 characters with relevant hashtags, no invented claims. Scenes: array of exactly 3 objects, each with narration (7-13 English words, ASCII, max 110 characters, no word longer than 18 characters) and visual (20-300 ASCII characters describing an original cinematic scene matching that narration). Scene one is a strong question, scene two builds intrigue, scene three is a natural invitation to subscribe. No factual assertions requiring external verification. No markdown."},
                        {"role":"user", "content":"Introduce Curioverse Originals: science, space, technology, and extraordinary what-if questions."}]}, timeout=60)
        raw=chat["choices"][0]["message"]["content"].strip()
        raw=re.sub(r"^```(?:json)?\s*|\s*```$", "", raw, flags=re.I)
        plan=parse_preview_plan(raw)
        print("Script, visual prompts and metadata validated.")
        # Synthesize and validate all narration before generating images.
        speech=[]
        for i,scene in enumerate(plan['scenes']):
            audio=root/f'voice-{i}.wav'
            captions,method=make_speech(voice,scene['narration'],audio)
            require(0.5<=sum(c[2] for c in captions)<=20,'Invalid narration duration.')
            speech.append((audio,captions,method))
        del voice
        jobs=[]
        for i,scene in enumerate(plan['scenes']):
            check_budget(auth)
            check_model(auth, "image", IMAGE)
            job=read_json("POST", "/images/generations", auth, {"model":IMAGE,"n":1,"size":"1024x1792","prompt": "Original cinematic science illustration, "+scene['visual']+", deep navy and cyan color palette, high contrast, vertical 9:16, no text, no logos"}, expected=(200,202))
            jobs.append(str(uuid.UUID(job["id"])))
            print(f"Scene {i+1}: image submitted.")
        clips=[]; durations=[]
        for i,(audio,captions,method) in enumerate(speech):
            picture=root/f"picture-{i}.png"
            download_image(auth,jobs[i],picture)
            clip,duration=render_scene(picture,audio,captions,i,root)
            clips.append(clip); durations.append(duration)
            print(f"Scene {i+1}/3 rendered: {method}.")
        video=root/"curioverse-preview.mp4"; joined=root/"joined.mp4"
        join_scenes(clips,joined)
        mix_original_audio(joined,durations,video)
        quality=validate_video(video,durations)
        with video.open("rb") as handle:
            with request("PUT", UPLOAD, headers={**upload_auth,"Content-Type":"video/mp4"},data=handle,expected=(201,),timeout=(10,30)):
                pass
        print("PRIVATE PREVIEW SAVED:",json.dumps(quality))
        print("METADATA:",json.dumps({k:plan[k] for k in ('title','description')},ensure_ascii=False))
        return {'status':'preview_saved','published':False,'scenes':3,'quality':quality,'title':plan['title'],'description':plan['description'],'caption_methods':[x[2] for x in speech]}
