"""Curioverse V4: private science short, no publishing or schedules."""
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
    for attempt in range(3):
        try:
            r = requests.request(method, url, allow_redirects=False, **kwargs)
        except requests.RequestException:
            raise RuntimeError("Network error; stopped safely.") from None
        if r.status_code in expected:
            return r
        status = r.status_code
        code = r.headers.get("X-Error-Code", "")
        delay = r.headers.get("Retry-After", "")
        retry = (
            url.startswith(API + "/")
            and status == 429
            and code in ("rate_limit_exceeded", "concurrency_limit_exceeded")
            and r.headers.get("X-Should-Retry", "").lower() != "false"
            and delay.isdigit()
            and 0 <= int(delay) <= 60
            and attempt < 2
        )
        r.close()
        if not retry:
            raise RuntimeError(f"HTTP {status}; stopped safely.")
        print("Temporary API limit; respecting Retry-After.")
        time.sleep(max(1, int(delay)) + 1)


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
    if modality == "image" and model == IMAGE and "pricing" not in entry:
        print("SenseNova: documented free image model.")
        return
    pricing = entry.get("pricing") or {}
    require(isinstance(pricing, dict) and (tier == "free" or any(k not in ("currency", "unit") and v is not None for k, v in pricing.items())), "Unknown pricing format.")
    for key, value in pricing.items():
        if key in ("currency", "unit") or value is None:
            continue
        require(Decimal(str(value)) == 0, "Nonzero pricing detected: " + model)


WIDTH, HEIGHT, FPS = 1080, 1920, 24
SCENE_COUNT = 8
SCENE_PROMPTS = [
    "Earth from orbit, blue atmosphere and sunrise, deep starry space",
    "A futuristic scientific observatory studying a luminous spiral galaxy, awe-inspiring scale",
    "A spacecraft silhouetted against a colorful distant nebula, cinematic discovery",
]


def run_ffmpeg(*args, timeout=100):
    subprocess.run([imageio_ffmpeg.get_ffmpeg_exe(), "-hide_banner", "-loglevel", "error", "-y", *map(str, args)],
                   check=True, timeout=timeout, capture_output=True)


# CURIOVERSE BRAND STYLE V1
from functools import lru_cache
from PIL import ImageFilter

@lru_cache(maxsize=32)
def brand_font(size):
    font = ImageFont.truetype(
        str(Path(__file__).with_name("Montserrat.ttf")), size
    )
    font.set_variation_by_axes([800])
    return font


@lru_cache(maxsize=1)
def brand_logo():
    with Image.open(Path(__file__).with_name('curioverse_logo.png')) as src:
        logo=src.convert('RGBA')
    logo.thumbnail((190,175),Image.Resampling.LANCZOS)
    return logo

def create_caption(words, index, active, path):
    canvas=Image.new('RGBA',(WIDTH,HEIGHT))
    # Original logo, stable position, subtle dark shadow for bright scenes.
    logo=brand_logo(); shadow=Image.new('RGBA',canvas.size)
    alpha=logo.getchannel('A'); shade=Image.new('RGBA',logo.size,(0,0,0,0)); shade.putalpha(alpha.point(lambda a:int(a*.8)))
    shadow.paste(shade,(62,112)); canvas.alpha_composite(shadow.filter(ImageFilter.GaussianBlur(5)))
    canvas.alpha_composite(logo,(56,106))
    draw=ImageDraw.Draw(canvas)
    if index==0:
        hook_words=PRODUCTION_HOOK.split()
        cut=max(1,(len(hook_words)+1)//2)
        hook_lines=[' '.join(hook_words[:cut]),' '.join(hook_words[cut:])]
        for line_num,line in enumerate(hook_lines):
            if not line: continue
            size=100 if line_num==0 else 114
            while size>28 and draw.textlength(line,font=brand_font(size))>850: size-=3
            draw.text((70,315+line_num*120),line,font=brand_font(size),fill='white' if line_num==0 else (88,235,255,255),stroke_width=5,stroke_fill=(4,9,20,255))
    # Keep every word in a stable position while the active word changes color.
    words=[str(w).upper() for w in words]
    size=88; spacing=19; limit=790
    while True:
        f=brand_font(size)
        widths=[draw.textlength(w,font=f) for w in words]
        def line_width(a,b): return sum(widths[a:b])+spacing*max(0,b-a-1)
        if line_width(0,len(words))<=limit:
            rows=[(0,len(words))]; break
        options=[(max(line_width(0,k),line_width(k,len(words))),abs(line_width(0,k)-line_width(k,len(words))),k) for k in range(1,len(words))]
        if options:
            largest,_,k=min(options)
            if largest<=limit:
                rows=[(0,k),(k,len(words))]; break
        size-=3
        if size<25: raise RuntimeError('Caption cannot fit safe area.')
    # Two-line captions, centered within the Shorts safe zone, away from right UI.
    cx=490; center_y=1260; step=int(size*1.12)
    for r,(a,b) in enumerate(rows):
        y=center_y+(r-(len(rows)-1)/2)*step
        x=cx-line_width(a,b)/2
        for j in range(a,b):
            w=words[j]
            draw.text((x+3,y+6),w,font=f,anchor='lm',fill=(0,0,0,230),stroke_width=9,stroke_fill=(0,0,0,220))
            draw.text((x,y),w,font=f,anchor='lm',fill=(75,255,45,255) if j==active else (255,255,255,255),stroke_width=5,stroke_fill=(9,9,12,255))
            x+=widths[j]+spacing
    for i in range(SCENE_COUNT):
        x=72+i*105
        draw.rounded_rectangle((x,1430,x+92,1437),radius=3,fill=(83,204,255,240) if i<=index else (220,230,240,100))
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
            return [(words[i//5*5:i//5*5+5],i%5,edges[i+1]-edges[i]) for i in range(len(words))], 'model_timing'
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
        # Fallback preserves natural phrase audio; word timing is estimated within that phrase.
        weights=[max(2,len(re.sub(r'[^A-Za-z0-9]','',w))+2) for w in group]
        total_weight=sum(weights)
        for j,weight in enumerate(weights):
            captions.append((group,j,(len(part)/sr)*weight/total_weight))
    sf.write(audio,np.concatenate(pieces),rate,subtype='PCM_16')
    return captions,'estimated_word_timing'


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
    zoom, xpos, ypos = [
        ("min(1.07+on*0.0015,1.25)", "iw/2-iw/zoom/2", "ih/2-ih/zoom/2"),
        ("1.18", "(iw-iw/zoom)*min(0.85,0.12+on*0.006)", "ih/2-ih/zoom/2"),
        ("max(1.02,1.23-on*0.0014)", "iw/2-iw/zoom/2", "ih/2-ih/zoom/2"),
        ("1.17", "iw/2-iw/zoom/2", "(ih-ih/zoom)*max(0.15,0.85-on*0.006)"),
    ][index%4]
    graph=(f"[0:v]scale=1620:2880,zoompan=z='{zoom}':x='{xpos}':y='{ypos}':d=1:s={WIDTH}x{HEIGHT}:fps={FPS}[bg];"
           f"[1:v]fps={FPS},format=rgba[cap];[bg][cap]overlay=0:0:format=auto,format=yuv420p[v]")
    run_ffmpeg("-filter_complex_threads","2","-loop","1","-framerate",str(FPS),"-i",frame,
               "-f","concat","-safe","1","-i",listing,"-i",wav,"-filter_complex",graph,"-map","[v]","-map","2:a:0",
               "-af","apad","-t",f"{duration:.6f}","-c:v","libx264","-preset","veryfast","-crf","23",
               "-maxrate","1300k","-bufsize","2600k","-threads","2","-c:a","aac","-b:a","128k",out,timeout=150)
    return out,duration


def mix_original_audio(source, durations, output):
    # Original procedural ambient chords, gentle transition sweep and impact.
    rate=48000
    total=sum(durations)
    t=np.arange(math.ceil(total*rate),dtype=np.float64)/rate
    bed=np.zeros_like(t)
    chords=((110,164.81,220,261.63),(98,146.83,196,233.08),(130.81,196,261.63,329.63),(82.41,123.47,164.81,246.94))
    for j,begin in enumerate(np.r_[0,np.cumsum(durations)[:-1]]):
        freqs=chords[j%len(chords)]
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
    if output.stat().st_size > MAX_VIDEO:
        compact=output.with_name('compact.mp4')
        bitrate=max(350,int((MAX_VIDEO*8/total/1000)*0.90)-160)
        run_ffmpeg('-i',output,'-c:v','libx264','-preset','veryfast','-b:v',f'{bitrate}k','-maxrate',f'{bitrate}k','-bufsize',f'{bitrate*2}k','-threads','2','-c:a','aac','-b:a','128k','-movflags','+faststart',compact,timeout=240)
        compact.replace(output)
    require(1024<output.stat().st_size<=MAX_VIDEO,"Video size outside preview limits.")
    run_ffmpeg("-xerror","-i",output,"-map","0:v:0","-map","0:a:0","-f","null","-",timeout=90)


def join_scenes(clips, output):
    listing = output.parent / "clips.txt"
    listing.write_text("".join(f"file '{p.name}'\n" for p in clips))
    run_ffmpeg("-f", "concat", "-safe", "1", "-i", listing, "-c", "copy", "-movflags", "+faststart", output, timeout=30)
    require(1024 < output.stat().st_size <= 32*1024*1024, "Intermediate size outside limits.")
    run_ffmpeg("-v", "error", "-xerror", "-i", output, "-map", "0:v:0", "-map", "0:a:0", "-f", "null", "-", timeout=60)


def download_image(auth, job_id, path):
    deadline = time.monotonic() + 180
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
    require(isinstance(scenes,list) and len(scenes)==SCENE_COUNT, 'Expected exactly eight scenes.')
    for scene in scenes:
        require(isinstance(scene,dict),'Invalid scene.')
        t=scene.get('narration'); p=scene.get('visual')
        require(isinstance(t,str) and 9<=len(t.split())<=17 and len(t)<=155 and t.isascii() and all(len(w)<=18 for w in t.split()), 'Invalid narration.')
        require(isinstance(p,str) and 20<=len(p)<=300 and p.isascii(), 'Invalid visual prompt.')
    return plan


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


# Editorial pilot: source-checked story, no generative factual claims.
# Future episodes require a separate sourced editorial workflow.
PLAN={"title":"Why Space Is Silent (Even During an Explosion)",
"description":"Sound needs a medium. Discover why the vacuum of space is silent, and why astronauts can still talk. Sources: https://science.nasa.gov/ems/02_anatomy/ and https://www.esa.int/media/how-loud-is-space #Space #Science #Shorts",
"scenes":[
{"narration":"An explosion in empty space could be spectacular, but you would hear nothing.","visual":"Wide cinematic view of a distant brilliant stellar eruption in deep black space"},
{"narration":"Hollywood makes space battles thunder, but the physics tells a very different story.","visual":"A fictional unmarked spacecraft silhouetted against a distant expanding cloud of luminous debris"},
{"narration":"On Earth, sound travels when vibrating particles pass energy from one to another.","visual":"Scientific macro illustration of concentric pressure waves passing through blue translucent air particles"},
{"narration":"In a vacuum, there is no material to carry those vibrations to your ears.","visual":"Isolated metallic tuning fork floating in an empty dark vacuum chamber, dramatic rim lighting"},
{"narration":"Light can cross the vacuum, which is why the explosion remains perfectly visible.","visual":"Vivid rays of light crossing the darkness toward the silhouette of a distant spacecraft window"},
{"narration":"Inside a pressurized spacecraft, however, the air can carry voices and other sounds.","visual":"Interior of a realistic futuristic pressurized spacecraft with an astronaut in a softly lit cabin"},
{"narration":"Astronauts outside use radios, which send electromagnetic signals instead of sound through the vacuum.","visual":"Close up of a spacesuited astronaut with helmet radio near Earth, cinematic realistic illustration"},
{"narration":"So the next time a space movie shakes your speakers, remember the silent universe.","visual":"Wide peaceful view of a lone astronaut facing the luminous blue Earth and endless dark space"}
]}

@flow(name="curioverse-preview-v4", log_prints=True, retries=0, timeout_seconds=1200)
def preview_video():
    auth = {"Authorization": "Bearer " + Secret.load("curioverse-xkiro").get()}
    upload_auth = {"Authorization": "Bearer " + Secret.load("curioverse-video-upload").get()}
    with request("HEAD", UPLOAD, headers=upload_auth, expected=(204,), timeout=(10,15)):
        pass
    check_budget(auth)
    check_model(auth,"image",IMAGE)
    plan=validate_plan(PLAN)
    with tempfile.TemporaryDirectory() as folder:
        root=Path(folder)
        create_caption(
            ["SPACE", "IS", "SILENT"], 0, 1,
            root/"brand-check.png"
        )
        print("Logo and font verified.")
        voice=load_voice(root)
        speech=[]
        for i,scene in enumerate(plan['scenes']):
            audio=root/f'voice-{i}.wav'
            captions,method=make_speech(voice,scene['narration'],audio)
            require(0.5<=sum(c[2] for c in captions)<=20,'Invalid narration duration.')
            speech.append((audio,captions,method))
        del voice
        total=sum(c[2] for _,caps,_ in speech for c in caps)
        require(30<=total<=65,'Pilot narration outside duration limits.')
        clips=[]; durations=[]
        for i,scene in enumerate(plan['scenes']):
            check_budget(auth)
            check_model(auth,"image",IMAGE)
            job=read_json("POST","/images/generations",auth,{"model":IMAGE,"n":1,"size":"1024x1792","prompt":"Original premium cinematic science documentary illustration, "+scene['visual']+", realistic lighting, deep navy cyan and warm highlights, vertical composition, main subject centered, no lettering or typography or logos, no watermark"},expected=(200,202))
            print(f"Scene {i+1}/{SCENE_COUNT}: image submitted.")
            picture=root/f"picture-{i}.png"
            download_image(auth,str(uuid.UUID(job["id"])),picture)
            audio,captions,method=speech[i]
            clip,duration=render_scene(picture,audio,captions,i,root)
            clips.append(clip); durations.append(duration)
            print(f"Scene {i+1}/{SCENE_COUNT} rendered: {method}.")
        video=root/"curioverse-preview.mp4"; joined=root/"joined.mp4"
        join_scenes(clips,joined)
        mix_original_audio(joined,durations,video)
        quality=validate_video(video,durations)
        with video.open("rb") as handle:
            with request("PUT",UPLOAD,headers={**upload_auth,"Content-Type":"video/mp4"},data=handle,expected=(201,),timeout=(10,30)):
                pass
        print("PRIVATE PREVIEW SAVED:",json.dumps(quality))
        print("METADATA:",json.dumps({k:plan[k] for k in ('title','description')}))
        return {'status':'preview_saved','published':False,'scenes':SCENE_COUNT,'quality':quality,'title':plan['title'],'description':plan['description'],'caption_methods':[x[2] for x in speech]}

PRODUCTION_HOOK="STAY CURIOUS"
