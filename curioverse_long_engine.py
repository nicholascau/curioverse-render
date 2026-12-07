"""Landscape renderer using the approved V4 logo, font and voice timing."""
import math, re, subprocess, wave
from pathlib import Path
import numpy as np
import soundfile as sf
import imageio_ffmpeg
from PIL import Image, ImageOps, ImageDraw, ImageFilter
import curioverse_render_engine as v4

W,H,FPS=1920,1080,24
MAX_BYTES=250*1024*1024

def require(ok,message):
    if not ok: raise RuntimeError(message)

def caption(group,active,path):
    im=Image.new('RGBA',(W,240)); d=ImageDraw.Draw(im)
    words=[str(w).upper() for w in group]
    require(words and 0<=active<len(words),'Invalid caption.')
    for size in range(72,29,-3):
        f=v4.brand_font(size); widths=[d.textlength(w,font=f) for w in words]
        if sum(widths)+18*(len(words)-1)<=1720:break
    else: raise RuntimeError('Landscape caption too wide.')
    x=(W-sum(widths)-18*(len(words)-1))/2
    for i,w in enumerate(words):
        d.text((x+3,126+5),w,font=f,anchor='lm',fill=(0,0,0,230),stroke_width=8,stroke_fill=(0,0,0,220))
        d.text((x,126),w,font=f,anchor='lm',fill=(75,255,45,255) if i==active else 'white',stroke_width=5,stroke_fill=(9,9,12,255))
        x+=widths[i]+18
    im.save(path)

def overlay_logo(path):
    logo=v4.brand_logo(); im=Image.new('RGBA',(220,210)); shadow=Image.new('RGBA',logo.size,(0,0,0,0));shadow.putalpha(logo.getchannel('A'))
    im.paste(shadow,(8,9));im=im.filter(ImageFilter.GaussianBlur(4));im.alpha_composite(logo,(4,4));im.save(path)

def render_scene(picture,audio,captions,index,root):
    root=Path(root); frame=root/f'long-frame-{index}.jpg'; wav=root/f'long-audio-{index}.wav';out=root/f'long-clip-{index}.mp4'
    with Image.open(picture) as src: ImageOps.fit(ImageOps.exif_transpose(src).convert('RGB'),(W,H),Image.Resampling.LANCZOS).save(frame,quality=94)
    v4.run_ffmpeg('-i',audio,'-vn','-ac','1','-ar','48000','-c:a','pcm_s16le',wav,timeout=30)
    with wave.open(str(wav),'rb') as f: seconds=f.getnframes()/f.getframerate()
    require(.5<=seconds<=90,'Long scene duration outside bounds.')
    duration=math.ceil(seconds*FPS)/FPS
    require(captions and all(math.isfinite(x[2]) and x[2]>0 for x in captions) and abs(sum(x[2] for x in captions)-seconds)<.06,'Caption/audio mismatch.')
    listing=root/f'long-caps-{index}.ffconcat';lines=['ffconcat version 1.0']; paths=[]
    logo=root/'long-logo.png'; overlay_logo(logo)
    for i,(group,active,span) in enumerate(captions):
        path=root/f'long-cap-{index}-{i}.png';caption(group,active,path);paths.append(path)
        if i==len(captions)-1:span+=duration-sum(x[2] for x in captions)
        lines.extend([f"file '{path.name}'",f'duration {span:.6f}'])
    lines.append(f"file '{paths[-1].name}'");listing.write_text('\n'.join(lines)+'\n')
    z,x,y=[('1.04+0.12*on/'+str(max(1,math.ceil(duration*FPS))), 'iw/2-iw/zoom/2','ih/2-ih/zoom/2'),('1.15','(iw-iw/zoom)*min(0.9,0.15+on/'+str(max(1,math.ceil(duration*FPS)))+')','ih/2-ih/zoom/2'),('1.17-0.12*on/'+str(max(1,math.ceil(duration*FPS))),'iw/2-iw/zoom/2','ih/2-ih/zoom/2')][index%3]
    graph=f"[0:v]zoompan=z='{z}':x='{x}':y='{y}':d=1:s={W}x{H}:fps={FPS}[bg];[1:v]fps={FPS},format=rgba[cap];[bg][cap]overlay=0:820:format=auto[c];[c][2:v]overlay=48:38:format=auto,format=yuv420p[v]"
    v4.run_ffmpeg('-filter_complex_threads','2','-loop','1','-framerate',str(FPS),'-i',frame,'-f','concat','-safe','1','-i',listing,'-i',logo,'-i',wav,'-filter_complex',graph,'-map','[v]','-map','3:a:0','-af','apad','-t',f'{duration:.6f}','-c:v','libx264','-preset','veryfast','-crf','22','-maxrate','2600k','-bufsize','5200k','-threads','2','-c:a','aac','-b:a','128k',out,timeout=180)
    for path in paths: path.unlink()
    return out,duration

def thumbnail(picture,hook,root):
    with Image.open(picture) as src: im=ImageOps.fit(src.convert('RGB'),(1280,720),Image.Resampling.LANCZOS).convert('RGBA')
    shade=Image.new('RGBA',im.size); d=ImageDraw.Draw(shade)
    for x in range(1280):d.line((x,0,x,720),fill=(0,0,0,max(0,int(200*(1-x/1100)))))
    im=Image.alpha_composite(im,shade);d=ImageDraw.Draw(im)
    words=hook.upper().split(); require(1<=len(words)<=4,'Invalid thumbnail text.')
    lines=[' '.join(words[:2]),' '.join(words[2:])];lines=[x for x in lines if x]
    for size in range(110,29,-3):
        font=v4.brand_font(size)
        if max(d.textlength(x,font=font) for x in lines)<=1100:break
    else: raise RuntimeError('Thumbnail title too wide.')
    for i,line in enumerate(lines):d.text((65,330+i*(size+10)),line,font=font,fill='white' if i==0 else (75,255,45),stroke_width=6,stroke_fill=(8,10,15),anchor='lm')
    logo=v4.brand_logo().copy();logo.thumbnail((160,150));im.alpha_composite(logo,(45,35));out=Path(root)/'thumbnail.jpg';im.convert('RGB').save(out,quality=88)
    require(out.stat().st_size<2*1024*1024,'Thumbnail too large.');return out

def finish(clips,durations,root,*,test=False):
    total=sum(durations);require((.5<=total<=20) if test else (420<=total<=660),'Long video outside 7–11 minute duration gate.')
    root=Path(root); listing=root/'long-concat.txt';listing.write_text(''.join(f"file '{p.name}'\n" for p in clips));joined=root/'long-joined.mp4';out=root/'long-final.mp4'
    v4.run_ffmpeg('-f','concat','-safe','1','-i',listing,'-c','copy',joined,timeout=60)
    rate=24000; music=root/'long-music.wav'; rng=np.random.default_rng(42)
    with sf.SoundFile(music,'w',rate,1,subtype='PCM_16') as f:
        for i,duration in enumerate(durations):
            t=np.arange(round(duration*rate))/rate; env=np.minimum(1,t/.5)*np.minimum(1,np.maximum(0,(duration-t)/.6));base=[110,98,130.81,146.83][i%4]
            bed=sum(.009*np.sin(2*np.pi*base*k*t+j) for j,k in enumerate((1,1.5,2,2.4)))*env
            bed+=.035*np.sin(2*np.pi*(82*t-28*t*t))*np.exp(-11*t)+.006*rng.standard_normal(len(t))*np.exp(-12*t);f.write(bed)
    v4.run_ffmpeg('-i',joined,'-i',music,'-filter_complex','[0:a]loudnorm=I=-16:TP=-2:LRA=7,aresample=48000[v];[1:a]aresample=48000[m];[v][m]amix=inputs=2:duration=first:normalize=0,alimiter=limit=0.89[a]','-map','0:v:0','-map','[a]','-c:v','copy','-c:a','aac','-b:a','160k','-movflags','+faststart',out,timeout=150)
    require(1024<out.stat().st_size<=MAX_BYTES,'Long video outside size limit.')
    info=subprocess.run([imageio_ffmpeg.get_ffmpeg_exe(),'-hide_banner','-i',str(out)],capture_output=True,text=True,timeout=20).stderr
    require(re.search(r'Video: h264[^\n]*1920x1080',info) is not None and re.search(r'Audio: aac',info) is not None,'Long output codec or format mismatch.')
    m=re.search(r'Duration: (\d+):(\d+):(\d+\.\d+)',info);require(m is not None,'Unknown duration.');actual=int(m[1])*3600+int(m[2])*60+float(m[3]);require(abs(actual-total)<1.5,'Timeline mismatch.')
    v4.run_ffmpeg('-xerror','-i',out,'-map','0:v:0','-map','0:a:0','-f','null','-',timeout=150)
    return out


def prepare_speech(voice, text, audio, root, index):
    # Short chunks avoid exceeding the speech model's phoneme window.
    words=text.split(); chunks=[]; part=[]
    for word in words:
        part.append(word)
        if len(part)>=30 or (len(part)>=12 and word.endswith(('.', '!', '?', ';'))):
            chunks.append(part); part=[]
    if part: chunks.append(part)
    samples=[]; captions=[]; rate=None; methods=[]
    for j,chunk in enumerate(chunks):
        tmp=root/f'long-voice-{index}-{j}.wav'
        caps,method=v4.make_speech(voice,' '.join(chunk),tmp)
        arr,sr=sf.read(tmp,dtype='float32')
        require(arr.ndim==1 and len(arr)>0 and np.all(np.isfinite(arr)) and sr>0,'Invalid long voice audio.')
        require(rate is None or rate==sr,'Long voice sample rate mismatch.')
        require(abs(sum(c[2] for c in caps)-len(arr)/sr)<.06,'Long voice timing mismatch.')
        rate=sr; samples.append(arr); captions.extend(caps); methods.append(method); tmp.unlink()
    require(bool(samples),'Missing long voice.')
    merged=np.concatenate(samples); seconds=len(merged)/rate
    require(.5<=seconds<=90,'Long scene duration outside bounds.')
    require(abs(sum(c[2] for c in captions)-seconds)<.06,'Long voice timing mismatch.')
    sf.write(audio,merged,rate,subtype='PCM_16')
    return captions, 'model_timing' if all(m=='model_timing' for m in methods) else 'mixed_or_estimated_timing', seconds
