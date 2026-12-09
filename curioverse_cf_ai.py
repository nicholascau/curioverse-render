"""Private Cloudflare Workers AI adapter; no xKiro or paid fallback."""
import base64
import io
from pathlib import Path
import requests
from PIL import Image

BASE='https://curioverse-bot.ric-personal-ai.workers.dev/internal/ai/'
CHAT='@cf/meta/llama-3.3-70b-instruct-fp8-fast'
IMAGE='@cf/black-forest-labs/flux-1-schnell'

def call(auth, route, body, timeout=90):
    if route not in ('health','chat','image'):
        raise RuntimeError('Unknown Workers AI route.')
    try:
        with requests.post(BASE+route, headers={**auth,'User-Agent':'Curioverse-Production/5.0'}, json=body, timeout=(10,timeout),allow_redirects=False) as r:
            if r.status_code!=200:
                raise RuntimeError(f'Workers AI {route}: HTTP {r.status_code}; stopped safely.')
            return r.json()
    except requests.RequestException:
        raise RuntimeError(f'Workers AI {route} unreachable; stopped safely.') from None

def check_budget(auth):
    info=call(auth,'health',{},20)
    if not (info.get('ok') is True and info.get('enabled') is True and info.get('text')==CHAT and info.get('image')==IMAGE):
        raise RuntimeError('Workers AI free-plan confirmation or binding missing.')
    # The free account hard cap and Worker daily request cap enforce inference limits.
    # This health check is not a real-time Cloudflare billing or Prefect usage meter.

def check_model(auth,modality,model):
    if (modality,model) not in (('chat',CHAT),('image',IMAGE)):
        raise RuntimeError('Unapproved Workers AI model.')

def read_json(method,path,headers,body=None,expected=(200,),timeout=90):
    if method!='POST' or not isinstance(body,dict):
        raise RuntimeError('Unsupported AI request.')
    if path=='/chat/completions' and body.get('model')==CHAT:
        return call(headers,'chat',{'messages':body['messages'],'max_tokens':body['max_tokens']},max(90,timeout))
    if path=='/images/generations' and body.get('model')==IMAGE:
        aspect='landscape wide 16:9 framing' if body.get('size')=='1792x1024' else 'portrait 9:16 framing'
        prompt=body['prompt']+'. '+aspect+'; keep all important subjects safely centered for cropping.'
        return call(headers,'image',{'prompt':prompt},max(90,timeout))
    raise RuntimeError('Unapproved AI endpoint or model.')

def download_image(auth,job,picture):
    try:
        raw=base64.b64decode(job['image'],validate=True)
        if not 100<=len(raw)<=12000000:
            raise ValueError('image length')
        with Image.open(io.BytesIO(raw)) as im:
            if min(im.size)<256 or max(im.size)>4096:
                raise ValueError('image dimensions')
            im.verify()
        with Image.open(io.BytesIO(raw)) as im:
            im.convert('RGB').save(Path(picture),'PNG')
    except (KeyError,ValueError,TypeError,OSError) as exc:
        raise RuntimeError('Invalid generated image; no upload.') from exc
