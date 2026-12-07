"""Private Curioverse voice test; no xKiro calls or YouTube publishing."""
import os
import subprocess
import tempfile
from pathlib import Path
from prefect import flow

ASSETS = 'https://github.com/thewh1teagle/kokoro-onnx/releases/download/model-files-v1.1/'
UPLOAD = 'https://curioverse-bot.ric-personal-ai.workers.dev/internal/preview-upload'
TEXT = ('What if the Earth suddenly stopped spinning? In just a moment, everything '
        'we know about our planet would change. This is Curioverse Originals.')

@flow(name='curioverse-kokoro', log_prints=True, retries=0)
def voice_test():
    import requests
    import soundfile as sf
    import imageio_ffmpeg
    from prefect.blocks.system import Secret
    os.environ['ONNX_PROVIDER'] = 'CPUExecutionProvider'
    from kokoro_onnx import Kokoro
    auth = {'Authorization': 'Bearer ' + Secret.load('curioverse-video-upload').get()}
    with requests.head(UPLOAD, headers=auth, timeout=20, allow_redirects=False) as response:
        if response.status_code != 204:
            raise RuntimeError(f'Storage check: HTTP {response.status_code}')
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        for name in ('kokoro-v1.0.onnx', 'voices-v1.0.bin'):
            print('Downloading', name)
            with requests.get(ASSETS + name, stream=True, timeout=(15, 60)) as response:
                response.raise_for_status()
                with (root / name).open('wb') as out:
                    for chunk in response.iter_content(1024 * 1024):
                        out.write(chunk)
        model = Kokoro(str(root / 'kokoro-v1.0.onnx'), str(root / 'voices-v1.0.bin'))
        samples, rate = model.create(TEXT, voice='am_michael', speed=1.0, lang='en-us')
        if len(samples) == 0 or rate <= 0:
            raise RuntimeError('Empty audio')
        wav = root / 'voice.wav'
        sf.write(wav, samples, rate, subtype='PCM_16')
        print(f'Kokoro am_michael: {len(samples)/rate:.2f} seconds')
        mp4 = root / 'voice-test.mp4'
        subprocess.run([imageio_ffmpeg.get_ffmpeg_exe(), '-hide_banner', '-loglevel', 'error', '-y',
                        '-f','lavfi','-i','color=c=0x101827:s=720x1280:r=24', '-i', str(wav),
                        '-c:v','libx264','-preset','veryfast','-pix_fmt','yuv420p',
                        '-c:a','aac','-b:a','128k','-shortest','-movflags','+faststart',str(mp4)],
                       check=True, timeout=120)
        if not 0 < mp4.stat().st_size <= 8*1024*1024:
            raise RuntimeError('Invalid preview size')
        with mp4.open('rb') as data:
            with requests.put(UPLOAD, headers={**auth, 'Content-Type':'video/mp4'}, data=data,
                              timeout=(10,45), allow_redirects=False) as response:
                if response.status_code != 201:
                    raise RuntimeError(f'Upload: HTTP {response.status_code}')
        print('KOKORO TEST SALVATO')
