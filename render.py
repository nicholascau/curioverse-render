from prefect import flow
import subprocess
import tempfile
from pathlib import Path

@flow(name="curioverse-render", log_prints=True)
def render_video():
    import imageio_ffmpeg

    ffmpeg = imageio_ffmpeg.get_ffmpeg_exe()

    with tempfile.TemporaryDirectory() as folder:
        output = Path(folder) / "curioverse_test.mp4"

        subprocess.run([
            ffmpeg,
            "-y",
            "-f", "lavfi",
            "-i", "testsrc2=size=720x1280:rate=30",
            "-t", "5",
            "-c:v", "libx264",
            "-preset", "fast",
            "-pix_fmt", "yuv420p",
            str(output)
        ], check=True, timeout=120)

        print("RENDERING COMPLETATO")
        print(f"Dimensione video: {output.stat().st_size} byte")

        return {"status": "success"}
