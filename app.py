import json
import threading
import queue
import time
import uuid
from flask import Flask, request, Response, send_from_directory, jsonify
import yt_dlp
import os

app = Flask(__name__, static_url_path="", static_folder="static")

# Simpan job progress di memory
jobs = {}  # job_id -> {"queue": Queue, "status": "downloading"|"finished"|"error"}

def human_readable_size(n):
    try:
        n = float(n)
    except Exception:
        return "-"
    units = ["B", "KB", "MB", "GB", "TB"]
    i = 0
    while n >= 1024 and i < len(units) - 1:
        n /= 1024.0
        i += 1
    return f"{n:.2f} {units[i]}"

def download_worker(url, outdir, job_id):
    q = jobs[job_id]["queue"]

    def hook(d):
        # d["status"] in {"downloading","finished","error"}
        payload = {"event": "progress", "status": d.get("status")}
        if d.get("status") == "downloading":
            total = d.get("total_bytes") or d.get("total_bytes_estimate")
            downloaded = d.get("downloaded_bytes")
            speed = d.get("speed")
            eta = d.get("eta")

            pct = None
            if total and downloaded:
                pct = round(downloaded / total * 100, 2)

            payload.update({
                "percent": pct,
                "downloaded": human_readable_size(downloaded) if downloaded else "-",
                "total": human_readable_size(total) if total else "-",
                "speed": f"{human_readable_size(speed)}/s" if speed else "-",
                "eta": eta if eta is not None else "-"
            })
        elif d.get("status") == "finished":
            payload.update({"filename": d.get("filename")})

        q.put(payload)

    try:
        os.makedirs(outdir, exist_ok=True)
        ffmpeg_path = os.path.join(os.path.dirname(__file__), "ffmpeg")
        ydl_opts = {
            "outtmpl": os.path.join(outdir, "%(title)s.%(ext)s"),
            "format": "best",
            "merge_output_format": "mp4",
            "progress_hooks": [hook], 
            "ffmpeg_location": ffmpeg_path,
            "quiet": True,
            "noprogress": True,
            "concurrent_fragment_downloads": 4,  # download fragment paralel
            "retries": 3,
            "fragment_retries": 3,
            "continuedl": True,  # lanjutkan download jika terputus
        }
        q.put({"event": "info", "message": f"Start download: {url}"})

        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            ydl.download([url])

        jobs[job_id]["status"] = "finished"
        q.put({"event": "done", "message": "✅ Selesai"})
    except Exception as e:
        jobs[job_id]["status"] = "error"
        q.put({"event": "error", "message": f"❌ Error: {e}"})
    finally:
        # Sinyal selesai stream SSE
        q.put({"event": "end"})

@app.route("/")
def index():
    return send_from_directory("static", "index.html")

@app.post("/api/download")
def api_download():
    data = request.get_json(force=True)
    urls = data.get("urls", [])
    outdir = data.get("outdir", ".")
    if not urls:
        return jsonify({"error": "urls is required"}), 400

    results = []
    for url in urls:
        job_id = str(uuid.uuid4())
        jobs[job_id] = {"queue": queue.Queue(), "status": "downloading"}
        t = threading.Thread(target=download_worker, args=(url, outdir, job_id), daemon=True)
        t.start()
        results.append({"url": url, "job_id": job_id})
    return jsonify({"jobs": results})

@app.get("/api/events/<job_id>")
def sse(job_id):
    if job_id not in jobs:
        return "Not found", 404

    def stream():
        q = jobs[job_id]["queue"]
        # Kirim heartbeat agar koneksi tetap hidup
        yield "event: ping\ndata: {}\n\n"
        while True:
            try:
                item = q.get(timeout=30)
            except queue.Empty:
                yield "event: ping\ndata: {}\n\n"
                continue

            # Akhiri bila event end
            if item.get("event") == "end":
                yield f"event: end\ndata: {json.dumps(item)}\n\n"
                break

            evt = item.get("event", "message")
            yield f"event: {evt}\ndata: {json.dumps(item)}\n\n"
            time.sleep(0.01)

    headers = {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
        "Connection": "keep-alive",
        # CORS jika akses dari domain lain (opsional)
        # "Access-Control-Allow-Origin": "*",
    }
    return Response(stream(), headers=headers)

if __name__ == "__main__":
    # Jalankan di http://127.0.0.1:5000
    app.run(host="0.0.0.0", port=5000, threaded=True)
