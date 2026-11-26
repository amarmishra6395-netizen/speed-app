import asyncio
import atexit
import json
import os
import re
import secrets
import shutil
import socket
import subprocess
import threading
import time
import zipfile
from contextlib import asynccontextmanager
from pathlib import Path

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import (FileResponse, HTMLResponse, JSONResponse,
                               RedirectResponse, StreamingResponse)

# ---------------- Settings (optional, via environment variables) ----------------
PASSWORD = os.environ.get("UPLOAD_PASSWORD", "")             # empty = no password
EXPIRE_HOURS = float(os.environ.get("EXPIRE_HOURS", "168"))  # 168 = 7 days, 0 = never delete
PORT = int(os.environ.get("PORT", "8000"))                   # Render sets PORT automatically
ADMIN_KEY = os.environ.get("ADMIN_KEY", "")                 # secret to open the owner view from anywhere (use letters/numbers only)
MAX_UPLOAD_MB = float(os.environ.get("MAX_UPLOAD_MB", "0"))  # per-file limit for visitors, 0 = no limit
MIN_FREE_MB = float(os.environ.get("MIN_FREE_MB", "50"))     # keep this much disk space free

ON_RENDER = bool(os.environ.get("RENDER"))                   # Render always sets RENDER=true

BASE_DIR = Path(__file__).parent
# On Render free the disk is temporary. With a paid persistent disk, set UPLOAD_DIR to its mount path (e.g. /var/data/uploads).
UPLOAD_DIR = Path(os.environ.get("UPLOAD_DIR", str(BASE_DIR / "uploads"))).resolve()
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
META_FILE = UPLOAD_DIR / "meta.json"

_save_lock = threading.Lock()


# ---------------- Storage ----------------
def atomic_write(path: Path, text: str) -> None:
    """Write to a temp file first, then swap it in, so a crash never leaves a half-written JSON file."""
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def fpath(f: dict) -> Path:
    """Stored files always live directly inside UPLOAD_DIR. Only the file NAME is trusted, never a full path."""
    p = (UPLOAD_DIR / Path(str(f["path"])).name).resolve()
    if p.parent != UPLOAD_DIR:
        raise HTTPException(status_code=400, detail="Invalid file path.")
    return p


def load_meta() -> dict:
    if not META_FILE.exists():
        return {}
    try:
        data = json.loads(META_FILE.read_text(encoding="utf-8"))
    except Exception:
        return {}
    out = {}
    for code, item in data.items():
        if "files" not in item:  # old single-file format
            item = {
                "created": item.get("created", time.time()),
                "from": "owner",
                "files": [{"name": item["name"], "path": item["path"], "size": item["size"]}],
            }
        item.setdefault("created", time.time())
        item.setdefault("from", "owner")
        for f in item["files"]:
            f["path"] = Path(str(f["path"])).name  # keep only the file name (works after redeploy / path change)
        out[code] = item
    return out


def save_meta() -> None:
    with _save_lock:
        atomic_write(META_FILE, json.dumps(transfers, ensure_ascii=False))


transfers: dict = load_meta()  # code -> {"created", "from", "files": [{"name","path","size"}]}

# Public base URL: PUBLIC_URL (manual) > Render's own address > Cloudflare tunnel (found at runtime) > current request
PUBLIC = {"url": (os.environ.get("PUBLIC_URL") or os.environ.get("RENDER_EXTERNAL_URL") or "").rstrip("/")}

FEEDBACK_FILE = UPLOAD_DIR / "feedback.json"


def load_feedback() -> list:
    try:
        data = json.loads(FEEDBACK_FILE.read_text(encoding="utf-8"))
        return data if isinstance(data, list) else []
    except Exception:
        return []


def save_feedback() -> None:
    with _save_lock:
        atomic_write(FEEDBACK_FILE, json.dumps(feedback, ensure_ascii=False))


feedback: list = load_feedback()  # newest first: {"id","time","name","message","rating"}
_fb_last: dict = {}               # ip -> last feedback time (simple spam guard)


def start_tunnel() -> None:
    """Starts a free Cloudflare tunnel (only for local use, if cloudflared is installed) and captures the public link."""
    if PUBLIC["url"] or ON_RENDER:
        return
    exe = shutil.which("cloudflared")
    if not exe:
        print("  Public link: OFF (install cloudflared to get a link that opens on any phone)\n")
        return
    try:
        proc = subprocess.Popen(
            [exe, "tunnel", "--url", f"http://localhost:{PORT}"],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, encoding="utf-8", errors="ignore",
        )
    except Exception:
        return
    atexit.register(proc.terminate)
    for line in proc.stdout:
        m = re.search(r"https://[a-z0-9-]+\.trycloudflare\.com", line)
        if m and not PUBLIC["url"]:
            PUBLIC["url"] = m.group(0)
            print(f"\n  PUBLIC LINK (works on any phone): {PUBLIC['url']}\n")


def purge_expired() -> None:
    now = time.time()
    changed = False
    for code, tr in list(transfers.items()):
        expired = EXPIRE_HOURS > 0 and now - tr["created"] > EXPIRE_HOURS * 3600
        empty = not tr["files"] and now - tr["created"] > 600
        if expired or empty:
            for f in tr["files"]:
                try:
                    fpath(f).unlink(missing_ok=True)
                except Exception:
                    pass
            transfers.pop(code, None)
            changed = True
    if changed:
        save_meta()


def drop_missing_files() -> None:
    """On startup: forget records whose files vanished (e.g. Render restarted and wiped the temporary disk)."""
    changed = False
    for code, tr in list(transfers.items()):
        keep = []
        for f in tr["files"]:
            try:
                if fpath(f).exists():
                    keep.append(f)
            except HTTPException:
                pass
        if len(keep) != len(tr["files"]):
            tr["files"] = keep
            changed = True
        if not keep:
            transfers.pop(code, None)
            changed = True
    if changed:
        save_meta()


async def cleaner() -> None:
    while True:
        try:
            purge_expired()
        except Exception:
            pass
        await asyncio.sleep(600)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    try:
        drop_missing_files()
    except Exception:
        pass
    task = asyncio.create_task(cleaner())
    threading.Thread(target=start_tunnel, daemon=True).start()
    yield
    task.cancel()


app = FastAPI(lifespan=lifespan)


# ---------------- Helpers ----------------
def new_code() -> str:
    while True:
        code = f"{secrets.randbelow(1_000_000):06d}"
        if code not in transfers:
            return code


def base_url(request: Request) -> str:
    """Base URL for share links: configured public URL, otherwise built from the current request (works behind Render's proxy)."""
    if PUBLIC["url"]:
        return PUBLIC["url"]
    proto = (request.headers.get("x-forwarded-proto") or request.url.scheme).split(",")[0].strip()
    host = (request.headers.get("x-forwarded-host") or request.headers.get("host") or request.url.netloc).split(",")[0].strip()
    return f"{proto}://{host}"


def is_owner(request: Request) -> bool:
    """Owner = opened directly on this PC (not through a proxy/tunnel), or logged in with ADMIN_KEY."""
    if not ON_RENDER:
        host = request.client.host if request.client else ""
        via_proxy = "cf-connecting-ip" in request.headers or "x-forwarded-for" in request.headers
        if host in ("127.0.0.1", "::1", "localhost") and not via_proxy:
            return True
    if ADMIN_KEY:  # owner logged in from anywhere via /admin?key=...
        given = request.cookies.get("speed_admin", "").encode("utf-8")
        return secrets.compare_digest(given, ADMIN_KEY.encode("utf-8"))
    return False


def client_ip(request: Request) -> str:
    fwd = request.headers.get("x-forwarded-for", "").split(",")[0].strip()
    return request.headers.get("cf-connecting-ip") or fwd or (request.client.host if request.client else "")


def require_owner(request: Request) -> None:
    if not is_owner(request):
        raise HTTPException(status_code=403, detail="Only the owner can do this.")


def check_password(request: Request) -> None:
    if not PASSWORD:
        return
    given = request.headers.get("x-password", "").encode("utf-8")
    if not secrets.compare_digest(given, PASSWORD.encode("utf-8")):
        raise HTTPException(status_code=401, detail="Wrong upload password.")


def clean_filename(name: str) -> str:
    """Remove path parts, control characters and risky symbols; keep the extension; limit the length."""
    name = Path(name.replace("\\", "/")).name
    name = re.sub(r'[\x00-\x1f\\/:*?"<>|]', "_", name).strip().lstrip(". ")
    if not name:
        return "file"
    if len(name) > 150:
        stem, dot, ext = name.rpartition(".")
        if dot and 0 < len(ext) <= 10:
            name = stem[:150 - len(ext) - 1] + "." + ext
        else:
            name = name[:150]
    return name


def live_files(code: str):
    tr = transfers.get(code)
    if not tr:
        return None, []
    out = []
    for f in tr["files"]:
        try:
            if fpath(f).is_file():
                out.append(f)
        except HTTPException:
            pass
    return tr, out


class _Sink:
    """Write-only buffer so a ZIP can be streamed without a temp file."""

    def __init__(self):
        self.buf = []
        self.pos = 0

    def write(self, b):
        self.buf.append(bytes(b))
        self.pos += len(b)
        return len(b)

    def tell(self):
        return self.pos

    def flush(self):
        pass

    def drain(self) -> bytes:
        data = b"".join(self.buf)
        self.buf.clear()
        return data


def zip_stream(items):
    sink = _Sink()
    used = set()
    with zipfile.ZipFile(sink, "w", zipfile.ZIP_STORED, allowZip64=True) as z:
        for it in items:
            name, n = it["name"], 1
            while name in used:
                n += 1
                stem, dot, ext = it["name"].rpartition(".")
                name = f"{stem} ({n}).{ext}" if dot else f"{it['name']} ({n})"
            used.add(name)
            info = zipfile.ZipInfo(name)
            info.compress_type = zipfile.ZIP_STORED
            try:
                src = open(fpath(it), "rb")
            except Exception:
                continue  # file vanished while zipping, skip it
            with z.open(info, "w", force_zip64=True) as w, src as f:
                while True:
                    chunk = f.read(1024 * 1024)
                    if not chunk:
                        break
                    w.write(chunk)
                    data = sink.drain()
                    if data:
                        yield data
            data = sink.drain()
            if data:
                yield data
    data = sink.drain()
    if data:
        yield data


SAFE_HEADERS = {"X-Content-Type-Options": "nosniff"}


# ---------------- API ----------------
@app.get("/config")
async def config(request: Request):
    return {
        "password": bool(PASSWORD),
        "expire_hours": EXPIRE_HOURS,
        "public_url": PUBLIC["url"],
        "base_url": base_url(request),
        "owner": is_owner(request),
        "max_mb": MAX_UPLOAD_MB,
    }


@app.get("/healthz")
async def healthz():
    return {"ok": True}


@app.post("/check")
async def check(request: Request):
    check_password(request)
    return {"ok": True}


@app.post("/transfer")
async def create_transfer(request: Request):
    check_password(request)
    code = new_code()
    transfers[code] = {"created": time.time(), "from": "owner" if is_owner(request) else "visitor", "files": []}
    save_meta()
    return {"code": code}


@app.post("/upload")
async def upload(request: Request, name: str, t: str):
    check_password(request)
    tr = transfers.get(t)
    if tr is None:
        raise HTTPException(status_code=404, detail="Transfer not found. Please start again.")
    safe_name = clean_filename(name)
    stored_name = f"{t}_{secrets.token_hex(4)}_{safe_name}"
    stored = UPLOAD_DIR / stored_name
    if stored.resolve().parent != UPLOAD_DIR:
        raise HTTPException(status_code=400, detail="Invalid file name.")

    # refuse early if the disk obviously cannot hold this file
    try:
        declared = int(request.headers.get("content-length") or 0)
        free = shutil.disk_usage(UPLOAD_DIR).free
        if declared and declared > free - int(MIN_FREE_MB * 1048576):
            raise HTTPException(status_code=507, detail="Not enough free space on the server.")
    except HTTPException:
        raise
    except Exception:
        pass

    size = 0
    limit = 0 if is_owner(request) else int(MAX_UPLOAD_MB * 1048576)
    too_big = False
    no_space = False
    try:
        with open(stored, "wb") as f:
            async for chunk in request.stream():
                f.write(chunk)
                size += len(chunk)
                if limit and size > limit:
                    too_big = True
                    break
    except OSError:
        stored.unlink(missing_ok=True)
        no_space = True
    except Exception:
        stored.unlink(missing_ok=True)
        raise HTTPException(status_code=500, detail="Upload was interrupted. Please try again.")
    if no_space:
        raise HTTPException(status_code=507, detail="Could not save the file (server disk is full).")
    if too_big:
        stored.unlink(missing_ok=True)
        raise HTTPException(status_code=413, detail=f"File is too large (max {MAX_UPLOAD_MB:g} MB).")
    if size == 0:
        stored.unlink(missing_ok=True)
        raise HTTPException(status_code=400, detail=f"{safe_name} is empty.")
    if t not in transfers:  # transfer was deleted/expired while uploading
        stored.unlink(missing_ok=True)
        raise HTTPException(status_code=404, detail="Transfer not found. Please start again.")
    tr["files"].append({"name": safe_name, "path": stored_name, "size": size})
    save_meta()
    return {"name": safe_name, "size": size}


@app.get("/info/{code}")
async def info(code: str):
    tr, fl = live_files(code)
    if not tr or not fl:
        return JSONResponse({"error": "No files found for this code. Check the digits and try again."}, status_code=404)
    return {
        "code": code,
        "from": tr["from"],
        "files": [{"name": f["name"], "size": f["size"]} for f in fl],
        "total": sum(f["size"] for f in fl),
    }


def not_found_page():
    return HTMLResponse(
        "<body style='font-family:Segoe UI,Arial;padding:48px;color:#0F1222'>"
        "<h2>This file is no longer available</h2>"
        "<p>The link may be wrong, or the files have expired.</p></body>",
        status_code=404,
    )


@app.get("/d/{code}")
async def download_first(code: str):
    tr, fl = live_files(code)
    if not tr or not fl:
        return not_found_page()
    if len(fl) > 1:
        return RedirectResponse(f"/t/{code}")
    return FileResponse(fpath(fl[0]), filename=fl[0]["name"], media_type="application/octet-stream", headers=SAFE_HEADERS)


@app.get("/d/{code}/{index}")
async def download_one(code: str, index: int):
    tr, fl = live_files(code)
    if not tr or index < 0 or index >= len(fl):
        return not_found_page()
    return FileResponse(fpath(fl[index]), filename=fl[index]["name"], media_type="application/octet-stream", headers=SAFE_HEADERS)


@app.get("/z/{code}")
async def download_zip(code: str):
    tr, fl = live_files(code)
    if not tr or not fl:
        return not_found_page()
    return StreamingResponse(
        zip_stream(fl), media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="speedapp-{code}.zip"', **SAFE_HEADERS},
    )


@app.get("/api/transfers")
async def list_transfers(request: Request):
    require_owner(request)
    out = []
    for code, tr in sorted(transfers.items(), key=lambda kv: kv[1]["created"], reverse=True):
        _, fl = live_files(code)
        if not fl:
            continue
        out.append({
            "code": code, "from": tr["from"], "created": tr["created"], "count": len(fl),
            "total": sum(f["size"] for f in fl), "names": [f["name"] for f in fl[:2]],
        })
    return out[:50]


@app.delete("/api/transfers/{code}")
async def delete_transfer(code: str, request: Request):
    require_owner(request)
    tr = transfers.pop(code, None)
    if tr:
        for f in tr["files"]:
            try:
                fpath(f).unlink(missing_ok=True)
            except Exception:
                pass
        save_meta()
    return {"ok": True}


@app.post("/feedback")
async def post_feedback(request: Request):
    if int(request.headers.get("content-length") or 0) > 10_000:
        raise HTTPException(status_code=413, detail="Message is too long.")
    try:
        data = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid request.")
    if not isinstance(data, dict):
        raise HTTPException(status_code=400, detail="Invalid request.")
    if str(data.get("website", "")).strip():  # hidden field filled = bot, pretend success
        return {"ok": True}
    message = str(data.get("message", "")).strip()[:1000]
    name = str(data.get("name", "")).strip()[:60]
    try:
        rating = max(0, min(5, int(data.get("rating") or 0)))
    except (TypeError, ValueError):
        rating = 0
    if len(message) < 3:
        raise HTTPException(status_code=400, detail="Please write your feedback first.")
    ip, now = client_ip(request), time.time()
    if now - _fb_last.get(ip, 0) < 30:
        raise HTTPException(status_code=429, detail="Please wait a little before sending again.")
    _fb_last[ip] = now
    if len(_fb_last) > 5000:
        _fb_last.clear()
    feedback.insert(0, {"id": secrets.token_hex(4), "time": now, "name": name, "message": message, "rating": rating})
    del feedback[500:]
    save_feedback()
    return {"ok": True}


@app.get("/api/feedback")
async def list_feedback(request: Request):
    require_owner(request)
    return feedback


@app.delete("/api/feedback/{fid}")
async def delete_feedback(fid: str, request: Request):
    require_owner(request)
    feedback[:] = [f for f in feedback if f["id"] != fid]
    save_feedback()
    return {"ok": True}


@app.get("/admin")
async def admin_login(request: Request, key: str = ""):
    """Open https://your-site/admin?key=YOUR_ADMIN_KEY once to see your transfers and feedback from any device."""
    if not ADMIN_KEY or not secrets.compare_digest(key.encode("utf-8"), ADMIN_KEY.encode("utf-8")):
        return not_found_page()
    resp = RedirectResponse("/", status_code=303)
    https = request.headers.get("x-forwarded-proto", request.url.scheme).split(",")[0].strip() == "https"
    resp.set_cookie("speed_admin", ADMIN_KEY, max_age=60 * 60 * 24 * 30, httponly=True, samesite="lax", secure=https)
    return resp


# ---------------- Web page ----------------
PAGE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>SPEED APP - Send your files right here</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800;900&display=swap" rel="stylesheet">
<script src="https://cdnjs.cloudflare.com/ajax/libs/qrcodejs/1.0.0/qrcode.min.js"></script>
<script>
  try {
    var t = localStorage.getItem("speedapp_theme");
    if (!t) t = window.matchMedia && matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light";
    document.documentElement.setAttribute("data-theme", t);
  } catch (e) {}
</script>
<style>
  :root {
    --bg:#F6F6FE; --surface:#fff; --surface-2:#FAFAFF; --ink:#0E0C2B; --muted:#5A5C80; --line:#E5E6F4;
    --accent:#3D2BF5; --accent-ink:#2A1BD0; --accent-soft:#EEEDFF; --accent-2:#7A5CFF;
    --nav:rgba(255,255,255,.82); --dash:#7B6EFF; --track:#ECEEF8; --chip:#F2F3FB;
    --ok:#0E9F6E; --ok-soft:#E6F7F0; --bad:#D92D4B; --bad-soft:#FDECEF; --warn-bg:#FFF6E0; --warn-ink:#8A5A00;
    --blob:#B9A9FF; --shadow:0 30px 80px -36px rgba(48,36,160,.38);
    --ease:cubic-bezier(.2,.8,.2,1);
  }
  :root[data-theme="dark"] {
    --bg:#0B0A1D; --surface:#15142D; --surface-2:#1B1A38; --ink:#F2F2FF; --muted:#A5A7CC; --line:#2B2A52;
    --accent:#6F5FFF; --accent-ink:#8F83FF; --accent-soft:#24224D; --accent-2:#A58BFF;
    --nav:rgba(21,20,45,.85); --dash:#7F72FF; --track:#26254B; --chip:#1E1D3F;
    --ok:#34D399; --ok-soft:#10382C; --bad:#FF6B86; --bad-soft:#3A1622; --warn-bg:#3A2D0E; --warn-ink:#F5C763;
    --blob:#4A34C8; --shadow:0 30px 80px -30px rgba(0,0,0,.7);
  }
  * { box-sizing:border-box; }
  [hidden] { display:none !important; }
  html { scroll-behavior:smooth; scroll-padding-top:100px; }
  html, body { margin:0; }
  body { font-family:"Inter","Segoe UI",system-ui,sans-serif; color:var(--ink); background:var(--bg); min-height:100vh; overflow-x:hidden; transition:background .3s, color .3s; }
  a { color:inherit; }

  /* background decoration */
  .bg { position:fixed; inset:0; z-index:-1; overflow:hidden; pointer-events:none; }
  .bg i { position:absolute; display:block; filter:blur(70px); opacity:.5; }
  .bg i:nth-child(1) { width:520px; height:620px; background:var(--blob); top:-260px; left:-220px; border-radius:50%; }
  .bg i:nth-child(2) { width:560px; height:560px; background:var(--blob); bottom:-280px; right:-200px; border-radius:50%; opacity:.4; }
  .dots { position:absolute; top:150px; right:clamp(10px,3vw,50px); width:110px; height:80px; opacity:.55;
    background-image:radial-gradient(var(--accent) 1.6px, transparent 1.7px); background-size:19px 19px; }

  /* nav */
  .nav { position:sticky; top:14px; z-index:20; display:flex; align-items:center; gap:18px; margin:14px auto 0; width:calc(100% - clamp(24px,5vw,80px)); max-width:1540px;
    padding:11px 14px 11px 18px; background:var(--nav); backdrop-filter:blur(14px); -webkit-backdrop-filter:blur(14px);
    border:1px solid var(--line); border-radius:22px; box-shadow:0 14px 40px -24px rgba(40,30,140,.4); }
  .brand { display:flex; align-items:center; gap:12px; font-weight:800; font-size:20px; letter-spacing:-.3px; text-decoration:none; white-space:nowrap; }
  .mark { width:44px; height:44px; border-radius:14px; background:linear-gradient(145deg,var(--accent-2),var(--accent)); display:grid; place-items:center; box-shadow:0 10px 22px -6px rgba(61,43,245,.6); }
  .mark svg { width:22px; height:22px; }
  .links { display:flex; gap:4px; margin:0 auto; }
  .nl { display:flex; align-items:center; gap:9px; padding:11px 16px; border-radius:14px; font-weight:600; font-size:15px; text-decoration:none; color:var(--ink); transition:background .2s, color .2s; }
  .nl svg { width:18px; height:18px; flex:none; }
  .nl:hover { background:var(--accent-soft); }
  .nl.on { background:var(--accent-soft); color:var(--accent); }
  .acts { flex:none; display:flex; align-items:center; gap:12px; padding-left:18px; border-left:1px solid var(--line); }
  .nbtn { flex:none; white-space:nowrap; position:relative; overflow:hidden; display:inline-flex; align-items:center; gap:9px; font:inherit; font-weight:700; font-size:15px; padding:13px 20px; border-radius:14px; cursor:pointer; border:1.5px solid var(--accent); transition:transform .15s var(--ease), background .2s, box-shadow .2s; }
  .nbtn svg { width:20px; height:20px; flex:none; }
  .nbtn:hover { transform:translateY(-1px); }
  .nbtn.solid { background:var(--accent); color:#fff; box-shadow:0 12px 26px -10px rgba(61,43,245,.8); }
  .nbtn.solid:hover { background:var(--accent-ink); }
  .nbtn.out { background:transparent; color:var(--accent); }
  .nbtn.out[aria-selected="true"], .nbtn.out:hover { background:var(--accent-soft); }
  .theme { width:46px; height:46px; border-radius:14px; border:0; background:var(--chip); color:var(--ink); display:grid; place-items:center; cursor:pointer; transition:background .2s, transform .2s; }
  .theme:hover { background:var(--accent-soft); }
  @media (hover:hover) { .theme:hover { transform:rotate(18deg); } }
  .theme svg { width:20px; height:20px; }
  .theme .moon { display:none; }
  :root[data-theme="dark"] .theme .moon { display:block; }
  :root[data-theme="dark"] .theme .sun { display:none; }

  /* hero stage */
  .stage { display:grid; grid-template-columns:minmax(0,1fr) minmax(0,1.04fr); gap:clamp(24px,4vw,70px); align-items:center;
    padding:clamp(28px,5vw,64px) clamp(20px,5vw,80px) 30px; max-width:1620px; margin:0 auto; }
  .badge-top { display:inline-flex; align-items:center; gap:10px; background:var(--accent-soft); color:var(--accent); font-weight:700; font-size:16px; padding:7px 18px 7px 8px; border-radius:99px; margin-bottom:26px; }
  .badge-top span.ic { width:34px; height:34px; border-radius:50%; background:var(--accent); display:grid; place-items:center; }
  .badge-top svg { width:17px; height:17px; }
  .hero h1 { font-size:clamp(44px,6.4vw,96px); line-height:1.03; letter-spacing:-3px; margin:0 0 22px; font-weight:800; }
  .g { position:relative; display:inline-block; background:linear-gradient(95deg,var(--accent) 10%,var(--accent-2) 90%); -webkit-background-clip:text; background-clip:text; color:transparent; -webkit-text-fill-color:transparent; padding-bottom:.06em; }
  .g .sw { position:absolute; left:6%; bottom:-.13em; width:62%; height:.2em; }
  .hero p { color:var(--muted); font-size:clamp(17px,1.6vw,22px); line-height:1.55; margin:36px 0 34px; max-width:34em; }
  .feats { display:flex; flex-wrap:wrap; gap:20px 0; }
  .feat { display:flex; align-items:center; gap:12px; padding:0 clamp(12px,1.5vw,24px); border-left:1px solid var(--line); }
  .feat:first-child { padding-left:0; border-left:0; }
  .feat .fi { width:50px; height:50px; border-radius:17px; background:var(--accent-soft); display:grid; place-items:center; flex:none; box-shadow:0 10px 20px -12px rgba(61,43,245,.5); }
  .feat .fi svg { width:26px; height:26px; }
  .fi, .ci, .fileico { color:var(--accent); }
  .feat b { display:block; font-size:16.5px; letter-spacing:-.2px; }
  .feat small { color:var(--muted); font-size:13.5px; }

  .intro .hero, .intro .panel { animation:rise .7s var(--ease) both; }
  .intro .panel { animation-delay:.12s; }
  @keyframes rise { from { opacity:0; transform:translateY(22px); } }

  /* panel / drop card */
  .panel { background:var(--surface); border:1px solid var(--line); border-radius:30px; padding:16px; min-height:min(560px,72vh); display:flex; flex-direction:column; box-shadow:var(--shadow); transition:background .3s; }
  .view { flex:1; display:flex; flex-direction:column; animation:swap .42s var(--ease); }
  @keyframes swap { from { opacity:0; transform:translateY(12px) scale(.985); } }
  .pad { padding:18px 14px 12px; }
  .pw { padding:2px 4px 12px; }

  .drop { position:relative; flex:1; display:flex; flex-direction:column; align-items:center; justify-content:center; text-align:center; gap:6px;
    min-height:430px; padding:30px 24px 24px; border:2px dashed var(--dash); border-radius:20px; cursor:pointer; background:var(--surface); transition:background .25s var(--ease), transform .25s var(--ease); }
  .drop:hover, .drop:focus-within { background:var(--accent-soft); }
  .drop.over { background:var(--accent-soft); transform:scale(1.012); }
  .cloud { width:150px; height:118px; margin-bottom:4px; position:relative; transition:transform .3s var(--ease); }
  .cloud::before { content:""; position:absolute; inset:-14px -30px -6px; border-radius:50%; background:radial-gradient(closest-side,var(--accent-soft),transparent); z-index:0; }
  .cloud svg { position:relative; width:100%; height:100%; filter:drop-shadow(0 16px 18px rgba(61,43,245,.38)); }
  .drop:hover .cloud, .drop.over .cloud { transform:translateY(-6px) scale(1.05); }
  .drop b { font-size:clamp(24px,2.2vw,30px); letter-spacing:-.6px; }
  .drop .or { color:var(--ink); font-size:19px; font-weight:500; }
  .drop u { color:var(--accent); text-decoration:none; font-weight:700; }
  .choose { margin-top:14px; min-width:270px; padding:17px 30px; font-size:19px; border-radius:99px; }
  .choose svg { width:24px; height:24px; }
  .supports { color:var(--muted); font-size:15px; margin-top:16px; }
  .secure { display:flex; align-items:center; gap:9px; width:min(440px,100%); justify-content:center; margin-top:14px; padding-top:16px; border-top:1px solid var(--line); color:var(--muted); font-size:15px; font-weight:500; }
  .secure svg { width:18px; height:18px; }
  .sr { position:absolute; width:1px; height:1px; overflow:hidden; clip:rect(0 0 0 0); }

  /* buttons */
  .btn { position:relative; overflow:hidden; font:inherit; font-weight:700; font-size:15px; border:0; border-radius:13px; padding:14px 22px; cursor:pointer;
    text-decoration:none; display:inline-flex; align-items:center; justify-content:center; gap:8px; transition:transform .15s var(--ease), background .2s, box-shadow .2s; }
  .btn:hover { transform:translateY(-1px); }
  .btn:active { transform:scale(.96); }
  .primary { background:var(--accent); color:#fff; box-shadow:0 12px 26px -10px rgba(61,43,245,.8); }
  .primary:hover { background:var(--accent-ink); }
  .ghost { background:var(--chip); color:var(--ink); }
  .ghost:hover { background:var(--accent-soft); }
  .wa { background:#25D366; color:#053B1A; }
  .wa:hover { background:#1FBE5A; }
  .danger { background:var(--bad-soft); color:var(--bad); padding:10px 14px; }
  .rip { position:absolute; border-radius:50%; background:rgba(255,255,255,.5); transform:scale(0); animation:rip .6s ease-out; pointer-events:none; }
  .ghost .rip, .danger .rip, .nbtn.out .rip { background:rgba(61,43,245,.22); }
  @keyframes rip { to { transform:scale(4); opacity:0; } }
  .btn:focus-visible, .nbtn:focus-visible, .nl:focus-visible, .theme:focus-visible, input:focus-visible, summary:focus-visible { outline:3px solid rgba(111,95,255,.55); outline-offset:2px; }
  .row { display:flex; gap:10px; margin-top:18px; flex-wrap:wrap; }

  .field { width:100%; font:inherit; font-size:15.5px; font-weight:600; padding:14px 16px; border:1.5px solid var(--line); border-radius:13px; background:var(--surface-2); color:var(--ink); transition:border-color .2s, background .2s; }
  .field:focus { border-color:var(--accent); background:var(--surface); }
  .codein { font-size:36px; font-weight:800; letter-spacing:14px; text-align:center; padding:22px 10px 22px 26px; }
  .err { background:var(--bad-soft); color:var(--bad); font-weight:600; font-size:14.5px; padding:12px 14px; border-radius:12px; margin:10px 4px 6px; animation:swap .3s var(--ease); }
  .warn { background:var(--warn-bg); color:var(--warn-ink); font-weight:600; font-size:13.5px; padding:10px 12px; border-radius:10px; margin-top:14px; }
  .label { color:var(--muted); font-size:13.5px; font-weight:600; margin:0 0 7px; }

  .qrows { display:grid; gap:10px; max-height:300px; overflow:auto; padding-right:2px; }
  .qrow { display:grid; grid-template-columns:44px 1fr auto; gap:12px; align-items:center; padding:10px 12px; border:1px solid var(--line); border-radius:14px; }
  .fileico { width:44px; height:44px; border-radius:12px; background:var(--accent-soft); display:grid; place-items:center; }
  .fileico svg { width:21px; height:21px; }
  .nm { font-weight:700; font-size:14.5px; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
  .sz { color:var(--muted); font-size:13px; margin-top:2px; }
  .mini { height:5px; background:var(--track); border-radius:9px; overflow:hidden; margin-top:7px; }
  .mini div { height:100%; width:0; background:var(--accent); border-radius:9px; transition:width .15s linear; }
  .st { font-size:13px; font-weight:700; color:var(--muted); }
  .st.ok { color:var(--ok); }
  .track { height:12px; background:var(--track); border-radius:99px; overflow:hidden; margin:22px 0 12px; }
  .fill { height:100%; width:0; border-radius:99px; transition:width .15s linear; background:linear-gradient(90deg,var(--accent-2),var(--accent),var(--accent-2)); background-size:200% 100%; animation:shine 1.4s linear infinite; }
  @keyframes shine { to { background-position:-200% 0; } }
  .stats { display:flex; justify-content:space-between; gap:10px; flex-wrap:wrap; color:var(--muted); font-size:14px; font-weight:500; }
  .stats strong { color:var(--ink); font-weight:700; }

  .badge { display:inline-flex; align-items:center; gap:9px; background:var(--ok-soft); color:var(--ok); font-weight:700; font-size:14px; padding:7px 14px 7px 8px; border-radius:99px; }
  .badge svg { width:22px; height:22px; }
  .badge path { stroke-dasharray:24; stroke-dashoffset:24; animation:draw .6s .15s var(--ease) forwards; }
  @keyframes draw { to { stroke-dashoffset:0; } }
  .share { display:grid; grid-template-columns:auto 1fr; gap:22px; align-items:center; margin-top:20px; }
  .qr { width:176px; height:176px; padding:8px; background:#fff; border:1px solid var(--line); border-radius:18px; display:grid; place-items:center; animation:pop .5s var(--ease); }
  .qr img, .qr canvas { width:100% !important; height:100% !important; }
  @keyframes pop { from { opacity:0; transform:scale(.85); } }
  .linkbox { display:block; background:var(--chip); border:1px solid var(--line); border-radius:12px; padding:12px 14px; font-size:14px; font-weight:600; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; color:var(--accent-ink); text-decoration:none; }
  .linkbox:hover { text-decoration:underline; }
  .digits { display:flex; gap:6px; margin-top:16px; }
  .digits span { flex:1; max-width:48px; text-align:center; font-size:22px; font-weight:800; padding:9px 0; border-radius:11px; background:var(--accent-soft); color:var(--accent-ink); animation:pop .4s var(--ease) both; }

  .vfile { display:grid; grid-template-columns:44px 1fr auto; gap:12px; align-items:center; padding:12px; border:1px solid var(--line); border-radius:14px; }
  .vlist { display:grid; gap:10px; max-height:340px; overflow:auto; margin:6px 0 4px; }

  /* sections */
  .sec { display:flex; align-items:center; gap:28px; max-width:760px; margin:0 auto 34px; font-size:clamp(26px,3vw,36px); font-weight:800; letter-spacing:-.8px; text-align:center; justify-content:center; }
  .sec::before, .sec::after { content:""; flex:1; height:1px; background:var(--line); }
  .block { max-width:1300px; margin:0 auto; padding:56px clamp(20px,5vw,80px) 10px; }

  .steps { display:flex; align-items:center; justify-content:center; gap:clamp(14px,3vw,48px); flex-wrap:wrap; }
  .step { display:flex; align-items:center; gap:18px; }
  .step .ci { width:92px; height:92px; border-radius:50%; background:var(--accent-soft); display:grid; place-items:center; flex:none; box-shadow:0 18px 34px -20px rgba(61,43,245,.6); }
  .step .ci svg { width:44px; height:44px; }
  .step b { display:block; font-size:21px; letter-spacing:-.3px; margin-bottom:3px; }
  .step span { color:var(--muted); font-size:16px; }
  .arrow { width:34px; height:34px; color:var(--accent); flex:none; }

  .cards4 { display:grid; grid-template-columns:repeat(auto-fit,minmax(240px,1fr)); gap:18px; }
  .fcard { background:var(--surface); border:1px solid var(--line); border-radius:22px; padding:24px; box-shadow:0 20px 50px -34px rgba(48,36,160,.4); transition:transform .25s var(--ease); }
  .fcard:hover { transform:translateY(-4px); }
  .fcard .fi { width:50px; height:50px; border-radius:15px; background:var(--accent-soft); display:grid; place-items:center; margin-bottom:16px; }
  .fcard .fi svg { width:24px; height:24px; }
  .fcard h3 { margin:0 0 6px; font-size:18px; letter-spacing:-.3px; }
  .fcard p { margin:0; color:var(--muted); font-size:15px; line-height:1.55; }

  .faq { max-width:820px; margin:0 auto; display:grid; gap:12px; }
  .faq details { background:var(--surface); border:1px solid var(--line); border-radius:16px; padding:18px 20px; color:var(--muted); font-size:15.5px; line-height:1.6; margin:0; }
  .faq summary { cursor:pointer; font-weight:700; color:var(--ink); font-size:16.5px; width:100%; }
  .faq details p { margin:10px 0 0; }

  .cgrid { display:grid; grid-template-columns:1fr 1.25fr; gap:18px; max-width:980px; margin:0 auto; }
  .cbox { background:var(--surface); border:1px solid var(--line); border-radius:24px; padding:28px; box-shadow:0 20px 50px -34px rgba(48,36,160,.4); }
  .founder { text-align:center; display:flex; flex-direction:column; align-items:center; justify-content:center; gap:4px; }
  .avatar { width:86px; height:86px; border-radius:50%; background:linear-gradient(145deg,var(--accent-2),var(--accent)); color:#fff; font-weight:800; font-size:30px; display:grid; place-items:center; box-shadow:0 16px 30px -12px rgba(61,43,245,.7); margin-bottom:10px; }
  .founder h3 { margin:0; font-size:26px; letter-spacing:-.5px; }
  .founder .role { color:var(--muted); margin:0 0 6px; font-weight:500; }
  .founder .num { font-weight:700; font-size:17px; margin:8px 0 14px; letter-spacing:.2px; }
  .cbox h3 { margin:0 0 4px; font-size:21px; letter-spacing:-.4px; }
  .cbox .sub { margin:0 0 16px; color:var(--muted); font-size:14.5px; }
  .cbox .field + .field, .cbox .stars + .field { margin-top:10px; }
  textarea.field { min-height:110px; resize:vertical; font-family:inherit; font-weight:500; }
  .stars { display:flex; gap:2px; margin-bottom:12px; }
  .star { background:none; border:0; padding:2px 3px; font-size:32px; line-height:1; cursor:pointer; color:var(--muted); opacity:.45; transition:transform .15s var(--ease), color .15s, opacity .15s; }
  .star:hover { transform:scale(1.15); }
  .star.on { color:#F5B301; opacity:1; }
  .hp { position:absolute; left:-9999px; width:1px; height:1px; opacity:0; }
  .fbstat { margin-top:12px; font-weight:600; font-size:14.5px; }
  .fbstat.ok { color:var(--ok); } .fbstat.bad { color:var(--bad); }
  .credit { margin-top:6px; }
  .fblist { display:grid; gap:10px; max-width:900px; margin-top:6px; }
  .fb { background:var(--surface); border:1px solid var(--line); border-radius:16px; padding:14px 16px; }
  .fb .top { display:flex; justify-content:space-between; gap:10px; align-items:center; margin-bottom:6px; }
  .fb .who { font-weight:700; } .fb .t { color:var(--muted); font-size:12.5px; }
  .fb .stx { color:#F5B301; letter-spacing:1px; }
  .fb p { margin:0 0 10px; white-space:pre-wrap; word-break:break-word; line-height:1.5; }

  /* owner transfers */
  .mine { max-width:1360px; margin:0 auto; padding:20px clamp(20px,5vw,80px) 0; }
  .mine h2 { font-size:22px; letter-spacing:-.5px; margin:0 0 16px; display:flex; align-items:center; gap:12px; }
  .cards { display:grid; grid-template-columns:repeat(auto-fill,minmax(310px,1fr)); gap:14px; }
  .tcard { background:var(--surface); border:1px solid var(--line); border-radius:18px; padding:16px; animation:swap .4s var(--ease) both; }
  .tcard .meta { color:var(--muted); font-size:13px; margin:4px 0 12px; }
  .tcard .acts { flex:none; display:flex; gap:8px; flex-wrap:wrap; padding:0; border:0; }
  .tcard .acts .btn { padding:9px 14px; font-size:13.5px; }
  .tag { font-size:11.5px; font-weight:800; padding:3px 8px; border-radius:99px; background:var(--ok-soft); color:var(--ok); margin-left:6px; vertical-align:middle; }
  .empty { color:var(--muted); font-size:15px; padding:22px; border:2px dashed var(--line); border-radius:18px; }
  .mine details { margin-top:14px; color:var(--muted); font-size:14px; }
  .mine summary { cursor:pointer; font-weight:600; width:max-content; }
  .mine details .field { margin-top:10px; }
  footer { text-align:center; color:var(--muted); font-size:13.5px; padding:46px 18px 34px; }

  @media (max-width:1180px) { .links { display:none; } .acts { margin-left:auto; border-left:0; padding-left:0; } }
  @media (max-width:980px) {
    .stage { grid-template-columns:1fr; }
    .hero h1 { letter-spacing:-1.6px; }
    .panel { min-height:0; }
    .drop { min-height:360px; }
    .dots { display:none; }
  }

  @media (max-width:760px) { .cgrid { grid-template-columns:1fr; } .cbox { padding:22px; } }
  @media (max-width:980px) {
    .feats { display:grid; grid-template-columns:repeat(3,1fr); gap:10px; }
    .feat { flex-direction:column; align-items:center; text-align:center; gap:8px; padding:12px 6px; border:1px solid var(--line); border-radius:16px; background:var(--surface); }
    .feat:first-child { padding-left:6px; }
    .feat .fi { width:42px; height:42px; border-radius:13px; }
    .feat .fi svg { width:22px; height:22px; }
    .feat b { font-size:13.5px; }
    .feat small { display:none; }
    .hero p { margin:20px 0 22px; }
    body[data-mode="view"] .feats, body[data-mode="view"] .badge-top { display:none; }
    body[data-mode="view"] .hero h1 { font-size:clamp(36px,10vw,52px); margin-bottom:8px; }
    body[data-mode="view"] .hero p { margin:0 0 6px; font-size:16px; }
    .stage { padding-top:22px; gap:22px; }
    .badge-top { margin-bottom:18px; font-size:14px; }
  }
  @media (max-width:640px) {
    .nbtn { padding:11px 14px; font-size:14px; } .nbtn svg { display:none; }
    .brand { font-size:17px; } .mark { width:38px; height:38px; }
    .choose { min-width:0; width:100%; }
    .share { grid-template-columns:1fr; justify-items:center; } .share > div { width:100%; }
    .codein { letter-spacing:9px; font-size:28px; }
    .arrow { display:none; } .step { width:100%; }
  }
  @media (max-width:520px) { .nav { gap:8px; padding:9px 10px; } .brand span { display:none; } .acts { gap:6px; } .nbtn { padding:10px 12px; font-size:13.5px; } .theme { width:40px; height:40px; } .feats { gap:14px 0; } }
  @media (max-width:520px) { .panel { padding:10px; border-radius:24px; } .pad { padding:12px 4px 8px; } .vfile, .qrow { grid-template-columns:38px 1fr auto; gap:10px; padding:10px; } .fileico { width:38px; height:38px; } .vfile .btn { padding:10px 13px; font-size:13.5px; } .vfile .nm { white-space:normal; word-break:break-all; display:-webkit-box; -webkit-line-clamp:2; -webkit-box-orient:vertical; } }
  @media (prefers-reduced-motion:reduce) { *, *::before, *::after { animation:none !important; transition:none !important; scroll-behavior:auto !important; } }
</style>
</head>
<body>
<div class="bg"><i></i><i></i><div class="dots"></div></div>

<nav class="nav" id="top">
  <a class="brand" href="#top" onclick="goHome(event)">
    <div class="mark"><svg viewBox="0 0 24 24" fill="#fff" stroke="#fff" stroke-width="1.4" stroke-linejoin="round"><path d="M13 3 5 13h6l-1 8 8-10h-6l1-8z"/></svg></div>
    <span>SPEED APP</span>
  </a>
  <div class="links" id="links">
    <a class="nl on" href="#top" data-sec="top" onclick="goHome(event)"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M12 3 3 10.5V21h6v-6h6v6h6V10.5L12 3z"/></svg>Home</a>
    <a class="nl" href="#features" data-sec="features"><svg viewBox="0 0 24 24" fill="currentColor"><path d="m12 2 2.9 6.3 6.9.7-5.2 4.6 1.5 6.8L12 16.9 5.9 20.4l1.5-6.8L2.2 9l6.9-.7L12 2z"/></svg>Features</a>
    <a class="nl" href="#how" data-sec="how"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M12 2a10 10 0 1 0 0 20 10 10 0 0 0 0-20zm-2 14.5v-9l7 4.5-7 4.5z"/></svg>How It Works</a>
    <a class="nl" href="#faq" data-sec="faq"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M12 2a10 10 0 1 0 0 20 10 10 0 0 0 0-20zm1 16h-2v-2h2v2zm1.8-7.7-.9.9c-.7.7-.9 1.2-.9 2.3h-2v-.5c0-1 .4-1.9 1.1-2.6l1.2-1.3c.4-.3.6-.8.6-1.3 0-1.1-.9-2-2-2s-2 .9-2 2H8c0-2.2 1.8-4 4-4s4 1.8 4 4c0 .9-.4 1.7-1.2 2.5z"/></svg>FAQ</a>
    <a class="nl" href="#contact" data-sec="contact"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M3 5h18a1 1 0 0 1 1 1v.5l-10 6.3L2 6.5V6a1 1 0 0 1 1-1zm19 3.8V18a1 1 0 0 1-1 1H3a1 1 0 0 1-1-1V8.8l10 6.2 10-6.2z"/></svg>Contact</a>
  </div>
  <div class="acts">
    <button class="nbtn solid" id="tabSend" role="tab" aria-selected="true" onclick="setTab('send')"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M19.4 10.1A7.5 7.5 0 0 0 5 8.5 5.5 5.5 0 0 0 6 19.5h12.5a4.5 4.5 0 0 0 .9-9.4zM13 14v3h-2v-3H8l4-4.5 4 4.5h-3z"/></svg>Send a File</button>
    <button class="nbtn out" id="tabGet" role="tab" aria-selected="false" onclick="setTab('get')"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round"><path d="M12 4v11m0 0-4.5-4.5M12 15l4.5-4.5M5 20h14"/></svg>Receive</button>
    <button class="theme" id="themeBtn" aria-label="Toggle dark mode" onclick="toggleTheme()">
      <svg class="sun" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/></svg>
      <svg class="moon" viewBox="0 0 24 24" fill="currentColor"><path d="M21 13.5A9 9 0 0 1 10.5 3a9 9 0 1 0 10.5 10.5z"/></svg>
    </button>
  </div>
</nav>

<main class="stage intro" id="stage">
  <section class="hero">
    <div class="badge-top"><span class="ic"><svg viewBox="0 0 24 24" fill="#fff"><path d="M13 3 5 13h6l-1 8 8-10h-6l1-8z"/></svg></span>Fast &bull; Secure &bull; Reliable</div>
    <h1 id="h1"></h1>
    <p id="sub"></p>
    <div class="feats">
      <div class="feat"><div class="fi"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M13 3 5 13h6l-1 8 8-10h-6l1-8z"/></svg></div><div><b>Ultra Fast</b><small>Blazing fast uploads</small></div></div>
      <div class="feat"><div class="fi"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M12 2 4 5.5v6c0 5 3.4 9.2 8 10.5 4.6-1.3 8-5.5 8-10.5v-6L12 2z"/><path d="m8.5 12 2.5 2.5 4.5-5" fill="none" stroke="#fff" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"/></svg></div><div><b>100% Secure</b><small>Your files are safe</small></div></div>
      <div class="feat"><div class="fi"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.6" stroke-linecap="round"><path d="M12 12c-1.6-2.6-3.2-4-5-4a4 4 0 1 0 0 8c1.8 0 3.4-1.400 5-4zm0 0c1.600 2.600 3.200 4 5 4a4 4 0 1 0 0-8c-1.800 0-3.400 1.400-5 4z"/></svg></div><div><b>No Account</b><small>Just upload &amp; share</small></div></div>
    </div>
  </section>

  <section class="panel">
    <!-- SEND -->
    <div class="view" id="vSend">
      <div class="pw" id="pwRow" hidden><input class="field" type="password" id="pw" placeholder="Upload password" autocomplete="current-password"></div>

      <div class="view" id="sIdle" style="animation:none">
        <label class="drop" id="drop">
          <input class="sr" type="file" id="file" multiple>
          <div class="cloud"><svg viewBox="0 0 132 104" fill="none"><defs><linearGradient id="cg" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#6A55FF"/><stop offset="1" stop-color="#3D2BF5"/></linearGradient></defs><path d="M104 46a30 30 0 0 0-57-9 26 26 0 0 0-7 51h62a21 21 0 0 0 2-42z" fill="url(#cg)"/><path d="M72 76V46m0 0-13 13m13-13 13 13" stroke="#fff" stroke-width="9" stroke-linecap="round" stroke-linejoin="round"/></svg></div>
          <b>Drop your files here</b>
          <span class="or">or <u>browse from your device</u></span>
          <span class="btn primary choose"><svg viewBox="0 0 24 24" fill="#fff"><path d="M3 6a2 2 0 0 1 2-2h4.2l2 2.2H19a2 2 0 0 1 2 2V8H7.400a2 2 0 0 0-1.900 1.400L3 17V6zm2.200 14 2.600-8.200a1 1 0 0 1 .950-.700H22l-2.600 8.200a2 2 0 0 1-1.900 1.400L5.200 20z"/></svg>Choose Files</span>
          <span class="supports">Supports: PDF, JPG, PNG, MP4, ZIP and more</span>
          <span class="secure"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M17 9V7a5 5 0 0 0-10 0v2a2 2 0 0 0-2 2v8a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2v-8a2 2 0 0 0-2-2zM9 7a3 3 0 0 1 6 0v2H9V7z"/></svg>Your files are private and secure</span>
        </label>
      </div>

      <div class="view pad" id="sQueue" hidden>
        <div class="qrows" id="qrows"></div>
        <div class="track"><div class="fill" id="fill"></div></div>
        <div class="stats"><span><strong id="pct">0%</strong> uploaded</span><span id="speed"></span><span id="eta"></span></div>
        <div class="row"><button class="btn ghost" onclick="cancelUpload()">Cancel</button></div>
      </div>

      <div class="view pad" id="sDone" hidden>
        <span class="badge"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="3" stroke-linecap="round" stroke-linejoin="round"><path d="m5 12 5 5 9-10"/></svg><span id="doneText">Upload complete</span></span>
        <div class="sz" id="doneSum" style="margin-top:10px"></div>
        <div class="share">
          <div class="qr" id="qr"></div>
          <div>
            <div class="label">Share link</div>
            <a class="linkbox" id="link" href="#" target="_blank" rel="noopener"></a>
            <div class="digits" id="digits"></div>
          </div>
        </div>
        <div class="warn" id="warn" hidden>This link opens only on this PC or Wi-Fi. Start the public link (see the steps in chat) to share it with any phone.</div>
        <div class="row">
          <button class="btn primary" id="copyBtn" onclick="copyLink()">Copy link</button>
          <a class="btn wa" id="wa" target="_blank" rel="noopener">WhatsApp</a>
          <button class="btn ghost" id="shareBtn" onclick="nativeShare()" hidden>Share...</button>
          <button class="btn ghost" onclick="resetSend()">Send more</button>
        </div>
      </div>
      <div class="err" id="upErr" hidden></div>
    </div>

    <!-- RECEIVE -->
    <div class="view pad" id="vGet" hidden>
      <div class="label" style="margin-top:30px">Enter the 6-digit code</div>
      <input class="field codein" type="text" id="codeIn" maxlength="6" inputmode="numeric" placeholder="000000" autocomplete="off">
      <div class="row"><button class="btn primary" style="width:100%" onclick="getFile()">Find my files</button></div>
      <div class="err" id="dlErr" hidden></div>
    </div>

    <!-- TRANSFER VIEW (opened from a link or code) -->
    <div class="view pad" id="vView" hidden>
      <div class="vlist" id="vlist"></div>
      <div class="sz" id="vsum" style="margin:8px 0 0"></div>
      <div class="row" id="vacts"></div>
      <div class="err" id="vErr" hidden></div>
    </div>
  </section>
</main>

<section class="mine" id="mine" hidden>
  <h2>Your transfers <button class="btn ghost" style="padding:8px 14px;font-size:13px" onclick="loadList()">Refresh</button></h2>
  <div class="cards" id="cards"></div>
  <h2 style="margin-top:34px">Feedback <button class="btn ghost" style="padding:8px 14px;font-size:13px" onclick="loadFeedback()">Refresh</button></h2>
  <div class="fblist" id="fbList"></div>
  <details>
    <summary>Public link settings</summary>
    <input class="field" type="text" id="pub" placeholder="https://your-public-address.com (optional)">
    <div style="margin-top:8px">Only needed if the public link does not start by itself.</div>
  </details>
</section>

<section class="block" id="how">
  <h2 class="sec">How It Works</h2>
  <div class="steps">
    <div class="step"><div class="ci"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M17.500 19a4.500 4.500 0 0 0 .6-8.960A6.500 6.500 0 0 0 5.500 8.600 5 5 0 0 0 6.500 19"/><path d="M12 12v8m0-8-3 3m3-3 3 3"/></svg></div><div><b>1. Upload</b><span>Drag &amp; drop your files</span></div></div>
    <svg class="arrow" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M4 12h16m-6-6 6 6-6 6"/></svg>
    <div class="step"><div class="ci"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M10 14a4.500 4.500 0 0 0 6.400 0l3-3a4.500 4.500 0 0 0-6.400-6.400l-1 1"/><path d="M14 10a4.500 4.500 0 0 0-6.400 0l-3 3a4.500 4.500 0 0 0 6.400 6.400l1-1"/></svg></div><div><b>2. Share</b><span>Get a shareable link</span></div></div>
    <svg class="arrow" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M4 12h16m-6-6 6 6-6 6"/></svg>
    <div class="step"><div class="ci"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 4v11m0 0-4-4m4 4 4-4M5 20h14"/></svg></div><div><b>3. Download</b><span>Done! Fast &amp; easy</span></div></div>
  </div>
</section>

<section class="block" id="features">
  <h2 class="sec">Features</h2>
  <div class="cards4">
    <div class="fcard"><div class="fi"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M13 3 5 13h6l-1 8 8-10h-6l1-8z"/></svg></div><h3>Full-speed uploads</h3><p>Files stream straight to the owner's computer, with live speed and time-left.</p></div>
    <div class="fcard"><div class="fi"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="3" width="7" height="7" rx="1"/><rect x="14" y="3" width="7" height="7" rx="1"/><rect x="3" y="14" width="7" height="7" rx="1"/><path d="M14 14h3v3h-3zM20 14v.01M14 20h.01M20 20h.01M17 20v-3"/></svg></div><h3>Many files, one link</h3><p>Pick as many files as you like. Share one link, a QR code or a 6-digit code.</p></div>
    <div class="fcard"><div class="fi"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="7" y="2" width="10" height="20" rx="2"/><path d="M11 18h2"/></svg></div><h3>Works on any phone</h3><p>Receivers just open the link. No app and no account needed.</p></div>
    <div class="fcard"><div class="fi"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/></svg></div><h3>Auto-clean</h3><p>Files are removed automatically after the expiry time, so nothing lingers.</p></div>
  </div>
</section>

<section class="block" id="faq">
  <h2 class="sec">FAQ</h2>
  <div class="faq">
    <details><summary>Do I need an account?</summary><p>No. Upload, share the link and the other person downloads. Nobody signs up.</p></details>
    <details><summary>How big can my files be?</summary><p>The app sets no size limit. It depends on free disk space on the owner's computer and your connection.</p></details>
    <details><summary>How long do files stay available?</summary><p>Until the expiry time set by the owner (7 days by default), then they are deleted automatically.</p></details>
    <details><summary>I have a 6-digit code. What now?</summary><p>Tap Receive at the top, enter the code and your files will appear, ready to download.</p></details>
  </div>
</section>

<section class="block" id="contact" style="padding-bottom:20px">
  <h2 class="sec">Contact</h2>
  <div class="cgrid">
    <div class="cbox founder">
      <div class="avatar">AM</div>
      <h3>Amar Mishra</h3>
      <p class="role">Owner &amp; Founder, SPEED APP</p>
      <div class="num">+91 63955 65463</div>
      <a class="btn wa" href="https://wa.me/916395565463?text=Hi%20Amar%2C%20I%20am%20contacting%20you%20from%20SPEED%20APP" target="_blank" rel="noopener"><svg width="20" height="20" viewBox="0 0 24 24" fill="currentColor"><path d="M12 2a10 10 0 0 0-8.600 15.100L2 22l5-1.300A10 10 0 1 0 12 2zm5.200 14.200c-.2.600-1.300 1.200-1.800 1.200-.5.100-1 .2-3.300-.7-2.800-1.100-4.600-4-4.700-4.200-.1-.2-1.100-1.500-1.100-2.800s.7-2 1-2.300c.2-.3.500-.3.700-.3h.5c.2 0 .4 0 .6.500.2.600.8 2 .9 2.200.1.100.1.300 0 .500-.1.200-.2.300-.3.500-.2.200-.3.300-.5.500-.1.200-.3.300-.1.600.2.300.8 1.300 1.700 2.100 1.100 1 2.100 1.300 2.400 1.500.3.100.5.100.6-.1.200-.2.700-.8.900-1.100.2-.3.400-.2.600-.1.200.1 1.500.7 1.800.9.300.1.400.2.500.3.100.2.100.700-.1 1.300z"/></svg>Chat on WhatsApp</a>
    </div>
    <div class="cbox">
      <h3>Send feedback</h3>
      <p class="sub">Tell us what you like or what we should improve.</p>
      <div class="stars" id="stars" role="radiogroup" aria-label="Rating">
        <button class="star" type="button" aria-label="1 star" onclick="setRating(1)">&#9733;</button>
        <button class="star" type="button" aria-label="2 stars" onclick="setRating(2)">&#9733;</button>
        <button class="star" type="button" aria-label="3 stars" onclick="setRating(3)">&#9733;</button>
        <button class="star" type="button" aria-label="4 stars" onclick="setRating(4)">&#9733;</button>
        <button class="star" type="button" aria-label="5 stars" onclick="setRating(5)">&#9733;</button>
      </div>
      <input class="field" type="text" id="fbName" maxlength="60" placeholder="Your name (optional)" autocomplete="name">
      <textarea class="field" id="fbMsg" maxlength="1000" placeholder="Write your feedback here..."></textarea>
      <input class="hp" type="text" id="fbHp" tabindex="-1" autocomplete="off" aria-hidden="true">
      <div class="row"><button class="btn primary" id="fbBtn" onclick="sendFeedback()">Send feedback</button></div>
      <div class="fbstat" id="fbStat" hidden></div>
    </div>
  </div>
</section>

<footer>
  <div id="foot"></div>
  <div class="credit">&copy; 2026 SPEED APP &middot; Founded by Amar Mishra &middot; Please don&rsquo;t upload illegal content.</div>
</footer>

<script>
const $ = (id) => document.getElementById(id);
let cfg = { password:false, expire_hours:0, owner:false, public_url:"", base_url:"" };
let curTab = "send", xhr = null, cancelled = false;

const esc = (s) => String(s).replace(/[&<>"]/g, c => ({ "&":"&amp;", "<":"&lt;", ">":"&gt;", '"':"&quot;" }[c]));
function fmt(b) {
  if (b < 1024) return b + " B";
  if (b < 1048576) return (b/1024).toFixed(1) + " KB";
  if (b < 1073741824) return (b/1048576).toFixed(1) + " MB";
  return (b/1073741824).toFixed(2) + " GB";
}
function fmtTime(s) {
  if (!isFinite(s) || s < 0) return "";
  if (s < 60) return Math.ceil(s) + "s left";
  if (s < 3600) return Math.ceil(s/60) + " min left";
  return (s/3600).toFixed(1) + " h left";
}
function ago(ts) {
  const s = Date.now()/1000 - ts;
  if (s < 60) return "just now";
  if (s < 3600) return Math.floor(s/60) + " min ago";
  if (s < 86400) return Math.floor(s/3600) + " h ago";
  return Math.floor(s/86400) + " d ago";
}
/* Share links: manual override > configured public URL > URL the server saw on this request > current page address */
function baseUrl() {
  const v = ($("pub").value || "").trim().replace(/[/]+$/, "");
  return v || cfg.public_url || cfg.base_url || location.origin;
}
function showErr(id, msg) { const e = $(id); e.textContent = msg; e.hidden = false; }
function hideErr(id) { $(id).hidden = true; }
const FILE_ICO = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><path d="M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8l-5-5zM14 3v5h5"/></svg>';
const SWOOSH = '<svg class="sw" viewBox="0 0 240 20" preserveAspectRatio="none" fill="none"><path d="M3 15C60 4 150 2 237 11" stroke="currentColor" style="color:var(--accent-2)" stroke-width="5" stroke-linecap="round"/></svg>';

/* theme */
function toggleTheme() {
  const next = document.documentElement.getAttribute("data-theme") === "dark" ? "light" : "dark";
  document.documentElement.setAttribute("data-theme", next);
  try { localStorage.setItem("speedapp_theme", next); } catch (e) {}
}

/* ripple on every button */
document.addEventListener("click", (e) => {
  const b = e.target.closest(".btn, .nbtn");
  if (!b) return;
  const r = b.getBoundingClientRect(), d = Math.max(r.width, r.height);
  const s = document.createElement("span");
  s.className = "rip";
  s.style.cssText = "width:" + d + "px;height:" + d + "px;left:" + (e.clientX - r.left - d/2) + "px;top:" + (e.clientY - r.top - d/2) + "px";
  b.appendChild(s);
  setTimeout(() => s.remove(), 650);
});

/* nav: scroll-spy + home */
function goHome(e) { if (e) e.preventDefault(); window.scrollTo({ top:0, behavior:"smooth" }); }
const SECS = ["features", "how", "faq", "contact"];
function spy() {
  let cur = "top";
  const y = window.scrollY + 160;
  SECS.forEach(id => { const el = $(id); if (el && el.offsetTop <= y) cur = id; });
  if (window.innerHeight + window.scrollY >= document.documentElement.scrollHeight - 12) cur = "contact";
  document.querySelectorAll(".nl").forEach(a => a.classList.toggle("on", a.dataset.sec === cur));
}
window.addEventListener("scroll", spy, { passive:true });

/* hero text + tabs */
function setHero(mode) {
  const H = {
    send:    ['Send big files.<br><span class="g">Share one link.' + SWOOSH + '</span>', "Upload files of any size at full speed. Share a link or QR code and anyone can download on any phone, no account needed."],
    visitor: ['Send your files<br><span class="g">right here.' + SWOOSH + '</span>', "Drop your files and they\u2019ll land straight on the owner\u2019s computer. No sign-up, no waiting."],
    get:     ['Got a code?<br><span class="g">Get your files.' + SWOOSH + '</span>', "Enter the 6-digit code you received and your download is ready in a second."],
    view:    ['Your files<br><span class="g">are ready.' + SWOOSH + '</span>', "Tap download to save them to your device."]
  };
  $("h1").innerHTML = H[mode][0];
  $("sub").textContent = H[mode][1];
}
function setTab(t) {
  curTab = t;
  document.body.setAttribute("data-mode", t);
  $("vSend").hidden = t !== "send";
  $("vGet").hidden = t !== "get";
  $("vView").hidden = t !== "view";
  $("tabSend").setAttribute("aria-selected", t === "send" || t === "view");
  $("tabGet").setAttribute("aria-selected", t === "get");
  setHero(t === "send" ? (cfg.owner ? "send" : "visitor") : t);
  if (t === "get") $("codeIn").focus();
}
function setState(s) { $("sIdle").hidden = s !== "idle"; $("sQueue").hidden = s !== "queue"; $("sDone").hidden = s !== "done"; }
function resetSend() { $("file").value = ""; hideErr("upErr"); setState("idle"); }

/* init */
async function init() {
  try { $("pub").value = localStorage.getItem("speedapp_pub") || ""; $("pw").value = localStorage.getItem("speedapp_pw") || ""; } catch (e) {}
  $("pub").addEventListener("input", () => { try { localStorage.setItem("speedapp_pub", $("pub").value.trim()); } catch (e) {} });
  $("pw").addEventListener("input", () => { try { localStorage.setItem("speedapp_pw", $("pw").value); } catch (e) {} });
  try { cfg = await (await fetch("/config")).json(); } catch (e) {}
  $("pwRow").hidden = !cfg.password;
  $("foot").textContent = cfg.expire_hours > 0
    ? "Files are deleted automatically after " + (cfg.expire_hours >= 48 ? Math.round(cfg.expire_hours/24) + " days" : cfg.expire_hours + " hours") + "."
    : "Files stay available until they are removed from the server.";
  const m = location.pathname.match(/^[/]t[/](\d{6})$/);
  if (m) { setTab("view"); loadView(m[1]); } else { setTab("send"); }
  if (cfg.owner) { $("mine").hidden = false; loadList(); setInterval(loadList, 10000); }
  setTimeout(() => $("stage").classList.remove("intro"), 1200);
  spy();
}

/* upload (many files, one transfer) */
const drop = $("drop");
["dragenter","dragover"].forEach(ev => drop.addEventListener(ev, e => { e.preventDefault(); drop.classList.add("over"); }));
["dragleave","drop"].forEach(ev => drop.addEventListener(ev, e => { e.preventDefault(); drop.classList.remove("over"); }));
drop.addEventListener("drop", e => { if (e.dataTransfer.files.length) startUpload(e.dataTransfer.files); });
$("file").addEventListener("change", e => { if (e.target.files.length) startUpload(e.target.files); });

async function startUpload(list) {
  const arr = Array.from(list);
  hideErr("upErr");
  const headers = {};
  if (cfg.password) {
    const pw = $("pw").value;
    if (!pw) { showErr("upErr", "Enter the upload password first."); $("file").value = ""; return; }
    headers["X-Password"] = pw;
  }
  if (cfg.max_mb && !cfg.owner) {
    const big = arr.find(f => f.size > cfg.max_mb * 1048576);
    if (big) { showErr("upErr", big.name + " is larger than the " + cfg.max_mb + " MB limit."); $("file").value = ""; return; }
  }
  let code;
  try {
    const r = await fetch("/transfer", { method:"POST", headers });
    if (r.status === 401) { showErr("upErr", "Wrong upload password."); $("file").value = ""; return; }
    code = (await r.json()).code;
  } catch (e) { showErr("upErr", "Cannot reach the server."); return; }

  $("qrows").innerHTML = arr.map((f, i) =>
    '<div class="qrow"><div class="fileico">' + FILE_ICO + '</div><div style="min-width:0"><div class="nm">' + esc(f.name) +
    '</div><div class="sz">' + fmt(f.size) + '</div><div class="mini"><div id="m' + i + '"></div></div></div><div class="st" id="s' + i + '">Waiting</div></div>').join("");
  $("fill").style.width = "0%"; $("pct").textContent = "0%"; $("speed").textContent = ""; $("eta").textContent = "";
  setState("queue");

  cancelled = false;
  const total = arr.reduce((a, f) => a + f.size, 0), start = Date.now();
  let doneBytes = 0, okCount = 0;
  for (let i = 0; i < arr.length && !cancelled; i++) {
    const f = arr[i];
    $("s" + i).textContent = "Uploading";
    const res = await new Promise((resolve) => {
      xhr = new XMLHttpRequest();
      xhr.open("POST", "/upload?t=" + code + "&name=" + encodeURIComponent(f.name));
      if (headers["X-Password"]) xhr.setRequestHeader("X-Password", headers["X-Password"]);
      xhr.upload.onprogress = (e) => {
        if (!e.lengthComputable) return;
        const loaded = doneBytes + e.loaded, secs = (Date.now() - start) / 1000 || 0.001, rate = loaded / secs;
        $("m" + i).style.width = (e.loaded / e.total * 100).toFixed(1) + "%";
        $("fill").style.width = (loaded / total * 100).toFixed(1) + "%";
        $("pct").textContent = Math.floor(loaded / total * 100) + "%";
        $("speed").textContent = fmt(rate) + "/s";
        $("eta").textContent = fmtTime((total - loaded) / rate);
      };
      xhr.onload = () => {
        if (xhr.status === 200) resolve({ ok:true });
        else { let m = "Upload failed."; try { m = JSON.parse(xhr.responseText).detail || m; } catch (e) {} resolve({ ok:false, msg:m }); }
      };
      xhr.onerror = () => resolve({ ok:false, msg:"Connection lost. Make sure the server is running and try again." });
      xhr.onabort = () => resolve({ ok:false, aborted:true });
      xhr.send(f);
    });
    if (res.ok) { okCount++; doneBytes += f.size; $("m" + i).style.width = "100%"; $("s" + i).textContent = "Done"; $("s" + i).className = "st ok"; }
    else { if (!res.aborted) showErr("upErr", res.msg); cancelled = true; $("s" + i).textContent = "Failed"; }
  }
  $("file").value = "";
  if (okCount === 0) { setState("idle"); if (cfg.owner) loadList(); return; }
  if (cancelled) { hideErr("upErr"); }
  try { cfg = await (await fetch("/config")).json(); } catch (e) {}
  showDone(code, okCount, doneBytes);
}
function cancelUpload() { cancelled = true; if (xhr) xhr.abort(); }

function showDone(code, count, bytes) {
  const url = baseUrl() + "/t/" + code;
  $("doneText").textContent = cfg.owner ? "Upload complete" : "Sent! The owner has your files";
  $("doneSum").textContent = count + (count === 1 ? " file" : " files") + " | " + fmt(bytes);
  $("link").textContent = url; $("link").href = url;
  $("digits").innerHTML = code.split("").map((c, i) => '<span style="animation-delay:' + (i * 60) + 'ms">' + c + '</span>').join("");
  $("wa").href = "https://wa.me/?text=" + encodeURIComponent("Download my files: " + url);
  $("shareBtn").hidden = !navigator.share;
  $("warn").hidden = !/^https?:[/][/](localhost|127[.]|10[.]|192[.]168[.])/.test(url);
  $("qr").innerHTML = "";
  if (typeof QRCode !== "undefined") {
    new QRCode($("qr"), { text:url, width:160, height:160, colorDark:"#0F1222", colorLight:"#ffffff", correctLevel:QRCode.CorrectLevel.M });
    $("qr").hidden = false;
  } else { $("qr").hidden = true; }
  setState("done");
  if (cfg.owner) loadList();
}
function nativeShare() { navigator.share({ title:"SPEED APP", text:"Download my files", url:$("link").textContent }).catch(() => {}); }
async function copyText(t) {
  try { await navigator.clipboard.writeText(t); }
  catch (e) { const a = document.createElement("textarea"); a.value = t; document.body.appendChild(a); a.select(); document.execCommand("copy"); a.remove(); }
}
async function copyLink() {
  await copyText($("link").textContent);
  $("copyBtn").textContent = "Copied"; setTimeout(() => { $("copyBtn").textContent = "Copy link"; }, 1600);
}

/* receive */
$("codeIn").addEventListener("input", e => { e.target.value = e.target.value.replace(/\D/g, ""); });
$("codeIn").addEventListener("keydown", e => { if (e.key === "Enter") getFile(); });
async function getFile() {
  hideErr("dlErr");
  const code = $("codeIn").value.trim();
  if (!/^\d{6}$/.test(code)) { showErr("dlErr", "Enter all 6 digits of the code."); return; }
  const ok = await loadView(code, "dlErr");
  if (ok) setTab("view");
}

/* transfer view */
async function loadView(code, errId) {
  try {
    const r = await fetch("/info/" + code);
    const d = await r.json();
    if (!r.ok) { showErr(errId || "vErr", d.error); return false; }
    $("vlist").innerHTML = d.files.map((f, i) =>
      '<div class="vfile"><div class="fileico">' + FILE_ICO + '</div><div style="min-width:0"><div class="nm">' + esc(f.name) + '</div><div class="sz">' + fmt(f.size) +
      '</div></div><a class="btn ' + (d.files.length === 1 ? "primary" : "ghost") + '" href="/d/' + code + '/' + i + '">Download</a></div>').join("");
    $("vsum").textContent = d.files.length + (d.files.length === 1 ? " file" : " files") + " | " + fmt(d.total);
    $("vacts").innerHTML = (d.files.length > 1 ? '<a class="btn primary" href="/z/' + code + '">Download all (ZIP)</a>' : "") +
      '<a class="btn ghost" href="/" >Send files back</a>';
    hideErr("vErr");
    if (errId) setTab("view");
    return true;
  } catch (e) { showErr(errId || "vErr", "Cannot reach the server. Check your connection."); return false; }
}

/* owner list */
async function loadList() {
  if (cfg.owner) loadFeedback();
  try {
    const r = await fetch("/api/transfers");
    if (!r.ok) return;
    const items = await r.json();
    $("cards").innerHTML = items.length ? items.map((t, i) =>
      '<div class="tcard" style="animation-delay:' + (i * 40) + 'ms"><div class="nm">' + esc(t.names.join(", ")) + (t.count > 2 ? " +" + (t.count - 2) : "") +
      (t.from === "visitor" ? '<span class="tag">Received</span>' : "") + '</div><div class="meta">' + t.count + (t.count === 1 ? " file" : " files") + " | " + fmt(t.total) + " | " + ago(t.created) +
      " | code " + t.code + '</div><div class="acts"><button class="btn primary" onclick="copyText(baseUrl()+\'/t/' + t.code + '\');this.textContent=\'Copied\'">Copy link</button>' +
      '<a class="btn ghost" href="/t/' + t.code + '" target="_blank">Open</a><button class="btn danger" onclick="delT(\'' + t.code + '\')">Delete</button></div></div>').join("")
      : '<div class="empty">Nothing here yet. Files you send, and files others send to you, will show up here.</div>';
  } catch (e) {}
}
async function delT(code) {
  if (!confirm("Delete these files? The link will stop working.")) return;
  await fetch("/api/transfers/" + code, { method:"DELETE" });
  loadList();
}

/* feedback */
let fbRating = 0;
function setRating(n) {
  fbRating = (fbRating === n) ? 0 : n;
  document.querySelectorAll(".star").forEach((b, i) => b.classList.toggle("on", i < fbRating));
}
function fbStatus(msg, bad) { const e = $("fbStat"); e.textContent = msg; e.className = "fbstat " + (bad ? "bad" : "ok"); e.hidden = false; }
async function sendFeedback() {
  const msg = $("fbMsg").value.trim();
  if (msg.length < 3) { fbStatus("Please write your feedback first.", true); return; }
  const btn = $("fbBtn"); btn.disabled = true;
  try {
    const r = await fetch("/feedback", { method:"POST", headers:{ "Content-Type":"application/json" },
      body: JSON.stringify({ name:$("fbName").value.trim(), message:msg, rating:fbRating, website:$("fbHp").value }) });
    if (r.ok) { $("fbMsg").value = ""; setRating(0); fbRating = 0; fbStatus("Thank you! Your feedback was sent.", false); }
    else { let d = {}; try { d = await r.json(); } catch (e) {} fbStatus(d.detail || "Could not send. Please try again.", true); }
  } catch (e) { fbStatus("Cannot reach the server. Please try again.", true); }
  btn.disabled = false;
}
async function loadFeedback() {
  try {
    const r = await fetch("/api/feedback");
    if (!r.ok) return;
    const items = await r.json();
    $("fbList").innerHTML = items.length ? items.map(f =>
      '<div class="fb"><div class="top"><span class="who">' + esc(f.name || "Anonymous") + (f.rating ? ' <span class="stx">' + "\u2605".repeat(f.rating) + "</span>" : "") +
      '</span><span class="t">' + ago(f.time) + '</span></div><p>' + esc(f.message) + '</p><button class="btn danger" onclick="delFb(\'' + f.id + '\')">Delete</button></div>').join("")
      : '<div class="empty">No feedback yet.</div>';
  } catch (e) {}
}
async function delFb(id) {
  if (!confirm("Delete this feedback?")) return;
  await fetch("/api/feedback/" + id, { method:"DELETE" });
  loadFeedback();
}

init();
</script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def home():
    return PAGE


@app.get("/t/{code}", response_class=HTMLResponse)
async def transfer_page(code: str):
    return PAGE


def lan_ip() -> str:
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 80))
        return s.getsockname()[0]
    except Exception:
        return "127.0.0.1"
    finally:
        s.close()


if __name__ == "__main__":
    print("\nSPEED APP is running")
    if ON_RENDER:
        print(f"  Render: listening on 0.0.0.0:{PORT}   Public URL: {PUBLIC['url'] or '(from request)'}")
    else:
        print(f"  This PC:   http://localhost:{PORT}   (open this one yourself)")
        print(f"  Wi-Fi:     http://{lan_ip()}:{PORT}")
    print(f"  Password:  {'ON' if PASSWORD else 'OFF'}   |   Auto-delete: {'after ' + str(EXPIRE_HOURS) + ' h' if EXPIRE_HOURS > 0 else 'never'}")
    print(f"  Upload dir: {UPLOAD_DIR}\n")
    # proxy_headers + forwarded_allow_ips: Render's proxy sends the real scheme (https) and client IP in X-Forwarded-* headers
    uvicorn.run(app, host="0.0.0.0", port=PORT, proxy_headers=True, forwarded_allow_ips="*")