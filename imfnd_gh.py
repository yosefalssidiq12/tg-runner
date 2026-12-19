#!/usr/bin/env python3
"""IMFND Drive -> Telegram uploader (federated auth, ledger resume)."""
import argparse, asyncio, json, os, re, sqlite3, sys, time, tempfile
from telethon import TelegramClient, errors
from telethon.sessions import StringSession

GAP = 240
MAXPART = 1_900_000_000

def _base_name(n):
    s = re.sub(r"\.(mp4|mkv|mov|webm)$", "", n, flags=re.I).replace("_", " ")
    s = re.sub(r"\s+", " ", s)
    s = re.split(r"\s*-?\s*20\d\d[ /\-]\d\d[ /\-]\d\d", s)[0]
    return re.sub(r"\s*-+\s*$", "", s).strip(" -")

def build_caption(family, name, folder_path=""):
    s = _base_name(name)
    mm = re.match(r"^(.*?)\s*\((.*?)\)\s*(.*)$", s)
    if mm:
        diploma, course, tail = mm.group(1), mm.group(2), mm.group(3)
    else:
        diploma, course, tail = s, "", ""
    diploma = re.sub(r"^\d+\s*[-.]\s*", "", diploma).strip()
    if not course:
        mm2 = re.search(r"^(.*?\b(?:January|February|March|April|May|June|July|August|September|October|November|December|20\d\d)\b)\s+(.+)$", diploma, re.I)
        if mm2 and re.search(r"online|offline|full stack|f\.s", mm2.group(1), re.I):
            diploma, course = mm2.group(1).strip(), mm2.group(2).strip()
    ids = re.findall(r"\bS(\d{1,2})\b", tail or s)
    sid = "S" + ids[-1] if ids else ""
    sess = re.findall(r"Session\s*(\d+)", s, re.I)
    if not course:
        if sess:
            course = "Session " + sess[-1]
        elif tail:
            course = tail
    if sid and course and re.search(r"\b" + sid + r"\b", course):
        sid = ""
    line2 = " ".join(x for x in (course, sid) if x).strip()
    if not line2 and folder_path:
        segs = [x for x in folder_path.strip("/").split("/") if x]
        if segs:
            c = re.sub(r"^\d+\s*[-.]\s*", "", segs[-1]).strip()
            c = re.sub(r"\s*\|\|.*$", "", c).strip()
            if c and not re.search(r"recording|material", c, re.I):
                line2 = c
    return (diploma + "\n" + line2) if line2 else ""

def drive_service():
    from google.oauth2 import service_account
    import googleapiclient.discovery as gd
    info = os.environ.get("GDRIVE_SA_JSON")
    if info:
        creds = service_account.Credentials.from_service_account_info(
            json.loads(info), scopes=["https://www.googleapis.com/auth/drive.readonly"])
    else:
        import google.auth
        creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/drive.readonly"])
    return gd.build("drive", "v3", credentials=creds, cache_discovery=False)

def download(svc, file_id, dest, size):
    from googleapiclient.http import MediaIoBaseDownload
    req = svc.files().get_media(fileId=file_id, supportsAllDrives=True)
    with open(dest, "wb") as fh:
        dl = MediaIoBaseDownload(fh, req, chunksize=16 * 1024 * 1024)
        done = False
        while not done:
            _, done = dl.next_chunk()
    got = os.path.getsize(dest)
    if size and got < size * 0.99:
        raise RuntimeError(f"short download {got}/{size}")
    return got

async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--manifest", required=True)
    ap.add_argument("--session", required=True)
    ap.add_argument("--workdir", default=".state")
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--start", type=int, default=0)
    a = ap.parse_args()
    os.makedirs(a.workdir, exist_ok=True)
    ledger = os.path.join(a.workdir, "imfnd.sqlite3")
    db = sqlite3.connect(ledger, check_same_thread=False)
    db.execute("CREATE TABLE IF NOT EXISTS sent(k TEXT PRIMARY KEY, msg INTEGER, size INTEGER)")
    db.commit()
    rows = json.load(open(a.manifest))
    rows = rows[a.start:]
    svc = drive_service()
    api_id = int(os.environ["TG_API_ID"]); api_hash = os.environ["TG_API_HASH"]
    c = TelegramClient(StringSession(open(a.session).read().strip()), api_id, api_hash)
    await c.connect()
    ent = await c.get_entity(-1006067608416)
    done = 0
    async def guarded(fn, *ar, **kw):
        waits = [300, 600, 1200, 2400]
        for i in range(12):
            try:
                return await fn(*ar, **kw)
            except (errors.FloodWaitError, errors.FloodPremiumWaitError) as e:
                need = max(e.seconds * 1.1, waits[min(i, len(waits) - 1)])
                print(f"FLOODWAIT {e.seconds}s sleeping {need}s (try {i + 1})", flush=True)
                await asyncio.sleep(need)
        raise RuntimeError("flood wait did not clear after 12 tries")
    for r in rows:
        if a.limit and done >= a.limit:
            break
        key = "f:" + r["file_id"]
        if db.execute("SELECT 1 FROM sent WHERE k=?", (key,)).fetchone():
            print(f"SKIP {r['name'][:60]}", flush=True)
            continue
        cap = build_caption(r["family"], r["name"])
        tmp = tempfile.mkdtemp(dir=a.workdir)
        dest = os.path.join(tmp, "v.mp4")
        try:
            size = download(svc, r["file_id"], dest, r["size"])
            print(f"DOWNLOADED {r['name'][:50]} {size}", flush=True)
            m = await guarded(c.send_file, ent, dest, caption=cap, reply_to=int(r["topic"]),
                              supports_streaming=True, part_size_kb=512)
            db.execute("INSERT OR REPLACE INTO sent(k,msg,size) VALUES(?,?,?)", (key, m.id, size))
            db.commit()
            print(f"SENT msg {m.id} topic {r['topic']} {r['name'][:50]}", flush=True)
            done += 1
        except Exception as e:
            print(f"FAIL {r['name'][:60]} {type(e).__name__}: {e}", flush=True)
        finally:
            try:
                os.remove(dest)
                os.rmdir(tmp)
            except Exception:
                pass
        await asyncio.sleep(GAP)
    await c.disconnect()
    print(f"DONE sent={done}", flush=True)

asyncio.run(main())
