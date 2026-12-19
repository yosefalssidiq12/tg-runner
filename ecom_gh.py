"""Upload HLS course videos to a Telegram forum topic, streaming straight to parts.

Designed for GitHub Actions (small disk): each video is downloaded and segmented in a
single ffmpeg pass, so the whole file never sits on disk.
Layout (taken from the user's own edited messages):
  round header : "Round: {n}" + two separator lines, Bold on the first line only
  chapter      : "{ci}- {name}:"        Bold + Blockquote
  video title  : "{ci}.{j}. {name}:"    Bold + Blockquote   (j resets per chapter)
  parts        : "... — جزء k من n" before the colon
Strict order: chapter, then for every video its title and then its video.
"""
import argparse, asyncio, json, os, re, sqlite3, subprocess, sys, tempfile, time
from pathlib import Path

MAXPART = 1_900_000_000
GAP = 4
SEP = "──────────"


def plan(rows):
    rounds = {}
    for r in rows:
        rounds.setdefault(int(r["round"]), {}).setdefault(r["chapter"], []).append(r)
    out = []
    for rnd in sorted(rounds):
        chapters = []
        for chap, vids in rounds[rnd].items():
            vids.sort(key=lambda v: v.get("order", 1 << 30))
            chapters.append((chap, vids))
        out.append((rnd, chapters))
    return out


def valid(rows):
    for r in rows:
        if not re.match(r"^https?://", r.get("url", "")):
            return False
        if not str(r.get("title", "")).strip() or not str(r.get("chapter", "")).strip():
            return False
        if int(r["round"]) < 1 or len(r["title"]) > 900:
            return False
    return True


def round_text(n):
    t = f"Round: {n}"
    return t + f"\n{SEP}\n{SEP}", [("bold", 0, len(t))]


def chapter_text(i, c):
    t = f"{i}- {c}:"
    return t, [("bold", 0, len(t)), ("quote", 0, len(t))]


def item_text(ci, j, title, part=None, nparts=1):
    t = f"{ci}.{j}. {title}"
    if nparts > 1:
        t += f" — جزء {part} من {nparts}"
    t += ":"
    return t, [("bold", 0, len(t)), ("quote", 0, len(t))]


def probe_duration(url):
    out = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration",
                          "-of", "default=nw=1:nk=1", url], capture_output=True, text=True)
    try:
        return float(out.stdout.strip())
    except Exception:
        return 0.0


def stream_parts(url, outdir, est_bytes, target=MAXPART):
    outdir = Path(outdir)
    dur = probe_duration(url)
    if dur <= 0:
        raise RuntimeError("cannot probe duration")
    seg = max(30.0, dur * target / max(est_bytes, 1) * 0.90)
    for _ in range(10):
        for f in outdir.glob("part*.mp4"):
            f.unlink()
        cmd = ["ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
               "-protocol_whitelist", "file,http,https,tcp,tls,crypto",
               "-i", url, "-c", "copy", "-map", "0", "-f", "segment",
               "-segment_time", f"{seg:.3f}", "-reset_timestamps", "1",
               "-segment_format", "mp4", str(outdir / "part%03d.mp4")]
        r = subprocess.run(cmd, capture_output=True, text=True)
        if r.returncode != 0:
            raise RuntimeError("ffmpeg failed: " + (r.stderr or "")[-300:])
        parts = sorted(outdir.glob("part*.mp4"))
        if parts and all(p.stat().st_size <= target for p in parts):
            return parts
        seg *= 0.75
    raise RuntimeError("segmentation did not converge")


async def run(a):
    from telethon import TelegramClient, errors
    from telethon.sessions import StringSession
    from telethon.tl.types import (DocumentAttributeFilename, MessageEntityBold,
                                   MessageEntityBlockquote)

    rows = json.loads(Path(a.manifest).read_text())
    if not valid(rows):
        raise ValueError("invalid manifest")
    tgt = json.loads(Path(a.target).read_text())
    ledger = Path(a.workdir) / "ecom.sqlite3"
    ledger.parent.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="ecom-", dir=a.workdir))

    c = TelegramClient(StringSession(Path(a.session).read_text().strip()),
                       int(os.environ["TG_API_ID"]), os.environ["TG_API_HASH"],
                       request_retries=0, connection_retries=0, flood_sleep_threshold=0)
    db = sqlite3.connect(ledger)
    db.execute("CREATE TABLE IF NOT EXISTS sent(k TEXT PRIMARY KEY, msg INTEGER, size INTEGER)")
    db.commit()

    def done(k):
        return db.execute("SELECT 1 FROM sent WHERE k=?", (k,)).fetchone() is not None

    def record(k, msg, size):
        db.execute("INSERT OR REPLACE INTO sent(k,msg,size) VALUES(?,?,?)", (k, msg, size))
        db.commit()

    def ents(spec, text):
        out = []
        for kind, off, ln in spec or []:
            out.append(MessageEntityBold(off, ln) if kind == "bold"
                       else MessageEntityBlockquote(off, ln))
        return out or None

    await asyncio.wait_for(c.connect(), 60)
    ent = await c.get_entity(tgt["group"])
    if getattr(ent, "title", "") != tgt["group_title"]:
        raise RuntimeError("destination title mismatch")
    topic = int(tgt["topic"])

    async def guarded(fn, *ar, **kw):
        for _ in range(20):
            try:
                return await fn(*ar, **kw)
            except (errors.FloodWaitError, errors.FloodPremiumWaitError) as e:
                print(f"FLOODWAIT {e.seconds}s", flush=True)
                await asyncio.sleep(e.seconds + 5)
        raise RuntimeError("flood wait did not clear")

    async def post(text, spec=None):
        await asyncio.sleep(GAP)
        m = await asyncio.wait_for(
            guarded(c.send_message, ent, text, reply_to=topic, formatting_entities=ents(spec, text)), 600)
        return m.id

    async def post_uniq(text, spec):
        try:
            async for m_ in c.iter_messages(ent, limit=25, reply_to=topic):
                if (m_.message or "").strip() == text.strip():
                    print(f"ALREADY {text[:40]}", flush=True)
                    return m_.id
        except Exception as e:
            print(f"CHECKFAIL {type(e).__name__}", flush=True)
        return await post(text, spec)

    try:
        for rnd, chapters in plan(rows):
            hk = f"round:{rnd}"
            if not done(hk):
                rt, rs = round_text(rnd)
                print(f"ROUND {rnd}", flush=True)
                record(hk, await post_uniq(rt, rs), 0)
            for ci, (chap, vids) in enumerate(chapters, 1):
                j = 0
                ck = f"chap:{rnd}:{chap}"
                if not done(ck):
                    ct, cs = chapter_text(ci, chap)
                    print(f"CHAPTER {ci} {chap}", flush=True)
                    record(ck, await post_uniq(ct, cs), 0)
                for v in vids:
                    j += 1
                    vk = f"vid:{v['order']}:{v['url']}"
                    if v["order"] < a.start_order or done(vk):
                        continue
                    if a.skip_duplicates and done(f"url:{v['url']}"):
                        print(f"SKIPDUP {v['title'][:60]}", flush=True)
                        record(vk, 0, 0)
                        continue
                    if a.limit and a.uploaded >= a.limit:
                        print("LIMIT reached", flush=True)
                        return
                    print(f"START {v['title'][:70]}", flush=True)
                    t0 = time.time()
                    parts = stream_parts(v["url"], work, float(v.get("est_mb", 0)) * 1e6)
                    n = len(parts)
                    print(f"PARTS {n} in {time.time()-t0:.1f}s", flush=True)
                    first = None
                    for i, p in enumerate(parts, 1):
                        vt, vs = item_text(ci, j, v["title"], i, n)
                        await post_uniq(vt, vs)
                        t_up = time.time()
                        with p.open("rb") as fh:
                            m = await asyncio.wait_for(
                                guarded(c.send_file, ent, fh, caption="", reply_to=topic,
                                        attributes=[DocumentAttributeFilename(p.name)],
                                        force_document=True), 10800)
                        size = p.stat().st_size
                        chk = await asyncio.wait_for(c.get_messages(ent, ids=m.id), 60)
                        if not chk or not chk.document or chk.document.size != size:
                            raise RuntimeError("post-send verification mismatch")
                        el = time.time() - t_up
                        print(f"PART {i}/{n} msg {m.id} {size} {el:.1f}s "
                              f"({size/max(el,0.01)/1e6:.2f} MB/s)", flush=True)
                        if first is None:
                            first = m.id
                        p.unlink(missing_ok=True)
                    record(vk, first, 0)
                    record(f"url:{v['url']}", first, 0)
                    a.uploaded += 1
                    print(f"DONE {v['title'][:60]} parts={n} total={time.time()-t0:.1f}s", flush=True)
    finally:
        await asyncio.wait_for(c.disconnect(), 30)
        db.close()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--manifest", required=True)
    p.add_argument("--target", required=True)
    p.add_argument("--session", required=True)
    p.add_argument("--workdir", required=True)
    p.add_argument("--start-order", type=int, default=0)
    p.add_argument("--limit", type=int, default=0)
    p.add_argument("--skip-duplicates", type=int, default=0)
    p.add_argument("--prefetch", type=int, default=4)
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--measure", type=int, default=0, help="download only N videos and print MB/s")
    a = p.parse_args()
    a.uploaded = 0
    a.skip_duplicates = bool(a.skip_duplicates)
    if a.measure:
        import time, subprocess, tempfile
        rows = json.loads(Path(a.manifest).read_text())
        rows = [r for r in rows if r["order"] >= a.start_order][:a.measure]
        out = Path(tempfile.mkdtemp(prefix="meas-"))
        tot = 0; t0 = time.time()
        for r in rows:
            dst = out / "v.mp4"
            t1 = time.time()
            rc = subprocess.run(["ffmpeg","-hide_banner","-loglevel","error","-y",
                 "-protocol_whitelist","file,http,https,tcp,tls,crypto","-i",r["url"],
                 "-c","copy","-bsf:a","aac_adtstoasc",str(dst)], capture_output=True, text=True)
            sz = dst.stat().st_size if dst.exists() else 0
            el = time.time()-t1
            tot += sz
            print(f"MEASURE order={r['order']} {sz} bytes in {el:.1f}s = {sz/max(el,0.01)/1e6:.2f} MB/s", flush=True)
            dst.unlink(missing_ok=True)
            if rc.returncode != 0:
                print("ffmpeg error", rc.stderr[-200:], flush=True)
        el = time.time()-t0
        print(f"MEASURE TOTAL {tot} bytes in {el:.1f}s = {tot/max(el,0.01)/1e6:.2f} MB/s", flush=True)
        raise SystemExit(0)
    if a.dry_run:
        rows = json.loads(Path(a.manifest).read_text())
        assert valid(rows), "invalid manifest"
        import math
        tv = tp = tm = 0
        for rnd, chapters in plan(rows):
            v_all = [v for _, vs in chapters for v in vs]
            parts = sum(max(1, math.ceil(float(v.get("est_mb", 0)) * 1e6 / MAXPART)) for v in v_all)
            msgs = 1 + len(chapters) + len(v_all) + parts
            tv += len(v_all); tp += parts; tm += msgs
            print(f"Round {rnd}: chapters={len(chapters)} videos={len(v_all)} parts~{parts} msgs~{msgs}")
        print(f"TOTAL videos={tv} parts~{tp} msgs~{tm}")
    else:
        asyncio.run(run(a))
