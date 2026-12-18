#!/usr/bin/env python3
"""队列与流水线执行。"""
import json
import os
import re
import subprocess
import sys
import urllib.parse
import random
import string
import time
from datetime import datetime, timedelta, timezone

import core
from core import CFG, db, now

BACKOFF = [60, 300, 1800, 7200, 43200]   # 1m 5m 30m 2h 12h


def new_id():
    return datetime.now().strftime("%Y%m%d-%H%M") + "-" + "".join(
        random.choices(string.ascii_lowercase + string.digits, k=6))


def iso(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


# ---------------------------------------------------------------- 入队 / 查询

def enqueue(url="", text="", force=False):
    url = (url or "").strip()
    text = (text or "").strip()
    # URL 字段不一定真是链接：客户端把整段分享文案塞过来时，回退到文本提取
    if url and not re.match(r'^https?://[^\s]+$', url, re.I):
        text = (text + " " + url).strip() if text else url
        url = ""
    if not url and text:
        m = core.re.search(r'https?://\S+', text)
        if m:
            url = m.group(0).rstrip('，。,;；)）]')
    if not url and not text:
        raise ValueError("缺少 url 或 text")
    if not url and not re.sub(r'(?i)\babout:blank\b', '', text).strip():
        raise ValueError("分享内容没有链接（about:blank），请从帖子本身复制链接后再剪藏")
    key = core.norm_key(url) if url else "text:" + core.hashlib.sha1(text.encode()).hexdigest()[:24]
    c = db()
    row = c.execute("SELECT * FROM clips WHERE url_key=?", (key,)).fetchone()
    if row and not force:
        if row["status"] == "ok":
            return {"status": "exists", "taskId": row["id"], "notePath": row["note_path"],
                    "title": row["title"]}
        if row["status"] == "partial":
            c.execute("UPDATE clips SET status='queued', stage='save', next_run_at=?, refill_count=refill_count+1 WHERE id=?",
                      (iso(datetime.now(timezone.utc)), row["id"]))
            c.commit()
            return {"status": "refill", "taskId": row["id"], "title": row["title"]}
        if row["status"] in ("queued", "running"):
            return {"status": "queued", "taskId": row["id"], "title": row["title"]}
    tid = new_id()
    if row:
        c.execute("DELETE FROM media WHERE clip_id=?", (row["id"],))
        c.execute("DELETE FROM clips WHERE id=?", (row["id"],))
    c.execute("""INSERT INTO clips (id,url,url_key,text_hint,stage,status,attempts,next_run_at,created_at)
                 VALUES (?,?,?,?,'extract','queued',0,?,?)""",
              (tid, url, key, text, iso(datetime.now(timezone.utc)), now()))
    c.commit()
    return {"status": "queued", "taskId": tid}


def task_info(tid):
    c = db()
    row = c.execute("SELECT * FROM clips WHERE id=?", (tid,)).fetchone()
    if not row:
        return None
    ms = c.execute("SELECT status,COUNT(*) n FROM media WHERE clip_id=? GROUP BY status", (tid,)).fetchall()
    return {
        "id": row["id"], "status": row["status"], "stage": row["stage"],
        "title": row["title"], "titleSource": row["title_source"],
        "url": row["url"], "source": row["source"],
        "notePath": row["note_path"], "warning": row["warning"],
        "attempts": row["attempts"], "nextRunAt": row["next_run_at"],
        "error": row["last_error"], "bytes": row["bytes"],
        "media": {r["status"]: r["n"] for r in ms},
        "createdAt": row["created_at"], "finishedAt": row["finished_at"],
        "needsText": row["stage"] == "needs_text",
        "needsLogin": row["stage"] == "needs_login",
    }


# ---------------------------------------------------------------- 通知

def notify(text, url=""):
    if not CFG["notify_url"]:
        print("[notify]", text.replace("\n", " | "), flush=True)
        return False
    payload = {"text": text}
    if url:
        payload["url"] = url
    try:
        core.http(CFG["notify_url"], data=json.dumps(payload).encode(),
                  headers={"Content-Type": "application/json"}, timeout=15)
        return True
    except Exception as e:
        print("[notify-fail]", e, flush=True)
        return False


SITE_LABEL = {"bilibili": "B站", "youtube": "YouTube", "x": "X", "xhs": "小红书",
              "douyin": "抖音", "weibo": "微博", "zhihu": "知乎", "kuaishou": "快手",
              "toutiao": "头条", "web": "网页", "text": "文本"}


# ---------------------------------------------------------------- 每日下载流量监控

TRAFFIC_DAYS = 7
TRAFFIC_MIN_DAYS = 7
TRAFFIC_MULT = 2


def _traffic_human(n):
    n = int(n or 0)
    if n >= 1 << 30:
        return f"{n / (1 << 30):.1f} GiB"
    if n >= 1 << 20:
        return f"{n / (1 << 20):.1f} MiB"
    if n >= 1 << 10:
        return f"{n / (1 << 10):.1f} KiB"
    return f"{n} B"


def traffic_poll(c):
    """从路由器快照读 NAS 10.10.10.10 的翻墙流量，写入当天/前 7 天。"""
    url = CFG.get("traffic_feed") or ""
    if not url:
        return None
    try:
        status, body, _ = core.http(url, timeout=15)
        if status != 200:
            print(f"[traffic-feed] HTTP {status}", flush=True)
            return None
        data = json.loads(body)
        day = str(data.get("day") or "")
        today = data.get("today") or {}
        if not day or not isinstance(today, dict):
            return None
        at = now()
        for h in data.get("history") or []:
            d = str(h.get("day") or "")
            if not d:
                continue
            b = int(h.get("bytes") or 0)
            c.execute("""INSERT INTO traffic_daily(day,rx_bytes,raw_rx,updated_at)
                         VALUES(?,?,NULL,?)
                         ON CONFLICT(day) DO UPDATE SET
                           rx_bytes=excluded.rx_bytes, updated_at=excluded.updated_at""",
                      (d, b, at))
        b = int(today.get("bytes") or 0)
        c.execute("""INSERT INTO traffic_daily(day,rx_bytes,raw_rx,updated_at)
                     VALUES(?,?,NULL,?)
                     ON CONFLICT(day) DO UPDATE SET
                       rx_bytes=excluded.rx_bytes, updated_at=excluded.updated_at""",
                  (day, b, at))
        c.commit()
        return {"day": day, "top": str(today.get("top_host") or "")}
    except Exception as e:
        print("[traffic-feed-error]", e, flush=True)
        return None


def traffic_baseline(c, day=None):
    """返回之前若干个完整自然日的实际下载字节；不足的日子不填。"""
    day = day or datetime.now().strftime("%Y-%m-%d")
    base = datetime.strptime(day, "%Y-%m-%d").date()
    vals = []
    for i in range(1, TRAFFIC_DAYS + 1):
        d = (base - timedelta(days=i)).isoformat()
        row = c.execute("SELECT rx_bytes FROM traffic_daily WHERE day=?", (d,)).fetchone()
        if row is not None:
            vals.append(int(row["rx_bytes"] or 0))
    return vals


def traffic_check(c, day=None, top=""):
    """当天累计超过前 N 天中位数的 2 倍时提醒；每天最多一次。"""
    day = day or datetime.now().strftime("%Y-%m-%d")
    row = c.execute("SELECT rx_bytes, alerted_at FROM traffic_daily WHERE day=?",
                    (day,)).fetchone()
    if not row or row["alerted_at"]:
        return False
    vals = traffic_baseline(c, day)
    if len(vals) < TRAFFIC_MIN_DAYS:
        return False
    vals.sort()
    n = len(vals)
    if n % 2:
        med = vals[n // 2]
    else:
        med = (vals[n // 2 - 1] + vals[n // 2]) // 2
    if med <= 0:
        return False
    total = int(row["rx_bytes"] or 0)
    threshold = med * TRAFFIC_MULT
    if total <= threshold:
        return False
    text = (
        f"【翻墙流量监控】NAS 10.10.10.10 今日代理流量 {_traffic_human(total)}，\n"
        f"超过近 {n} 天中位 {_traffic_human(med)} 的 {TRAFFIC_MULT} 倍"
        f"（阈值 {_traffic_human(threshold)}）。\n"
        + (f"最大来源 {top}。\n" if top else "")
        + "请检查 Clip 是否异常重下。"
    )
    if not notify(text):
        return False
    c.execute("UPDATE traffic_daily SET alerted_at=? WHERE day=?", (now(), day))
    c.commit()
    return True


def traffic_loop(stop=None):
    """独立线程：每分钟读路由器快照，检查 NAS 翻墙流量阈值。"""
    if not CFG.get("traffic_feed"):
        print("[traffic] feed not configured; monitor disabled", flush=True)
        return
    while not (stop and stop.is_set()):
        try:
            c = db()
            info = traffic_poll(c)
            if info:
                traffic_check(c, info["day"], info.get("top") or "")
            c.close()
        except Exception as e:
            print("[traffic-check-error]", e, flush=True)
        time.sleep(60)


def _short(t, n=42):
    t = (t or "").strip().replace("\n", " ")
    return t if len(t) <= n else t[: n - 1] + "…"


def _mb(b):
    return f"{b / 1048576:.1f} MB" if b >= 1048576 else f"{max(1, b // 1024)} KB"


def notify_saved(clip, title, total, media_bytes, ok, total_media, engine, url):
    """成功/部分完成：标题一行、结论一行，便于手机上一眼看清。"""
    label = SITE_LABEL.get(clip.get("source") or "", clip.get("source") or "剪藏")
    if total_media == 0:
        head = f"✅ 剪藏成功 · {label}"
        detail = "纯文字笔记 · 无媒体"
    elif ok == total_media:
        head = f"✅ 剪藏成功 · {label}"
        detail = f"{total_media} 个媒体 · {_mb(media_bytes)}"
    else:
        head = f"⚠️ 部分完成 · {label}"
        detail = f"{ok}/{total_media} 个媒体成功 · {_mb(media_bytes)}（稍后自动补下）"
    lines = [head, _short(title), detail]
    if engine:
        lines.append(f"引擎 {engine}")
    notify("\n".join(lines), url)


def notify_failed(clip, err, url):
    label = SITE_LABEL.get(clip.get("source") or "", clip.get("source") or "剪藏")
    hint = ""
    e = str(err)
    if "503" in e or "500" in e:
        hint = "对方接口临时不可用，稍后点补剪"
    elif "登录" in e or "cookie" in e.lower():
        hint = "缺登录态，去 /cookies 看"
    elif "超时" in e or "timeout" in e.lower():
        hint = "网络超时，稍后自动重试"
    lines = [f"❌ 剪藏失败 · {label}", _short(clip.get("url") or "纯文本", 60), _short(e, 70)]
    if hint:
        lines.append(f"→ {hint}")
    notify("\n".join(lines), url)


def notify_login(clip, host, url):
    label = SITE_LABEL.get(clip.get("source") or "", clip.get("source") or "剪藏")
    notify("\n".join([f"🔒 需要登录 · {label}", _short(clip.get("url") or "", 60),
                      f"{host} 要求登录态", "→ 同步 CookieCloud 后点补剪"]), url)


def _unused_notify(text):
    if not CFG["notify_url"]:
        print("[notify]", text, flush=True)
        return
    try:
        core.http(CFG["notify_url"], data=json.dumps({"text": text}).encode(),
                  headers={"Content-Type": "application/json"}, timeout=15)
    except Exception as e:
        print("[notify-fail]", e, flush=True)


# ---------------------------------------------------------------- 媒体

def ensure_media(c, clip_id, idx, item):
    mid = f"{clip_id}#{idx}"
    row = c.execute("SELECT * FROM media WHERE id=?", (mid,)).fetchone()
    if row:
        return row
    c.execute("""INSERT INTO media (id,clip_id,idx,kind,src_url,placeholder_url,audio_src,headers_json,
                 status,attempts,next_run_at,refetch_json,created_at,updated_at)
                 VALUES (?,?,?,?,?,?,?,?,'pending',0,?,?,?,?)""",
              (mid, clip_id, idx, item["kind"], item["url"],
               core.placeholder(idx, clip_id), item.get("audio"),
               json.dumps(item.get("headers") or {}, ensure_ascii=False),
               iso(datetime.now(timezone.utc)),
               json.dumps(item.get("refetch"), ensure_ascii=False), now(), now()))
    c.commit()
    return c.execute("SELECT * FROM media WHERE id=?", (mid,)).fetchone()


def media_workdir(mid):
    """每个媒体固定一个持久化工作目录，重启后还能找到 .part。"""
    safe = re.sub(r'[^A-Za-z0-9_.-]', '_', str(mid or "x"))
    d = os.path.join(CFG.get("tmp_dir", "/data/tmp"), "media", safe)
    os.makedirs(d, exist_ok=True)
    return d


def direct_video_url(url, audio_src):
    """已经是直链 MP4 的（X 常见）不用再让 yt-dlp 解析页面。"""
    if audio_src:
        return False
    try:
        p = urllib.parse.urlsplit(url or "").path.lower()
    except Exception:
        return False
    return p.endswith((".mp4", ".webm", ".mov", ".m4v"))


def video_ctype_from_path(path):
    return {
        ".mp4": "video/mp4", ".webm": "video/webm",
        ".mkv": "video/x-matroska", ".mov": "video/quicktime",
    }.get(os.path.splitext(path)[1].lower(), "")


def sidecar_ctype(path):
    try:
        return open(path + ".ctype", encoding="utf-8").read().strip()
    except Exception:
        return ""


def find_video_file(workdir):
    """找已经下好的完整视频；.part / .m4s / .url / .ctype 不算。"""
    for name in ("direct", "out.mp4"):
        p = os.path.join(workdir, name)
        if os.path.isfile(p) and os.path.getsize(p) > 0:
            return p
    try:
        for f in sorted(os.listdir(workdir)):
            if f.endswith((".mp4", ".mkv", ".webm", ".mov")) and not f.endswith(".part"):
                p = os.path.join(workdir, f)
                if os.path.isfile(p) and os.path.getsize(p) > 0:
                    return p
    except OSError:
        pass
    return None


def ytdlp_video(page_url, workdir, cookies=None, safe=False):
    """用 yt-dlp 下视频（B站这类 CDN 反爬/分片场景），返回 {"path":...} 或 {"error":...}。"""
    if not CFG.get("ytdlp"):
        return None
    env = dict(os.environ)
    env["PYTHONPATH"] = CFG.get("ytdlp_path", "/data/pylibs") + ":" + env.get("PYTHONPATH", "")
    out = os.path.join(workdir, "%(id)s.%(ext)s")
    max_mb = max(1, int(CFG.get("video_max_mb", 2048)))
    cmd = [sys.executable, "-m", "yt_dlp",
           "--continue",
           "-f", "bv*[height<=1080]+ba[ext=m4a]/bv*[height<=1080]+ba/b",
           "--retries", "5", "--fragment-retries", "5",
           "--max-filesize", f"{max_mb}M",
           "--merge-output-format", "mp4", "--no-playlist", "--no-warnings",
           "-o", out, page_url]
    if safe:
        # 注意：必须插在 "-m yt_dlp" 之后，之前放在 index 1 会被当成 python 的参数
        cmd[3:3] = ["--http-chunk-size", "4M", "--concurrent-fragments", "1", "--limit-rate", "800K"]
    if cookies:
        cmd[cmd.index("-o"):cmd.index("-o")] = ["--cookies", cookies]
    try:
        r = subprocess.run(cmd, env=env, timeout=900, capture_output=True, text=True)
        if r.returncode != 0:
            err = (r.stderr or "").strip().splitlines()
            msg = err[-1][:200] if err else f"exit {r.returncode}"
            if not safe:
                print("[ytdlp-retry-safe]", msg, flush=True)
                # 不删 .part；safe 重试沿用同一个 workdir，yt-dlp 会接着下
                return ytdlp_video(page_url, workdir, cookies, safe=True)
            print("[ytdlp-fail]", msg, flush=True)
            return {"error": msg}
        for f in sorted(os.listdir(workdir)):
            if f.endswith((".mp4", ".mkv", ".webm", ".mov")):
                p = os.path.join(workdir, f)
                if os.path.isfile(p) and os.path.getsize(p) > 0:
                    return {"path": p}
    except Exception as e:
        print("[ytdlp-error]", e, flush=True)
        return {"error": str(e)[:200]}
    return None


def merge_av(vurl, aurl, headers, workdir):
    """音视频分离（DASH）时用 ffmpeg 合并，返回 (path, ctype)。"""
    import subprocess
    vp = os.path.join(workdir, "v.m4s")
    ap = os.path.join(workdir, "a.m4s")
    op = os.path.join(workdir, "out.mp4")
    if not (os.path.isfile(op) and os.path.getsize(op) > 0):
        max_bytes = max(1, int(CFG.get("video_max_mb", 2048))) * 1024 * 1024
        core.download_to_file(vurl, vp, headers, max_bytes=max_bytes)
        core.download_to_file(aurl, ap, headers, max_bytes=max_bytes)
        subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-i", vp, "-i", ap,
                        "-c", "copy", "-movflags", "+faststart", op], check=True, timeout=900)
    return op, "video/mp4"


def fetch_media(c, row, clip_url):
    """下载 → 去重 → 上传，成功返回 media.maxhu.net 地址。"""
    # 已经成功入库的媒体，在 clip 重跑/容器重启后直接复用，绝不重新下载
    if row["status"] == "ok" and row["stored_url"]:
        return row["stored_url"], row["bytes"] or 0
    src = row["src_url"]
    # 自己图床的地址走内网端点，避免容器里 IPv6 出不去
    pub = CFG["media_base"].rstrip("/")
    if CFG["minio_endpoint"] and src.startswith(pub + "/"):
        src = CFG["minio_endpoint"].rstrip("/") + "/" + CFG["minio_bucket"] + src[len(pub):]
    headers = {}
    try:
        if row["headers_json"]:
            headers = json.loads(row["headers_json"]) or {}
    except Exception:
        headers = {}
    if row["refetch_json"] and not headers:
        try:
            rf = json.loads(row["refetch_json"])
            headers = {"Referer": "https://www.douyin.com/"} if rf.get("platform") == "douyin" else {}
        except Exception:
            pass
    if row["kind"] == "video":
        import shutil
        workdir = media_workdir(row["id"])
        max_bytes = max(1, int(CFG.get("video_max_mb", 2048))) * 1024 * 1024
        path = find_video_file(workdir)
        ctype = video_ctype_from_path(path) if path else ""
        row_err = None
        if not path and not direct_video_url(src, row["audio_src"]):
            ckfile = None
            try:
                host = urllib.parse.urlsplit(clip_url or "").netloc.lower()
                if host:
                    ckfile = core.write_cookies(host, os.path.join(workdir, "cookies.txt"))
            except Exception:
                ckfile = None
            got = ytdlp_video(clip_url, workdir, ckfile)
            if got and got.get("error"):
                row_err = got["error"]
            path = (got or {}).get("path")
            if path:
                ctype = video_ctype_from_path(path)
        if not path:
            if row["audio_src"]:
                path, ctype = merge_av(src, row["audio_src"], headers, workdir)
            else:
                path, ctype, _ = core.download_to_file(
                    src, os.path.join(workdir, "direct"), headers, max_bytes=max_bytes)
        if not path:
            raise RuntimeError(row_err or "下载失败")
        if not ctype:
            ctype = video_ctype_from_path(path) or sidecar_ctype(path)
        size = os.path.getsize(path)
        if size > max_bytes:
            raise RuntimeError(f"视频超过 {max_bytes // (1024 * 1024)} MB 上限")
        if not (ctype or "").lower().startswith("video"):
            with open(path, "rb") as f:
                head = f.read(16)
            if head[4:8] != b"ftyp":
                raise RuntimeError(f"下载到的不是视频（{ctype or '未知类型'}），不存占位")
        digest = core.file_sha256(path)
        hit = c.execute("SELECT * FROM blobs WHERE hash=?", (digest,)).fetchone()
        if hit:
            shutil.rmtree(workdir, ignore_errors=True)
            return f"{CFG['media_base']}/{hit['object_key']}", hit["size"]
        ext = core.ext_of(ctype, src)
        key = f"clip/{datetime.now().strftime('%Y-%m')}/{digest}{ext}"
        url = core.upload_file(path, key, ctype)
        if not url:
            raise RuntimeError("MinIO 未配置")
        c.execute("INSERT OR IGNORE INTO blobs (hash,size,ext,object_key,first_seen) VALUES (?,?,?,?,?)",
                  (digest, size, ext, key, now()))
        c.commit()
        shutil.rmtree(workdir, ignore_errors=True)
        return url, size
    else:
        digest, blob, ctype = core.download(src, headers)
        hit = c.execute("SELECT * FROM blobs WHERE hash=?", (digest,)).fetchone()
        if hit:
            return f"{CFG['media_base']}/{hit['object_key']}", hit["size"]
        ext = core.ext_of(ctype, src)
        key = f"clip/{datetime.now().strftime('%Y-%m')}/{digest}{ext}"
        url = core.upload(blob, key, ctype)
        if not url:
            raise RuntimeError("MinIO 未配置")
        c.execute("INSERT OR IGNORE INTO blobs (hash,size,ext,object_key,first_seen) VALUES (?,?,?,?,?)",
                  (digest, len(blob), ext, key, now()))
        c.commit()
        return url, len(blob)


# ---------------------------------------------------------------- 主流程

def process(clip):
    c = db()
    cid = clip["id"]
    try:
        res = core.extract(clip["url"] or "", clip.get("text_hint") or "")
        if not res["items"] and not res["text"]:
            raise RuntimeError("没抓到任何内容")
        title = core.norm_title(res.get("title") or "")
        tags = core.norm_tags(res.get("tags"))
        summary = core.norm_summary(res.get("summary") or "")
        title_source = "origin"
        tags_source = "origin" if tags else ""
        summary_source = "origin" if summary else ""
        warn_ai = ""

        # AI 只补缺：标题缺失、或标签/摘要为空时才调用
        # 图集类正文很短，改用「图片数」作为触发条件
        need = (not title) or (not tags) or (not summary)
        n_img = sum(1 for it in (res.get("items") or []) if it.get("kind") == "image")
        enough = len(res.get("text") or "") >= 40 or n_img >= 3
        # 图集类：标题就是一串标签，先按规则拆，拆不出来再交给 AI
        if not tags and n_img >= 3 and core.looks_like_wordpile(title, res.get("site") or "", n_img):
            tk = core.title_tags(title, res.get("site") or "", n_img)
            if tk:
                tags, tags_source = tk, "title"

        if CFG["ai_enrich"] != "off" and need and enough and not tags:
            ai = core.enrich(title, res, n_img)
            if ai:
                if not title and ai.get("title"):
                    title, title_source = ai["title"], "ai"
                if ai.get("tags"):
                    merged = core.norm_tags(tags + ai["tags"]) if tags else ai["tags"]
                    if merged:
                        tags_source = "mixed" if tags else "ai"
                        tags = merged
                if not summary and ai.get("summary"):
                    summary, summary_source = ai["summary"], "ai"
            else:
                warn_ai = "AI 元数据未通过校验"
        # 有些平台把正文写成纯链接，标题会变成 URL，换成可读的名字
        if title and re.match(r'^https?://', title):
            tid = re.search(r'/(\d{6,})', title)
            title = ""
            if not title:
                title = (res.get("site") or "剪藏") + (" 视频 " + tid.group(1) if tid else "")
        title = title.strip() or "未命名剪藏"
        c.execute("UPDATE clips SET source=?, stage='render', title=?, title_source=?, engine=? WHERE id=?",
                  (res["source"], title, title_source, res.get("engine"), cid))
        c.commit()

        media = []
        for i, it in enumerate(res["items"], 1):
            row = ensure_media(c, cid, i, it)
            try:
                url, size = fetch_media(c, row, clip["url"])
                c.execute("UPDATE media SET status='ok', stored_url=?, bytes=?, content_hash=NULL, updated_at=? WHERE id=?",
                          (url, size, now(), row["id"]))
                media.append({"kind": it["kind"], "url": url, "caption": it.get("caption"), "bytes": size})
            except Exception as e:
                c.execute("UPDATE media SET status='pending', attempts=attempts+1, last_error=?, next_run_at=?, updated_at=? WHERE id=?",
                          (str(e)[:300], iso(datetime.now(timezone.utc) + timedelta(seconds=BACKOFF[0])), now(), row["id"]))
                media.append({"kind": it["kind"], "url": row["placeholder_url"],
                              "caption": (it.get("caption") or "") + " · 待重试", "bytes": 0})
            c.commit()

        ok = sum(1 for m in media if not m["url"].startswith(CFG["media_base"] + "/_placeholder"))
        total = len(media)
        ctx = dict(clip)
        ctx["title_source"] = title_source
        ctx["tags_source"] = tags_source
        ctx["summary_source"] = summary_source
        note = core.render(ctx, res, media, title, tags, summary, res.get("source"))
        path = core.unique_path(title)
        core.atomic_write(path, note)
        st = "ok" if ok == total else "partial"
        warn = ("" if ok == total else f"{total-ok} 个媒体待重试")
        if warn_ai:
            warn = (warn + "；" if warn else "") + warn_ai
        c.execute("""UPDATE clips SET stage='save', status=?, note_path=?, title=?, tags=?, summary=?,
                     tags_source=?, summary_source=?, media_json=?, bytes=?, image_ok=?, image_total=?,
                     warning=?, finished_at=? WHERE id=?""",
                  (st, os.path.relpath(path, CFG["vault"]), title,
                   json.dumps(tags, ensure_ascii=False), summary, tags_source, summary_source,
                   json.dumps(media, ensure_ascii=False),
                   sum(m["bytes"] for m in media), ok, total, warn, now(), cid))
        c.commit()
        try:
            write_index()
        except Exception as e:
            print("[index-fail]", e, flush=True)
        git_commit(os.path.relpath(path, CFG["vault"]), title)
        notify_saved(dict(clip), title, total, sum(m["bytes"] for m in media), ok, total,
                     res.get("engine") or "", f"https://clip.maxhu.net:4443/{CFG['token']}/t/{cid}")
    except core.NeedsLogin as e:
        n = (c.execute("SELECT attempts FROM clips WHERE id=?", (cid,)).fetchone() or {"attempts": 0})["attempts"] + 1
        c.execute("UPDATE clips SET status='failed', stage='needs_login', attempts=?, last_error=? WHERE id=?",
                  (n, f"需要登录：{e}（把该站点 cookie 同步到 CookieCloud 后重试）", cid))
        c.commit()
        notify_login(dict(clip), str(e), f"https://clip.maxhu.net:4443/{CFG['token']}/t/{cid}")
    except Exception as e:
        n = (c.execute("SELECT attempts FROM clips WHERE id=?", (cid,)).fetchone() or {"attempts": 0})["attempts"] + 1
        delay = BACKOFF[min(n - 1, len(BACKOFF) - 1)]
        st = "failed" if n >= len(BACKOFF) else "queued"
        c.execute("UPDATE clips SET status=?, attempts=?, last_error=?, next_run_at=? WHERE id=?",
                  (st, n, str(e)[:500], iso(datetime.now(timezone.utc) + timedelta(seconds=delay)), cid))
        c.commit()
        if st == "failed":
            notify_failed(dict(clip), e, f"https://clip.maxhu.net:4443/{CFG['token']}/t/{cid}")
    finally:
        c.close()


_LAST_REFILL = [0.0]


def pick():
    c = db()
    row = c.execute("""SELECT * FROM clips WHERE status='queued' AND (next_run_at IS NULL OR next_run_at<=?)
                       ORDER BY created_at LIMIT 1""", (iso(datetime.now(timezone.utc)),)).fetchone()
    if row:
        c.execute("UPDATE clips SET status='running' WHERE id=?", (row["id"],))
        c.commit()
    c.close()
    return row


def recover():
    """容器重启后把残留的 running 状态放回队列，避免任务丢在中间态。"""
    c = db()
    n = c.execute("UPDATE clips SET status='queued' WHERE status='running'").rowcount
    c.execute("UPDATE media SET status='pending' WHERE status='pending'")
    c.commit()
    c.close()
    if n:
        print(f"[recover] {n} 个中断任务已重新入队", flush=True)
    return n


def loop(stop=None):
    while not (stop and stop.is_set()):
        try:
            row = pick()
            if row:
                print("[run]", row["id"], flush=True)
                process(dict(row))
                continue
        except Exception as e:
            print("[loop-error]", e, flush=True)
        try:
            sweep_media()
        except Exception as e:
            print("[sweep-error]", e, flush=True)
        if time.time() - _LAST_REFILL[0] > 1800:
            try:
                k = auto_refill()
                if k:
                    print("[auto-refill]", k, flush=True)
            except Exception as e:
                print("[refill-error]", e, flush=True)
            _LAST_REFILL[0] = time.time()
        time.sleep(5)


# ---------------------------------------------------------------- 媒体补下

def _append_log(old, err, status):
    """每次失败追加 {t,status,error}，最多保留 20 条。"""
    try:
        arr = json.loads(old) if old else []
    except Exception:
        arr = []
    arr.append({"t": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "s": status, "e": str(err)[:300]})
    return json.dumps(arr[-20:], ensure_ascii=False)


def refill_note(note_rel, old_url, new_url):
    """把笔记里占位图 URL 换成真图，并把 caption 里的“待重试”去掉。"""
    p = os.path.join(CFG["vault"], note_rel)
    if not os.path.exists(p):
        return False
    s = open(p, encoding="utf-8").read()
    if old_url not in s:
        return False
    s = s.replace(old_url, new_url)
    s = s.replace(" · 待重试", "")
    core.atomic_write(p, s)
    return True


def sweep_media(limit=5):
    """补下到期的媒体，成功就回填笔记。"""
    c = db()
    rows = c.execute("""SELECT * FROM media WHERE status='pending'
                        AND (next_run_at IS NULL OR next_run_at<=?)
                        ORDER BY next_run_at LIMIT ?""",
                     (iso(datetime.now(timezone.utc)), limit)).fetchall()
    done = 0
    for row in rows:
        clip = c.execute("SELECT * FROM clips WHERE id=?", (row["clip_id"],)).fetchone()
        try:
            url, size = fetch_media(c, row, clip["url"] if clip else "")
            c.execute("UPDATE media SET status='ok', stored_url=?, bytes=?, updated_at=? WHERE id=?",
                      (url, size, now(), row["id"]))
            c.commit()
            if clip and clip["note_path"]:
                refill_note(clip["note_path"], row["placeholder_url"], url)
            done += 1
        except Exception as e:
            n = row["attempts"] + 1
            st = "failed" if n >= len(BACKOFF) else "pending"
            delay = BACKOFF[min(n - 1, len(BACKOFF) - 1)]
            log = _append_log(row["attempt_log"], e, st)
            c.execute("UPDATE media SET status=?, attempts=?, last_error=?, attempt_log=?, next_run_at=?, updated_at=? WHERE id=?",
                      (st, n, str(e)[:300], log,
                       iso(datetime.now(timezone.utc) + timedelta(seconds=delay)), now(), row["id"]))
            c.commit()
        # 重算所属剪藏的状态
        if clip:
            agg = {r["status"]: r["n"] for r in c.execute(
                "SELECT status,COUNT(*) n FROM media WHERE clip_id=? GROUP BY status", (clip["id"],))}
            ok = agg.get("ok", 0)
            total = sum(agg.values())
            st = "ok" if ok == total and total else ("partial" if ok else "failed")
            warn = "" if st == "ok" else f"{total - ok} 个媒体待重试"
            has_note = False
            if clip["note_path"]:
                try:
                    has_note = os.path.exists(os.path.join(CFG["vault"], clip["note_path"]))
                except Exception:
                    has_note = False
            if not has_note and clip["stage"] not in ("needs_login", "needs_text"):
                # 媒体补齐不等于剪藏完成；没有笔记就放回队列让 worker 重新渲染
                c.execute("""UPDATE clips SET status='queued', stage='render', image_ok=?, image_total=?,
                             warning=?, next_run_at=? WHERE id=?""",
                          (ok, total, "媒体已齐，等待生成笔记",
                           iso(datetime.now(timezone.utc)), clip["id"]))
            else:
                c.execute("UPDATE clips SET status=?, image_ok=?, image_total=?, warning=? WHERE id=?",
                          (st, ok, total, warn, clip["id"]))
            c.commit()
    c.close()
    return done


# ---------------------------------------------------------------- 可读索引

def write_index():
    """把剪藏记录写成 vault/_AI/剪藏索引.md，便于在 Obsidian 里翻。"""
    c = db()
    rows = c.execute("""SELECT id,source,title,status,note_path,created_at,image_ok,image_total
                        FROM clips WHERE status IN ('ok','partial','failed')
                        ORDER BY created_at DESC LIMIT 500""").fetchall()
    stat = {r["status"]: r["n"] for r in c.execute(
        "SELECT status,COUNT(*) n FROM clips GROUP BY status")}
    c.close()
    lines = ["---", "title: 剪藏索引", "type: 索引", "created: " + datetime.now().strftime("%Y-%m-%d"),
             "origin: ai", "agent: clip", "generated: " + datetime.now().strftime("%Y-%m-%d"),
             "tags: [索引, 剪藏]", "---", "",
             f"# 剪藏索引（{len(rows)} 条）", "",
             "| 时间 | 来源 | 标题 | 状态 | 媒体 | 笔记 |", "|---|---|---|---|---|---|"]
    for r in rows:
        name = (r["note_path"] or "").rsplit("/", 1)[-1].removesuffix(".md")
        link = f"[[{name}]]" if name else "—"
        media = f"{r['image_ok']}/{r['image_total']}" if r["image_total"] else "—"
        lines.append(f"| {r['created_at'][:16].replace('T', ' ')} | {r['source'] or ''} | "
                     f"{(r['title'] or '')[:28]} | {r['status']} | {media} | {link} |")
    lines += ["", "统计：" + "，".join(f"{k} {v}" for k, v in sorted(stat.items())), ""]
    p = os.path.join(CFG["vault"], "_AI", "剪藏索引.md")
    os.makedirs(os.path.dirname(p), exist_ok=True)
    core.atomic_write(p, "\n".join(lines))
    return p


def refill(tid):
    """把某条 partial 剪藏的失败媒体重新排队（用户点“补剪”或自动）。"""
    c = db()
    row = c.execute("SELECT * FROM clips WHERE id=?", (tid,)).fetchone()
    if not row:
        c.close()
        return False
    n = c.execute("""UPDATE media SET status='pending', next_run_at=? WHERE clip_id=? AND status!='ok'""",
                  (iso(datetime.now(timezone.utc)), tid)).rowcount
    if not n:
        c.close()
        return False
    c.execute("UPDATE clips SET status='queued', stage='save', refill_count=refill_count+1 WHERE id=?", (tid,))
    c.commit()
    c.close()
    return True


def auto_refill(max_age_h=6, max_refill=3):
    """自动补剪：超过 6 小时仍 partial、且补过不足 3 次的记录。"""
    c = db()
    cutoff = iso(datetime.now(timezone.utc) - timedelta(hours=max_age_h))
    rows = c.execute("""SELECT id FROM clips WHERE status='partial' AND refill_count<?
                        AND (finished_at IS NULL OR finished_at<?) LIMIT 5""",
                     (max_refill, cutoff)).fetchall()
    c.close()
    n = 0
    for r in rows:
        if refill(r["id"]):
            n += 1
    return n


def git_commit(note_rel, title=""):
    """把新剪藏提交进 vault 的 git 仓库（NAS 上的裸仓库是同步源）。"""
    vault = CFG["vault"]
    try:
        env = dict(os.environ, GIT_AUTHOR_NAME="Clip Service", GIT_AUTHOR_EMAIL="clip@maxhu.net",
                   GIT_COMMITTER_NAME="Clip Service", GIT_COMMITTER_EMAIL="clip@maxhu.net")
        def run(*args):
            return subprocess.run(["git", "-C", vault, *args], env=env,
                                  capture_output=True, text=True, timeout=120)
        if run("rev-parse", "--git-dir").returncode != 0:
            return
        # 先拉远端：别人（PC/手机）的删除和修改必须先落地，否则 add -A 会把删掉的文件加回来
        r = run("pull", "--rebase", "--autostash", "origin", "master")
        if r.returncode != 0:
            print("[git-pull-fail]", (r.stderr or "")[-200:], flush=True)
            run("rebase", "--abort")
        run("add", "-A")
        if run("diff", "--cached", "--quiet").returncode == 0:
            return
        msg = f"clip: {title or os.path.basename(note_rel)}"[:120]
        run("commit", "-m", msg)
        r = run("push", "origin", "HEAD")
        if r.returncode != 0:
            print("[git-push-fail]", (r.stderr or "")[-200:], flush=True)
    except Exception as e:
        print("[git-error]", e, flush=True)
