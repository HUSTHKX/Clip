#!/usr/bin/env python3
"""Clip 核心：存储、抓取、媒体管道、渲染、保存。

设计要点：
- 四段流水线 extract → render → enrich → save，按段存状态，重试只重跑失败段；
- 媒体按 SHA-256 内容哈希去重，失败项进 media 表按 1m/5m/30m/2h/12h 重试；
- 元数据（原文与 AI）统一走 normalize() + yaml.safe_dump，杜绝脏 frontmatter。
"""
import hashlib
import json
import os
import subprocess
import sys
import re
import sqlite3
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

import yaml


def _read_version():
    try:
        with open(os.path.join(os.path.dirname(__file__), "VERSION"), encoding="utf-8") as f:
            return f.read().strip() or "0.0.0-dev"
    except Exception:
        return "0.0.0-dev"


VERSION = os.environ.get("CLIP_VERSION", _read_version())

CFG = {
    "db": os.environ.get("CLIP_DB", "/data/records.sqlite"),
    "vault": os.environ.get("CLIP_VAULT", "/vault"),
    "inbox": os.environ.get("CLIP_INBOX", "0-Inbox"),
    "media_dir": os.environ.get("CLIP_MEDIA_DIR", "/data/media"),
    # 视频下载的临时目录：必须挂在持久化卷上，容器重启后才能接着续传
    "tmp_dir": os.environ.get("CLIP_TMP_DIR", "/data/tmp"),
    # 路由器生成的 NAS 翻墙流量快照；Clip 只读，不直接读容器网卡
    "traffic_feed": os.environ.get("CLIP_TRAFFIC_FEED",
                                   "http://10.10.10.1/traffic/usage.json"),
    "token": os.environ.get("CLIP_TOKEN", ""),
    "everyinfra_key": os.environ.get("EVERYINFRA_API_KEY", ""),
    "everyinfra_url": os.environ.get("EVERYINFRA_URL", "https://api.everyinfra.com/api/v1/social"),
    "minio_endpoint": os.environ.get("MINIO_ENDPOINT", ""),
    "minio_key": os.environ.get("MINIO_KEY", ""),
    "minio_secret": os.environ.get("MINIO_SECRET", ""),
    "minio_bucket": os.environ.get("MINIO_BUCKET", "smartclip"),
    "media_base": os.environ.get("CLIP_MEDIA_BASE", "https://media.maxhu.net:4443/smartclip"),
    "notify_url": os.environ.get("CLIP_NOTIFY_URL", ""),
    "ytdlp": os.environ.get("CLIP_YTDLP", "on").lower() not in ("off", "0", "false", ""),
    "ytdlp_path": os.environ.get("CLIP_YTDLP_PATH", "/data/pylibs"),
    "cc_url": os.environ.get("CLIP_COOKIECLOUD_URL", ""),
    "cc_uuid": os.environ.get("CLIP_COOKIECLOUD_UUID", ""),
    "cc_password": os.environ.get("CLIP_COOKIECLOUD_PASSWORD", ""),
    "ai_enrich": os.environ.get("CLIP_AI_ENRICH", "auto"),
    "gallery_min": int(os.environ.get("CLIP_GALLERY_MIN", "3")),
    "video_max_mb": int(os.environ.get("CLIP_VIDEO_MAX_MB", "2048")),
    "ua": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Safari/605.1.15",
}

SCHEMA = """
CREATE TABLE IF NOT EXISTS clips (
  id TEXT PRIMARY KEY, url TEXT, url_key TEXT, source TEXT,
  title TEXT, title_source TEXT, tags TEXT, tags_source TEXT,
  summary TEXT, summary_source TEXT, mode TEXT DEFAULT 'full',
  stage TEXT NOT NULL, status TEXT NOT NULL,
  attempts INTEGER DEFAULT 0, next_run_at TEXT, last_error TEXT,
  warning TEXT, note_path TEXT, text_hint TEXT,
  media_json TEXT, bytes INTEGER DEFAULT 0,
  image_ok INTEGER DEFAULT 0, image_total INTEGER DEFAULT 0,
  refill_count INTEGER DEFAULT 0, created_at TEXT NOT NULL, finished_at TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_url_key ON clips(url_key);
CREATE INDEX IF NOT EXISTS idx_queue ON clips(status, next_run_at);
CREATE TABLE IF NOT EXISTS media (
  id TEXT PRIMARY KEY, clip_id TEXT NOT NULL, idx INTEGER,
  kind TEXT, src_url TEXT, stored_url TEXT, placeholder_url TEXT, audio_src TEXT,
  status TEXT NOT NULL, attempts INTEGER DEFAULT 0, next_run_at TEXT,
  last_error TEXT, refetch_json TEXT, content_hash TEXT, bytes INTEGER,
  created_at TEXT, updated_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_media_due ON media(status, next_run_at);
CREATE TABLE IF NOT EXISTS blobs (
  hash TEXT PRIMARY KEY, size INTEGER, ext TEXT, object_key TEXT, first_seen TEXT
);
CREATE TABLE IF NOT EXISTS traffic_daily (
  day TEXT PRIMARY KEY,
  rx_bytes INTEGER NOT NULL DEFAULT 0,
  raw_rx INTEGER,
  updated_at TEXT,
  alerted_at TEXT
);
"""


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def db():
    os.makedirs(os.path.dirname(CFG["db"]), exist_ok=True)
    c = sqlite3.connect(CFG["db"], timeout=30)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA journal_mode=WAL")
    c.executescript(SCHEMA)
    for ddl in ("ALTER TABLE clips ADD COLUMN text_hint TEXT",
                "ALTER TABLE media ADD COLUMN audio_src TEXT",
                "ALTER TABLE media ADD COLUMN headers_json TEXT",
                "ALTER TABLE clips ADD COLUMN engine TEXT",
                "ALTER TABLE media ADD COLUMN attempt_log TEXT"):
        try:
            c.execute(ddl)
            c.commit()
        except Exception:
            pass
    return c


# ---------------------------------------------------------------- 工具

def norm_key(url):
    """URL 归一化：去追踪参数与 fragment、去尾斜杠、域小写。"""
    if not url:
        return ""
    u = urllib.parse.urlsplit(url.strip())
    drop = re.compile(r"^(utm_|spm|share_|from$|s$|ref$|source$)")
    q = [(k, v) for k, v in urllib.parse.parse_qsl(u.query, keep_blank_values=False)
         if not drop.match(k)]
    path = u.path.rstrip("/") or "/"
    return urllib.parse.urlunsplit((u.scheme.lower(), u.netloc.lower(), path,
                                    urllib.parse.urlencode(q), ""))


def http(url, data=None, headers=None, timeout=60, method=None):
    h = {"User-Agent": CFG["ua"]}
    if headers:
        h.update(headers)
    body = None
    if data is not None:
        body = urllib.parse.urlencode(data).encode() if isinstance(data, dict) else data
    req = urllib.request.Request(url, data=body, headers=h, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, r.read(), dict(r.headers)


def everyinfra(platform, action, params, retries=2):
    hdr = {"Content-Type": "application/json",
           "Authorization": "Bearer " + CFG["everyinfra_key"]}
    body = json.dumps({"platform": platform, "action": action, "params": params}).encode()
    last = None
    for i in range(retries):
        try:
            req = urllib.request.Request(CFG["everyinfra_url"], data=body, headers=hdr, method="POST")
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            last = f"HTTP {e.code}"
            if e.code in (429, 500, 502, 503):
                time.sleep(2 ** i)
                continue
            raise RuntimeError(f"everyinfra {platform}/{action}: {last} {e.read()[:200]}")
        except Exception as e:
            last = str(e)
            time.sleep(2 ** i)
    raise RuntimeError(f"everyinfra {platform}/{action} 失败: {last}")


def rows_of(resp):
    r = (resp or {}).get("results")
    if isinstance(r, list):
        return r
    return [r] if isinstance(r, dict) else []


class NeedsLogin(Exception):
    pass


CC_CACHE = {"t": 0, "d": {}, "m": {}}


def cc_data():
    """解密 CookieCloud 的 cookie_data（按域名分组），缓存 5 分钟。"""
    if time.time() - CC_CACHE["t"] < 300 and CC_CACHE["d"]:
        return CC_CACHE["d"]
    if not (CFG["cc_url"] and CFG["cc_uuid"] and CFG["cc_password"]):
        return {}
    try:
        import hashlib
        from base64 import b64decode
        from Crypto.Cipher import AES
        from Crypto.Util.Padding import unpad
        st, raw, _ = http(CFG["cc_url"].rstrip("/") + "/get/" + CFG["cc_uuid"], timeout=15)
        enc = b64decode(json.loads(raw)["encrypted"])
        salt, ct = enc[8:16], enc[16:]
        key = hashlib.md5(f"{CFG['cc_uuid']}-{CFG['cc_password']}".encode()).hexdigest()[:16].encode()
        kiv, prev = b"", b""
        while len(kiv) < 48:
            prev = hashlib.md5(prev + key + salt).digest()
            kiv += prev
        pt = unpad(AES.new(kiv[:32], AES.MODE_CBC, kiv[32:48]).decrypt(ct), 16)
        obj = json.loads(pt.decode())
        CC_CACHE["d"] = obj.get("cookie_data") or {}
        CC_CACHE["m"] = {"update_time": obj.get("update_time")}
        CC_CACHE["t"] = time.time()
    except Exception as e:
        print("[cc-fail]", e, flush=True)
        CC_CACHE["d"] = {}
    return CC_CACHE["d"]


def cc_collect(domain):
    """合并所有匹配该域名的 cookie 组（.bilibili.com 与 www.bilibili.com 都要），同名以后者为准。"""
    data = cc_data()
    hits = []
    for dom, arr in data.items():
        d = dom.lstrip(".")
        if domain == d or domain.endswith("." + d):
            hits.append((len(d), dom, arr))
    hits.sort()                      # 短域先、长域后 → 后写覆盖
    merged = {}
    for _, dom, arr in hits:
        for c in arr or []:
            if isinstance(c, dict) and c.get("name"):
                merged[c["name"]] = {**c, "_domain": dom.lstrip(".")}
    return list(merged.values())


def write_cookies(domain, path):
    """把 CookieCloud 里该域名的 cookie 写成 Netscape 格式，给 yt-dlp 用。"""
    arr = cc_collect(domain)
    if not arr:
        return None
    dom = arr[0].get("_domain") or domain
    lines = ["# Netscape HTTP Cookie File"]
    for c in arr:
        if not c.get("name"):
            continue
        lines.append("\t".join([
            "." + dom, "TRUE", c.get("path") or "/",
            "TRUE" if c.get("secure") else "FALSE",
            str(int(c.get("expirationDate") or 0)), c["name"], c.get("value") or "",
        ]))
    open(path, "w", encoding="utf-8").write("\n".join(lines) + "\n")
    return path


def cc_cookies(domain):
    """从 CookieCloud 取该域名的 cookie 串；没配或取不到就返回空。"""
    if not (CFG["cc_url"] and CFG["cc_uuid"] and CFG["cc_password"]):
        return ""
    try:
        import hashlib
        from base64 import b64decode
        from Crypto.Cipher import AES
        from Crypto.Util.Padding import unpad
        st, raw, _ = http(CFG["cc_url"].rstrip("/") + "/get/" + CFG["cc_uuid"], timeout=15)
        enc = b64decode(json.loads(raw)["encrypted"])
        salt, ct = enc[8:16], enc[16:]
        key = hashlib.md5(f"{CFG['cc_uuid']}-{CFG['cc_password']}".encode()).hexdigest()[:16].encode()
        kiv, prev = b"", b""
        while len(kiv) < 48:
            prev = hashlib.md5(prev + key + salt).digest()
            kiv += prev
        pt = unpad(AES.new(kiv[:32], AES.MODE_CBC, kiv[32:48]).decrypt(ct), 16)
        data = json.loads(pt.decode()).get("cookie_data") or {}
    except Exception as e:
        print("[cc-fail]", e, flush=True)
        return ""
    arr = cc_collect(domain)
    if not arr:
        return ""
    return "; ".join(f"{c['name']}={c['value']}" for c in arr if c.get("value"))


LOGIN_HINT = re.compile(r'请先登录|登录后查看|需要登录|Please log in|Sign in to continue', re.I)


def looks_login(html):
    title = re.search(r'<title[^>]*>([^<]{0,80})', html or "", re.I)
    t = (title.group(1) if title else "").strip()
    if re.search(r'(登录|登陆|login|sign in)', t, re.I) and len(html) < 60000:
        return True
    return bool(LOGIN_HINT.search(html or "")) and len(html) < 60000


# ---------------------------------------------------------------- 抓取

ENGINES_CACHE = {"t": 0, "v": None}


def engines():
    """读取 templates/engines.json（60 秒缓存），按平台给出解析引擎顺序。"""
    import time as _t
    if ENGINES_CACHE["v"] is not None and _t.time() - ENGINES_CACHE["t"] < 60:
        return ENGINES_CACHE["v"]
    p = os.environ.get("CLIP_ENGINES", os.path.join(os.path.dirname(__file__), "templates", "engines.json"))
    try:
        d = json.load(open(p, encoding="utf-8"))
    except Exception:
        d = {"default": ["everyinfra", "ytdlp", "web"]}
    d.pop("_comment", None)
    ENGINES_CACHE["v"], ENGINES_CACHE["t"] = d, _t.time()
    return d


PLATFORM_ALIASES = [
    ("douyin.com", "douyin"), ("xiaohongshu.com", "xiaohongshu"), ("xhslink.com", "xiaohongshu"),
    ("youtube.com", "youtube"), ("youtu.be", "youtube"),
    ("twitter.com", "twitter"), ("x.com", "twitter"),
    ("bilibili.com", "bilibili"), ("b23.tv", "bilibili"),
    ("zhihu.com", "zhihu"), ("weibo.com", "weibo"), ("weibo.cn", "weibo"),
    ("kuaishou.com", "kuaishou"), ("toutiao.com", "toutiao"),
]


def platform_key(host):
    for suf, key in PLATFORM_ALIASES:
        if host == suf or host.endswith("." + suf):
            return key
    return "web"


def _ytdlp_dump(url):
    env = dict(os.environ)
    env["PYTHONPATH"] = CFG.get("ytdlp_path", "/data/pylibs") + ":" + env.get("PYTHONPATH", "")
    r = subprocess.run([sys.executable, "-m", "yt_dlp", "-J", "--no-warnings", "--no-playlist", url],
                       env=env, capture_output=True, text=True, timeout=180)
    if r.returncode != 0:
        raise RuntimeError("yt-dlp: " + ((r.stderr or "").strip().splitlines() or ["失败"])[-1][:160])
    return json.loads(r.stdout)


def extract_ytdlp(url):
    """通用兜底引擎：yt-dlp 只取元数据，媒体下载仍交给下载环节。"""
    d = _ytdlp_dump(url)
    items = []
    if d.get("thumbnail"):
        items.append(_item("image", d["thumbnail"], "封面"))
    if d.get("duration") or d.get("_type") == "video":
        items.append(_item("video", url, "视频"))
    return {"items": items, "title": d.get("title") or "", "text": d.get("description") or "",
            "author": d.get("uploader") or d.get("channel") or "",
            "site": d.get("extractor_key") or "", "tags": [], "source": "ytdlp"}


ADAPTERS = {
    "douyin": lambda u, h: extract_douyin(u, h),
    "xiaohongshu": lambda u, h: extract_xhs(u),
    "youtube": lambda u, h: extract_youtube(u),
    "twitter": lambda u, h: extract_twitter(u),
    "bilibili": lambda u, h: extract_bilibili(u),
    "zhihu": lambda u, h: extract_zhihu(u),
    "weibo": lambda u, h: extract_weibo(u),
    "kuaishou": lambda u, h: extract_kuaishou(u),
    "toutiao": lambda u, h: extract_toutiao(u),
}


def extract(url, text_hint=""):
    """按 templates/engines.json 的引擎顺序解析，返回 dict(..., engine=用了哪个引擎)。"""
    host = (urllib.parse.urlsplit(url).netloc or "").lower() if url else ""
    if not url:
        return {"items": [], "title": "", "text": text_hint, "author": "", "site": "剪贴板",
                "tags": [], "source": "text", "engine": "none"}
    key = platform_key(host)
    cfg = engines()
    chain = cfg.get(key) or cfg.get("default") or ["everyinfra", "ytdlp", "web"]
    errors = []
    for name in chain:
        try:
            if name == "everyinfra":
                fn = ADAPTERS.get(key)
                if not fn:
                    continue
                res = fn(url, text_hint)
            elif name == "ytdlp":
                res = extract_ytdlp(url)
            elif name == "web":
                res = extract_web(url)
            else:
                continue
            if res and (res.get("items") or res.get("text")):
                res["engine"] = name
                res["platform_key"] = key
                return res
            errors.append(f"{name}: 空结果")
        except Exception as e:
            errors.append(f"{name}: {str(e)[:120]}")
    raise RuntimeError("所有引擎都失败 · " + " | ".join(errors))


def _item(kind, u, cap="", headers=None, refetch=None, audio=None):
    return {"kind": kind, "url": u, "caption": cap, "headers": headers or {},
            "refetch": refetch, "audio": audio}


def extract_douyin(url, text_hint):
    out = {"items": [], "title": "", "text": text_hint, "author": "", "site": "抖音",
           "tags": [], "source": "douyin"}
    link = url
    if "v.douyin.com" in url:
        r = everyinfra("douyin", "resolve_links", {"text": text_hint or url})
        for row in rows_of(r):
            if row.get("url"):
                link = row["url"]
                break
    meta = rows_of(everyinfra("douyin", "video", {"url": link}))
    if not meta:
        raise RuntimeError("抖音：未取到作品信息")
    m = meta[0]
    media = rows_of(everyinfra("douyin", "media_links", {"urls": [m.get("url") or link], "fresh": True}))
    md = media[0] if media else {}
    hdr = md.get("request_headers") or {"Referer": "https://www.douyin.com/"}
    refetch = {"platform": "douyin", "action": "media_links",
               "params": {"urls": [m.get("url") or link], "fresh": True}}
    for i, u in enumerate(md.get("image_urls") or [], 1):
        out["items"].append(_item("image", u, f"{i:02d}", hdr, refetch))
    vu = md.get("video_url") or md.get("play_url")
    if vu:
        out["items"].append(_item("video", vu, "视频", hdr, refetch))
    first = (m.get("text") or "").strip().split("\n")[0]
    first = re.split(r'[。！？!?]', first)[0][:40]
    out["title"] = first or "抖音作品"
    out["text"] = m.get("text") or ""
    out["author"] = m.get("author_name") or ""
    out["tags"] = m.get("hashtags") or []
    return out


def extract_xhs(url):
    out = {"items": [], "title": "", "text": "", "author": "", "site": "小红书",
           "tags": [], "source": "xhs"}
    rows = rows_of(everyinfra("xiaohongshu", "note", {"url": url}))
    if not rows:
        raise RuntimeError("小红书：笔记不可用")
    m = rows[0]
    for i, u in enumerate(m.get("images") or [], 1):
        out["items"].append(_item("image", u, f"{i:02d}"))
    if m.get("video_url"):
        out["items"].append(_item("video", m["video_url"], "视频"))
    elif m.get("is_video"):
        # note 详情不返回 video_url（字段缺口），把页面地址交给 yt-dlp 自己解析
        out["items"].append(_item("video", url, "视频"))
        if m.get("cover_url"):
            out["items"].append(_item("image", m["cover_url"], "封面"))
    out["title"] = m.get("title") or ""
    out["text"] = m.get("text") or ""
    out["author"] = m.get("author_name") or ""
    out["tags"] = m.get("tags") or []
    return out


def extract_youtube(url):
    out = {"items": [], "title": "", "text": "", "author": "", "site": "YouTube",
           "tags": [], "source": "youtube"}
    rows = rows_of(everyinfra("youtube", "video", {"url": url}))
    if not rows:
        raise RuntimeError("YouTube：未取到视频信息")
    m = rows[0]
    out["title"] = m.get("title") or ""
    out["text"] = m.get("text") or ""
    out["author"] = m.get("author_name") or ""
    out["tags"] = m.get("hashtags") or []
    try:
        tr = rows_of(everyinfra("youtube", "transcript", {"url": url}))
        if tr and tr[0].get("text"):
            out["text"] = tr[0]["text"]
    except Exception:
        pass
    fmt = rows_of(everyinfra("youtube", "media_links", {"url": url}))
    best = None
    if fmt:
        d = fmt[0]
        prog = [f for f in (d.get("formats") or []) if (f.get("url") or "").startswith("http")]
        adap = [f for f in (d.get("adaptive_formats") or []) if (f.get("url") or "").startswith("http")]
        audio_only = [f for f in adap if not f.get("vcodec") or f.get("vcodec") == "none"]
        video_only = [f for f in adap if (f.get("vcodec") or "none") != "none" and (f.get("height") or 0) <= 1080]
        video_only.sort(key=lambda f: (f.get("height") or 0, f.get("bitrate") or 0), reverse=True)
        audio_only.sort(key=lambda f: f.get("bitrate") or 0, reverse=True)
        if video_only:
            best = dict(video_only[0])
            if audio_only:
                best["audio"] = audio_only[0]["url"]
        elif prog:
            best = prog[0]
    if best:
        out["items"].append(_item("video", best["url"], "视频", audio=best.get("audio")))
    if m.get("thumbnail_url"):
        out["items"].append(_item("image", m["thumbnail_url"], "封面"))
    return out


URL_ONLY = re.compile(r'^\s*https?://\S+\s*$')


def _tw_get(tid):
    rows = rows_of(everyinfra("twitter", "post", {"id": tid}))
    return rows[0] if rows else None


def extract_twitter(url):
    out = {"items": [], "title": "", "text": "", "author": "", "site": "X",
           "tags": [], "source": "x"}
    m = re.search(r"/status(?:es)?/(\d+)", url)
    if not m:
        raise RuntimeError("X：链接里没有 status id")
    tid = m.group(1)
    try:
        row = _tw_get(tid)
        # 正文只有一条链接（转发式分享）时，跟进去用被链接那条的文字/媒体
        if row and URL_ONLY.match(row.get("text") or ""):
            inner = re.search(r"/status(?:es)?/(\d+)", row["text"])
            if inner and inner.group(1) != tid:
                deeper = _tw_get(inner.group(1))
                if deeper:
                    row = deeper
        if row:
            body = re.sub(r'https?://\S+', '', row.get("text") or "").strip()
            out["text"] = row.get("text") or ""
            out["title"] = body[:60]
            out["author"] = row.get("author_name") or ""
            out["tags"] = row.get("hashtags") or []
            for i, md in enumerate(row.get("media") or [], 1):
                typ = md.get("type") or ""
                if typ == "photo":
                    u = md.get("url") or md.get("media_url_https")
                    if u:
                        out["items"].append(_item("image", u, f"{i:02d}"))
                    continue
                # 视频：url 是封面图，video_url 才是正片
                vu = md.get("video_url")
                poster = md.get("url")
                if vu:
                    out["items"].append(_item("video", vu, "视频"))
                    if poster:
                        out["items"].append(_item("image", poster, "封面"))
                elif poster:
                    # 拿不到直链才回落到让 yt-dlp 解析整条推文
                    out["items"].append(_item("video", url, "视频"))
            if out["items"]:
                return out
    except Exception:
        pass
    # 兜底：推特嵌入接口（免费）
    st, raw, _ = http(f"https://cdn.syndication.twimg.com/tweet-result?id={tid}&lang=en&token=1")
    body = raw.decode("utf-8", "replace")
    data = json.loads(body)
    out["text"] = data.get("text") or ""
    out["title"] = out["text"][:80]
    out["author"] = (data.get("user") or {}).get("name") or ""
    for i, md in enumerate(data.get("mediaDetails") or [], 1):
        if md.get("type") == "photo":
            out["items"].append(_item("image", md.get("media_url_https"), f"{i:02d}",
                                      refetch={"platform": "twitter", "action": "syndication",
                                               "params": {"id": tid}}))
        else:
            vs = [v for v in ((md.get("video_info") or {}).get("variants") or [])
                  if v.get("content_type") == "video/mp4"]
            vs.sort(key=lambda v: v.get("bitrate") or 0, reverse=True)
            if vs:
                out["items"].append(_item("video", vs[0]["url"], "视频"))
    return out


def extract_bilibili(url):
    out = {"items": [], "title": "", "text": "", "author": "", "site": "B站",
           "tags": [], "source": "bilibili"}
    try:
        rows = rows_of(everyinfra("bilibili", "video", {"url": url}))
    except Exception:
        rows = []
    m = rows[0] if rows else {}
    out["title"] = m.get("title") or ""
    out["text"] = m.get("text") or ""
    out["author"] = m.get("author_name") or ""
    out["tags"] = m.get("tags") or []
    if m.get("thumbnail_url"):
        out["items"].append(_item("image", m["thumbnail_url"], "封面"))
    try:
        sub = rows_of(everyinfra("bilibili", "subtitles", {"url": url}))
        if sub and sub[0].get("text"):
            out["text"] = sub[0]["text"]
    except Exception:
        pass
    cid = m.get("cid")
    if not cid:
        try:
            parts = rows_of(everyinfra("bilibili", "video_parts", {"url": url}))
            if parts:
                cid = parts[0].get("cid")
                if not out["title"]:
                    out["title"] = parts[0].get("title") or ""
        except Exception:
            cid = None
    if cid:
        try:
            ml = rows_of(everyinfra("bilibili", "media_links", {"url": url, "cid": str(cid)}))
            if ml:
                d = ml[0]
                ref = {"Referer": d.get("streams_referer") or "https://www.bilibili.com"}
                vs = [x for x in (d.get("video_streams") or []) if x.get("url")]
                aus = [x for x in (d.get("audio_streams") or []) if x.get("url")]
                vs.sort(key=lambda x: x.get("height") or 0, reverse=True)
                aus.sort(key=lambda x: x.get("bandwidth") or 0, reverse=True)
                if vs:
                    out["items"].append(_item("video", vs[0]["url"], "视频",
                                              ref, audio=(aus[0]["url"] if aus else None)))
        except Exception:
            pass
    if not out["items"] and not out["text"]:
        raise RuntimeError("B站：未取到可剪内容")
    return out


def extract_zhihu(url):
    out = {"items": [], "title": "", "text": "", "author": "", "site": "知乎",
           "tags": [], "source": "zhihu"}
    rows = rows_of(everyinfra("zhihu", "content_detail", {"url": url}))
    if not rows:
        raise RuntimeError("知乎：未取到内容")
    m = rows[0]
    out["title"] = m.get("title") or (m.get("text") or "")[:40]
    out["text"] = m.get("text") or ""
    out["author"] = m.get("author_name") or ""
    return out


def extract_weibo(url):
    out = {"items": [], "title": "", "text": "", "author": "", "site": "微博",
           "tags": [], "source": "weibo"}
    rows = rows_of(everyinfra("weibo", "post_detail", {"url": url}))
    if not rows:
        raise RuntimeError("微博：未取到博文")
    m = rows[0]
    out["text"] = m.get("text") or ""
    out["title"] = out["text"][:40]
    out["author"] = m.get("author_name") or ""
    for i, u in enumerate(m.get("image_urls") or [], 1):
        out["items"].append(_item("image", u, f"{i:02d}"))
    if m.get("video_url"):
        out["items"].append(_item("video", m["video_url"], "视频"))
    elif m.get("is_video"):
        # note 详情不返回 video_url（字段缺口），把页面地址交给 yt-dlp 自己解析
        out["items"].append(_item("video", url, "视频"))
        if m.get("cover_url"):
            out["items"].append(_item("image", m["cover_url"], "封面"))
    return out


def extract_kuaishou(url):
    out = {"items": [], "title": "", "text": "", "author": "", "site": "快手",
           "tags": [], "source": "kuaishou"}
    rows = rows_of(everyinfra("kuaishou", "video", {"url": url}))
    if not rows:
        raise RuntimeError("快手：未取到视频")
    m = rows[0]
    out["text"] = m.get("text") or ""
    out["title"] = out["text"][:40]
    out["author"] = m.get("author_name") or ""
    if m.get("cover_url"):
        out["items"].append(_item("image", m["cover_url"], "封面"))
    return out


def extract_toutiao(url):
    out = {"items": [], "title": "", "text": "", "author": "", "site": "头条",
           "tags": [], "source": "toutiao"}
    rows = rows_of(everyinfra("toutiao", "article", {"url": url}))
    if not rows:
        raise RuntimeError("头条：未取到文章")
    m = rows[0]
    out["title"] = m.get("title") or ""
    out["text"] = m.get("content_text") or m.get("text") or ""
    out["author"] = m.get("author_name") or ""
    if m.get("cover"):
        out["items"].append(_item("image", m["cover"], "封面"))
    return out


def extract_web(url):
    import trafilatura
    from bs4 import BeautifulSoup
    out = {"items": [], "title": "", "text": "", "author": "", "site": "",
           "tags": [], "source": "web"}
    host = urllib.parse.urlsplit(url).netloc.lower()
    ck = cc_cookies(host)
    st, raw, hdrs = http(url, headers={"Cookie": ck} if ck else None, timeout=45)
    html = fix_lazy(raw.decode("utf-8", "replace"))
    if looks_login(html):
        raise NeedsLogin(host)
    soup = BeautifulSoup(html, "html.parser")
    tpl = site_for(host) or {}

    title = tpl.get("title") or ""
    if not title:
        og = soup.find("meta", attrs={"property": "og:title"}) or soup.find("meta", attrs={"name": "og:title"})
        title = (og.get("content") if og else "") or (soup.title.get_text() if soup.title else "")
    for s_ in tpl.get("title_strip", []):
        title = title.replace(s_, "")
    out["title"] = title.strip()
    out["site"] = tpl.get("site") or host

    md = trafilatura.extract(html, output_format="markdown", include_images=True,
                             include_links=True, url=url) or ""
    meta = trafilatura.extract_metadata(html, default_url=url)
    if meta:
        out["author"] = (meta.author or "") or ""
        out["title"] = out["title"] or (meta.title or "")
        out["site"] = out["site"] or (meta.sitename or "")
    out["text"] = re.sub(r'!\[[^\]]*\]\([^)]+\)', '', md).strip()

    urls = []
    g = tpl.get("gallery")
    if g:
        for el in soup.select(g["selector"]):
            u = el.get(g.get("attr", "src")) or el.get("src")
            if u:
                urls.append(urllib.parse.urljoin(url, u))
    if not urls:
        for m in re.finditer(r'!\[([^\]]*)\]\((https?://[^)\s]+)\)', md):
            urls.append(m.group(2))
    if not urls:
        for img in soup.find_all("img"):
            u = img.get("src") or ""
            if u.startswith("http") and not re.search(r'logo|icon|avatar', u, re.I):
                urls.append(u)
    seen = set()
    for i, u in enumerate([x for x in urls if not (x in seen or seen.add(x))], 1):
        out["items"].append(_item("image", u, f"{i:02d}"))
    return out


# ---------------------------------------------------------------- 媒体

def placeholder(idx, clip_id):
    return f"{CFG['media_base']}/_placeholder/failed.webp?clip={clip_id}&idx={idx}"


def download(src, headers=None, timeout=120):
    base = {"User-Agent": CFG["ua"], **(headers or {})}

    def _get(hdrs):
        req = urllib.request.Request(src, headers=hdrs)
        h = hashlib.sha256()
        chunks = []
        with urllib.request.urlopen(req, timeout=timeout) as r:
            ctype = r.headers.get("Content-Type", "")
            while True:
                b = r.read(1 << 16)
                if not b:
                    break
                h.update(b)
                chunks.append(b)
        return h.hexdigest(), b"".join(chunks), ctype

    def _chunked(hdrs, chunk=4 << 20):
        """分块 Range 下载：B站 CDN 只接受有限的区间请求（裸 GET 和超大区间都 403）。"""
        h, parts, start, total, ctype = hashlib.sha256(), [], 0, None, ""
        while True:
            rng = f"bytes={start}-{start + chunk - 1}"
            req = urllib.request.Request(src, headers={**hdrs, "Range": rng})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                data = r.read()
                ctype = ctype or r.headers.get("Content-Type", "")
                cr = r.headers.get("Content-Range") or ""
                if total is None and "/" in cr:
                    try:
                        total = int(cr.rsplit("/", 1)[-1])
                    except ValueError:
                        total = None
            if not data:
                break
            parts.append(data)
            h.update(data)
            start += len(data)
            if (total and start >= total) or len(data) < chunk:
                break
        if not parts:
            raise RuntimeError("分块下载没拿到数据")
        return h.hexdigest(), b"".join(parts), ctype

    try:
        return _get(base)
    except urllib.error.HTTPError as e:
        # B站等 CDN 裸 GET 直接 403，只给分块区间
        if e.code in (403, 416):
            return _chunked(base)
        raise


def download_to_file(src, dest, headers=None, timeout=120, max_bytes=None):
    """流式下载到 dest，支持断点续传，返回 (path, ctype, size)。

    - 未完成只写 dest.part；进程被杀或网络失败都保留，下次从已有字节继续；
    - 已有 .part 时发 Range；服务端不支持 Range 就从头来；
    - B站等对裸 GET 返回 403 的 CDN 走 4 MiB Range 分块；
    - max_bytes 给视频设硬上限，防止长直播/异常流把配额吃穿。
    """
    base = {"User-Agent": CFG["ua"], **(headers or {})}
    os.makedirs(os.path.dirname(os.path.abspath(dest)), exist_ok=True)
    part, urlfile, ctypefile = dest + ".part", dest + ".url", dest + ".ctype"

    def _read_ctype():
        try:
            return open(ctypefile, encoding="utf-8").read().strip()
        except Exception:
            return ""

    def _write_ctype(ctype):
        try:
            with open(ctypefile, "w", encoding="utf-8") as f:
                f.write(ctype or "")
        except Exception:
            pass

    def _check_max(n):
        if max_bytes and n > max_bytes:
            raise RuntimeError("视频超过 %d MB 上限" % (max_bytes // (1024 * 1024)))

    def _complete(ctype, size):
        _write_ctype(ctype)
        return dest, ctype, size

    if os.path.exists(dest) and os.path.getsize(dest) > 0:
        return dest, _read_ctype(), os.path.getsize(dest)

    # 旧 .part 若是别的 URL 留下的，不能接着拼
    if os.path.exists(part):
        try:
            old = open(urlfile, encoding="utf-8").read().strip()
        except Exception:
            old = ""
        if old and old != src:
            os.remove(part)
    try:
        with open(urlfile, "w", encoding="utf-8") as f:
            f.write(src)
    except Exception:
        pass

    def _stream(r, mode, start):
        ctype = r.headers.get("Content-Type", "")
        cr = r.headers.get("Content-Range") or ""
        total = None
        if "/" in cr:
            try:
                total = int(cr.rsplit("/", 1)[-1])
            except ValueError:
                total = None
        cl = r.headers.get("Content-Length")
        if total is None and cl and cl.isdigit():
            total = int(cl) + (start if mode == "ab" else 0)
        if total is not None:
            _check_max(total)
        size = start
        with open(part, mode) as f:
            while True:
                b = r.read(1 << 16)
                if not b:
                    break
                f.write(b)
                size += len(b)
                _check_max(size)
        if total is not None and size < total:
            raise RuntimeError("下载未完成：%d/%d" % (size, total))
        os.replace(part, dest)
        return _complete(ctype, size)

    # 普通 GET；有 .part 时带 Range 续传
    start = os.path.getsize(part) if os.path.exists(part) else 0
    try:
        hdrs = dict(base)
        if start:
            hdrs["Range"] = "bytes=%d-" % start
        req = urllib.request.Request(src, headers=hdrs)
        with urllib.request.urlopen(req, timeout=timeout) as r:
            if r.getcode() == 206:
                cr = r.headers.get("Content-Range") or ""
                if start and not cr.startswith("bytes %d-" % start):
                    # 不能把起点不对的内容追加到旧文件后面
                    os.remove(part)
                    raise RuntimeError("Range 起点不匹配")
                return _stream(r, "ab" if start else "wb", start)
            return _stream(r, "wb", 0)
    except urllib.error.HTTPError as e:
        if e.code not in (403, 416):
            raise
        # B站等 CDN：裸 GET 403，只接受有限区间
    except RuntimeError:
        raise
    except Exception:
        raise

    # 4 MiB Range 分块；从现有 .part 长度继续
    chunk = 4 << 20
    ctype, total = "", None
    start = os.path.getsize(part) if os.path.exists(part) else 0
    while True:
        hdrs = dict(base)
        hdrs["Range"] = "bytes=%d-%d" % (start, start + chunk - 1)
        try:
            req = urllib.request.Request(src, headers=hdrs)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                code = r.getcode()
                ctype = ctype or r.headers.get("Content-Type", "")
                cr = r.headers.get("Content-Range") or ""
                if total is None and "/" in cr:
                    try:
                        total = int(cr.rsplit("/", 1)[-1])
                    except ValueError:
                        total = None
                if total is not None:
                    _check_max(total)
                if code == 200:
                    # 服务端忽略 Range，只能从 0 重来
                    return _stream(r, "wb", 0)
                data = r.read()
        except urllib.error.HTTPError as e:
            if e.code == 416:
                if total is not None and start >= total:
                    os.replace(part, dest)
                    return _complete(ctype, os.path.getsize(dest))
                raise
            raise
        if not data:
            break
        with open(part, "ab") as f:
            f.write(data)
        start += len(data)
        _check_max(start)
        if (total is not None and start >= total) or len(data) < chunk:
            break
    if total is not None and start < total:
        raise RuntimeError("分块下载未完成：%d/%d" % (start, total))
    if not os.path.exists(part):
        raise RuntimeError("分块下载没拿到数据")
    os.replace(part, dest)
    return _complete(ctype, os.path.getsize(dest))


def file_sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def ext_of(ctype, url):
    m = {".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".png": "image/png",
         ".gif": "image/gif", ".webp": "image/webp", ".mp4": "video/mp4"}
    for e, t in m.items():
        if t in (ctype or ""):
            return e
    p = urllib.parse.urlsplit(url).path
    return os.path.splitext(p)[1].lower() or ".bin"


def upload(blob, key, ctype):
    if not CFG["minio_endpoint"]:
        return None
    import boto3
    from botocore.config import Config as BotoConfig
    s3 = boto3.client("s3", endpoint_url=CFG["minio_endpoint"],
                      aws_access_key_id=CFG["minio_key"],
                      aws_secret_access_key=CFG["minio_secret"],
                      region_name="us-east-1",
                      config=BotoConfig(s3={"addressing_style": "path"},
                                        retries={"max_attempts": 3}))
    s3.put_object(Bucket=CFG["minio_bucket"], Key=key, Body=blob,
                  ContentType=ctype or "application/octet-stream")
    return f"{CFG['media_base']}/{key}"


def upload_file(path, key, ctype):
    """把磁盘文件流式上传到 MinIO，不把整个视频读进内存。"""
    if not CFG["minio_endpoint"]:
        return None
    import boto3
    from botocore.config import Config as BotoConfig
    s3 = boto3.client("s3", endpoint_url=CFG["minio_endpoint"],
                      aws_access_key_id=CFG["minio_key"],
                      aws_secret_access_key=CFG["minio_secret"],
                      region_name="us-east-1",
                      config=BotoConfig(s3={"addressing_style": "path"},
                                        retries={"max_attempts": 3}))
    s3.upload_file(path, CFG["minio_bucket"], key,
                   ExtraArgs={"ContentType": ctype or "application/octet-stream"})
    return f"{CFG['media_base']}/{key}"


# ---------------------------------------------------------------- 元数据规范化

BAD_TITLE = re.compile(r'[\\/:*?"<>|\r\n\t]+')
SUFFIX = re.compile(r'\s*[-|_–]\s*(知乎|少数派|哔哩哔哩|Bilibili|微信公众号|掘金|CSDN|简书|豆瓣|微博|YouTube)\s*$', re.I)
TAG_OK = re.compile(r'^[\w\u4e00-\u9fff-]{1,12}$')
TAG_BAD = {"广告", "推广", "转载", "首页", "登录", "注册", "下载"}


def norm_title(raw, filename=False):
    t = (raw or "").strip()
    t = SUFFIX.sub("", t)
    t = re.sub(r'^[【\[『「][^】\]』」]*[】\]』」]\s*', '', t).strip()   # 去掉开头的【xxx】
    t = re.sub(r'^[】\]』」]+', '', t).strip()
    t = re.sub(r'\s+', ' ', t)
    t = re.sub(r'[，,。、；;：:\s]+$', '', t)
    if filename:
        t = BAD_TITLE.sub("-", t).strip(" -")
        if len(t) > 60:
            t = t[:60].rsplit(" ", 1)[0].rstrip(" -") or t[:60]
    return t[:120]


def norm_tags(raw):
    if isinstance(raw, str):
        raw = re.split(r'[,，、#|\s]+', raw)
    out, seen = [], set()
    for t in raw or []:
        if not isinstance(t, str):
            continue
        t = t.strip().lstrip("#")
        if not t or t in TAG_BAD or not TAG_OK.match(t):
            continue
        k = t.lower()
        if k in seen:
            continue
        seen.add(k)
        out.append(t)
    return out[:6]


def norm_summary(raw):
    s = re.sub(r'<[^>]+>', '', raw or '')
    s = (s.replace("&amp;", "&").replace("&nbsp;", " ").replace("&quot;", '"')
          .replace("&#39;", "'").replace("&lt;", "<").replace("&gt;", ">"))
    s = re.sub(r'\s+', ' ', s).strip().lstrip('#').strip()
    return s[:120]


# ---------------------------------------------------------------- 渲染

def yaml_block(d):
    return yaml.safe_dump(d, allow_unicode=True, sort_keys=False, default_flow_style=False).strip()


def gallery_block(items):
    lines = ["```obs-gallery", "sources:", "  - type: external", "    urls:"]
    for it in items:
        if it["kind"] != "image":
            continue
        lines.append("      - url: " + json.dumps(it["url"], ensure_ascii=False))
        if it.get("caption"):
            lines.append("        caption: " + json.dumps(it["caption"], ensure_ascii=False))
    if len(lines) <= 4:
        return None
    lines += ["view:", "  type: thumbnail", "  pagination: true", "  itemsPerPage: 24", "```"]
    return lines


def render(clip, ext_res, media_items, title, tags, summary, sources):
    cover = next((m["url"] for m in media_items if m["kind"] == "image"), "")
    fm = {
        "title": title,
        "url": clip["url"] or "",
        "author": ext_res.get("author") or "",
        "site": ext_res.get("site") or "",
        "created": datetime.now().strftime("%Y-%m-%d %H:%M"),
        "origin": "external",
        "agent": "clip",
        "generated": datetime.now().strftime("%Y-%m-%d"),
        "tags": tags,
    }
    if summary:
        fm["summary"] = summary
    fm["title_source"] = clip.get("title_source") or "origin"
    fm["tags_source"] = clip.get("tags_source") or "origin"
    if summary:
        fm["summary_source"] = clip.get("summary_source") or "origin"
    imgs = [m for m in media_items if m["kind"] == "image"]
    if len(imgs) >= CFG["gallery_min"]:
        fm["type"] = "gallery"
        fm["image_count"] = len(imgs)

    body = ["# " + title, ""]
    if cover and len(media_items) == 1 and media_items[0]["kind"] == "image":
        body += [f"![]({cover})", ""]
    gb = gallery_block(media_items) if len(media_items) >= CFG["gallery_min"] else None
    if gb:
        body += gb + [""]
    for m in media_items:
        if m["kind"] == "video":
            size = m.get("bytes") or 0
            body += [f"[▶ 视频 {m.get('caption') or ''} · {size/1048576:.1f} MB]({m['url']})", ""]
    text = (ext_res.get("text") or "").strip()
    if text:
        body += [text, ""]
    if clip["url"]:
        body += [f"> 来源：{clip['url']}", ""]
    return "---\n" + yaml_block(fm) + "\n---\n\n" + "\n".join(body)


def unique_path(title):
    base = os.path.join(CFG["vault"], CFG["inbox"])
    os.makedirs(base, exist_ok=True)
    name = norm_title(title, filename=True) or "未命名剪藏"
    p = os.path.join(base, name + ".md")
    n = 2
    while os.path.exists(p):
        p = os.path.join(base, f"{name}-{n}.md")
        n += 1
    return p


def atomic_write(path, text):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8", newline="") as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


# ---------------------------------------------------------------- 站点模板

SITE_CACHE = {"t": 0, "d": {}}


def sites():
    import time as _t
    p = os.environ.get("CLIP_TEMPLATES", os.path.join(os.path.dirname(__file__), "templates", "sites.json"))
    try:
        if _t.time() - SITE_CACHE["t"] < 60:
            return SITE_CACHE["d"]
        SITE_CACHE["d"] = json.load(open(p, encoding="utf-8")) if os.path.exists(p) else {}
        SITE_CACHE["t"] = _t.time()
    except Exception:
        SITE_CACHE["d"] = {}
    return SITE_CACHE["d"]


def site_for(host):
    for k, v in sites().items():
        if host == k or host.endswith("." + k):
            return v
    return None


LAZY_ATTR = r'(?:original|src|actualsrc|echo|lazy-src)'
LAZY_RE = re.compile(r'(<img[^>]*?)\sdata-' + LAZY_ATTR + r'="([^"]+)"', re.I)


def fix_lazy(html):
    """把懒加载属性（data-original / data-src / ...）提升为 src。"""
    return LAZY_RE.sub(lambda m: m.group(1) + ' src="' + m.group(2) + '"', html)


# ---------------------------------------------------------------- AI 增强

def ai_chat(messages, model="gemini-3.6-flash", timeout=60):
    key = CFG["everyinfra_key"]
    if not key:
        return None
    body = json.dumps({"model": model, "messages": messages,
                       "temperature": 0.2, "max_tokens": 400}).encode()
    req = urllib.request.Request("https://api.everyinfra.com/api/v1/chat/completions",
                                 data=body, method="POST",
                                 headers={"Content-Type": "application/json",
                                          "Authorization": "Bearer " + key})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            d = json.loads(r.read().decode())
        return (d.get("choices") or [{}])[0].get("message", {}).get("content")
    except Exception as e:
        print("[ai-fail]", e, flush=True)
        return None


VOCAB = {"t": 0, "v": None, "a": {}}


def load_vocab():
    if time.time() - VOCAB["t"] < 300 and VOCAB["v"] is not None:
        return VOCAB["v"], VOCAB["a"]
    try:
        d = json.load(open(os.environ.get("CLIP_VOCAB", "/data/tags.json"), encoding="utf-8"))
        VOCAB["v"] = [x["name"] for x in d.get("topics", []) if x.get("name")][:60]
        VOCAB["a"] = {k.lower(): v for k, v in (d.get("aliases") or {}).items()}
    except Exception:
        VOCAB["v"], VOCAB["a"] = [], {}
    VOCAB["t"] = time.time()
    return VOCAB["v"], VOCAB["a"]


def load_prompt():
    p = os.environ.get("CLIP_PROMPT", os.path.join(os.path.dirname(__file__), "prompts", "enrich.md"))
    try:
        return open(p, encoding="utf-8").read()
    except Exception:
        return "只输出 JSON：{\"title\":\"\",\"tags\":[],\"summary\":\"\"}"


def enrich(title, res, n_img=0):
    """返回 (title, tags, summary) 或 None；任何异常都返回 None，不阻塞剪藏。"""
    text = (res.get("text") or "")[:8000]
    payload = {"title": title, "site": res.get("site") or "", "author": res.get("author") or "",
               "text": text}
    if n_img:
        payload["images"] = n_img
    vocab, aliases = load_vocab()
    sys_prompt = load_prompt()
    if vocab:
        sys_prompt += ("\n\n优先从这个主题词表里选标签（没有合适的可以自造，但不要造同义词）：\n"
                       + "、".join(vocab))
    raw = ai_chat([{"role": "system", "content": sys_prompt},
                   {"role": "user", "content": json.dumps(payload, ensure_ascii=False)}])
    if not raw:
        return None
    s = raw.strip()
    s = re.sub(r'^```(?:json)?|```$', '', s, flags=re.M).strip()
    m = re.search(r'\{.*\}', s, re.S)
    if not m:
        return None
    try:
        d = json.loads(m.group(0))
    except Exception:
        return None
    if not isinstance(d, dict):
        return None
    _, aliases = load_vocab()
    tags = norm_tags(d.get("tags") or [])
    tags = [aliases.get(t.lower(), t) for t in tags]
    return {
        "title": norm_title(d.get("title") or ""),
        "tags": tags,
        "summary": norm_summary(d.get("summary") or ""),
    }


TAG_SPLIT = re.compile(r'[\s｜|·・/\\,，、\-—【】\[\]()（）:：]+')
TAG_STOP = {"原创", "转载", "投稿", "作品", "集锦", "更新", "完整版", "无修", "高清", "合集",
            "手势验证", "多GIF", "多gif", "多P", "多p", "多图", "附图", "含图", "无水印",
            "原创自拍", "自拍", "原创作品", "验证", "认证"}


PILE_SITES = {"绅士会所", "色花堂", "98堂"}


def looks_like_wordpile(title, site="", n_img=0):
    """判断标题是不是「词堆」（图站/论坛那种），是才按规则拆词；
    新闻、技术博客这类标题不能拆，交给 AI。"""
    t = title or ""
    if site in PILE_SITES:
        return True
    if re.search(r'【\s*\d+\s*[Pp]', t) or re.search(r'\d+\s*[Pp]\s*\+', t):
        return True
    cjk = [x for x in re.split(r'\s+', t) if re.search(r'[\u4e00-\u9fff]', x) and 2 <= len(x) <= 8]
    return len(cjk) >= 3 and not re.search(r'[。！？；]', t)


def title_tags(title, site="", n_img=0, limit=5):
    """从标题里拆标签：图集类笔记的标题本来就是一串词，没必要让 AI 猜。"""
    out = []
    for tok in TAG_SPLIT.split(title or ""):
        t = tok.strip()
        limit_len = 8 if re.search(r'[\u4e00-\u9fff]', t) else 12
        if not (2 <= len(t) <= limit_len):
            continue
        if t.isdigit() or t in TAG_STOP or t in out:
            continue
        if re.fullmatch(r'\d+[Pp]', t) or '+' in t or '#P' in t:
            continue
        if re.fullmatch(r'[\W_]+', t):
            continue
        out.append(t)
    if site and site not in out and len(site) <= 12:
        out.append(site)
    if n_img >= 5:
        out.append("图集")
    return norm_tags(out[:limit])


COOKIE_NEEDS = [
    ("bilibili.com", "B站", ["SESSDATA"], "有 SESSDATA 才能拿 1080P，否则只有 480P"),
    ("xiaohongshu.com", "小红书", ["web_session", "a1"], "缺 web_session 时视频笔记容易 503"),
    ("x.com", "X / 推特", ["auth_token"], "公开推文不需要，蓝标/私密内容才用"),
    ("douyin.com", "抖音", ["ttwid", "sessionid"], "缺 ttwid 时直链容易过期"),
    ("weibo.com", "微博", ["SUB"], "长文与视频需要登录态"),
    ("zhihu.com", "知乎", ["z_c0"], "专栏全文需要登录态"),
]


def cc_meta():
    cc_data()
    return CC_CACHE["m"]


def cookie_report():
    """给 /cookies 页用：每个平台的 cookie 覆盖情况与结论。"""
    data = cc_data()
    rows = []
    for dom, label, needs, note in COOKIE_NEEDS:
        hit = cc_collect(dom)
        names = {c.get("name") for c in hit}
        have = [n for n in needs if n in names]
        if not hit:
            state, tone = "未配置", "bad"
        elif needs and len(have) == len(needs):
            state, tone = "可用", "ok"
        elif have:
            state, tone = "部分可用（缺 " + "、".join(n for n in needs if n not in names) + "）", "warn"
        else:
            state, tone = "已同步但无关键字段", "warn"
        rows.append({"domain": dom, "label": label, "count": len(hit),
                     "needs": needs, "have": have, "state": state, "tone": tone, "note": note})
    extra = sorted(
        ({"domain": d, "count": len(v)} for d, v in data.items()
         if not any(d.lstrip(".").endswith(n[0]) for n in COOKIE_NEEDS)),
        key=lambda x: -x["count"])
    return {"updated": CC_CACHE["m"].get("update_time", ""), "platforms": rows,
            "domains": len(data), "others": extra[:30]}
