#!/usr/bin/env python3
"""Clip HTTP 服务 + 记录页。"""
import html
import json
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import core
import worker
from core import CFG, db

PORT = int(__import__("os").environ.get("CLIP_PORT", "8721"))
TITLE = "剪藏记录"


def page(body):
    return f"""<!doctype html><html lang="zh"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{TITLE}</title><style>
body{{font:14px/1.6 -apple-system,system-ui,"PingFang SC",sans-serif;margin:24px;color:#222;background:#fafafa}}
a{{color:#0b5cad;text-decoration:none}} table{{border-collapse:collapse;width:100%;background:#fff}}
th,td{{border-bottom:1px solid #eee;padding:8px 10px;text-align:left;font-size:13px}}
th{{background:#f4f4f5;font-weight:600}} .ok{{color:#0a7d33}} .partial{{color:#b26a00}}
.failed{{color:#b3261e}} .queued,.running{{color:#555}} .muted{{color:#888}}
code{{background:#f2f2f4;padding:1px 4px;border-radius:3px}}</style></head><body>{body}</body></html>"""


def badge(s):
    return f'<span class="{s}">{html.escape(s)}</span>'


def index(qs):
    st = qs.get("status", [""])[0]
    c = db()
    sql = "SELECT * FROM clips"
    args = []
    if st:
        sql += " WHERE status=?"
        args.append(st)
    sql += " ORDER BY created_at DESC LIMIT 200"
    rows = c.execute(sql, args).fetchall()
    c.close()
    trs = []
    for r in rows:
        note = r["note_path"] or ""
        link = f'<a href="/t/{r["id"]}">{html.escape(r["title"] or "(无标题)")}</a>'
        trs.append(f"<tr><td class=muted>{r['created_at'][:16].replace('T',' ')}</td>"
                   f"<td>{html.escape(r['source'] or '')}</td><td>{link}</td>"
                   f"<td>{badge(r['status'])}</td>"
                   f"<td class=muted>{html.escape((r['warning'] or '')[:40])}</td>"
                   f"<td class=muted>{r['bytes']//1024 if r['bytes'] else 0} KB</td></tr>")
    filt = "".join(f'<a href="/?status={s}" style="margin-right:8px">{s}</a>'
                   for s in ("", "ok", "partial", "failed", "queued"))
    return page(f"<h2>{TITLE}</h2><p>{filt}</p>"
                f"<table><tr><th>时间</th><th>来源</th><th>标题</th><th>状态</th>"
                f"<th>备注</th><th>大小</th></tr>{''.join(trs)}</table>")


def detail(tid):
    d = worker.task_info(tid)
    if not d:
        return page("<p>没有这条记录</p>")
    c = db()
    ms = c.execute("SELECT * FROM media WHERE clip_id=? ORDER BY idx", (tid,)).fetchall()
    c.close()
    rows = "".join(
        f"<tr><td>{m['idx']}</td><td>{m['kind']}</td><td>{badge(m['status'])}</td>"
        f"<td class=muted>{m['attempts']}</td><td><a href='{m['stored_url'] or m['placeholder_url']}'>"
        f"{(m['stored_url'] or '占位图')[-40:]}</a></td>"
        f"<td class=muted>{html.escape((m['last_error'] or '')[:60])}</td></tr>" for m in ms)
    obs = ""
    if d["notePath"]:
        obs = (f"<p><a href=\"obsidian://open?vault=%E6%88%91%E7%9A%84%E4%BB%93%E5%BA%93&file="
               f"{urllib.parse.quote(d['notePath'])}\">在 Obsidian 打开</a></p>")
    return page(f"<h2>{html.escape(d['title'] or '(无标题)')}</h2>"
                f"<p>状态 {badge(d['status'])} · 阶段 {d['stage']} · 尝试 {d['attempts']}</p>"
                f"{obs}<p class=muted>{html.escape(str(d['error'] or ''))}</p>"
                f"<table><tr><th>#</th><th>类型</th><th>状态</th><th>次数</th><th>文件</th><th>错误</th></tr>"
                f"{rows}</table><p><a href='/'>返回列表</a></p>")


def gallery(tid):
    c = db()
    ms = c.execute("SELECT * FROM media WHERE clip_id=? AND kind='image' ORDER BY idx", (tid,)).fetchall()
    c.close()
    imgs = "".join(f'<a href="{m["stored_url"] or m["placeholder_url"]}" target="_blank">'
                   f'<img src="{m["stored_url"] or m["placeholder_url"]}" loading="lazy" '
                   f'style="width:100%;height:180px;object-fit:cover;border-radius:6px"></a>'
                   for m in ms)
    return page(f'<div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(160px,1fr));gap:8px">{imgs}</div>')


class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *a):
        print("%s - %s" % (self.address_string(), fmt % a), flush=True)

    def _send(self, code, body, ctype="text/html; charset=utf-8"):
        raw = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _json(self, obj, code=200):
        self._send(code, json.dumps(obj, ensure_ascii=False), "application/json; charset=utf-8")

    def _authed(self, path):
        if path == "/health":
            return path
        if self.headers.get("Remote-User"):      # 已经过 Caddy forward_auth（Authelia）
            return path
        if not CFG["token"]:
            return path
        pre = "/" + CFG["token"]
        if path.startswith(pre):
            return path[len(pre):] or "/"
        return None

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(u.query)
        p = self._authed(u.path)
        if p is None:
            return self._send(403, "forbidden")
        if p == "/health":
            c = db()
            q = c.execute("SELECT COUNT(*) n FROM clips WHERE status='queued'").fetchone()["n"]
            c.close()
            return self._json({"ok": True, "queued": q})
        if p == "/":
            return self._send(200, index(qs))
        if p.startswith("/t/"):
            return self._send(200, detail(p[3:]))
        if p.startswith("/g/"):
            return self._send(200, gallery(p[3:]))
        if p == "/clip":      # 快捷指令走 GET，参数 url= / text= / force=
            try:
                out = worker.enqueue(qs.get("url", [""])[0], qs.get("text", [""])[0],
                                     str(qs.get("force", [""])[0]).lower() in ("1", "true", "yes"))
            except Exception as e:
                return self._json({"status": "error", "message": str(e)}, 400)
            return self._json(out)
        if p.startswith("/refill/"):
            ok = worker.refill(p[8:])
            return self._json({"ok": ok}, 200 if ok else 404)
        if p.startswith("/task/"):
            d = worker.task_info(p[6:])
            return self._json(d or {"error": "not found"}, 200 if d else 404)
        return self._send(404, "not found")

    def do_POST(self):
        u = urllib.parse.urlparse(self.path)
        p = self._authed(u.path)
        if p is None:
            return self._send(403, "forbidden")
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n).decode("utf-8", "replace")
        ct = self.headers.get("Content-Type", "")
        print(f"[post] ct={ct!r} len={n} body={raw[:300]!r}", flush=True)
        data = {}
        if "json" in ct:
            try:
                parsed = json.loads(raw or "{}")
                data = parsed if isinstance(parsed, dict) else {"text": parsed}
            except Exception:
                data = {}
        if not data:
            data = {k: v[0] for k, v in urllib.parse.parse_qs(raw).items()}

        def pick(*keys):
            for k in keys:
                v = data.get(k)
                if isinstance(v, list):
                    v = " ".join(str(x) for x in v)
                if v:
                    return str(v)
            # 兜底：只有一个字段（哪怕键名是空的）就直接当正文用
            if len(data) == 1:
                v = next(iter(data.values()))
                if isinstance(v, list):
                    v = " ".join(str(x) for x in v)
                if isinstance(v, str) and v.strip():
                    return v
            return ""
        if p != "/clip":
            return self._send(404, "not found")
        try:
            out = worker.enqueue(pick("url", "link", "URL", "href"),
                                 pick("text", "input", "content", "body", "value"),
                                 force=str(data.get("force", "")).lower() in ("1", "true", "yes"))
        except Exception as e:
            msg = str(e)
            if "缺少" in msg:
                msg += f"；收到字段 {sorted(data.keys())}, body={raw[:120]!r}"
            return self._json({"status": "error", "message": msg}, 400)
        return self._json(out)


def main():
    worker.recover()
    threading.Thread(target=worker.loop, daemon=True).start()
    print(f"clip listening :{PORT}  token={'set' if CFG['token'] else 'none'}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), H).serve_forever()


if __name__ == "__main__":
    main()
