# Clip

统一剪藏服务：手机/浏览器把链接丢过来，服务端提取正文与媒体、上传到图床、写进 Obsidian 仓库，并推送 Bark 通知。

当前版本：`0.2.0`（Semantic Versioning）

- 输入：`POST /<TOKEN>/clip`，JSON `{"text": "<链接或分享文案>"}`；也支持 `GET /<TOKEN>/clip?text=...`
- 提取：everyinfra（X / YouTube / 小红书 / 抖音 / B站 / 知乎 / 微博 / 快手 / 头条），通用网页走 trafilatura
- 视频：直链 MP4 直接流式下载；其余优先 yt-dlp，失败回落直链下载 + ffmpeg 合并（B站需要 `--http-chunk-size` 与限速）
- 下载可断点续传：`/data/tmp/media/<media-id>/` 保留 `.part`，yt-dlp 用 `--continue`，容器重启后从断点继续；已成功的媒体不会重下
- 媒体：SHA-256 去重 → MinIO，失败占位图 + 指数退避补下
- 笔记：YAML frontmatter（title/url/author/site/created/origin/agent/tags/summary）+ `obs-gallery` 图集块
- 通知：Bark（notify-relay）
- 记录页支持关键词搜索（标题/链接/标签/摘要/ID）和“只看视频”筛选
- 流量监控：后台线程每分钟读取路由器生成的 NAS 10.10.10.10 翻墙流量快照，当天累计超过最近 7 个完整日中位数的 2 倍时提醒，每天最多一次。路由器侧另有全部设备总代理流量兜底监控

## 解析引擎链

`app/templates/engines.json` 按平台配置解析顺序（`everyinfra` / `ytdlp` / `web`），失败自动降级，实际使用的引擎记录在 `clips.engine` 并在记录页显示。

```json
{ "default": ["everyinfra", "ytdlp", "web"], "bilibili": ["everyinfra", "ytdlp"] }
```

## Cookie 可用性

`GET /<TOKEN>/cookies` 列出 CookieCloud 里各站点 cookie 数、关键字段是否齐全，并给出「B站能否 1080P / 小红书视频是否可用」这类结论。

## 环境变量

| 变量 | 说明 |
|---|---|
| `CLIP_TOKEN` | 路径前缀里的访问令牌 |
| `CLIP_DB` | SQLite 路径，默认 `/data/records.sqlite` |
| `CLIP_VAULT` | Obsidian 仓库路径 |
| `CLIP_INBOX` | 收件箱目录名，默认 `0-Inbox` |
| `EVERYINFRA_API_KEY` | everyinfra API Key（提取与 AI 打标） |
| `MINIO_ENDPOINT` / `MINIO_KEY` / `MINIO_SECRET` / `MINIO_BUCKET` | 图床 |
| `CLIP_MEDIA_BASE` | 生成笔记里引用的公网媒体前缀 |
| `CLIP_NOTIFY_URL` | Bark 通知地址 |
| `CLIP_YTDLP` / `CLIP_YTDLP_PATH` | 是否启用 yt-dlp 及安装路径 |
| `CLIP_TRAFFIC_FEED` | 路由器 NAS 翻墙流量快照地址，默认 `http://10.10.10.1/traffic/usage.json` |
| `CLIP_COOKIECLOUD_URL` / `_UUID` / `_PASSWORD` | CookieCloud（登录墙站点） |

## 运行

```bash
docker run -d --name Clip -p 8721:8721 \
  -e CLIP_TOKEN=xxx -e EVERYINFRA_API_KEY=xxx \
  -v /path/to/clip-data:/data -v /path/to/vault:/vault \
  ghcr.io/OWNER/clip:latest
```
