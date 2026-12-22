# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/).

## [0.2.0] - 2026-12-22

### Added

- 剪藏记录页支持关键词搜索（标题、链接、笔记路径、标签、摘要、ID）与“只看视频”筛选。

## [0.1.0] - 2026-12-18

Initial versioned release.

### Added

- 统一剪藏：链接 / 分享文案 → 提取、媒体下载、MinIO 图床、Obsidian 笔记、Bark 通知。
- 媒体按 SHA-256 去重、失败占位图与指数退避补下。
- 视频下载支持断点续传与文件流式上传，已成功媒体不重下。
- Clip 侧 NAS `10.10.10.10` 翻墙流量监控（读取路由器快照）。
- 路由器侧全部设备代理流量兜底监控。

### Fixed

- 修复 yt-dlp 安全参数插错位置、下载失败清空工作区、视频整段读入内存等问题。
- 修复补媒体后无笔记仍标记完成的问题。
- 修复 POST 文本分享被误当作 URL 的问题。
- 拦截无链接的 `about:blank` 分享。

[0.2.0]: https://github.com/HUSTHKX/Clip/releases/tag/v0.2.0
[0.1.0]: https://github.com/HUSTHKX/Clip/releases/tag/v0.1.0
