# ChunkCleaner

A lightweight chunk management plugin for **Lophine / Folia**. It scans and safely deletes uninhabited or briefly visited chunks based on `InhabitedTime`, reclaiming disk space without damaging world history.

### Key Features

- **Lophine Region Formats**: Support for Vanilla Anvil (`.mca`) and Buffered Linear (`.b_linear`, v2 & v3).
- **Safe Operations**: Skips loaded, generating, and Moonrise-queued chunks, flushes loaded `b_linear` buffers before inspection, and never deletes active `.swp` swap files.
- **Fast Two-Phase Web Map**: Instantly maps existing chunks across large worlds (header/section-level scan, SuperTile canvas atlas, GZIP + batched SSE), then streams `InhabitedTime` results live.
- **Asynchronous & Optimized**: Parallel read-only scanning and throttled background cleanup without blocking the main server tick loops.

### Commands

- `/cclean map` (or `/cclean process map`) — Build fast map of existing chunks without NBT parsing.
- `/cclean scan` (or `/cclean process scan`) — Fast map + full `InhabitedTime` scan to identify candidate chunks.
- `/cclean start` (or `/cclean process start`) — Start deleting unused chunks.
- `/cclean stop` (or `/cclean process stop`) — Stop the ongoing task.
- `/cclean reload` — Reload the configuration file.

### Configuration

Main settings can be found in `plugins/ChunkCleaner/config.yml`
