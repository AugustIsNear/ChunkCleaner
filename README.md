# ChunkCleaner

A lightweight chunk management plugin for **Lophine / Folia**. It scans and safely deletes uninhabited or briefly visited chunks based on `InhabitedTime`, reclaiming disk space without damaging world history.

### Key Features

- **Lophine Region Formats**: Support for Vanilla Anvil (`.mca`) and Buffered Linear (`.b_linear`, v2 & v3).
- **Safe with players online**: every candidate is re-read through the server's own chunk I/O right before deletion (so chunks visited since the scan are kept), and the delete runs on the chunk's own region thread only when the chunk is not loaded, loading, generating or queued for I/O. Deletion goes through the server's I/O queue, never by editing open files.
- **Complete removal**: terrain, entity and POI data of a chunk are removed together, so entities are not duplicated when the chunk regenerates.
- **Disk space**: `b_linear` files are compacted after a runtime cleanup (Lophine only rewrites a file once at least 1 MiB and 60 % of it is garbage). Anvil `.mca` files only shrink in STARTUP mode; at runtime the freed sectors are reused by the server.
- **STARTUP mode** rewrites files before the worlds load and only in the main world folder plus `startup_extra_world_folders`. A file that cannot be read completely is left untouched, and one bad file never stops the run.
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
