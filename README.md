# ChunkCleaner

A lightweight chunk management plugin for **Lophine / Folia**. It scans and safely deletes uninhabited or briefly visited chunks based on `InhabitedTime`, reclaiming disk space without damaging world history.

### Key Features

- **Lophine Region Formats**: Support for Vanilla Anvil (`.mca`) and Buffered Linear (`.b_linear`, v2 & v3).
- **Safe with players online**: every candidate is re-read through the server's own chunk I/O right before deletion (so chunks visited since the scan are kept), and the delete runs on the chunk's own region thread only when the chunk is not loaded, loading, generating or queued for I/O. As a last check on that thread, a chunk that was loaded or unloaded at any moment after it was re-read is skipped (its data may already be out of date) and looked at again on the next pass. Deletion goes through the server's I/O queue, never by editing open files.
- **Complete removal**: terrain, entity and POI data of a chunk are removed together, so entities are not duplicated when the chunk regenerates.
- **Disk space**: `b_linear` files are compacted after a runtime cleanup (Lophine only rewrites a file once at least 1 MiB and 60 % of it is garbage). Anvil `.mca` files only shrink in STARTUP mode; at runtime the freed sectors are reused by the server.
- **Preview by default** (`deletion: preview`): cleanup runs every check of a real cleanup but deletes nothing; the web map shows the chunks that would be deleted and refreshes every `preview_repeat_seconds` until stopped, so you can watch it while players move. Switch with the map's **Предпросмотр / Удаление** switch or `/cclean deletion <preview|delete>`.
- **The map stays current between scans**: every chunk load and unload updates that chunk on the map from its current InhabitedTime (same rule as the scan), including newly generated chunks and deleted chunks that get regenerated; open map pages update live. Live changes are saved to `map.dat` every 5 minutes.
- **The map survives restarts** (`web.persist_map: true`): scan and cleanup results are saved to `plugins/ChunkCleaner/map.dat` (after every scan or cleanup pass and on shutdown) and loaded on startup; the map says when a shown map was restored and from when. A STARTUP-mode cleanup that deletes (not preview) and the web API's `clear_map` action delete the saved map.
- **Scan status bar on the web map**: the current phase, a progress bar, region files done / total, speed, elapsed and remaining time, candidates / would-be-deleted / skipped counts, the preview pass and the countdown to the next one; when idle, a summary of the last run (including whether it was stopped early).
- **Live players on the web map**: online players (and Lophine bots) with the area the server keeps loaded around them; candidates there are shown as "will be skipped".
- **Map access can't leak player positions**: every link `/cclean web` prints works once and expires after 10 minutes; opening it swaps it for a session in an HttpOnly cookie and removes the token from the address bar. The API accepts only that session (no token in URLs or headers, no CORS), sessions end when the web server stops, and the link is shown only to whoever asked (not copied to the console log). A link copied later from chat history or `latest.log` is useless. Binding to anything other than localhost logs a warning, because the map is plain HTTP.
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
