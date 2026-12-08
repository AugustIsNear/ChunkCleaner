package com.August.chunkcleaner.web;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/**
 * Saves the web map's chunk states to a file and loads them back, so the map survives restarts.
 * <p>
 * Format (gzip): int magic, int version, long savedAtMillis, boolean hasLastRun, [last run: UTF kind,
 * long startedAt, finishedAt, files, totalFiles, candidates, deleted, skipped, boolean completed], int worldCount, then per world:
 * UTF name, int regionCount, then per region: int regX, int regZ, 1024 state bytes.
 * The file is written to a temporary file and moved into place, so a crash never leaves a half-written map.
 */
public final class MapStore {

    static final int MAGIC = 0x43434D50; // "CCMP"
    static final int VERSION = 1;
    private static final int MAX_WORLDS = 4096;
    private static final int MAX_NAME = 1024;

    private static final Object LOCK = new Object();

    private MapStore() {}

    /** Writes the tracker to {@code file}. An empty map deletes the file. Returns the number of regions written. */
    public static int save(ChunkMapTracker tracker, Path file, long savedAtMillis) throws IOException {
        synchronized (LOCK) {
            if (tracker.getTotalRegionsCount() == 0) {
                Files.deleteIfExists(file);
                return 0;
            }
            Files.createDirectories(file.toAbsolutePath().getParent());
            Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
            int written = 0;
            try (OutputStream fos = Files.newOutputStream(tmp);
                 DataOutputStream out = new DataOutputStream(new BufferedOutputStream(new GZIPOutputStream(fos, 1 << 16)))) {
                out.writeInt(MAGIC);
                out.writeInt(VERSION);
                out.writeLong(savedAtMillis);
                RunSummary run = tracker.getLastRun();
                out.writeBoolean(run != null);
                if (run != null) {
                    out.writeUTF(run.kind());
                    out.writeLong(run.startedAt());
                    out.writeLong(run.finishedAt());
                    out.writeLong(run.files());
                    out.writeLong(run.totalFiles());
                    out.writeLong(run.candidates());
                    out.writeLong(run.deleted());
                    out.writeLong(run.skipped());
                    out.writeBoolean(run.completed());
                }
                var names = tracker.getWorldNames().toArray(new String[0]);
                out.writeInt(names.length);
                for (String world : names) {
                    // copy first: scans may add regions while we write, and the count must match the entries
                    var regions = tracker.getRegions(world).values().toArray(new RegionChunkData[0]);
                    out.writeUTF(world);
                    out.writeInt(regions.length);
                    for (RegionChunkData r : regions) {
                        out.writeInt(r.getRegX());
                        out.writeInt(r.getRegZ());
                        out.write(r.copyStates());
                        written++;
                    }
                }
            }
            try {
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
            }
            return written;
        }
    }

    /**
     * Replaces the tracker's content with the map stored in {@code file}.
     * Returns the time the map was saved, or 0 when there is no file. Throws on a corrupt or foreign file
     * (the tracker is then left empty).
     */
    public static long load(ChunkMapTracker tracker, Path file) throws IOException {
        synchronized (LOCK) {
            if (!Files.isRegularFile(file)) return 0;
            tracker.clear();
            try (InputStream fis = Files.newInputStream(file);
                 DataInputStream in = new DataInputStream(new BufferedInputStream(new GZIPInputStream(fis, 1 << 16)))) {
                if (in.readInt() != MAGIC) throw new IOException("not a ChunkCleaner map file");
                int version = in.readInt();
                if (version != VERSION) throw new IOException("unsupported map file version " + version);
                long savedAt = in.readLong();
                RunSummary run = null;
                if (in.readBoolean()) {
                    String kind = in.readUTF();
                    if (kind.isEmpty() || kind.length() > RunSummary.MAX_KIND || !kind.chars().allMatch(c -> c >= 'A' && c <= 'Z')) {
                        throw new IOException("bad run kind");
                    }
                    run = new RunSummary(kind, in.readLong(), in.readLong(), in.readLong(), in.readLong(),
                            in.readLong(), in.readLong(), in.readLong(), in.readBoolean());
                }
                int worldCount = in.readInt();
                if (worldCount < 0 || worldCount > MAX_WORLDS) throw new IOException("bad world count " + worldCount);
                byte[] states = new byte[1024];
                for (int w = 0; w < worldCount; w++) {
                    String world = in.readUTF();
                    if (world.isEmpty() || world.length() > MAX_NAME) throw new IOException("bad world name");
                    int regionCount = in.readInt();
                    if (regionCount < 0) throw new IOException("bad region count " + regionCount);
                    for (int i = 0; i < regionCount; i++) {
                        int regX = in.readInt();
                        int regZ = in.readInt();
                        in.readFully(states);
                        for (byte s : states) {
                            if (s < ChunkState.EMPTY || s > ChunkState.WOULD_DELETE) {
                                throw new IOException("bad chunk state " + s);
                            }
                        }
                        tracker.recordRegion(world, regX, regZ, states);
                    }
                }
                tracker.setLastRun(run);
                tracker.markRestored(savedAt);
                return savedAt;
            } catch (IOException | RuntimeException e) {
                tracker.clear();
                throw e instanceof IOException io ? io : new IOException(e);
            }
        }
    }
}
