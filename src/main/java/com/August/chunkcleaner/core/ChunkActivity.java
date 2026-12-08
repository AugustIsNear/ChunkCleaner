package com.August.chunkcleaner.core;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Remembers which chunks were loaded or unloaded while a scan or cleanup runs, so the cleanup can tell whether
 * the data it checked a chunk against may already be out of date.
 * <p>
 * Every load/unload gets a stamp from one increasing counter. Before re-reading a chunk the cleanup takes
 * {@link #stamp()}; right before deleting it asks {@link #touchedSince}: any load or unload after that stamp means
 * the chunk may have been used in between, so it is not deleted.
 */
final class ChunkActivity {

    private final Map<String, Map<Long, Long>> seen = new ConcurrentHashMap<>();
    private final AtomicLong seq = new AtomicLong(0);
    private volatile boolean tracking = false;

    static long key(int chunkX, int chunkZ) {
        return ((long) chunkX << 32) | (chunkZ & 0xFFFFFFFFL);
    }

    /** Starts recording (a new run); forgets everything recorded before. */
    void start() {
        seen.clear();
        tracking = true;
    }

    /** Stops recording and frees the memory. */
    void stop() {
        tracking = false;
        seen.clear();
    }

    /** A new cleanup pass: older stamps can no longer matter, since every check takes a new stamp. */
    void newPass() {
        seen.clear();
    }

    boolean isTracking() {
        return tracking;
    }

    long stamp() {
        return seq.get();
    }

    /** Called from chunk load/unload events. Cheap and does nothing when no run is active. */
    void note(String world, int chunkX, int chunkZ) {
        if (!tracking) return;
        seen.computeIfAbsent(world, _ -> new ConcurrentHashMap<>()).put(key(chunkX, chunkZ), seq.incrementAndGet());
    }

    boolean touchedSince(String world, int chunkX, int chunkZ, long sinceStamp) {
        Map<Long, Long> m = seen.get(world);
        if (m == null) return false;
        Long s = m.get(key(chunkX, chunkZ));
        return s != null && s > sinceStamp;
    }

    boolean anyIn(String world) {
        Map<Long, Long> m = seen.get(world);
        return m != null && !m.isEmpty();
    }
}
