package com.August.chunkcleaner.web;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public class ChunkMapTracker {

    private final Map<String, Map<Long, RegionChunkData>> worlds = new ConcurrentHashMap<>();

    private final AtomicLong globalKept = new AtomicLong(0);
    private final AtomicLong globalCandidates = new AtomicLong(0);
    private final AtomicLong globalDeleted = new AtomicLong(0);
    private final AtomicLong globalExisting = new AtomicLong(0);

    /** When the map shown was loaded from disk: the time it was saved; 0 once a scan or cleanup has run. */
    private volatile long restoredFrom = 0;

    /** The last scan or cleanup pass that produced this map; null when unknown. Survives {@link #clear()}. */
    private volatile RunSummary lastRun = null;

    public static long packRegion(int regX, int regZ) {
        return (((long) regX) << 32) | (regZ & 0xFFFFFFFFL);
    }

    public RegionChunkData recordRegion(String worldName, int regX, int regZ, byte[] chunkStates) {
        if (worldName == null) worldName = "world";
        Map<Long, RegionChunkData> regionMap = worlds.computeIfAbsent(worldName, _ -> new ConcurrentHashMap<>());
        long key = packRegion(regX, regZ);

        RegionChunkData data = regionMap.computeIfAbsent(key, _ -> new RegionChunkData(regX, regZ));
        int[] delta = data.setAll(chunkStates);
        if (delta[0] != 0) globalKept.addAndGet(delta[0]);
        if (delta[1] != 0) globalCandidates.addAndGet(delta[1]);
        if (delta[2] != 0) globalDeleted.addAndGet(delta[2]);
        if (delta[3] != 0) globalExisting.addAndGet(delta[3]);
        return data;
    }

    /** Set by live chunk updates; the plugin saves the map when it is set. */
    private final AtomicBoolean dirty = new AtomicBoolean(false);

    /**
     * Live update of one chunk (from a chunk load or unload). Only for worlds the map already has: before any scan
     * the map is empty on purpose, and a few live chunks would look like a whole world with nothing in it.
     * Returns the region that changed, or null when nothing changed.
     */
    public RegionChunkData updateChunk(String worldName, int chunkX, int chunkZ, byte state) {
        Map<Long, RegionChunkData> regionMap = worlds.get(worldName);
        if (regionMap == null) return null;
        int regX = chunkX >> 5;
        int regZ = chunkZ >> 5;
        RegionChunkData data = regionMap.computeIfAbsent(packRegion(regX, regZ), _ -> new RegionChunkData(regX, regZ));
        int[] delta = data.setState(((chunkZ & 31) << 5) | (chunkX & 31), state);
        if (delta[0] == 0 && delta[1] == 0 && delta[2] == 0 && delta[3] == 0) {
            return null;
        }
        if (delta[0] != 0) globalKept.addAndGet(delta[0]);
        if (delta[1] != 0) globalCandidates.addAndGet(delta[1]);
        if (delta[2] != 0) globalDeleted.addAndGet(delta[2]);
        if (delta[3] != 0) globalExisting.addAndGet(delta[3]);
        dirty.set(true);
        return data;
    }

    public boolean hasWorld(String worldName) {
        return worlds.containsKey(worldName);
    }

    /** Returns whether live updates happened since the last call, and resets the flag. */
    public boolean takeDirty() {
        return dirty.getAndSet(false);
    }

    public void clear() {
        worlds.clear();
        globalKept.set(0);
        globalCandidates.set(0);
        globalDeleted.set(0);
        globalExisting.set(0);
        restoredFrom = 0;
    }

    public void markRestored(long savedAtMillis) {
        restoredFrom = savedAtMillis;
    }

    /** Called when a scan or cleanup has refreshed the map: it now shows the live state again. */
    public void markLive() {
        restoredFrom = 0;
    }

    public RunSummary getLastRun() {
        return lastRun;
    }

    public void setLastRun(RunSummary lastRun) {
        this.lastRun = lastRun;
    }

    public long getRestoredFrom() {
        return restoredFrom;
    }

    public Set<String> getWorldNames() {
        return Collections.unmodifiableSet(worlds.keySet());
    }

    public Map<Long, RegionChunkData> getRegions(String worldName) {
        Map<Long, RegionChunkData> map = worlds.get(worldName);
        return map != null ? Collections.unmodifiableMap(map) : Collections.emptyMap();
    }

    public RegionChunkData getRegion(String worldName, int regX, int regZ) {
        Map<Long, RegionChunkData> map = worlds.get(worldName);
        if (map == null) return null;
        return map.get(packRegion(regX, regZ));
    }

    public long getGlobalKept() {
        return globalKept.get();
    }

    public long getGlobalCandidates() {
        return globalCandidates.get();
    }

    public long getGlobalDeleted() {
        return globalDeleted.get();
    }

    public long getGlobalExisting() {
        return globalExisting.get();
    }

    public int getTotalRegionsCount() {
        int count = 0;
        for (Map<Long, RegionChunkData> worldMap : worlds.values()) {
            count += worldMap.size();
        }
        return count;
    }
}
