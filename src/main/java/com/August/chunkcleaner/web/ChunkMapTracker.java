package com.August.chunkcleaner.web;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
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
