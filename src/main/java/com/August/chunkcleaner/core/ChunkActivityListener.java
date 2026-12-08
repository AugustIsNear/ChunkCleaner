package com.August.chunkcleaner.core;

import com.August.chunkcleaner.config.Config;
import com.August.chunkcleaner.web.ChunkMapTracker;
import com.August.chunkcleaner.web.ChunkState;
import com.August.chunkcleaner.web.RegionChunkData;
import com.August.chunkcleaner.web.WebServerManager;
import org.bukkit.Chunk;
import org.bukkit.event.EventHandler;
import org.bukkit.event.EventPriority;
import org.bukkit.event.Listener;
import org.bukkit.event.world.ChunkLoadEvent;
import org.bukkit.event.world.ChunkUnloadEvent;

/**
 * Keeps the map current between scans and feeds the cleanup's last check before deleting.
 * <p>
 * Every chunk load and unload (Folia fires them on the chunk's region thread) sets the chunk's state on the map
 * from its current InhabitedTime, with the same rule as the scan (at or below the minimum: candidate, else kept),
 * and tells the cleanup that the chunk was used, so a chunk touched after its data was re-read is never deleted.
 */
public final class ChunkActivityListener implements Listener {

    private final ChunkProcessor processor;
    private final ChunkMapTracker tracker;
    private final WebServerManager web;
    private final Config config;

    public ChunkActivityListener(ChunkProcessor processor, ChunkMapTracker tracker, WebServerManager web, Config config) {
        this.processor = processor;
        this.tracker = tracker;
        this.web = web;
        this.config = config;
    }

    @EventHandler(priority = EventPriority.MONITOR)
    public void onLoad(ChunkLoadEvent event) {
        handle(event.getChunk());
    }

    @EventHandler(priority = EventPriority.MONITOR)
    public void onUnload(ChunkUnloadEvent event) {
        handle(event.getChunk());
    }

    private void handle(Chunk chunk) {
        String world = chunk.getWorld().getName();
        int x = chunk.getX();
        int z = chunk.getZ();
        processor.noteChunkActivity(world, x, z);
        if (tracker == null || !tracker.hasWorld(world)) return;
        try {
            byte state = chunk.getInhabitedTime() <= config.getMinInhabitedTime() ? ChunkState.CANDIDATE : ChunkState.KEPT;
            RegionChunkData changed = tracker.updateChunk(world, x, z, state);
            if (changed != null && web != null) {
                web.queueRegionUpdate(world, x >> 5, z >> 5, changed);
            }
        } catch (Throwable ignored) {
            // a map update must never break chunk loading
        }
    }
}
