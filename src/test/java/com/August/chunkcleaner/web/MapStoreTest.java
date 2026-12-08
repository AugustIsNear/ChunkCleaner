package com.August.chunkcleaner.web;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MapStoreTest {

    @TempDir
    Path dir;

    private static byte[] states(byte... first) {
        byte[] s = new byte[1024];
        System.arraycopy(first, 0, s, 0, first.length);
        s[1023] = ChunkState.EXISTING;
        return s;
    }

    @Test
    void roundTripKeepsStatesCountsAndTime() throws IOException {
        ChunkMapTracker t = new ChunkMapTracker();
        t.recordRegion("world", 0, 0, states(ChunkState.KEPT, ChunkState.CANDIDATE, ChunkState.WOULD_DELETE));
        t.recordRegion("world", -3, 7, states(ChunkState.SKIPPED, ChunkState.DELETED));
        t.recordRegion("world_nether", 12, -1, states(ChunkState.KEPT, ChunkState.KEPT));
        Path file = dir.resolve("map.dat");

        RunSummary run = new RunSummary("PREVIEW", 100L, 200L, 50L, 60L, 7L, 8L, 9L, false);
        t.setLastRun(run);
        assertEquals(3, MapStore.save(t, file, 1234567L));

        ChunkMapTracker r = new ChunkMapTracker();
        assertEquals(1234567L, MapStore.load(r, file));
        assertEquals(1234567L, r.getRestoredFrom());
        assertEquals(run, r.getLastRun());
        assertEquals(t.getWorldNames(), r.getWorldNames());
        assertEquals(3, r.getTotalRegionsCount());
        assertEquals(t.getGlobalKept(), r.getGlobalKept());
        assertEquals(t.getGlobalCandidates(), r.getGlobalCandidates());
        assertEquals(t.getGlobalDeleted(), r.getGlobalDeleted());
        assertEquals(t.getGlobalExisting(), r.getGlobalExisting());
        assertArrayEquals(t.getRegion("world", -3, 7).copyStates(), r.getRegion("world", -3, 7).copyStates());
        assertArrayEquals(t.getRegion("world_nether", 12, -1).copyStates(),
                r.getRegion("world_nether", 12, -1).copyStates());
        assertFalse(Files.exists(dir.resolve("map.dat.tmp")));

        r.clear();
        assertEquals(0, r.getRestoredFrom());
        assertEquals(run, r.getLastRun(), "the run summary describes the last run, a new scan replaces it");
    }

    @Test
    void loadReplacesExistingContentAndMissingFileIsNoop() throws IOException {
        ChunkMapTracker t = new ChunkMapTracker();
        t.recordRegion("world", 1, 1, states(ChunkState.KEPT));
        Path file = dir.resolve("map.dat");
        MapStore.save(t, file, 5L);

        ChunkMapTracker r = new ChunkMapTracker();
        r.recordRegion("other", 9, 9, states(ChunkState.CANDIDATE));
        MapStore.load(r, file);
        assertEquals(1, r.getTotalRegionsCount());
        assertNull(r.getLastRun());
        assertNull(r.getRegion("other", 9, 9));

        assertEquals(0, MapStore.load(new ChunkMapTracker(), dir.resolve("missing.dat")));
    }

    @Test
    void emptyMapDeletesFile() throws IOException {
        Path file = dir.resolve("map.dat");
        Files.write(file, new byte[]{1, 2, 3});
        assertEquals(0, MapStore.save(new ChunkMapTracker(), file, 1L));
        assertFalse(Files.exists(file));
    }

    @Test
    void corruptFileFailsAndLeavesTrackerEmpty() throws IOException {
        Path file = dir.resolve("map.dat");
        Files.write(file, new byte[]{0x1f, (byte) 0x8b, 8, 0, 0, 0});
        ChunkMapTracker r = new ChunkMapTracker();
        r.recordRegion("world", 0, 0, states(ChunkState.KEPT));
        assertThrows(IOException.class, () -> MapStore.load(r, file));
        assertEquals(0, r.getTotalRegionsCount());
        assertEquals(0, r.getGlobalKept());

        // truncated valid file
        ChunkMapTracker t = new ChunkMapTracker();
        t.recordRegion("world", 0, 0, states(ChunkState.KEPT));
        MapStore.save(t, file, 1L);
        byte[] all = Files.readAllBytes(file);
        Files.write(file, java.util.Arrays.copyOf(all, all.length / 2));
        assertThrows(IOException.class, () -> MapStore.load(new ChunkMapTracker(), file));
    }
}
