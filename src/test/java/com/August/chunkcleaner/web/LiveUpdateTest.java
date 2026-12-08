package com.August.chunkcleaner.web;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class LiveUpdateTest {

    private static ChunkMapTracker scanned() {
        ChunkMapTracker t = new ChunkMapTracker();
        byte[] s = new byte[1024];
        s[0] = ChunkState.CANDIDATE;
        s[1] = ChunkState.KEPT;
        s[2] = ChunkState.WOULD_DELETE;
        t.recordRegion("world", 0, 0, s);
        t.takeDirty();
        return t;
    }

    @Test
    void unknownWorldIsIgnored() {
        ChunkMapTracker t = scanned();
        assertNull(t.updateChunk("world_nether", 0, 0, ChunkState.KEPT));
        assertFalse(t.hasWorld("world_nether"));
        assertFalse(t.takeDirty());
    }

    @Test
    void updateMovesCountsAndMarksDirty() {
        ChunkMapTracker t = scanned();
        assertEquals(1, t.getGlobalCandidates());
        assertEquals(1, t.getGlobalKept());
        assertEquals(1, t.getGlobalDeleted());

        RegionChunkData r = t.updateChunk("world", 0, 0, ChunkState.KEPT); // candidate visited by a player
        assertNotNull(r);
        assertEquals(0, t.getGlobalCandidates());
        assertEquals(2, t.getGlobalKept());
        assertEquals(ChunkState.KEPT, r.getState(0));
        assertTrue(t.takeDirty());
        assertFalse(t.takeDirty());

        assertNotNull(t.updateChunk("world", 2, 0, ChunkState.CANDIDATE)); // would-delete chunk reloaded
        assertEquals(0, t.getGlobalDeleted());
        assertEquals(1, t.getGlobalCandidates());
        assertEquals(r.getKeptCount(), t.getGlobalKept());
        assertEquals(r.getCandidateCount(), t.getGlobalCandidates());
    }

    @Test
    void sameStateIsNoChange() {
        ChunkMapTracker t = scanned();
        assertNull(t.updateChunk("world", 1, 0, ChunkState.KEPT));
        assertFalse(t.takeDirty());
    }

    @Test
    void negativeCoordinatesLandInTheRightRegionAndSlot() {
        ChunkMapTracker t = scanned();
        // chunk (-1, -33) is in region (-1, -2), local x 31, local z 31
        RegionChunkData r = t.updateChunk("world", -1, -33, ChunkState.CANDIDATE);
        assertNotNull(r);
        assertEquals(-1, r.getRegX());
        assertEquals(-2, r.getRegZ());
        assertEquals(ChunkState.CANDIDATE, r.getState(31 * 32 + 31));
        assertSame(r, t.getRegion("world", -1, -2));
        assertEquals(2, t.getTotalRegionsCount());
    }
}
