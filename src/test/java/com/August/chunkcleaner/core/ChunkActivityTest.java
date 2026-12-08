package com.August.chunkcleaner.core;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class ChunkActivityTest {

    @Test
    void nothingIsRecordedOutsideARun() {
        ChunkActivity a = new ChunkActivity();
        long s = a.stamp();
        a.note("world", 1, 1);
        assertFalse(a.touchedSince("world", 1, 1, s));
        assertFalse(a.anyIn("world"));
    }

    @Test
    void useAfterTheCheckBlocksDeletionUseBeforeDoesNot() {
        ChunkActivity a = new ChunkActivity();
        a.start();
        a.note("world", 5, -7);            // used before the cleanup re-read it: the re-read saw that
        long readStamp = a.stamp();        // cleanup re-reads the chunk here
        assertFalse(a.touchedSince("world", 5, -7, readStamp), "use before the re-read is already in the data");

        a.note("world", 5, -7);            // a player came and left after the re-read
        assertTrue(a.touchedSince("world", 5, -7, readStamp), "data checked is stale: must not delete");

        assertFalse(a.touchedSince("world", 5, -6, readStamp), "neighbour untouched");
        assertFalse(a.touchedSince("world_nether", 5, -7, readStamp), "other world untouched");
    }

    @Test
    void negativeAndLargeCoordinatesDoNotCollide() {
        ChunkActivity a = new ChunkActivity();
        a.start();
        long s = a.stamp();
        a.note("world", -1, 0);
        assertTrue(a.touchedSince("world", -1, 0, s));
        assertFalse(a.touchedSince("world", 0, -1, s));
        assertFalse(a.touchedSince("world", -1, -1, s));
        assertNotEquals(ChunkActivity.key(1, -1), ChunkActivity.key(-1, 1));
    }

    @Test
    void stopForgetsAndStopsRecording() {
        ChunkActivity a = new ChunkActivity();
        a.start();
        long s = a.stamp();
        a.note("world", 0, 0);
        a.stop();
        assertFalse(a.touchedSince("world", 0, 0, s));
        a.note("world", 0, 0);
        assertFalse(a.anyIn("world"));
    }

    @Test
    void concurrentNotesAllCount() throws Exception {
        ChunkActivity a = new ChunkActivity();
        a.start();
        long s = a.stamp();
        Thread[] ts = new Thread[4];
        for (int t = 0; t < ts.length; t++) {
            int base = t * 1000;
            ts[t] = new Thread(() -> { for (int i = 0; i < 1000; i++) a.note("world", base + i, 0); });
            ts[t].start();
        }
        for (Thread t : ts) t.join();
        for (int i = 0; i < 4000; i++) assertTrue(a.touchedSince("world", i, 0, s));
        assertEquals(s + 4000, a.stamp());
    }
}
