package com.August.chunkcleaner.core;

import static org.junit.jupiter.api.Assertions.*;

import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class ChunkRateLimiterTest {

    private static long millisFor(ChunkRateLimiter l, int chunks) {
        long t0 = System.nanoTime();
        for (int i = 0; i < chunks; i++) l.acquire(1);
        return (System.nanoTime() - t0) / 1_000_000;
    }

    @Test
    void unlimitedNeverWaits() {
        ChunkRateLimiter l = new ChunkRateLimiter(0, () -> true);
        assertTrue(millisFor(l, 100_000) < 500);
        assertEquals(100_000, l.acquiredTotal());
    }

    @Test
    void limitsChunksPerSecond() {
        ChunkRateLimiter l = new ChunkRateLimiter(1000, () -> true);
        long ms = millisFor(l, 600); // ~100 ms burst allowance, then 1 ms per chunk
        assertTrue(ms >= 400 && ms < 1500, "took " + ms + " ms");
    }

    @Test
    void newRateAppliesToAWaitingThread() throws Exception {
        ChunkRateLimiter l = new ChunkRateLimiter(1, () -> true);
        l.acquire(1000); // reserves ~1000 s at 1 chunk/s
        Thread t = new Thread(() -> l.acquire(1));
        t.start();
        Thread.sleep(100);
        assertTrue(t.isAlive());
        l.setRate(0);
        t.join(1000);
        assertFalse(t.isAlive());
    }

    @Test
    void stopEndsTheWait() throws Exception {
        AtomicBoolean running = new AtomicBoolean(true);
        ChunkRateLimiter l = new ChunkRateLimiter(1, running::get);
        l.acquire(1000);
        Thread t = new Thread(() -> l.acquire(1));
        t.start();
        Thread.sleep(100);
        running.set(false);
        t.join(1000);
        assertFalse(t.isAlive());
    }
}
