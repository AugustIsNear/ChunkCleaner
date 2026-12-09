package com.August.chunkcleaner.core;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

/**
 * Caps how many chunks per second a scan or cleanup reads. Shared by all worker threads; the rate can be changed
 * at any time (also while a run is going) and the change applies within about 50 ms. 0 = no limit.
 */
public final class ChunkRateLimiter implements ChunkFormatHandler.Pacer {

    /** Unused allowance carried over after an idle moment: short bursts stay smooth, long idles do not pile up. */
    private static final long MAX_BURST_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    private static final long MAX_PARK_NANOS = TimeUnit.MILLISECONDS.toNanos(50);

    private final BooleanSupplier keepWaiting;
    private volatile int chunksPerSecond;
    /** Time at which the next chunk may start; guarded by {@code this}. */
    private long nextFreeNanos = System.nanoTime();
    private final AtomicLong acquired = new AtomicLong();

    /** @param keepWaiting false stops every wait at once (the run was stopped). */
    public ChunkRateLimiter(int chunksPerSecond, BooleanSupplier keepWaiting) {
        this.chunksPerSecond = Math.max(0, chunksPerSecond);
        this.keepWaiting = keepWaiting;
    }

    public int getRate() {
        return chunksPerSecond;
    }

    public void setRate(int chunksPerSecond) {
        this.chunksPerSecond = Math.max(0, chunksPerSecond);
        synchronized (this) {
            // drop the debt built up at the old rate so the new one applies right away
            long now = System.nanoTime();
            if (nextFreeNanos > now) nextFreeNanos = now;
        }
    }

    /** Chunks let through so far (for the measured chunks/s). */
    public long acquiredTotal() {
        return acquired.get();
    }

    /** Blocks until {@code chunks} more chunks may be processed. */
    @Override
    public void acquire(int chunks) {
        if (chunks <= 0) return;
        acquired.addAndGet(chunks);
        while (true) {
            int rate = chunksPerSecond;
            if (rate <= 0) return;
            long wait;
            synchronized (this) {
                long now = System.nanoTime();
                if (nextFreeNanos < now - MAX_BURST_NANOS) nextFreeNanos = now - MAX_BURST_NANOS;
                wait = nextFreeNanos - now;
                if (wait <= 0) {
                    nextFreeNanos += chunks * 1_000_000_000L / rate;
                    return;
                }
            }
            if (!keepWaiting.getAsBoolean()) return;
            // park in short slices so a new rate or a stop is picked up quickly
            LockSupport.parkNanos(Math.min(wait, MAX_PARK_NANOS));
        }
    }
}
