package com.August.chunkcleaner.web;

public final class ChunkState {

    public static final byte EMPTY = 0;
    public static final byte KEPT = 1;
    public static final byte CANDIDATE = 2;
    public static final byte DELETED = 3;
    public static final byte EXISTING = 4;
    /** Candidate left alone during cleanup because the server was using it (loaded near a player, I/O pending). */
    public static final byte SKIPPED = 5;
    /** Preview mode: passed every check and would be deleted by a real cleanup. */
    public static final byte WOULD_DELETE = 6;

    private ChunkState() {}
}
