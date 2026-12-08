package com.August.chunkcleaner.web;

import java.util.Base64;

public class RegionChunkData {

    private final int regX;
    private final int regZ;
    private final byte[] states = new byte[1024];

    private int keptCount = 0;
    private int candidateCount = 0;
    private int deletedCount = 0;
    private int existingCount = 0;

    public RegionChunkData(int regX, int regZ) {
        this.regX = regX;
        this.regZ = regZ;
    }

    /**
     * Replaces all 1024 chunk states and returns the count deltas:
     * [deltaKept, deltaCandidate, deltaDeleted, deltaExisting].
     */
    public synchronized int[] setAll(byte[] newStates) {
        if (newStates == null || newStates.length != 1024) {
            return new int[]{0, 0, 0, 0};
        }

        int oldKept = keptCount;
        int oldCand = candidateCount;
        int oldDel = deletedCount;
        int oldExist = existingCount;

        System.arraycopy(newStates, 0, this.states, 0, 1024);
        recalculateCounts();

        return new int[]{
                keptCount - oldKept,
                candidateCount - oldCand,
                deletedCount - oldDel,
                existingCount - oldExist
        };
    }

    /**
     * Sets one chunk's state (index = localZ * 32 + localX) and returns the count deltas like {@link #setAll}.
     */
    public synchronized int[] setState(int index, byte state) {
        int[] delta = new int[4];
        if (index < 0 || index >= 1024) return delta;
        byte old = states[index];
        if (old == state) return delta;
        states[index] = state;
        adjust(delta, old, -1);
        adjust(delta, state, 1);
        keptCount += delta[0];
        candidateCount += delta[1];
        deletedCount += delta[2];
        existingCount += delta[3];
        return delta;
    }

    public synchronized byte getState(int index) {
        return states[index];
    }

    private static void adjust(int[] delta, byte state, int by) {
        switch (state) {
            case ChunkState.KEPT -> delta[0] += by;
            case ChunkState.CANDIDATE -> delta[1] += by;
            case ChunkState.DELETED, ChunkState.WOULD_DELETE -> delta[2] += by;
            case ChunkState.EXISTING -> delta[3] += by;
            default -> { }
        }
    }

    private void recalculateCounts() {
        int kept = 0;
        int cand = 0;
        int del = 0;
        int exist = 0;
        for (byte s : states) {
            switch (s) {
                case ChunkState.KEPT -> kept++;
                case ChunkState.CANDIDATE -> cand++;
                case ChunkState.DELETED, ChunkState.WOULD_DELETE -> del++;
                case ChunkState.EXISTING -> exist++;
            }
        }
        this.keptCount = kept;
        this.candidateCount = cand;
        this.deletedCount = del;
        this.existingCount = exist;
    }

    public synchronized byte[] copyStates() {
        return states.clone();
    }

    public synchronized String toBase64() {
        return Base64.getEncoder().encodeToString(states);
    }

    public int getRegX() {
        return regX;
    }

    public int getRegZ() {
        return regZ;
    }

    public synchronized int getKeptCount() {
        return keptCount;
    }

    public synchronized int getCandidateCount() {
        return candidateCount;
    }

    public synchronized int getDeletedCount() {
        return deletedCount;
    }

    public synchronized int getExistingCount() {
        return existingCount;
    }
}
