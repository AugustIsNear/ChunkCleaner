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
