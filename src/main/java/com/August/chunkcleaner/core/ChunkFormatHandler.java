package com.August.chunkcleaner.core;

import com.August.chunkcleaner.config.Config;
import com.August.chunkcleaner.web.ChunkState;
import com.github.luben.zstd.Zstd;
import com.github.luben.zstd.ZstdInputStream;
import net.jpountz.lz4.LZ4BlockInputStream;
import org.bukkit.util.Vector;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.zip.GZIPInputStream;
import java.util.zip.InflaterInputStream;

public class ChunkFormatHandler {

    private static final long MASTER_FILE_SUPER_BLOCK = -0x200812250269L; // B_LINEAR
    private static final byte MASTER_FILE_VERSION = 0x02;                 // BLinear v2 (legacy read/migrate)
    private static final byte MASTER_FILE_VERSION_BUCKET = 0x03;          // BLinear v3
    private static final int BUCKET_COUNT = 16;
    private static final int BUCKET_SIZE = 64;
    private static final int TOTAL_CHUNKS = 1024;
    private static final int V3_HEADER_SIZE = 142; // 8 + 1 + 1 + 4 + 16*8
    private static final int MAX_BUCKET_DECOMPRESSED_SIZE = 512 * 1024 * 1024;

    private static final byte[] KEY_INHABITED_TIME = "InhabitedTime".getBytes(StandardCharsets.UTF_8);
    private static final byte[] KEY_LEVEL = "Level".getBytes(StandardCharsets.UTF_8);

    public static List<Vector> processAnyRegionFile(File file, Config config, boolean dryRun) throws IOException {
        return processAnyRegionFile(file, config, dryRun, null);
    }

    public static List<Vector> processAnyRegionFile(File file, Config config, boolean dryRun, byte[] outChunkStates) throws IOException {
        long minInhabitedTime = config != null ? config.getMinInhabitedTime() : 20L;
        return processAnyRegionFile(file, minInhabitedTime, dryRun, outChunkStates);
    }

    public static List<Vector> processAnyRegionFile(File file, long minInhabitedTime, boolean dryRun, byte[] outChunkStates) throws IOException {
        String name = file.getName();
        if (name.endsWith(".mca")) {
            return processMcaFile(file, minInhabitedTime, dryRun, outChunkStates);
        } else if (name.endsWith(".b_linear")) {
            return processBLinearFile(file, minInhabitedTime, dryRun, outChunkStates);
        }
        return List.of();
    }

    /**
     * Fast existence-only scan without decompressing chunks or parsing NBT.
     * Populates {@code outChunkStates} with {@link ChunkState#EXISTING} for present chunks.
     *
     * @return number of existing chunks found in this region file
     */
    public static int scanChunkExistence(File file, byte[] outChunkStates) throws IOException {
        if (file == null || !file.exists() || outChunkStates == null || outChunkStates.length != TOTAL_CHUNKS) {
            return 0;
        }
        String name = file.getName();
        if (name.endsWith(".mca")) {
            return scanMcaExistence(file, outChunkStates);
        } else if (name.endsWith(".b_linear")) {
            return scanBLinearExistence(file, outChunkStates);
        }
        return 0;
    }

    private static int scanMcaExistence(File file, byte[] outChunkStates) throws IOException {
        if (file.length() < 4096) return 0;
        ByteBuffer header = ByteBuffer.allocate(4096);
        try (FileChannel fc = FileChannel.open(file.toPath(), StandardOpenOption.READ)) {
            while (header.hasRemaining()) {
                if (fc.read(header) < 0) break;
            }
        }
        if (header.position() < 4096) return 0;
        header.flip();

        int count = 0;
        for (int i = 0; i < TOTAL_CHUNKS; i++) {
            if (header.getInt() != 0) {
                outChunkStates[i] = ChunkState.EXISTING;
                count++;
            }
        }
        return count;
    }

    private static int scanBLinearExistence(File file, byte[] outChunkStates) throws IOException {
        long fileLen = file.length();
        if (fileLen < 18) return 0;

        for (int retry = 0; retry < 3; retry++) {
            try (RandomAccessFile raf = new RandomAccessFile(file, "r")) {
                long magic = raf.readLong();
                if (magic != MASTER_FILE_SUPER_BLOCK) return 0;

                byte version = raf.readByte();
                if (version == MASTER_FILE_VERSION_BUCKET) {
                    if (fileLen < V3_HEADER_SIZE) return 0;
                    raf.readByte(); // compLevel
                    raf.readInt();  // xxHash32Seed

                    long[] posTable = new long[BUCKET_COUNT];
                    for (int i = 0; i < BUCKET_COUNT; i++) {
                        posTable[i] = raf.readLong();
                    }

                    int count = 0;
                    for (int b = 0; b < BUCKET_COUNT; b++) {
                        long offset = posTable[b];
                        if (offset < V3_HEADER_SIZE || offset + 8L > fileLen) continue;

                        raf.seek(offset);
                        int originalLen = raf.readInt();
                        int compressedLen = raf.readInt();
                        if (originalLen <= 0 || compressedLen <= 0
                                || originalLen > MAX_BUCKET_DECOMPRESSED_SIZE
                                || offset + 8L + compressedLen > fileLen) {
                            continue;
                        }

                        byte[] compressedBucket = new byte[compressedLen];
                        raf.readFully(compressedBucket);
                        byte[] decompressedBucket = Zstd.decompress(compressedBucket, originalLen);
                        ByteBuffer bb = ByteBuffer.wrap(decompressedBucket);

                        for (int c = 0; c < BUCKET_SIZE; c++) {
                            if (bb.remaining() < 4) break;
                            int sectionSize = bb.getInt();
                            if (sectionSize > 0) {
                                if (bb.remaining() < sectionSize) break;
                                bb.position(bb.position() + sectionSize);
                                outChunkStates[(b << 6) | c] = ChunkState.EXISTING;
                                count++;
                            }
                        }
                    }
                    return count;
                } else if (version == MASTER_FILE_VERSION) {
                    raf.readLong(); // newestTimestamp
                    raf.readByte(); // compLevel
                    long remaining = fileLen - 18;
                    if (remaining <= 0 || remaining > Integer.MAX_VALUE) return 0;

                    byte[] compressed = new byte[(int) remaining];
                    raf.readFully(compressed);

                    int count = 0;
                    try (ByteArrayInputStream bais = new ByteArrayInputStream(compressed);
                         ZstdInputStream zis = new ZstdInputStream(bais);
                         DataInputStream dis = new DataInputStream(zis)) {
                        for (int index = 0; index < TOTAL_CHUNKS; index++) {
                            int size;
                            try {
                                size = dis.readInt();
                            } catch (EOFException e) {
                                break;
                            }
                            if (size > 0) {
                                dis.skipNBytes(size);
                                outChunkStates[index] = ChunkState.EXISTING;
                                count++;
                            }
                        }
                    }
                    return count;
                }
                return 0;
            } catch (IOException e) {
                if (retry < 2) {
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
                } else {
                    throw e;
                }
            }
        }
        return 0;
    }

    private static List<Vector> processBLinearFile(File file, long minInhabitedTime, boolean dryRun, byte[] outChunkStates) throws IOException {
        List<Vector> chunksToDelete = new ArrayList<>();
        long fileLen = file.length();
        if (!file.exists() || fileLen < 18) return chunksToDelete;

        long magic = 0;
        byte version = 0;
        long newestTimestamp = 0;
        byte compLevel = 1;
        byte[] v2CompressedData = null;

        int xxHash32Seed = 0;
        long[] posTable = null;
        byte[][] modifiedBucketsRaw = null;
        boolean[] bucketHasData = null;

        boolean readOk = false;
        IOException lastEx = null;
        for (int retry = 0; retry < 3; retry++) {
            chunksToDelete.clear();
            try (RandomAccessFile raf = new RandomAccessFile(file, "r")) {
                magic = raf.readLong();
                if (magic != MASTER_FILE_SUPER_BLOCK) return chunksToDelete;

                version = raf.readByte();

                if (version == MASTER_FILE_VERSION) {
                    newestTimestamp = raf.readLong();
                    compLevel = raf.readByte();
                    long remaining = fileLen - 18;
                    if (remaining <= 0 || remaining > Integer.MAX_VALUE) return chunksToDelete;

                    v2CompressedData = new byte[(int) remaining];
                    raf.readFully(v2CompressedData);
                    readOk = true;
                    break;
                } else if (version == MASTER_FILE_VERSION_BUCKET) {
                    if (fileLen < V3_HEADER_SIZE) return chunksToDelete;
                    compLevel = raf.readByte();
                    xxHash32Seed = raf.readInt();

                    posTable = new long[BUCKET_COUNT];
                    for (int i = 0; i < BUCKET_COUNT; i++) {
                        posTable[i] = raf.readLong();
                    }

                    modifiedBucketsRaw = new byte[BUCKET_COUNT][];
                    bucketHasData = new boolean[BUCKET_COUNT];

                    processV3Buckets(raf, fileLen, posTable, modifiedBucketsRaw, bucketHasData, chunksToDelete, minInhabitedTime, dryRun, outChunkStates);
                    readOk = true;
                    break;
                } else {
                    return chunksToDelete;
                }
            } catch (IOException e) {
                lastEx = e;
                if (retry < 2) {
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
                }
            }
        }
        if (!readOk) {
            if (lastEx != null) throw lastEx;
            return chunksToDelete;
        }

        if (version == MASTER_FILE_VERSION && v2CompressedData != null) {
            byte[][] allChunks = new byte[TOTAL_CHUNKS][];
            boolean anyDataLeft = false;
            boolean modified = false;

            try (ByteArrayInputStream bais = new ByteArrayInputStream(v2CompressedData);
                 ZstdInputStream zis = new ZstdInputStream(bais);
                 DataInputStream dis = new DataInputStream(zis)) {

                for (int index = 0; index < TOTAL_CHUNKS; index++) {
                    int size;
                    try {
                        size = dis.readInt();
                    } catch (EOFException e) {
                        break;
                    }

                    if (size > 0) {
                        byte[] chunkData = new byte[size];
                        dis.readFully(chunkData);

                        boolean deleteChunk = isBadChunk(chunkData, minInhabitedTime);

                        if (deleteChunk) {
                            int localX = index & 31;
                            int localZ = (index >> 5) & 31;
                            chunksToDelete.add(new Vector(localX, 0, localZ));
                            if (outChunkStates != null) {
                                outChunkStates[index] = ChunkState.CANDIDATE;
                            }

                            if (!dryRun) {
                                allChunks[index] = null;
                                modified = true;
                            } else {
                                allChunks[index] = chunkData;
                                anyDataLeft = true;
                            }
                        } else {
                            if (outChunkStates != null) {
                                outChunkStates[index] = ChunkState.KEPT;
                            }
                            allChunks[index] = chunkData;
                            anyDataLeft = true;
                        }
                    } else {
                        allChunks[index] = null;
                    }
                }
            }

            if (!dryRun && modified) {
                writeNewMasterFileV2(file, magic, version, newestTimestamp, sanitizeCompressionLevel(compLevel), allChunks, anyDataLeft);
            }
        } else if (!dryRun && !chunksToDelete.isEmpty()) {
            writeNewMasterFileV3(file, magic, version, sanitizeCompressionLevel(compLevel), xxHash32Seed, posTable, modifiedBucketsRaw, bucketHasData);
        }

        return chunksToDelete;
    }

    private static List<Vector> processMcaFile(File file, long minInhabitedTime, boolean dryRun, byte[] outChunkStates) throws IOException {
        List<Vector> chunksToDelete = new ArrayList<>();
        long fileLen = file.length();
        if (!file.exists() || fileLen < 8192) return chunksToDelete;

        int[] locations = new int[TOTAL_CHUNKS];
        boolean[] deletedSlots = dryRun ? null : new boolean[TOTAL_CHUNKS];
        boolean modified = false;
        boolean anyRemaining = false;

        try (RandomAccessFile raf = new RandomAccessFile(file, "r")) {
            byte[] locBytes = new byte[4096];
            raf.readFully(locBytes);
            ByteBuffer locBuf = ByteBuffer.wrap(locBytes);
            for (int i = 0; i < TOTAL_CHUNKS; i++) {
                locations[i] = locBuf.getInt();
            }

            for (int i = 0; i < TOTAL_CHUNKS; i++) {
                int loc = locations[i];
                if (loc == 0) continue;

                int sectorOffset = loc >>> 8;
                long byteOffset = (long) sectorOffset * 4096L;
                if (byteOffset < 8192 || byteOffset + 5 > fileLen) {
                    if (outChunkStates != null) {
                        outChunkStates[i] = ChunkState.KEPT;
                    }
                    anyRemaining = true;
                    continue;
                }

                raf.seek(byteOffset);
                int length = raf.readInt();
                int compType = raf.readUnsignedByte();

                // External chunk (.mcc) or malformed length — never delete blindly
                if ((compType & 0x80) != 0 || length <= 1 || byteOffset + 4L + length > fileLen) {
                    if (outChunkStates != null) {
                        outChunkStates[i] = ChunkState.KEPT;
                    }
                    anyRemaining = true;
                    continue;
                }

                byte[] chunkData = new byte[length - 1];
                raf.readFully(chunkData);

                if (shouldDeleteChunk(chunkData, compType, minInhabitedTime)) {
                    int localX = i & 31;
                    int localZ = (i >> 5) & 31;
                    chunksToDelete.add(new Vector(localX, 0, localZ));
                    if (outChunkStates != null) {
                        outChunkStates[i] = ChunkState.CANDIDATE;
                    }
                    if (!dryRun) {
                        locations[i] = 0;
                        deletedSlots[i] = true;
                        modified = true;
                    } else {
                        anyRemaining = true;
                    }
                } else {
                    if (outChunkStates != null) {
                        outChunkStates[i] = ChunkState.KEPT;
                    }
                    anyRemaining = true;
                }
            }
        }

        if (!dryRun && modified) {
            if (!anyRemaining) {
                Files.deleteIfExists(file.toPath());
            } else {
                try (RandomAccessFile raf = new RandomAccessFile(file, "rw")) {
                    ByteBuffer locOut = ByteBuffer.allocate(4096);
                    for (int i = 0; i < TOTAL_CHUNKS; i++) {
                        locOut.putInt(locations[i]);
                    }
                    locOut.flip();
                    raf.seek(0);
                    raf.write(locOut.array());

                    byte[] tsBytes = new byte[4096];
                    raf.seek(4096);
                    raf.readFully(tsBytes);
                    ByteBuffer tsBuf = ByteBuffer.wrap(tsBytes);
                    for (int i = 0; i < TOTAL_CHUNKS; i++) {
                        if (deletedSlots[i]) {
                            tsBuf.putInt(i * 4, 0);
                        }
                    }
                    raf.seek(4096);
                    raf.write(tsBytes);
                    try {
                        raf.getFD().sync();
                    } catch (Exception ignored) {}
                }
            }
        }

        return chunksToDelete;
    }

    private static void processV3Buckets(RandomAccessFile raf, long fileLen, long[] posTable, byte[][] modifiedBucketsRaw,
                                         boolean[] bucketHasData, List<Vector> chunksToDelete,
                                         long minInhabitedTime, boolean dryRun, byte[] outChunkStates) throws IOException {
        for (int b = 0; b < BUCKET_COUNT; b++) {
            long offset = posTable[b];
            if (offset < V3_HEADER_SIZE || offset + 8L > fileLen) continue;

            raf.seek(offset);
            int originalLen = raf.readInt();
            int compressedLen = raf.readInt();
            if (originalLen <= 0 || compressedLen <= 0
                    || originalLen > MAX_BUCKET_DECOMPRESSED_SIZE
                    || offset + 8L + compressedLen > fileLen) {
                bucketHasData[b] = true;
                continue;
            }

            byte[] compressedBucket = new byte[compressedLen];
            raf.readFully(compressedBucket);
            byte[] decompressedBucket = Zstd.decompress(compressedBucket, originalLen);

            ByteBuffer bucketBuf = ByteBuffer.wrap(decompressedBucket);
            boolean bucketModified = false;
            boolean hasRemainingData = false;

            ByteArrayOutputStream newBucketBaos = !dryRun ? new ByteArrayOutputStream(decompressedBucket.length) : null;
            DataOutputStream newBucketDos = newBucketBaos != null ? new DataOutputStream(newBucketBaos) : null;

            for (int c = 0; c < BUCKET_SIZE; c++) {
                if (bucketBuf.remaining() < 4) {
                    if (!dryRun && newBucketDos != null) {
                        newBucketDos.writeInt(0);
                    }
                    continue;
                }

                int chunkSectionDataSize = bucketBuf.getInt();
                if (chunkSectionDataSize > 0 && chunkSectionDataSize <= bucketBuf.remaining()) {
                    byte[] chunkData = new byte[chunkSectionDataSize];
                    bucketBuf.get(chunkData);

                    boolean deleteChunk = isBadChunk(chunkData, minInhabitedTime);
                    int chunkIndex = (b << 6) | c;

                    if (deleteChunk) {
                        int localX = chunkIndex & 31;
                        int localZ = (chunkIndex >> 5) & 31;
                        chunksToDelete.add(new Vector(localX, 0, localZ));
                        if (outChunkStates != null) {
                            outChunkStates[chunkIndex] = ChunkState.CANDIDATE;
                        }

                        if (!dryRun) {
                            newBucketDos.writeInt(0);
                            bucketModified = true;
                        } else {
                            hasRemainingData = true;
                        }
                    } else {
                        if (outChunkStates != null) {
                            outChunkStates[chunkIndex] = ChunkState.KEPT;
                        }
                        if (!dryRun) {
                            newBucketDos.writeInt(chunkSectionDataSize);
                            newBucketDos.write(chunkData);
                        }
                        hasRemainingData = true;
                    }
                } else {
                    if (chunkSectionDataSize > 0) {
                        bucketBuf.position(bucketBuf.limit());
                    }
                    if (!dryRun && newBucketDos != null) {
                        newBucketDos.writeInt(0);
                    }
                }
            }

            if (bucketModified) {
                newBucketDos.flush();
                modifiedBucketsRaw[b] = newBucketBaos.toByteArray();
                bucketHasData[b] = hasRemainingData;
            } else {
                bucketHasData[b] = true;
            }
        }
    }

    private static boolean isBadChunk(byte[] chunkData, long minInhabitedTime) {
        if (chunkData == null || chunkData.length < 16) return false;
        try {
            ByteBuffer chunkBuf = ByteBuffer.wrap(chunkData);
            int nbtLength = chunkBuf.getInt();
            chunkBuf.getLong(); // timestamp
            chunkBuf.getInt();  // xxHash32

            if (nbtLength > 0 && nbtLength <= chunkBuf.remaining()) {
                return shouldDeleteChunk(chunkData, chunkBuf.position(), nbtLength, -1, minInhabitedTime);
            }
        } catch (Exception ignored) {
        }
        return false;
    }

    private static byte sanitizeCompressionLevel(byte level) {
        return (level >= 1 && level <= 22) ? level : (byte) 1;
    }

    private static void writeNewMasterFileV2(File file, long magic, byte version, long newestTimestamp,
                                             byte compLevel, byte[][] allChunks, boolean hasAnyDataLeft) throws IOException {
        if (!hasAnyDataLeft) {
            Files.deleteIfExists(file.toPath());
            return;
        }

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream dos = new DataOutputStream(baos)) {
            for (int i = 0; i < TOTAL_CHUNKS; i++) {
                byte[] chunk = allChunks[i];
                if (chunk != null && chunk.length > 0) {
                    dos.writeInt(chunk.length);
                    dos.write(chunk);
                } else {
                    dos.writeInt(0);
                }
            }
            dos.flush();
        }

        byte[] rawBytes = baos.toByteArray();
        byte[] compressed = Zstd.compress(rawBytes, compLevel);

        File tempFile = new File(file.getParentFile(), file.getName() + ".tmp");
        try (RandomAccessFile out = new RandomAccessFile(tempFile, "rw")) {
            out.writeLong(magic);
            out.writeByte(version);
            out.writeLong(newestTimestamp > 0 ? newestTimestamp : System.currentTimeMillis());
            out.writeByte(compLevel);
            out.write(compressed);
            try {
                out.getFD().sync();
            } catch (Exception ignored) {}
        }

        replaceFileAtomically(tempFile, file);
    }

    private static void writeNewMasterFileV3(File file, long magic, byte version, byte compLevel, int seed,
                                             long[] posTable, byte[][] modifiedBuckets, boolean[] bucketHasData) throws IOException {
        boolean anyDataLeft = false;
        for (int b = 0; b < BUCKET_COUNT; b++) {
            if (modifiedBuckets[b] != null) {
                if (bucketHasData[b]) {
                    anyDataLeft = true;
                    break;
                }
            } else if (posTable[b] >= V3_HEADER_SIZE) {
                anyDataLeft = true;
                break;
            }
        }

        if (!anyDataLeft) {
            Files.deleteIfExists(file.toPath());
            return;
        }

        File tempFile = new File(file.getParentFile(), file.getName() + ".tmp");
        try (RandomAccessFile out = new RandomAccessFile(tempFile, "rw");
             RandomAccessFile in = new RandomAccessFile(file, "r")) {

            out.writeLong(magic);
            out.writeByte(version);
            out.writeByte(compLevel);
            out.writeInt(seed);

            long posTableOffset = out.getFilePointer();
            for (int i = 0; i < BUCKET_COUNT; i++) {
                out.writeLong(0);
            }

            long[] newPosTable = new long[BUCKET_COUNT];
            long currentOffset = out.getFilePointer();

            for (int b = 0; b < BUCKET_COUNT; b++) {
                if (modifiedBuckets[b] != null) {
                    if (bucketHasData[b]) {
                        byte[] rawBucket = modifiedBuckets[b];
                        byte[] compressed = Zstd.compress(rawBucket, compLevel);
                        newPosTable[b] = currentOffset;
                        out.seek(currentOffset);
                        out.writeInt(rawBucket.length);
                        out.writeInt(compressed.length);
                        out.write(compressed);
                        currentOffset = out.getFilePointer();
                    } else {
                        newPosTable[b] = 0;
                    }
                } else if (posTable[b] >= V3_HEADER_SIZE) {
                    newPosTable[b] = currentOffset;
                    in.seek(posTable[b]);
                    int origLen = in.readInt();
                    int compLen = in.readInt();
                    if (compLen <= 0 || posTable[b] + 8L + compLen > in.length()) {
                        newPosTable[b] = 0;
                        continue;
                    }
                    out.seek(currentOffset);
                    out.writeInt(origLen);
                    out.writeInt(compLen);
                    byte[] compData = new byte[compLen];
                    in.readFully(compData);
                    out.write(compData);
                    currentOffset = out.getFilePointer();
                } else {
                    newPosTable[b] = 0;
                }
            }

            out.seek(posTableOffset);
            for (int i = 0; i < BUCKET_COUNT; i++) {
                out.writeLong(newPosTable[i]);
            }

            try {
                out.getFD().sync();
            } catch (Exception ignored) {}
        }

        replaceFileAtomically(tempFile, file);
    }

    private static void replaceFileAtomically(File tempFile, File targetFile) throws IOException {
        try {
            Files.move(tempFile.toPath(), targetFile.toPath(), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (Throwable e) {
            try {
                Files.move(tempFile.toPath(), targetFile.toPath(), StandardCopyOption.REPLACE_EXISTING);
            } catch (Throwable ex) {
                Files.deleteIfExists(tempFile.toPath());
                throw ex;
            }
        }
    }

    public static void cleanStaleTempFiles(File regionDir) {
        if (regionDir == null || !regionDir.exists() || !regionDir.isDirectory()) return;
        File[] tmpFiles = regionDir.listFiles((_, name) -> name.endsWith(".tmp"));
        if (tmpFiles != null) {
            long now = System.currentTimeMillis();
            for (File tmp : tmpFiles) {
                try {
                    if (now - tmp.lastModified() > 10000L) {
                        Files.deleteIfExists(tmp.toPath());
                    }
                } catch (Exception ignored) {}
            }
        }
    }

    public static boolean shouldDeleteChunk(byte[] nbtBytes, Config config) {
        long minInhabitedTime = config != null ? config.getMinInhabitedTime() : 20L;
        return shouldDeleteChunk(nbtBytes, minInhabitedTime);
    }

    public static boolean shouldDeleteChunk(byte[] nbtBytes, long minInhabitedTime) {
        if (nbtBytes == null || nbtBytes.length == 0) return false;
        return shouldDeleteChunk(nbtBytes, 0, nbtBytes.length, -1, minInhabitedTime);
    }

    public static boolean shouldDeleteChunk(byte[] nbtBytes, int compressionType, long minInhabitedTime) {
        if (nbtBytes == null || nbtBytes.length == 0) return false;
        return shouldDeleteChunk(nbtBytes, 0, nbtBytes.length, compressionType, minInhabitedTime);
    }

    private static boolean shouldDeleteChunk(byte[] nbtBytes, int offset, int length, int compressionType, long minInhabitedTime) {
        if (nbtBytes == null || length <= 0 || offset < 0 || offset + length > nbtBytes.length) return false;
        try {
            if (compressionType < 0 && length > 5 && nbtBytes[offset] == 0 && nbtBytes[offset + 1] == 0) {
                int compType = nbtBytes[offset + 4] & 0xFF;
                if (compType == 1 || compType == 2 || compType == 3 || compType == 4) {
                    compressionType = compType;
                    offset += 5;
                    length -= 5;
                }
            }

            InputStream base = new ByteArrayInputStream(nbtBytes, offset, length);
            InputStream stream;
            if (compressionType == 1) {
                stream = new GZIPInputStream(base, 4096);
            } else if (compressionType == 2) {
                stream = new InflaterInputStream(base);
            } else if (compressionType == 3) {
                stream = base;
            } else if (compressionType == 4) {
                stream = new LZ4BlockInputStream(base);
            } else {
                int magic = nbtBytes[offset] & 0xFF;
                if (magic == 0x1F && length > 1 && (nbtBytes[offset + 1] & 0xFF) == 0x8B) {
                    stream = new GZIPInputStream(base, 4096);
                } else if (magic == 0x78) {
                    stream = new InflaterInputStream(base);
                } else {
                    stream = base;
                }
            }

            try (DataInputStream dis = new DataInputStream(new BufferedInputStream(stream, 8192))) {
                long inhabitedTime = readInhabitedTimeFast(dis);
                return inhabitedTime <= minInhabitedTime;
            }
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * Zero-allocation binary NBT scanner that finds {@code InhabitedTime} (root or {@code Level.InhabitedTime})
     * and stops immediately without deserializing sections, palettes, or heightmaps.
     */
    static long readInhabitedTimeFast(DataInputStream dis) throws IOException {
        int rootType = dis.read();
        if (rootType != 10) {
            throw new IOException("Expected root TAG_Compound, got " + rootType);
        }
        int rootNameLen = dis.readUnsignedShort();
        if (rootNameLen > 0) {
            dis.skipNBytes(rootNameLen);
        }

        byte[] keyBuf = new byte[16];
        Long result = scanCompoundForInhabitedTime(dis, 0, keyBuf);
        return result != null ? result : 0L;
    }

    private static Long scanCompoundForInhabitedTime(DataInputStream dis, int depth, byte[] keyBuf) throws IOException {
        while (true) {
            int tagType = dis.read();
            if (tagType < 0) {
                throw new EOFException("Unexpected EOF inside NBT compound");
            }
            if (tagType == 0) {
                return null;
            }

            int nameLen = dis.readUnsignedShort();
            if (nameLen == KEY_INHABITED_TIME.length) {
                dis.readFully(keyBuf, 0, nameLen);
                if (Arrays.equals(keyBuf, 0, nameLen, KEY_INHABITED_TIME, 0, KEY_INHABITED_TIME.length)) {
                    switch (tagType) {
                        case 4 -> { return dis.readLong(); }
                        case 3 -> { return (long) dis.readInt(); }
                        case 2 -> { return (long) dis.readShort(); }
                        case 1 -> { return (long) dis.readByte(); }
                        default -> {
                            skipTagPayload(dis, tagType);
                            continue;
                        }
                    }
                }
                skipTagPayload(dis, tagType);
            } else if (depth == 0 && tagType == 10 && nameLen == KEY_LEVEL.length) {
                dis.readFully(keyBuf, 0, nameLen);
                if (Arrays.equals(keyBuf, 0, nameLen, KEY_LEVEL, 0, KEY_LEVEL.length)) {
                    Long nested = scanCompoundForInhabitedTime(dis, 1, keyBuf);
                    if (nested != null) {
                        return nested;
                    }
                } else {
                    skipTagPayload(dis, tagType);
                }
            } else {
                if (nameLen > 0) {
                    dis.skipNBytes(nameLen);
                }
                skipTagPayload(dis, tagType);
            }
        }
    }

    private static void skipTagPayload(DataInputStream dis, int tagType) throws IOException {
        switch (tagType) {
            case 1 -> dis.skipNBytes(1);
            case 2 -> dis.skipNBytes(2);
            case 3, 5 -> dis.skipNBytes(4);
            case 4, 6 -> dis.skipNBytes(8);
            case 7 -> {
                int len = dis.readInt();
                if (len < 0) throw new IOException("Negative byte array length");
                dis.skipNBytes(len);
            }
            case 8 -> {
                int len = dis.readUnsignedShort();
                if (len > 0) dis.skipNBytes(len);
            }
            case 9 -> {
                int elemType = dis.readUnsignedByte();
                int count = dis.readInt();
                if (count < 0) throw new IOException("Negative list length");
                if (elemType == 0 || count == 0) return;
                long fixedSize = fixedTagSize(elemType);
                if (fixedSize > 0) {
                    dis.skipNBytes((long) count * fixedSize);
                } else {
                    for (int i = 0; i < count; i++) {
                        skipTagPayload(dis, elemType);
                    }
                }
            }
            case 10 -> {
                while (true) {
                    int nestedType = dis.read();
                    if (nestedType < 0) throw new EOFException("Unexpected EOF inside skipped compound");
                    if (nestedType == 0) break;
                    int nameLen = dis.readUnsignedShort();
                    if (nameLen > 0) dis.skipNBytes(nameLen);
                    skipTagPayload(dis, nestedType);
                }
            }
            case 11 -> {
                int len = dis.readInt();
                if (len < 0) throw new IOException("Negative int array length");
                dis.skipNBytes((long) len * 4L);
            }
            case 12 -> {
                int len = dis.readInt();
                if (len < 0) throw new IOException("Negative long array length");
                dis.skipNBytes((long) len * 8L);
            }
            default -> throw new IOException("Unknown NBT tag type: " + tagType);
        }
    }

    private static long fixedTagSize(int tagType) {
        return switch (tagType) {
            case 1 -> 1L;
            case 2 -> 2L;
            case 3, 5 -> 4L;
            case 4, 6 -> 8L;
            default -> 0L;
        };
    }
}
