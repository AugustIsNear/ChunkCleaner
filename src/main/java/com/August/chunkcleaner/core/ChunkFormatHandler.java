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
import java.util.BitSet;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.zip.GZIPInputStream;
import java.util.zip.InflaterInputStream;

/**
 * Reads and rewrites region files (Anvil .mca and Lophine Buffered Linear .b_linear v2/v3).
 * <p>
 * Reading ({@link #scanRegionFile}) never modifies anything. Writing ({@link #deleteChunks}) is only meant for
 * files the server does not have open (STARTUP mode, before worlds load): it writes a compacted copy to a
 * temporary file and atomically replaces the original, and refuses to touch a file it cannot parse completely.
 */
public class ChunkFormatHandler {

    private static final long MASTER_FILE_SUPER_BLOCK = -0x200812250269L; // B_LINEAR
    private static final byte MASTER_FILE_VERSION = 0x02;                 // BLinear v2 (legacy)
    private static final byte MASTER_FILE_VERSION_BUCKET = 0x03;          // BLinear v3
    private static final int BUCKET_COUNT = 16;
    private static final int BUCKET_SIZE = 64;
    private static final int TOTAL_CHUNKS = 1024;
    private static final int V3_HEADER_SIZE = 142; // 8 + 1 + 1 + 4 + 16*8
    private static final int V3_RECORD_HEADER_SIZE = 8;
    private static final int SECTION_META_SIZE = 16; // dataLen(int) + timestamp(long) + xxHash32(int)
    private static final int MAX_BUCKET_DECOMPRESSED_SIZE = 512 * 1024 * 1024;
    private static final int SECTOR_SIZE = 4096;

    private static final byte[] KEY_INHABITED_TIME = "InhabitedTime".getBytes(StandardCharsets.UTF_8);
    private static final byte[] KEY_LEVEL = "Level".getBytes(StandardCharsets.UTF_8);

    /**
     * Result of reading one region file.
     *
     * @param candidates chunks whose InhabitedTime is at or below the threshold (local x/z in the Vector)
     * @param indices    the same chunks as region-local indices (x + z * 32)
     * @param intact     false when some part of the file could not be parsed; such a file must not be rewritten
     */
    public record ScanResult(List<Vector> candidates, BitSet indices, boolean intact) {
        static ScanResult empty() {
            return new ScanResult(List.of(), new BitSet(), true);
        }
    }

    /** Called before each chunk is parsed; may block to limit the chunks per second. */
    @FunctionalInterface
    public interface Pacer {
        Pacer NONE = chunks -> {};

        void acquire(int chunks);
    }

    public static List<Vector> processAnyRegionFile(File file, Config config, boolean dryRun, byte[] outChunkStates) throws IOException {
        return processAnyRegionFile(file, config, dryRun, outChunkStates, Pacer.NONE);
    }

    public static List<Vector> processAnyRegionFile(File file, Config config, boolean dryRun, byte[] outChunkStates,
                                                    Pacer pacer) throws IOException {
        long min = config != null ? config.getMinInhabitedTime() : 20L;
        ScanResult scan = scanRegionFile(file, min, outChunkStates, pacer);
        if (!dryRun && !scan.indices().isEmpty()) {
            if (!scan.intact()) {
                throw new IOException("region file is partly unreadable, left untouched");
            }
            deleteChunks(file, scan.indices());
        }
        return scan.candidates();
    }

    /** Reads a region file (never writes) and lists the chunks at or below {@code minInhabitedTime}. */
    public static ScanResult scanRegionFile(File file, long minInhabitedTime, byte[] outChunkStates) throws IOException {
        return scanRegionFile(file, minInhabitedTime, outChunkStates, Pacer.NONE);
    }

    public static ScanResult scanRegionFile(File file, long minInhabitedTime, byte[] outChunkStates, Pacer pacer) throws IOException {
        String name = file.getName();
        if (pacer == null) pacer = Pacer.NONE;
        if (name.endsWith(".mca")) {
            return scanMcaFile(file, minInhabitedTime, outChunkStates, pacer);
        } else if (name.endsWith(".b_linear")) {
            return scanBLinearFile(file, minInhabitedTime, outChunkStates, pacer);
        }
        return ScanResult.empty();
    }

    // ------------------------------------------------------------------------------------------------
    // Fast existence map
    // ------------------------------------------------------------------------------------------------

    /**
     * Fast existence-only scan without parsing NBT.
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
        if (file.length() < SECTOR_SIZE) return 0;
        ByteBuffer header = ByteBuffer.allocate(SECTOR_SIZE);
        try (FileChannel fc = FileChannel.open(file.toPath(), StandardOpenOption.READ)) {
            while (header.hasRemaining()) {
                if (fc.read(header) < 0) break;
            }
        }
        if (header.position() < SECTOR_SIZE) return 0;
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
        byte[][] sections = readBLinearSectionsWithRetry(file, null);
        if (sections == null) return 0;
        int count = 0;
        for (int i = 0; i < TOTAL_CHUNKS; i++) {
            if (sections[i] != null) {
                outChunkStates[i] = ChunkState.EXISTING;
                count++;
            }
        }
        return count;
    }

    // ------------------------------------------------------------------------------------------------
    // Buffered Linear
    // ------------------------------------------------------------------------------------------------

    /** Parsed content of a .b_linear file: one section (dataLen + timestamp + xxHash32 + NBT) per chunk index. */
    private static final class BLinearFile {
        byte version;
        byte compLevel;
        int seed;
        long newestTimestamp;
        long[] posTable;          // v3 only
        final byte[][] sections = new byte[TOTAL_CHUNKS][];
        boolean intact = true;
    }

    /** Returns the sections array, or null when the file is not a b_linear file. */
    private static byte[][] readBLinearSectionsWithRetry(File file, boolean[] outIntact) throws IOException {
        BLinearFile parsed = readBLinearWithRetry(file);
        if (parsed == null) return null;
        if (outIntact != null) outIntact[0] = parsed.intact;
        return parsed.sections;
    }

    /**
     * Reads a .b_linear file. Lophine may append to the file while it is read at runtime, so a failed read is
     * retried a few times. Returns null if the file is too short or has another magic/version.
     */
    private static BLinearFile readBLinearWithRetry(File file) throws IOException {
        IOException last = null;
        for (int retry = 0; retry < 3; retry++) {
            try {
                return readBLinear(file);
            } catch (IOException | RuntimeException e) { // zstd-jni throws RuntimeException on bad frames
                last = e instanceof IOException io ? io : new IOException(e.getMessage(), e);
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(20));
            }
        }
        throw last;
    }

    private static BLinearFile readBLinear(File file) throws IOException {
        if (!file.exists()) return null;
        byte[] all = Files.readAllBytes(file.toPath());
        if (all.length < 18) return null;
        ByteBuffer buf = ByteBuffer.wrap(all);
        if (buf.getLong() != MASTER_FILE_SUPER_BLOCK) return null;

        BLinearFile out = new BLinearFile();
        out.version = buf.get();

        if (out.version == MASTER_FILE_VERSION_BUCKET) {
            if (all.length < V3_HEADER_SIZE) return null;
            out.compLevel = buf.get();
            out.seed = buf.getInt();
            out.posTable = new long[BUCKET_COUNT];
            for (int i = 0; i < BUCKET_COUNT; i++) {
                out.posTable[i] = buf.getLong();
            }
            for (int b = 0; b < BUCKET_COUNT; b++) {
                long offset = out.posTable[b];
                if (offset == 0) continue;
                if (offset < V3_HEADER_SIZE || offset + V3_RECORD_HEADER_SIZE > all.length) {
                    throw new IOException("bucket " + b + " offset " + offset + " outside the file");
                }
                ByteBuffer rec = ByteBuffer.wrap(all, (int) offset, V3_RECORD_HEADER_SIZE);
                int originalLen = rec.getInt();
                int compressedLen = rec.getInt();
                if (originalLen <= 0 || compressedLen <= 0 || originalLen > MAX_BUCKET_DECOMPRESSED_SIZE
                        || offset + V3_RECORD_HEADER_SIZE + compressedLen > all.length) {
                    throw new IOException("bucket " + b + " has an invalid record header");
                }
                byte[] compressed = Arrays.copyOfRange(all, (int) offset + V3_RECORD_HEADER_SIZE,
                        (int) offset + V3_RECORD_HEADER_SIZE + compressedLen);
                ByteBuffer bucket = ByteBuffer.wrap(Zstd.decompress(compressed, originalLen));
                for (int c = 0; c < BUCKET_SIZE; c++) {
                    if (bucket.remaining() < 4) {
                        out.intact = false;
                        break;
                    }
                    int size = bucket.getInt();
                    if (size <= 0) continue;
                    if (size < SECTION_META_SIZE || size > bucket.remaining()) {
                        out.intact = false;
                        break;
                    }
                    byte[] section = new byte[size];
                    bucket.get(section);
                    out.sections[(b << 6) | c] = section;
                }
            }
            return out;
        } else if (out.version == MASTER_FILE_VERSION) {
            out.newestTimestamp = buf.getLong();
            out.compLevel = buf.get();
            try (DataInputStream dis = new DataInputStream(new ZstdInputStream(
                    new ByteArrayInputStream(all, 18, all.length - 18)))) {
                for (int index = 0; index < TOTAL_CHUNKS; index++) {
                    int size;
                    try {
                        size = dis.readInt();
                    } catch (EOFException e) {
                        out.intact = false;
                        break;
                    }
                    if (size <= 0) continue;
                    if (size < SECTION_META_SIZE || size > 64 * 1024 * 1024) {
                        out.intact = false;
                        break;
                    }
                    byte[] section = new byte[size];
                    dis.readFully(section);
                    out.sections[index] = section;
                }
            }
            return out;
        }
        return null;
    }

    private static ScanResult scanBLinearFile(File file, long minInhabitedTime, byte[] outChunkStates, Pacer pacer) throws IOException {
        BLinearFile parsed = readBLinearWithRetry(file);
        if (parsed == null) return ScanResult.empty();

        List<Vector> candidates = new ArrayList<>();
        BitSet indices = new BitSet(TOTAL_CHUNKS);
        for (int index = 0; index < TOTAL_CHUNKS; index++) {
            byte[] section = parsed.sections[index];
            if (section == null) continue;
            pacer.acquire(1);
            if (isSectionCandidate(section, minInhabitedTime)) {
                candidates.add(new Vector(index & 31, 0, (index >> 5) & 31));
                indices.set(index);
                if (outChunkStates != null) outChunkStates[index] = ChunkState.CANDIDATE;
            } else if (outChunkStates != null) {
                outChunkStates[index] = ChunkState.KEPT;
            }
        }
        return new ScanResult(candidates, indices, parsed.intact);
    }

    private static boolean isSectionCandidate(byte[] section, long minInhabitedTime) {
        if (section == null || section.length < SECTION_META_SIZE) return false;
        int nbtLength = ByteBuffer.wrap(section).getInt();
        if (nbtLength <= 0 || nbtLength > section.length - SECTION_META_SIZE) return false;
        return shouldDeleteChunk(section, SECTION_META_SIZE, nbtLength, -1, minInhabitedTime);
    }

    private static int deleteChunksBLinear(File file, BitSet toDelete) throws IOException {
        BLinearFile parsed = readBLinear(file);
        if (parsed == null) return 0;
        if (!parsed.intact) {
            throw new IOException("partly unreadable b_linear file, left untouched");
        }

        int removed = 0;
        boolean anyLeft = false;
        for (int i = 0; i < TOTAL_CHUNKS; i++) {
            if (parsed.sections[i] == null) continue;
            if (toDelete.get(i)) {
                parsed.sections[i] = null;
                removed++;
            } else {
                anyLeft = true;
            }
        }
        if (removed == 0) return 0;
        if (!anyLeft) {
            Files.deleteIfExists(file.toPath());
            return removed;
        }

        byte level = sanitizeCompressionLevel(parsed.compLevel);
        File tempFile = new File(file.getParentFile(), file.getName() + ".cclean.tmp");
        try (DataOutputStream out = new DataOutputStream(new BufferedOutputStream(new FileOutputStream(tempFile)))) {
            if (parsed.version == MASTER_FILE_VERSION_BUCKET) {
                // header + position table, then one zstd record per non-empty bucket (same layout Lophine writes)
                long[] newPos = new long[BUCKET_COUNT];
                List<byte[]> records = new ArrayList<>();
                long offset = V3_HEADER_SIZE;
                for (int b = 0; b < BUCKET_COUNT; b++) {
                    int size = BUCKET_SIZE * 4;
                    boolean has = false;
                    for (int c = 0; c < BUCKET_SIZE; c++) {
                        byte[] s = parsed.sections[(b << 6) | c];
                        if (s != null) {
                            size += s.length;
                            has = true;
                        }
                    }
                    if (!has) continue;
                    ByteBuffer raw = ByteBuffer.allocate(size);
                    for (int c = 0; c < BUCKET_SIZE; c++) {
                        byte[] s = parsed.sections[(b << 6) | c];
                        if (s == null) {
                            raw.putInt(0);
                        } else {
                            raw.putInt(s.length);
                            raw.put(s);
                        }
                    }
                    byte[] compressed = Zstd.compress(raw.array(), level);
                    ByteBuffer rec = ByteBuffer.allocate(V3_RECORD_HEADER_SIZE + compressed.length);
                    rec.putInt(size).putInt(compressed.length).put(compressed);
                    records.add(rec.array());
                    newPos[b] = offset;
                    offset += rec.capacity();
                }
                out.writeLong(MASTER_FILE_SUPER_BLOCK);
                out.writeByte(MASTER_FILE_VERSION_BUCKET);
                out.writeByte(level);
                out.writeInt(parsed.seed);
                for (long p : newPos) out.writeLong(p);
                for (byte[] r : records) out.write(r);
            } else {
                ByteArrayOutputStream raw = new ByteArrayOutputStream();
                try (DataOutputStream dos = new DataOutputStream(raw)) {
                    for (int i = 0; i < TOTAL_CHUNKS; i++) {
                        byte[] s = parsed.sections[i];
                        if (s == null) {
                            dos.writeInt(0);
                        } else {
                            dos.writeInt(s.length);
                            dos.write(s);
                        }
                    }
                }
                out.writeLong(MASTER_FILE_SUPER_BLOCK);
                out.writeByte(MASTER_FILE_VERSION);
                out.writeLong(parsed.newestTimestamp > 0 ? parsed.newestTimestamp : System.currentTimeMillis());
                out.writeByte(level);
                out.write(Zstd.compress(raw.toByteArray(), level));
            }
            out.flush();
        }
        syncFile(tempFile);
        replaceFileAtomically(tempFile, file);
        return removed;
    }

    // ------------------------------------------------------------------------------------------------
    // Anvil (.mca)
    // ------------------------------------------------------------------------------------------------

    private static ScanResult scanMcaFile(File file, long minInhabitedTime, byte[] outChunkStates, Pacer pacer) throws IOException {
        List<Vector> candidates = new ArrayList<>();
        BitSet indices = new BitSet(TOTAL_CHUNKS);
        boolean intact = true;
        long fileLen = file.length();
        if (!file.exists() || fileLen < 2L * SECTOR_SIZE) return ScanResult.empty();

        try (RandomAccessFile raf = new RandomAccessFile(file, "r")) {
            byte[] locBytes = new byte[SECTOR_SIZE];
            raf.readFully(locBytes);
            ByteBuffer locBuf = ByteBuffer.wrap(locBytes);

            for (int i = 0; i < TOTAL_CHUNKS; i++) {
                int loc = locBuf.getInt(i * 4);
                if (loc == 0) continue;
                pacer.acquire(1);

                long byteOffset = (long) (loc >>> 8) * SECTOR_SIZE;
                if (byteOffset < 2L * SECTOR_SIZE || byteOffset + 5 > fileLen) {
                    intact = false;
                    markKept(outChunkStates, i);
                    continue;
                }

                raf.seek(byteOffset);
                int length = raf.readInt();
                int compType = raf.readUnsignedByte();

                // External chunk (.mcc) or malformed length: never delete blindly
                if ((compType & 0x80) != 0 || length <= 1 || byteOffset + 4L + length > fileLen) {
                    if ((compType & 0x80) == 0) intact = false;
                    markKept(outChunkStates, i);
                    continue;
                }

                byte[] chunkData = new byte[length - 1];
                raf.readFully(chunkData);

                if (shouldDeleteChunk(chunkData, 0, chunkData.length, compType, minInhabitedTime)) {
                    candidates.add(new Vector(i & 31, 0, (i >> 5) & 31));
                    indices.set(i);
                    if (outChunkStates != null) outChunkStates[i] = ChunkState.CANDIDATE;
                } else {
                    markKept(outChunkStates, i);
                }
            }
        }
        return new ScanResult(candidates, indices, intact);
    }

    private static void markKept(byte[] states, int i) {
        if (states != null) states[i] = ChunkState.KEPT;
    }

    /**
     * Removes chunks from an .mca file by writing a compacted copy (kept chunks packed back to back), so the
     * file actually shrinks. External chunk files (c.X.Z.mcc) of removed chunks are deleted as well.
     */
    private static int deleteChunksMca(File file, BitSet toDelete) throws IOException {
        long fileLen = file.length();
        if (fileLen < 2L * SECTOR_SIZE) return 0;

        String[] nameParts = file.getName().split("\\.");
        int regX = Integer.parseInt(nameParts[1]);
        int regZ = Integer.parseInt(nameParts[2]);

        int removed = 0;
        List<File> externalToDelete = new ArrayList<>();
        File tempFile = new File(file.getParentFile(), file.getName() + ".cclean.tmp");
        try (RandomAccessFile in = new RandomAccessFile(file, "r")) {
            byte[] header = new byte[2 * SECTOR_SIZE];
            in.readFully(header);
            ByteBuffer hb = ByteBuffer.wrap(header);

            int[] newLoc = new int[TOTAL_CHUNKS];
            int[] newTs = new int[TOTAL_CHUNKS];
            List<byte[]> blobs = new ArrayList<>();
            int nextSector = 2;
            boolean anyLeft = false;

            for (int i = 0; i < TOTAL_CHUNKS; i++) {
                int loc = hb.getInt(i * 4);
                if (loc == 0) continue;
                int sectorOffset = loc >>> 8;
                int sectorCount = loc & 0xFF;
                long byteOffset = (long) sectorOffset * SECTOR_SIZE;
                if (sectorOffset < 2 || sectorCount == 0 || byteOffset + (long) sectorCount * SECTOR_SIZE > fileLen + SECTOR_SIZE) {
                    throw new IOException("chunk " + i + " points outside the file, left untouched");
                }
                if (toDelete.get(i)) {
                    removed++;
                    in.seek(byteOffset + 4);
                    if ((in.readUnsignedByte() & 0x80) != 0) {
                        int cx = (regX << 5) + (i & 31);
                        int cz = (regZ << 5) + (i >> 5);
                        externalToDelete.add(new File(file.getParentFile(), "c." + cx + "." + cz + ".mcc"));
                    }
                    continue;
                }
                int bytes = (int) Math.min((long) sectorCount * SECTOR_SIZE, fileLen - byteOffset);
                byte[] blob = new byte[sectorCount * SECTOR_SIZE];
                in.seek(byteOffset);
                in.readFully(blob, 0, bytes);
                blobs.add(blob);
                newLoc[i] = (nextSector << 8) | sectorCount;
                newTs[i] = hb.getInt(SECTOR_SIZE + i * 4);
                nextSector += sectorCount;
                anyLeft = true;
            }

            if (removed == 0) return 0;
            if (!anyLeft) {
                in.close();
                Files.deleteIfExists(file.toPath());
                for (File ext : externalToDelete) Files.deleteIfExists(ext.toPath());
                return removed;
            }

            try (DataOutputStream out = new DataOutputStream(new BufferedOutputStream(new FileOutputStream(tempFile)))) {
                for (int v : newLoc) out.writeInt(v);
                for (int v : newTs) out.writeInt(v);
                for (byte[] blob : blobs) out.write(blob);
            }
        }
        syncFile(tempFile);
        replaceFileAtomically(tempFile, file);
        for (File ext : externalToDelete) Files.deleteIfExists(ext.toPath());
        return removed;
    }

    // ------------------------------------------------------------------------------------------------
    // Shared helpers
    // ------------------------------------------------------------------------------------------------

    /**
     * Removes the given region-local chunk indices from a region, entities or poi file that the server does not
     * have open. Deletes the file when nothing is left. A file that cannot be parsed completely is not touched
     * (IOException).
     *
     * @return number of chunks removed
     */
    public static int deleteChunks(File file, BitSet toDelete) throws IOException {
        if (file == null || !file.exists() || toDelete.isEmpty()) return 0;
        String name = file.getName();
        if (name.endsWith(".mca")) return deleteChunksMca(file, toDelete);
        if (name.endsWith(".b_linear")) return deleteChunksBLinear(file, toDelete);
        return 0;
    }

    private static byte sanitizeCompressionLevel(byte level) {
        return (level >= 1 && level <= 22) ? level : (byte) 1;
    }

    private static void syncFile(File file) {
        try (FileChannel ch = FileChannel.open(file.toPath(), StandardOpenOption.WRITE)) {
            ch.force(true);
        } catch (IOException ignored) {
        }
    }

    private static void replaceFileAtomically(File tempFile, File targetFile) throws IOException {
        try {
            Files.move(tempFile.toPath(), targetFile.toPath(), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            try {
                Files.move(tempFile.toPath(), targetFile.toPath(), StandardCopyOption.REPLACE_EXISTING);
            } catch (IOException ex) {
                Files.deleteIfExists(tempFile.toPath());
                throw ex;
            }
        }
    }

    /** Removes temp files this plugin left behind after a crash (never touches the server's own .tmp files). */
    public static void cleanStaleTempFiles(File regionDir) {
        if (regionDir == null || !regionDir.isDirectory()) return;
        File[] tmpFiles = regionDir.listFiles((_, name) -> name.endsWith(".cclean.tmp"));
        if (tmpFiles == null) return;
        for (File tmp : tmpFiles) {
            try {
                Files.deleteIfExists(tmp.toPath());
            } catch (IOException ignored) {
            }
        }
    }

    public static boolean shouldDeleteChunk(byte[] nbtBytes, long minInhabitedTime) {
        if (nbtBytes == null || nbtBytes.length == 0) return false;
        return shouldDeleteChunk(nbtBytes, 0, nbtBytes.length, -1, minInhabitedTime);
    }

    private static boolean shouldDeleteChunk(byte[] nbtBytes, int offset, int length, int compressionType, long minInhabitedTime) {
        if (nbtBytes == null || length <= 0 || offset < 0 || offset + length > nbtBytes.length) return false;
        try {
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
                Long inhabitedTime = readInhabitedTimeFast(dis);
                // no InhabitedTime tag at all: unknown data, keep it
                return inhabitedTime != null && inhabitedTime <= minInhabitedTime;
            }
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * Binary NBT scanner that finds {@code InhabitedTime} (root or {@code Level.InhabitedTime}) and stops
     * without deserializing sections. Returns null when the tag is absent.
     */
    static Long readInhabitedTimeFast(DataInputStream dis) throws IOException {
        int rootType = dis.read();
        if (rootType != 10) {
            throw new IOException("Expected root TAG_Compound, got " + rootType);
        }
        int rootNameLen = dis.readUnsignedShort();
        if (rootNameLen > 0) {
            dis.skipNBytes(rootNameLen);
        }
        return scanCompoundForInhabitedTime(dis, 0, new byte[16]);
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
