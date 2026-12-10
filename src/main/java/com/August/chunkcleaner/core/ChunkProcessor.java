package com.August.chunkcleaner.core;

import com.August.chunkcleaner.ChunkCleanerPlugin;
import com.August.chunkcleaner.config.Config;
import com.August.chunkcleaner.util.LanguageUtil;
import com.August.chunkcleaner.web.ChunkMapTracker;
import com.August.chunkcleaner.web.ChunkState;
import com.August.chunkcleaner.web.RegionChunkData;
import com.August.chunkcleaner.web.RunSummary;
import com.August.chunkcleaner.web.WebServerManager;
import ca.spottedleaf.concurrentutil.util.Priority;
import ca.spottedleaf.moonrise.patches.chunk_system.io.MoonriseRegionFileIO;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.server.dedicated.DedicatedServer;
import ca.spottedleaf.moonrise.patches.chunk_system.scheduling.ChunkHolderManager;
import ca.spottedleaf.moonrise.patches.chunk_system.scheduling.NewChunkHolder;
import net.minecraft.server.level.FullChunkStatus;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.server.level.Ticket;
import net.minecraft.server.level.TicketType;
import net.minecraft.world.level.ChunkPos;
import net.minecraft.world.level.chunk.storage.RegionFileStorage;
import org.bukkit.Bukkit;
import org.bukkit.World;
import org.bukkit.command.CommandSender;
import org.bukkit.craftbukkit.CraftServer;
import org.bukkit.craftbukkit.CraftWorld;
import org.bukkit.util.Vector;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.logging.Level;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class ChunkProcessor {

    private final ChunkCleanerPlugin plugin;
    private final Config config;
    private final ChunkMapTracker tracker;
    private WebServerManager webServerManager;
    private final AtomicBoolean isRunning = new AtomicBoolean(false);
    private static final Pattern REGION_PATTERN = Pattern.compile("^r\\.(-?\\d+)\\.(-?\\d+)\\.(b_linear|mca)$");

    private static volatile Field storageField = null;
    private static volatile Field storageFolderField = null;
    private static volatile Method getRegionIfLoadedMethod = null;
    private static volatile Method syncIfNeededMethod = null;

    private final AtomicLong currentCycleFiles = new AtomicLong(0);
    private final AtomicLong currentCycleCandidates = new AtomicLong(0);
    private final AtomicLong currentCycleDeleted = new AtomicLong(0);
    private final AtomicLong currentCycleSkipped = new AtomicLong(0);
    private final AtomicLong skipInUse = new AtomicLong(0);
    private final AtomicLong skipChanged = new AtomicLong(0);
    private final AtomicLong skipIoBusy = new AtomicLong(0);
    private final AtomicLong skipError = new AtomicLong(0);
    private volatile long startTimeMs = 0;
    private volatile boolean isDryRunCurrent = false;
    private volatile String currentPhase = "IDLE";
    /** Region files in the current phase (0 while they are being listed). */
    private volatile int currentTotalFiles = 0;
    /** Preview repeat: pass number and when the next pass starts (0 while a pass runs). */
    private volatile int currentPass = 0;
    private volatile long nextPassAtMs = 0;

    /** Chunks read from region files per second (shared by all scan workers). */
    private final ChunkRateLimiter readLimiter;
    /** Same rate for the cleanup's re-checks and deletions, which run through the server's I/O and region threads. */
    private final ChunkRateLimiter serverLimiter;
    /** For the measured chunks/s: limiter count and time at the last sample. */
    private volatile long rateSampleChunks = 0;
    private volatile long rateSampleNanos = System.nanoTime();
    private volatile double measuredChunksPerSecond = 0;

    /** Chunk loads/unloads during a run: a chunk used after it was checked is never deleted. */
    private final ChunkActivity activity = new ChunkActivity();

    private record RegionTask(World world, ServerLevel serverLevel, RegionFileStorage storage,
                              File file, int regX, int regZ) {}

    private static synchronized RegionFileStorage getRegionStorage(ServerLevel serverLevel) {
        if (serverLevel == null) return null;
        Object chunkMap = serverLevel.getChunkSource().chunkMap;

        try {
            Method moonriseMethod = chunkMap.getClass().getMethod("moonrise$getRegionStorage");
            moonriseMethod.setAccessible(true);
            return (RegionFileStorage) moonriseMethod.invoke(chunkMap);
        } catch (Throwable ignored) {}

        if (storageField != null) {
            try {
                return (RegionFileStorage) storageField.get(chunkMap);
            } catch (Exception ignored) {}
        }

        Class<?> clazz = chunkMap.getClass();
        while (clazz != null && clazz != Object.class) {
            for (Field f : clazz.getDeclaredFields()) {
                if (RegionFileStorage.class.isAssignableFrom(f.getType())) {
                    try {
                        f.setAccessible(true);
                        storageField = f;
                        return (RegionFileStorage) f.get(chunkMap);
                    } catch (Exception ignored) {}
                }
            }
            clazz = clazz.getSuperclass();
        }
        return null;
    }

    private static Path getRegionFolderFromStorage(RegionFileStorage storage) {
        if (storage == null) return null;
        if (storageFolderField != null) {
            try {
                return (Path) storageFolderField.get(storage);
            } catch (Exception ignored) {}
        }
        Class<?> clazz = storage.getClass();
        while (clazz != null && clazz != Object.class) {
            for (Field f : clazz.getDeclaredFields()) {
                if (Path.class.isAssignableFrom(f.getType())) {
                    try {
                        f.setAccessible(true);
                        Object val = f.get(storage);
                        if (val instanceof Path p) {
                            storageFolderField = f;
                            return p;
                        }
                    } catch (Exception ignored) {}
                }
            }
            clazz = clazz.getSuperclass();
        }
        return null;
    }

    /**
     * For Lophine B_LINEAR regions currently cached in memory: flushes any pending .swp
     * buckets into the master .b_linear file via BufferedLinearRegionFile#syncIfNeeded()
     * WITHOUT closing the file, evicting cache entries, or deleting .swp files.
     */
    private static void syncLoadedBufferedLinearIfNeeded(RegionFileStorage storage, int regX, int regZ) {
        if (storage == null) return;
        try {
            Method lookup = getRegionIfLoadedMethod;
            if (lookup == null) {
                lookup = storage.getClass().getMethod("moonrise$getRegionFileIfLoaded", int.class, int.class);
                lookup.setAccessible(true);
                getRegionIfLoadedMethod = lookup;
            }

            Object regionFile = lookup.invoke(storage, regX << 5, regZ << 5);
            if (regionFile == null) return;
            if (!"BufferedLinearRegionFile".equals(regionFile.getClass().getSimpleName())) return;

            Method sync = syncIfNeededMethod;
            if (sync == null) {
                sync = regionFile.getClass().getMethod("syncIfNeeded");
                sync.setAccessible(true);
                syncIfNeededMethod = sync;
            }
            sync.invoke(regionFile);
        } catch (Throwable ignored) {}
    }


    private static final MoonriseRegionFileIO.RegionFileType[] ALL_IO_TYPES = MoonriseRegionFileIO.RegionFileType.values();
    /** Marker for "chunk data has no InhabitedTime": never delete such a chunk. */
    private static final long UNKNOWN_INHABITED_TIME = Long.MAX_VALUE;
    private static final int REVALIDATE_WINDOW = 64;

    /**
     * Must run on the thread that owns the chunk (Folia region scheduler). True only when the chunk is not
     * loaded, has no chunk holder (no ticket, not loading or generating) and has no pending chunk, entity or
     * POI I/O task. Any error counts as "not safe".
     */
    private enum Safety { SAFE, IN_USE, IO_BUSY, ERROR }

    private static Safety checkChunkSafeToDelete(World world, ServerLevel serverLevel, int chunkX, int chunkZ) {
        try {
            if (world.isChunkLoaded(chunkX, chunkZ)) {
                return Safety.IN_USE;
            }
            if (serverLevel.getChunkSource().chunkMap.getUpdatingChunkIfPresent(ChunkPos.pack(chunkX, chunkZ)) != null
                    && !onlyHeldForTaskQueue(serverLevel, chunkX, chunkZ)) {
                return Safety.IN_USE;
            }
            for (MoonriseRegionFileIO.RegionFileType type : ALL_IO_TYPES) {
                if (MoonriseRegionFileIO.getPriority(serverLevel, chunkX, chunkZ, type) != Priority.COMPLETING) {
                    return Safety.IO_BUSY;
                }
            }
            return Safety.SAFE;
        } catch (Throwable t) {
            return Safety.ERROR;
        }
    }

    /**
     * Folia's region task queue keeps a ticket at the lowest level (it loads nothing) on one chunk per region
     * section while tasks for that section are queued, including the cleanup's own checks. That ticket only keeps a
     * chunk holder; it is not use. Read once; null if this server has no such ticket (then any holder counts as use).
     */
    private static final TicketType<?> TASK_QUEUE_TICKET = findTaskQueueTicket();

    private static TicketType<?> findTaskQueueTicket() {
        try {
            Field f = Class.forName("io.papermc.paper.threadedregions.RegionizedTaskQueue").getDeclaredField("TASK_QUEUE_TICKET");
            f.setAccessible(true);
            return (TicketType<?>) f.get(null);
        } catch (Throwable t) {
            return null;
        }
    }

    /**
     * True when the chunk's holder exists only for the task queue: no ticket level that loads anything (also none
     * spreading from neighbours), every ticket on the chunk is the task-queue ticket, nothing of the chunk is loaded,
     * and no generation, load or save is in progress. Must run on the chunk's own thread.
     */
    private static boolean onlyHeldForTaskQueue(ServerLevel level, int chunkX, int chunkZ) {
        if (TASK_QUEUE_TICKET == null) return false;
        ChunkHolderManager manager = level.moonrise$getChunkTaskScheduler().chunkHolderManager;
        NewChunkHolder holder = manager.getChunkHolder(chunkX, chunkZ);
        if (holder == null) return true; // the holder went away in the meantime
        if (holder.getTicketLevel() < ChunkHolderManager.MAX_TICKET_LEVEL) return false;
        if (holder.getChunkStatus() != FullChunkStatus.INACCESSIBLE) return false;
        if (holder.getCurrentChunk() != null || holder.getPoiChunk() != null || holder.getEntityChunk() != null) return false;
        if (holder.getRequestedGenStatus() != null || holder.getCurrentGenStatus() != null) return false;
        for (MoonriseRegionFileIO.RegionFileType type : ALL_IO_TYPES) {
            if (holder.getUnloadTask(type) != null) return false;
        }
        for (Ticket<?> ticket : manager.getTicketsAt(chunkX, chunkZ)) {
            if (ticket.getType() != TASK_QUEUE_TICKET) return false;
        }
        return true;
    }

    private static boolean isChunkSafeToDelete(World world, ServerLevel serverLevel, int chunkX, int chunkZ) {
        return checkChunkSafeToDelete(world, serverLevel, chunkX, chunkZ) == Safety.SAFE;
    }

    /**
     * Reads the chunk's current data through the server's own I/O system (so pending saves and buffered
     * B_Linear data are included). Completes with null when the chunk no longer exists.
     */
    private static CompletableFuture<Long> readCurrentInhabitedTime(ServerLevel level, int chunkX, int chunkZ) {
        CompletableFuture<Long> result = new CompletableFuture<>();
        try {
            MoonriseRegionFileIO.loadDataAsync(level, chunkX, chunkZ, MoonriseRegionFileIO.RegionFileType.CHUNK_DATA,
                    (tag, thr) -> {
                        if (thr != null) {
                            result.completeExceptionally(thr);
                        } else if (tag == null) {
                            result.complete(null);
                        } else {
                            result.complete(inhabitedTimeOf(tag));
                        }
                    }, false, Priority.LOW);
        } catch (Throwable t) {
            result.completeExceptionally(t);
        }
        return result;
    }

    /**
     * InhabitedTime of one chunk, for the web map's hover info.
     *
     * @param exists false when the chunk has no saved data and is not loaded
     * @param loaded true when the value is the live one of a loaded chunk
     * @param ticks  InhabitedTime in ticks, or -1 when the chunk data has no InhabitedTime tag
     */
    public record InhabitedInfo(boolean exists, boolean loaded, long ticks) {}

    /**
     * Reads one chunk's InhabitedTime without loading the chunk: the live value on the chunk's own region thread
     * when it is loaded, otherwise the saved value through the server's I/O (pending saves included). Read only.
     */
    public CompletableFuture<InhabitedInfo> lookupInhabitedTime(World world, int chunkX, int chunkZ) {
        CompletableFuture<InhabitedInfo> out = new CompletableFuture<>();
        ServerLevel level = ((CraftWorld) world).getHandle();
        Bukkit.getRegionScheduler().execute(plugin, world, chunkX, chunkZ, () -> {
            try {
                if (world.isChunkLoaded(chunkX, chunkZ)) {
                    out.complete(new InhabitedInfo(true, true, world.getChunkAt(chunkX, chunkZ).getInhabitedTime()));
                    return;
                }
            } catch (Throwable t) {
                out.completeExceptionally(t);
                return;
            }
            readCurrentInhabitedTime(level, chunkX, chunkZ).whenComplete((ticks, thr) -> {
                if (thr != null) {
                    out.completeExceptionally(thr);
                } else if (ticks == null) {
                    out.complete(new InhabitedInfo(false, false, 0));
                } else {
                    out.complete(new InhabitedInfo(true, false, ticks == UNKNOWN_INHABITED_TIME ? -1 : ticks));
                }
            });
        });
        return out;
    }

    private static long inhabitedTimeOf(CompoundTag tag) {
        Optional<Long> value = tag.getLong("InhabitedTime");
        if (value.isEmpty()) {
            value = tag.getCompound("Level").flatMap(level -> level.getLong("InhabitedTime"));
        }
        return value.orElse(UNKNOWN_INHABITED_TIME);
    }

    /** Schedules deletion of the chunk's terrain, entity and POI data through the server's I/O queue. */
    private static void scheduleDeleteAllData(ServerLevel level, int chunkX, int chunkZ) {
        for (MoonriseRegionFileIO.RegionFileType type : ALL_IO_TYPES) {
            MoonriseRegionFileIO.scheduleSave(level, chunkX, chunkZ, null, type, Priority.NORMAL);
        }
    }

    /** Waits (bounded) until the I/O tasks of the given chunks have finished. */
    private static void waitForIo(ServerLevel level, List<long[]> chunks, long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        for (long[] c : chunks) {
            for (MoonriseRegionFileIO.RegionFileType type : ALL_IO_TYPES) {
                while (MoonriseRegionFileIO.getPriority(level, (int) c[0], (int) c[1], type) != Priority.COMPLETING) {
                    if (System.currentTimeMillis() > deadline) return;
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
                }
            }
        }
    }

    public ChunkProcessor(ChunkCleanerPlugin plugin, Config config, ChunkMapTracker tracker) {
        this.plugin = plugin;
        this.config = config;
        this.tracker = tracker;
        this.readLimiter = new ChunkRateLimiter(config.getMaxChunksPerSecond(), isRunning::get);
        this.serverLimiter = new ChunkRateLimiter(config.getMaxChunksPerSecond(), isRunning::get);
    }

    /** Chunks/s limit (0 = none). Applies at once, also to a scan or cleanup that is running. Saved to the config. */
    public void setMaxChunksPerSecond(int chunksPerSecond) {
        int rate = Math.max(0, chunksPerSecond);
        config.setMaxChunksPerSecond(rate);
        readLimiter.setRate(rate);
        serverLimiter.setRate(rate);
    }

    public int getMaxChunksPerSecond() {
        return readLimiter.getRate();
    }

    /** Chunks read per second, averaged since the previous call (about once a second from the progress updates). */
    public synchronized double sampleChunksPerSecond() {
        long now = System.nanoTime();
        long total = readLimiter.acquiredTotal();
        long dt = now - rateSampleNanos;
        if (dt >= 500_000_000L) {
            measuredChunksPerSecond = (total - rateSampleChunks) * 1e9 / dt;
            rateSampleChunks = total;
            rateSampleNanos = now;
        }
        return isRunning.get() ? measuredChunksPerSecond : 0;
    }

    public void setWebServerManager(WebServerManager webServerManager) {
        this.webServerManager = webServerManager;
    }

    public void sendFeedback(CommandSender sender, String msg) {
        if (sender != null) {
            sender.sendMessage(msg);
            if (!(sender instanceof org.bukkit.command.ConsoleCommandSender)) {
                plugin.getServer().getConsoleSender().sendMessage(msg);
            }
        } else {
            plugin.getServer().getConsoleSender().sendMessage(msg);
        }
    }

    public long getCurrentCycleDeleted() { return currentCycleDeleted.get(); }

    public boolean isRunning() {
        return isRunning.get();
    }

    public boolean isDryRunCurrent() {
        return isDryRunCurrent;
    }

    public String getCurrentPhase() {
        return currentPhase;
    }

    /** Called from chunk load/unload events (on the chunk's region thread). Cheap when no cleanup runs. */
    public void noteChunkActivity(String world, int chunkX, int chunkZ) {
        activity.note(world, chunkX, chunkZ);
    }

    public int getCurrentTotalFiles() { return currentTotalFiles; }
    public long getCurrentCycleFiles() { return currentCycleFiles.get(); }
    public long getCurrentCycleCandidates() { return currentCycleCandidates.get(); }
    public long getCurrentCycleSkipped() { return currentCycleSkipped.get(); }
    public long getPhaseStartedMs() { return startTimeMs; }
    public int getCurrentPass() { return currentPass; }
    public long getNextPassAtMs() { return nextPassAtMs; }

    private void recordRun(String kind, long startedAt, long totalFiles, boolean completed) {
        if (tracker == null) return;
        tracker.setLastRun(new RunSummary(kind, startedAt, System.currentTimeMillis(), currentCycleFiles.get(),
                totalFiles, currentCycleCandidates.get(), currentCycleDeleted.get(), currentCycleSkipped.get(), completed));
    }

    public void startProcessing(CommandSender sender) {
        boolean preview = config.isPreview();
        if (!preview && "STARTUP".equalsIgnoreCase(config.getMode())) {
            sendFeedback(sender, LanguageUtil.msg(config,
                    "§eРежим STARTUP активен. Очистка файлов произойдет автоматически при перезапуске сервера.",
                    "§eSTARTUP mode is active. Region files will be cleaned automatically during next server reboot."));
            return;
        }

        if (isRunning.compareAndSet(false, true)) {
            if (preview) {
                int repeat = config.getPreviewRepeatSeconds();
                sendFeedback(sender, LanguageUtil.msg(config,
                        "§bПредпросмотр очистки (ничего не удаляется)" + (repeat > 0 ? ", обновление каждые " + repeat + " сек до /cclean stop" : "") + ". Удаление включается: §e/cclean deletion delete",
                        "§bCleanup preview (nothing is deleted)" + (repeat > 0 ? ", refreshed every " + repeat + " s until /cclean stop" : "") + ". To really delete: §e/cclean deletion delete"));
            } else {
                sendFeedback(sender, LanguageUtil.msg(config,
                        "§aЗапуск фоновой очистки чанков...",
                        "§aStarting background chunk cleanup..."));
            }
            runRuntimeCleanup(sender, preview);
        } else {
            sendFeedback(sender, LanguageUtil.msg(config,
                    "§cПроцесс уже выполняется! Используйте /cclean status или /cclean stop.",
                    "§cProcess is already running! Use /cclean status or /cclean stop."));
        }
    }

    public void startDryRun(CommandSender sender) {
        if (isRunning.compareAndSet(false, true)) {
            sendFeedback(sender, LanguageUtil.msg(config,
                    "§eЗапуск сканирования (сначала быстрая карта, затем проверка InhabitedTime)...",
                    "§eStarting scan (fast existence map first, then InhabitedTime check)..."));
            runRuntimeScan(sender, false);
        } else {
            sendFeedback(sender, LanguageUtil.msg(config,
                    "§cСначала дождитесь окончания или остановите текущий процесс (/cclean stop)!",
                    "§cPlease wait for current process to finish or stop it (/cclean stop)!"));
        }
    }

    public void startQuickMap(CommandSender sender) {
        if (isRunning.compareAndSet(false, true)) {
            sendFeedback(sender, LanguageUtil.msg(config,
                    "§bПостроение быстрой карты существующих чанков...",
                    "§bBuilding fast existing-chunks map..."));
            runRuntimeScan(sender, true);
        } else {
            sendFeedback(sender, LanguageUtil.msg(config,
                    "§cСначала дождитесь окончания или остановите текущий процесс (/cclean stop)!",
                    "§cPlease wait for current process to finish or stop it (/cclean stop)!"));
        }
    }

    public void printStatus(CommandSender sender) {
        if (!isRunning.get()) {
            sendFeedback(sender, LanguageUtil.msg(config,
                    "§7В данный момент очистка или сканирование не выполняются.",
                    "§7No cleanup or scan is currently running."));
            return;
        }

        long elapsedSec = Math.max(1, (System.currentTimeMillis() - startTimeMs) / 1000);
        double speed = (double) currentCycleFiles.get() / elapsedSec;

        String modeName = "QUICK_MAP".equals(currentPhase)
                ? LanguageUtil.msg(config, "Быстрая карта", "Quick Map")
                : "PREVIEW".equals(currentPhase)
                ? LanguageUtil.msg(config, "Предпросмотр очистки", "Cleanup preview")
                : (isDryRunCurrent
                ? LanguageUtil.msg(config, "Сканирование", "Scan")
                : LanguageUtil.msg(config, "Runtime Очистка", "Runtime Cleanup"));

        if ("PREVIEW".equals(currentPhase)) {
            // a preview counts chunks it would delete in the same counter; nothing is deleted
            sendFeedback(sender, LanguageUtil.msg(config,
                    "§eРежим: %s | Обработано файлов: %d | Будет удалено: %d | Пропущено в памяти: %d | Скорость: %.1f файлов/сек | Ничего не удаляется",
                    "§eMode: %s | Files processed: %d | Would delete: %d | Skipped in memory: %d | Speed: %.1f files/sec | Nothing is deleted",
                    modeName,
                    currentCycleFiles.get(),
                    currentCycleDeleted.get(),
                    currentCycleSkipped.get(),
                    speed
            ));
        } else if (isDryRunCurrent) {
            sendFeedback(sender, LanguageUtil.msg(config,
                    "§eРежим: %s | Обработано файлов: %d | Найдено кандидатов: %d | Скорость: %.1f файлов/сек",
                    "§eMode: %s | Files processed: %d | Found candidates: %d | Speed: %.1f files/sec",
                    modeName,
                    currentCycleFiles.get(),
                    currentCycleCandidates.get(),
                    speed
            ));
        } else {
            sendFeedback(sender, LanguageUtil.msg(config,
                    "§eРежим: %s | Обработано файлов: %d | Удалено: %d | Пропущено в памяти: %d | Скорость: %.1f файлов/сек",
                    "§eMode: %s | Files processed: %d | Deleted: %d | Skipped in memory: %d | Speed: %.1f files/sec",
                    modeName,
                    currentCycleFiles.get(),
                    currentCycleDeleted.get(),
                    currentCycleSkipped.get(),
                    speed
            ));
        }
    }

    private List<RegionTask> collectRuntimeRegionTasks() {
        List<RegionTask> tasks = new ArrayList<>();
        Set<File> seenFiles = new HashSet<>();

        for (World world : Bukkit.getWorlds()) {
            if (!isRunning.get()) break;

            ServerLevel serverLevel = ((CraftWorld) world).getHandle();
            RegionFileStorage regionStorage = getRegionStorage(serverLevel);

            List<File> regionDirs = getRegionDirectoriesForWorld(world.getWorldFolder(), regionStorage);
            for (File regionDir : regionDirs) {
                if (!isRunning.get()) break;
                if (!regionDir.exists() || !regionDir.isDirectory()) continue;

                ChunkFormatHandler.cleanStaleTempFiles(regionDir);

                try (DirectoryStream<Path> stream = Files.newDirectoryStream(regionDir.toPath(),
                        path -> {
                            String name = path.getFileName().toString();
                            return (name.endsWith(".b_linear") || name.endsWith(".mca")) && !name.endsWith(".tmp");
                        })) {
                    for (Path path : stream) {
                        File file = path.toFile();
                        Matcher matcher = REGION_PATTERN.matcher(file.getName());
                        if (!matcher.matches()) continue;
                        File canonical;
                        try {
                            canonical = file.getCanonicalFile();
                        } catch (IOException e) {
                            canonical = file;
                        }
                        if (!seenFiles.add(canonical)) continue;

                        int regX = Integer.parseInt(matcher.group(1));
                        int regZ = Integer.parseInt(matcher.group(2));
                        tasks.add(new RegionTask(world, serverLevel, regionStorage, file, regX, regZ));
                    }
                } catch (IOException e) {
                    plugin.getLogger().warning(LanguageUtil.msg(config,
                            "Ошибка чтения папки регионов " + regionDir.getPath() + ": " + e.getMessage(),
                            "Error reading region folder " + regionDir.getPath() + ": " + e.getMessage()));
                }
            }
        }
        return tasks;
    }

    private void runRuntimeScan(CommandSender sender, boolean quickOnly) {
        this.isDryRunCurrent = true;
        this.currentPhase = "QUICK_MAP";
        this.currentCycleFiles.set(0);
        this.currentCycleCandidates.set(0);
        this.currentCycleDeleted.set(0);
        this.currentCycleSkipped.set(0);
        this.startTimeMs = System.currentTimeMillis();
        this.currentTotalFiles = 0;
        this.currentPass = 0;
        this.nextPassAtMs = 0;
        final long runStartedMs = this.startTimeMs;

        if (tracker != null) {
            tracker.clear();
        }
        activity.start();

        if (webServerManager != null && config.isWebAutoStart() && !webServerManager.isRunning()) {
            webServerManager.start(config.getWebPort());
            // The link opens the live player map: show it only to whoever asked, never copy it to the console log.
            (sender != null ? sender : Bukkit.getConsoleSender())
                    .sendMessage("§aВеб-интерфейс запущен: §e" + webServerManager.getWebUrl());
        }

        if (webServerManager != null && webServerManager.isRunning()) {
            webServerManager.broadcastStatus();
        }

        Bukkit.getAsyncScheduler().runNow(plugin, _ -> {
            int workerCount = Math.max(2, Math.min(4, Runtime.getRuntime().availableProcessors() / 2));
            ExecutorService pool = Executors.newFixedThreadPool(workerCount, r -> {
                Thread t = new Thread(r, "ChunkCleaner-ScanWorker");
                t.setDaemon(true);
                t.setPriority(Math.max(Thread.MIN_PRIORITY, Thread.NORM_PRIORITY - 2));
                return t;
            });

            int totalTasks = 0;
            boolean completed = false;
            try {
                List<RegionTask> tasks = collectRuntimeRegionTasks();
                totalTasks = tasks.size();
                currentTotalFiles = totalTasks;

                // Phase 1: Fast existence pass (reads MCA headers / BLinear section sizes without NBT parsing)
                long quickStartMs = System.currentTimeMillis();
                AtomicLong existingChunksTotal = new AtomicLong(0);
                runParallelScanBatch(pool, tasks, task -> {
                    byte[] states = new byte[1024];
                    long fileStamp = activity.stamp();
                    int found = ChunkFormatHandler.scanChunkExistence(task.file(), states);
                    if (found > 0) {
                        existingChunksTotal.addAndGet(found);
                        readLimiter.acquire(found);
                    }
                    keepLiveStates(task.world().getName(), task.regX(), task.regZ(), states, fileStamp);
                    recordAndQueueWeb(task.world().getName(), task.regX(), task.regZ(), states);
                    currentCycleFiles.incrementAndGet();
                }, true);

                if (webServerManager != null && webServerManager.isRunning()) {
                    webServerManager.flushPendingBatchesNow();
                }

                long quickElapsedSec = Math.max(1, (System.currentTimeMillis() - quickStartMs) / 1000);
                if (!isRunning.get()) {
                    sendFeedback(sender, LanguageUtil.msg(config,
                            "§eСканирование остановлено на этапе быстрой карты (обработано файлов: %d/%d).",
                            "§eScan stopped during quick map phase (processed files: %d/%d).",
                            currentCycleFiles.get(), totalTasks));
                    return;
                }

                sendFeedback(sender, LanguageUtil.msg(config,
                        "§bБыстрая карта готова за %d сек: %d файлов, %d существующих чанков.",
                        "§bQuick map built in %d s: %d files, %d existing chunks.",
                        quickElapsedSec, totalTasks, existingChunksTotal.get()));

                if (quickOnly) {
                    completed = true;
                    return;
                }

                // Phase 2: Deep InhabitedTime check across all regions
                this.currentPhase = "SCAN";
                this.currentCycleFiles.set(0);
                this.currentCycleCandidates.set(0);
                this.startTimeMs = System.currentTimeMillis();

                if (webServerManager != null && webServerManager.isRunning()) {
                    webServerManager.broadcastStatus();
                }

                runParallelScanBatch(pool, tasks, task -> {
                    if (task.file().getName().endsWith(".b_linear")) {
                        syncLoadedBufferedLinearIfNeeded(task.storage(), task.regX(), task.regZ());
                    }
                    byte[] chunkStates = new byte[1024];
                    long fileStamp = activity.stamp();
                    List<Vector> badChunks = ChunkFormatHandler.processAnyRegionFile(task.file(), config, true, chunkStates, readLimiter);
                    if (!badChunks.isEmpty()) {
                        currentCycleCandidates.addAndGet(badChunks.size());
                    }
                    keepLiveStates(task.world().getName(), task.regX(), task.regZ(), chunkStates, fileStamp);
                    recordAndQueueWeb(task.world().getName(), task.regX(), task.regZ(), chunkStates);
                    currentCycleFiles.incrementAndGet();
                }, false);

                if (webServerManager != null && webServerManager.isRunning()) {
                    webServerManager.flushPendingBatchesNow();
                }

                completed = isRunning.get();
                long totalTimeSec = Math.max(1, (System.currentTimeMillis() - startTimeMs) / 1000);
                sendFeedback(sender, LanguageUtil.msg(config,
                        "§aСканирование завершено за %d сек! Найдено кандидатов: %d (обработано файлов: %d).",
                        "§aScan completed in %d s! Found candidates: %d (processed files: %d).",
                        totalTimeSec, currentCycleCandidates.get(), currentCycleFiles.get()));
            } catch (Exception e) {
                plugin.getLogger().log(Level.SEVERE, LanguageUtil.msg(config,
                        "Критическая ошибка при сканировании: " + e.getMessage(),
                        "Critical error during scan: " + e.getMessage()), e);
            } finally {
                pool.shutdownNow();
                activity.stop();
                recordRun(quickOnly || "QUICK_MAP".equals(currentPhase) ? "MAP" : "SCAN", runStartedMs, totalTasks, completed);
                plugin.saveMap();
                currentPhase = "IDLE";
                isRunning.set(false);
                if (webServerManager != null && webServerManager.isRunning()) {
                    webServerManager.flushPendingBatchesNow();
                    webServerManager.broadcastStatus();
                }
            }
        });
    }

    @FunctionalInterface
    private interface TaskWork {
        void run(RegionTask task) throws Exception;
    }

    private void runParallelScanBatch(ExecutorService pool, List<RegionTask> tasks, TaskWork work, boolean isQuickPhase) {
        if (tasks.isEmpty() || !isRunning.get()) return;

        AtomicInteger nextIndex = new AtomicInteger(0);
        AtomicLong lastWebProgress = new AtomicLong(System.currentTimeMillis());
        AtomicLong lastLogProgress = new AtomicLong(System.currentTimeMillis());
        int workerCount = Math.min(4, tasks.size());
        CountDownLatch latch = new CountDownLatch(workerCount);
        long batchStartMs = System.currentTimeMillis();

        for (int w = 0; w < workerCount; w++) {
            pool.execute(() -> {
                try {
                    while (isRunning.get()) {
                        int idx = nextIndex.getAndIncrement();
                        if (idx >= tasks.size()) break;

                        RegionTask task = tasks.get(idx);
                        try {
                            work.run(task);
                        } catch (Exception e) {
                            plugin.getLogger().warning(LanguageUtil.msg(config,
                                    "Ошибка сканирования файла " + task.file().getName() + ": " + e.getMessage(),
                                    "Error scanning file " + task.file().getName() + ": " + e.getMessage()));
                        }

                        long now = System.currentTimeMillis();
                        long prevWeb = lastWebProgress.get();
                        if (now - prevWeb >= 1000L && lastWebProgress.compareAndSet(prevWeb, now)) {
                            long elapsedSec = Math.max(1, (now - batchStartMs) / 1000);
                            double speed = (double) currentCycleFiles.get() / elapsedSec;
                            if (webServerManager != null && webServerManager.isRunning()) {
                                webServerManager.broadcastProgress(currentCycleFiles.get(), 0, 0, speed, 0);
                            }
                        }

                        if (!isQuickPhase && config.isProgressFeedbackEnabled()) {
                            long intervalMs = config.getProgressFeedbackSeconds() * 1000L;
                            long prevLog = lastLogProgress.get();
                            if (now - prevLog >= intervalMs && lastLogProgress.compareAndSet(prevLog, now)) {
                                long elapsedSec = Math.max(1, (now - batchStartMs) / 1000);
                                double speed = (double) currentCycleFiles.get() / elapsedSec;
                                plugin.getLogger().info(LanguageUtil.msg(config,
                                        "Прогресс сканирования: %d/%d файлов | Найдено кандидатов: %d | Скорость: %.1f рег/сек",
                                        "Scan progress: %d/%d files | Candidates: %d | Speed: %.1f reg/sec",
                                        currentCycleFiles.get(), tasks.size(), currentCycleCandidates.get(), speed));
                            }
                        }
                    }
                } finally {
                    latch.countDown();
                }
            });
        }

        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Chunks loaded or unloaded after {@code sinceStamp} (when the region file was read) already got their current
     * state on the map from the chunk event: keep that instead of the older file data. Cleanup results
     * (deleted, would delete, skipped) are kept as they are.
     */
    private void keepLiveStates(String worldName, int regX, int regZ, byte[] chunkStates, long sinceStamp) {
        if (tracker == null || !activity.anyIn(worldName)) return;
        RegionChunkData current = tracker.getRegion(worldName, regX, regZ);
        if (current == null) return;
        for (int i = 0; i < 1024; i++) {
            byte s = chunkStates[i];
            if (s == ChunkState.DELETED || s == ChunkState.WOULD_DELETE || s == ChunkState.SKIPPED) continue;
            if (activity.touchedSince(worldName, (regX << 5) + (i & 31), (regZ << 5) + (i >> 5), sinceStamp)) {
                byte live = current.getState(i);
                if (live == ChunkState.KEPT || live == ChunkState.CANDIDATE) chunkStates[i] = live;
            }
        }
    }

    private void recordAndQueueWeb(String worldName, int regX, int regZ, byte[] chunkStates) {
        RegionChunkData regionData = null;
        if (tracker != null) {
            regionData = tracker.recordRegion(worldName, regX, regZ, chunkStates);
        }
        if (webServerManager != null && webServerManager.isRunning() && regionData != null) {
            webServerManager.queueRegionUpdate(worldName, regX, regZ, regionData);
        }
    }


    /**
     * Runtime cleanup, safe with players online. Per region file:
     * <ol>
     *     <li>read the file (no writes) to find candidates;</li>
     *     <li>re-read every candidate through the server's I/O system and drop those that changed since;</li>
     *     <li>on the chunk's owning region thread, check it is not loaded / loading / queued for I/O and only
     *         then schedule deletion of its terrain, entity and POI data through the server's I/O queue;</li>
     *     <li>for B_Linear, let Lophine compact the file so the space is actually freed.</li>
     * </ol>
     * One unreadable file is logged and skipped; it never stops the run.
     */
    private void resetCycleCounters() {
        this.currentCycleFiles.set(0);
        this.currentCycleCandidates.set(0);
        this.currentCycleDeleted.set(0);
        this.currentCycleSkipped.set(0);
        this.skipInUse.set(0);
        this.skipChanged.set(0);
        this.skipIoBusy.set(0);
        this.skipError.set(0);
        this.startTimeMs = System.currentTimeMillis();
    }

    /**
     * @param preview true: run every check of a real cleanup but only mark the chunks that would be deleted
     *                ({@link ChunkState#WOULD_DELETE}); repeats every {@code preview_repeat_seconds} until stopped.
     */
    private void runRuntimeCleanup(CommandSender sender, boolean preview) {
        this.isDryRunCurrent = false;
        this.currentPhase = preview ? "PREVIEW" : "CLEAN";
        this.currentCycleFiles.set(0);
        this.currentCycleCandidates.set(0);
        this.currentCycleDeleted.set(0);
        this.currentCycleSkipped.set(0);
        this.skipInUse.set(0);
        this.skipChanged.set(0);
        this.skipIoBusy.set(0);
        this.skipError.set(0);
        this.startTimeMs = System.currentTimeMillis();

        if (webServerManager != null && webServerManager.isRunning()) {
            webServerManager.broadcastStatus();
        }

        activity.start();
        Bukkit.getAsyncScheduler().runNow(plugin, _ -> {
            int pass = 0;
            try {
                while (isRunning.get()) {
                    pass++;
                    if (pass > 1) resetCycleCounters();
                    currentPass = pass;
                    nextPassAtMs = 0;
                    activity.newPass();
                    long passStartedMs = System.currentTimeMillis();
                    int total = runCleanupPass(sender, preview, pass);
                    boolean passCompleted = isRunning.get();
                    recordRun(preview ? "PREVIEW" : "CLEAN", passStartedMs, total, passCompleted);
                    if (tracker != null && passCompleted) tracker.markLive();
                    plugin.saveMap();
                    int repeat = config.getPreviewRepeatSeconds();
                    if (!preview || repeat <= 0) break;
                    long until = System.currentTimeMillis() + repeat * 1000L;
                    nextPassAtMs = until;
                    if (webServerManager != null && webServerManager.isRunning()) {
                        webServerManager.broadcastStatus();
                    }
                    while (isRunning.get() && System.currentTimeMillis() < until) {
                        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(200));
                    }
                }
            } catch (Throwable e) {
                plugin.getLogger().log(Level.SEVERE, LanguageUtil.msg(config,
                        "Критическая ошибка при обработке: " + e.getMessage(),
                        "Critical error during processing: " + e.getMessage()), e);
            } finally {
                activity.stop();
                currentPhase = "IDLE";
                nextPassAtMs = 0;
                isRunning.set(false);
                if (webServerManager != null && webServerManager.isRunning()) {
                    webServerManager.flushPendingBatchesNow();
                    webServerManager.broadcastStatus();
                }
            }
        });
    }

    /** Runs one cleanup pass over every region file; returns the number of region files found. */
    private int runCleanupPass(CommandSender sender, boolean preview, int pass) {
            long lastProgressReport = System.currentTimeMillis();
            long lastWebProgress = 0;
            AtomicLong fileErrors = new AtomicLong(0);
            long minInhabited = config.getMinInhabitedTime();
            // in preview, later passes only update the map; the chat/console summary is sent for the first pass
            boolean report = !preview || pass == 1;

            {
                currentTotalFiles = 0;
                List<RegionTask> tasks = collectRuntimeRegionTasks();
                currentTotalFiles = tasks.size();
                for (RegionTask task : tasks) {
                    if (!isRunning.get()) break;
                    try {
                        cleanRegionFile(task, minInhabited, preview);
                    } catch (Throwable e) {
                        long n = fileErrors.incrementAndGet();
                        if (n <= 20) {
                            plugin.getLogger().warning(LanguageUtil.msg(config,
                                    "Файл пропущен " + task.file().getPath() + ": " + e,
                                    "Skipped file " + task.file().getPath() + ": " + e));
                        }
                    }
                    currentCycleFiles.incrementAndGet();

                    long currentDelay = config.getRegionDelayMs();
                    if (currentDelay > 0) {
                        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(currentDelay));
                    }

                    long now = System.currentTimeMillis();
                    long intervalMs = config.getProgressFeedbackSeconds() * 1000L;
                    if (now - lastWebProgress >= 1000L && webServerManager != null && webServerManager.isRunning()) {
                        lastWebProgress = now;
                        double webSpeed = (double) currentCycleFiles.get() / Math.max(1, (now - startTimeMs) / 1000);
                        webServerManager.broadcastProgress(currentCycleFiles.get(), currentCycleDeleted.get(),
                                currentCycleSkipped.get(), webSpeed, 0);
                    }
                    if (now - lastProgressReport >= intervalMs) {
                        lastProgressReport = now;
                        long elapsedSec = Math.max(1, (now - startTimeMs) / 1000);
                        double speed = (double) currentCycleFiles.get() / elapsedSec;
                        if (report && config.isProgressFeedbackEnabled()) {
                            sendFeedback(sender, LanguageUtil.msg(config,
                                    preview ? "§eПрогресс предпросмотра: %d/%d файлов | Будет удалено: %d | Пропущено: %d | Скорость: %.1f рег/сек"
                                            : "§eПрогресс: %d/%d файлов | Удалено: %d | Пропущено: %d | Скорость: %.1f рег/сек",
                                    preview ? "§ePreview progress: %d/%d files | Would delete: %d | Skipped: %d | Speed: %.1f reg/sec"
                                            : "§eProgress: %d/%d files | Deleted: %d | Skipped: %d | Speed: %.1f reg/sec",
                                    currentCycleFiles.get(), tasks.size(), currentCycleDeleted.get(),
                                    currentCycleSkipped.get(), speed));
                        }
                    }
                }

                long totalTimeSec = Math.max(1, (System.currentTimeMillis() - startTimeMs) / 1000);
                if (webServerManager != null && webServerManager.isRunning()) {
                    webServerManager.flushPendingBatchesNow();
                    webServerManager.broadcastProgress(currentCycleFiles.get(), currentCycleDeleted.get(),
                            currentCycleSkipped.get(), (double) currentCycleFiles.get() / totalTimeSec, 0);
                }

                if (!report) {
                    return tasks.size();
                }
                if (preview) {
                    sendFeedback(sender, LanguageUtil.msg(config,
                            "§bПредпросмотр за %d сек: будет удалено чанков: %d (обработано файлов: %d). Ничего не удалено.",
                            "§bPreview in %d s: chunks that would be deleted: %d (processed files: %d). Nothing was deleted.",
                            totalTimeSec, currentCycleDeleted.get(), currentCycleFiles.get()));
                } else {
                    sendFeedback(sender, LanguageUtil.msg(config,
                            "§aОчистка завершена за %d сек! Удалено чанков: %d (обработано файлов: %d).",
                            "§aCleanup completed in %d s! Deleted chunks: %d (processed files: %d).",
                            totalTimeSec, currentCycleDeleted.get(), currentCycleFiles.get()));
                }
                if (currentCycleSkipped.get() > 0) {
                    sendFeedback(sender, LanguageUtil.msg(config,
                            "§eПропущено чанков (загружены, используются или изменились): " + currentCycleSkipped.get() + ".",
                            "§eSkipped chunks (loaded, in use or changed since the scan): " + currentCycleSkipped.get() + "."));
                    sendFeedback(sender, LanguageUtil.msg(config,
                            "§7  загружены/используются: %d, изменились после сканирования: %d, заняты I/O: %d, ошибки чтения: %d",
                            "§7  loaded/in use: %d, changed since scan: %d, I/O busy: %d, read errors: %d",
                            skipInUse.get(), skipChanged.get(), skipIoBusy.get(), skipError.get()));
                }
                if (fileErrors.get() > 0) {
                    sendFeedback(sender, LanguageUtil.msg(config,
                            "§cНе удалось обработать файлов: " + fileErrors.get() + " (подробности в консоли).",
                            "§cFiles that could not be processed: " + fileErrors.get() + " (details in the console)."));
                }
                return tasks.size();
            }
    }

    private void cleanRegionFile(RegionTask task, long minInhabited, boolean preview) throws Exception {
        File file = task.file();
        boolean bLinear = file.getName().endsWith(".b_linear");
        if (bLinear) {
            syncLoadedBufferedLinearIfNeeded(task.storage(), task.regX(), task.regZ());
        }

        byte[] chunkStates = new byte[1024];
        long fileStamp = activity.stamp();
        ChunkFormatHandler.ScanResult scan = ChunkFormatHandler.scanRegionFile(file, minInhabited, chunkStates, readLimiter);
        List<Vector> candidates = scan.candidates();
        currentCycleCandidates.addAndGet(candidates.size());
        if (candidates.isEmpty() || task.serverLevel() == null) {
            keepLiveStates(task.world().getName(), task.regX(), task.regZ(), chunkStates, fileStamp);
            recordAndQueueWeb(task.world().getName(), task.regX(), task.regZ(), chunkStates);
            return;
        }

        ServerLevel level = task.serverLevel();
        World world = task.world();

        // 1. re-check every candidate against the server's current data
        List<long[]> confirmed = new ArrayList<>();
        for (int start = 0; start < candidates.size() && isRunning.get(); start += REVALIDATE_WINDOW) {
            List<Vector> window = candidates.subList(start, Math.min(candidates.size(), start + REVALIDATE_WINDOW));
            serverLimiter.acquire(window.size());
            // any load/unload after this stamp means the re-read below may already be out of date
            long readStamp = activity.stamp();
            List<CompletableFuture<Long>> futures = new ArrayList<>(window.size());
            for (Vector v : window) {
                futures.add(readCurrentInhabitedTime(level,
                        (task.regX() << 5) + v.getBlockX(), (task.regZ() << 5) + v.getBlockZ()));
            }
            for (int i = 0; i < window.size(); i++) {
                Vector v = window.get(i);
                int localIndex = (v.getBlockZ() << 5) | v.getBlockX();
                Long current;
                try {
                    current = futures.get(i).get(60, TimeUnit.SECONDS);
                } catch (Exception e) {
                    chunkStates[localIndex] = ChunkState.SKIPPED;
                    currentCycleSkipped.incrementAndGet();
                    skipError.incrementAndGet();
                    continue;
                }
                if (current == null) {
                    chunkStates[localIndex] = ChunkState.EMPTY; // already gone
                } else if (current <= minInhabited) {
                    confirmed.add(new long[]{(task.regX() << 5) + v.getBlockX(), (task.regZ() << 5) + v.getBlockZ(), localIndex, readStamp});
                } else {
                    chunkStates[localIndex] = ChunkState.KEPT; // visited since the scan
                    currentCycleSkipped.incrementAndGet();
                    skipChanged.incrementAndGet();
                }
            }
        }
        if (!isRunning.get() || confirmed.isEmpty()) {
            keepLiveStates(world.getName(), task.regX(), task.regZ(), chunkStates, fileStamp);
            recordAndQueueWeb(world.getName(), task.regX(), task.regZ(), chunkStates);
            return;
        }

        // our own re-reads may still sit in the I/O queue for a moment: let them finish first
        waitForIo(level, confirmed, 10_000L);

        // 2. delete on each chunk's owning region thread
        List<long[]> deleted = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch latch = new CountDownLatch(confirmed.size());
        for (long[] c : confirmed) {
            serverLimiter.acquire(1);
            int x = (int) c[0];
            int z = (int) c[1];
            int localIndex = (int) c[2];
            long readStamp = c[3];
            Bukkit.getRegionScheduler().execute(plugin, world, x, z, () -> {
                try {
                    Safety safety = isRunning.get() ? checkChunkSafeToDelete(world, level, x, z) : Safety.IN_USE;
                    // Last check, on the chunk's own thread right before deleting: if the chunk was loaded or
                    // unloaded since its data was re-read, that data may be stale (a player may have been there
                    // and left). Skip it; the next pass looks at it again with fresh data.
                    boolean changed = safety == Safety.SAFE && activity.touchedSince(world.getName(), x, z, readStamp);
                    if (changed) {
                        chunkStates[localIndex] = ChunkState.SKIPPED;
                        currentCycleSkipped.incrementAndGet();
                        skipChanged.incrementAndGet();
                    } else if (safety == Safety.SAFE) {
                        if (preview) {
                            chunkStates[localIndex] = ChunkState.WOULD_DELETE;
                        } else {
                            scheduleDeleteAllData(level, x, z);
                            chunkStates[localIndex] = ChunkState.DELETED;
                        }
                        deleted.add(c);
                    } else {
                        chunkStates[localIndex] = ChunkState.SKIPPED;
                        currentCycleSkipped.incrementAndGet();
                        (safety == Safety.IO_BUSY ? skipIoBusy : safety == Safety.ERROR ? skipError : skipInUse).incrementAndGet();
                    }
                } catch (Throwable t) {
                    chunkStates[localIndex] = ChunkState.SKIPPED;
                    currentCycleSkipped.incrementAndGet();
                    skipError.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }
        if (!latch.await(5, TimeUnit.MINUTES)) {
            plugin.getLogger().warning("Timed out waiting for region threads while cleaning " + file.getName());
        }
        currentCycleDeleted.addAndGet(deleted.size());
        keepLiveStates(world.getName(), task.regX(), task.regZ(), chunkStates, fileStamp);
        recordAndQueueWeb(world.getName(), task.regX(), task.regZ(), chunkStates);

        // 3. B_Linear: make Lophine compact the master file so the freed space is returned to the disk
        if (!preview && bLinear && !deleted.isEmpty() && isRunning.get()) {
            compactBufferedLinear(task, deleted);
        }
    }

    /**
     * Lophine appends changed buckets to the end of a .b_linear file (WAL) and only compacts it on a later sync
     * once enough garbage has piled up. After our deletions are written and synced, we re-delete one chunk that
     * is already gone (a no-op for its data) so the next sync sees the garbage and rewrites the file compactly.
     */
    private void compactBufferedLinear(RegionTask task, List<long[]> deleted) throws Exception {
        ServerLevel level = task.serverLevel();
        waitForIo(level, deleted, 30_000L);
        syncLoadedBufferedLinearIfNeeded(task.storage(), task.regX(), task.regZ());

        long[] probe = deleted.get(0);
        int x = (int) probe[0];
        int z = (int) probe[1];
        if (readCurrentInhabitedTime(level, x, z).get(60, TimeUnit.SECONDS) != null) {
            return; // regenerated in the meantime: leave it alone
        }
        CompletableFuture<Boolean> touched = new CompletableFuture<>();
        Bukkit.getRegionScheduler().execute(plugin, task.world(), x, z, () -> {
            try {
                if (isChunkSafeToDelete(task.world(), level, x, z)) {
                    MoonriseRegionFileIO.scheduleSave(level, x, z, null,
                            MoonriseRegionFileIO.RegionFileType.CHUNK_DATA, Priority.NORMAL);
                    touched.complete(true);
                } else {
                    touched.complete(false);
                }
            } catch (Throwable t) {
                touched.complete(false);
            }
        });
        if (touched.get(5, TimeUnit.MINUTES)) {
            waitForIo(level, List.of(probe), 30_000L);
            syncLoadedBufferedLinearIfNeeded(task.storage(), task.regX(), task.regZ());
        }
    }

    // --------------------------------------------------------------------------------------------
    // STARTUP mode: offline rewrite before worlds load
    // --------------------------------------------------------------------------------------------

    public void runTaskSyncForOnLoad() {
        long start = System.currentTimeMillis();
        long totalDeleted = 0;
        int regionsProcessed = 0;
        int fileErrors = 0;
        long minInhabited = config.getMinInhabitedTime();
        boolean preview = config.isPreview();

        plugin.getLogger().info(preview
                ? LanguageUtil.msg(config,
                    "Предпросмотр очистки при запуске (deletion: preview): файлы не изменяются...",
                    "Startup cleanup preview (deletion: preview): no files are changed...")
                : LanguageUtil.msg(config,
                    "Запуск синхронной очистки файлов регионов...",
                    "Starting synchronous region file cleanup..."));

        List<File> regionDirs = discoverStartupRegionDirectories();
        for (File regionDir : regionDirs) {
            plugin.getLogger().info(LanguageUtil.msg(config,
                    "Папка регионов: " + regionDir.getPath(),
                    "Region folder: " + regionDir.getPath()));
        }

        for (File regionDir : regionDirs) {
            File dimensionDir = regionDir.getParentFile();
            File entitiesDir = new File(dimensionDir, "entities");
            File poiDir = new File(dimensionDir, "poi");
            ChunkFormatHandler.cleanStaleTempFiles(regionDir);
            ChunkFormatHandler.cleanStaleTempFiles(entitiesDir);
            ChunkFormatHandler.cleanStaleTempFiles(poiDir);

            File[] files = regionDir.listFiles((_, name) -> REGION_PATTERN.matcher(name).matches());
            if (files == null) continue;
            Arrays.sort(files);

            for (File file : files) {
                try {
                    ChunkFormatHandler.ScanResult scan = ChunkFormatHandler.scanRegionFile(file, minInhabited, null);
                    regionsProcessed++;
                    if (scan.indices().isEmpty()) continue;
                    if (!scan.intact()) {
                        fileErrors++;
                        plugin.getLogger().warning(LanguageUtil.msg(config,
                                "Файл частично не читается, оставлен без изменений: " + file.getPath(),
                                "File is partly unreadable, left untouched: " + file.getPath()));
                        continue;
                    }
                    if (preview) {
                        totalDeleted += scan.indices().cardinality();
                        continue;
                    }
                    // entities and POI first: if one of them fails, the terrain stays and nothing is orphaned
                    ChunkFormatHandler.deleteChunks(new File(entitiesDir, file.getName()), scan.indices());
                    ChunkFormatHandler.deleteChunks(new File(poiDir, file.getName()), scan.indices());
                    totalDeleted += ChunkFormatHandler.deleteChunks(file, scan.indices());
                } catch (Exception e) {
                    fileErrors++;
                    plugin.getLogger().warning(LanguageUtil.msg(config,
                            "Ошибка обработки файла " + file.getPath() + ": " + e.getMessage(),
                            "Error processing file " + file.getPath() + ": " + e.getMessage()));
                }
            }
        }

        long elapsedMs = System.currentTimeMillis() - start;
        plugin.getLogger().info(preview
                ? LanguageUtil.msg(config,
                    "Предпросмотр при запуске за %d мс: файлов %d, будет удалено чанков %d, ошибок %d. Ничего не удалено; для удаления: deletion: delete.",
                    "Startup preview in %d ms: %d files, chunks that would be deleted %d, errors %d. Nothing was deleted; to delete set deletion: delete.",
                    elapsedMs, regionsProcessed, totalDeleted, fileErrors)
                : LanguageUtil.msg(config,
                    "Очистка при запуске завершена за %d мс: обработано файлов %d, удалено чанков %d, ошибок %d.",
                    "Startup cleanup completed in %d ms: processed %d files, deleted %d chunks, errors %d.",
                    elapsedMs, regionsProcessed, totalDeleted, fileErrors));
    }

    /**
     * Region folders of the server's own world only: {@code <world container>/<level-name>} (which holds every
     * dimension on 26.x) plus folders listed in {@code startup_extra_world_folders}. Copies, backups and other
     * folders under the server directory are never touched.
     */
    public List<File> discoverStartupRegionDirectories() {
        Set<File> result = new LinkedHashSet<>();
        File container = plugin.getServer().getWorldContainer();
        List<File> roots = new ArrayList<>();
        roots.add(new File(container, getLevelName()));
        for (String extra : config.getStartupExtraWorldFolders()) {
            File f = new File(extra);
            roots.add(f.isAbsolute() ? f : new File(container, extra));
        }
        for (File root : roots) {
            if (!root.isDirectory()) {
                plugin.getLogger().warning("World folder not found: " + root.getPath());
                continue;
            }
            collectRegionDirectories(root, result, 0);
        }
        return new ArrayList<>(result);
    }

    private static void collectRegionDirectories(File dir, Set<File> result, int depth) {
        if (depth > 6 || !dir.isDirectory() || Files.isSymbolicLink(dir.toPath())) return;
        if (dir.getName().equals("region")) {
            if (hasRegionFiles(dir)) {
                try {
                    result.add(dir.getCanonicalFile());
                } catch (IOException e) {
                    result.add(dir);
                }
            }
            return;
        }
        File[] children = dir.listFiles(File::isDirectory);
        if (children == null) return;
        Arrays.sort(children);
        for (File child : children) {
            collectRegionDirectories(child, result, depth + 1);
        }
    }

    private String getLevelName() {
        try {
            if (((CraftServer) plugin.getServer()).getServer() instanceof DedicatedServer dedicated) {
                return dedicated.getProperties().levelName;
            }
        } catch (Throwable ignored) {
        }
        Properties props = new Properties();
        try (var in = Files.newInputStream(Path.of("server.properties"))) {
            props.load(in);
        } catch (IOException ignored) {
        }
        return props.getProperty("level-name", "world");
    }

    public static List<File> getRegionDirectoriesForWorld(File worldFolder, RegionFileStorage storage) {
        Path exactFolder = getRegionFolderFromStorage(storage);
        if (exactFolder != null) {
            File f = exactFolder.toFile();
            if (f.exists() && f.isDirectory()) {
                return List.of(f);
            }
        }

        if (worldFolder == null || !worldFolder.exists() || !worldFolder.isDirectory()) {
            return List.of();
        }

        List<File> candidates = new ArrayList<>(3);
        File overworld = new File(worldFolder, "region");
        if (hasRegionFiles(overworld)) candidates.add(overworld);
        File nether = new File(worldFolder, "DIM-1/region");
        if (hasRegionFiles(nether)) candidates.add(nether);
        File end = new File(worldFolder, "DIM1/region");
        if (hasRegionFiles(end)) candidates.add(end);
        return candidates;
    }

    private static boolean hasRegionFiles(File dir) {
        if (!dir.exists() || !dir.isDirectory()) return false;
        String[] files = dir.list((_, name) ->
                (name.endsWith(".b_linear") || name.endsWith(".mca")) && !name.endsWith(".tmp")
        );
        return files != null && files.length > 0;
    }

    public void stopAllTasks() {
        isRunning.set(false);
        if (webServerManager != null && webServerManager.isRunning()) {
            webServerManager.broadcastStatus();
        }
    }
}
