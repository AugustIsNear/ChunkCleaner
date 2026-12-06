package com.August.chunkcleaner.core;

import com.August.chunkcleaner.ChunkCleanerPlugin;
import com.August.chunkcleaner.config.Config;
import com.August.chunkcleaner.util.LanguageUtil;
import com.August.chunkcleaner.web.ChunkMapTracker;
import com.August.chunkcleaner.web.ChunkState;
import com.August.chunkcleaner.web.RegionChunkData;
import com.August.chunkcleaner.web.WebServerManager;
import ca.spottedleaf.concurrentutil.util.Priority;
import ca.spottedleaf.moonrise.patches.chunk_system.io.MoonriseRegionFileIO;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.world.level.ChunkPos;
import net.minecraft.world.level.chunk.storage.RegionFileStorage;
import org.bukkit.Bukkit;
import org.bukkit.World;
import org.bukkit.command.CommandSender;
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
    private volatile long startTimeMs = 0;
    private volatile boolean isDryRunCurrent = false;
    private volatile String currentPhase = "IDLE";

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

    private static boolean isChunkSafeToDelete(World world, ServerLevel serverLevel, int chunkX, int chunkZ) {
        if (world == null || world.isChunkLoaded(chunkX, chunkZ)) {
            return false;
        }
        if (serverLevel != null) {
            try {
                if (serverLevel.getChunkSource().chunkMap.getUpdatingChunkIfPresent(ChunkPos.pack(chunkX, chunkZ)) != null) {
                    return false;
                }
                if (MoonriseRegionFileIO.getPriority(serverLevel, chunkX, chunkZ, MoonriseRegionFileIO.RegionFileType.CHUNK_DATA)
                        != Priority.COMPLETING) {
                    return false;
                }
            } catch (Throwable ignored) {}
        }
        return true;
    }

    public ChunkProcessor(ChunkCleanerPlugin plugin, Config config, ChunkMapTracker tracker) {
        this.plugin = plugin;
        this.config = config;
        this.tracker = tracker;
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

    public void startProcessing(CommandSender sender) {
        if ("STARTUP".equalsIgnoreCase(config.getMode())) {
            sendFeedback(sender, LanguageUtil.msg(config,
                    "§eРежим STARTUP активен. Очистка файлов произойдет автоматически при перезапуске сервера.",
                    "§eSTARTUP mode is active. Region files will be cleaned automatically during next server reboot."));
            return;
        }

        if (isRunning.compareAndSet(false, true)) {
            sendFeedback(sender, LanguageUtil.msg(config,
                    "§aЗапуск фоновой очистки чанков...",
                    "§aStarting background chunk cleanup..."));
            runRuntimeCleanup(sender);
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
                : (isDryRunCurrent
                ? LanguageUtil.msg(config, "Сканирование", "Scan")
                : LanguageUtil.msg(config, "Runtime Очистка", "Runtime Cleanup"));

        if (isDryRunCurrent) {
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

        if (tracker != null) {
            tracker.clear();
        }

        if (webServerManager != null && config.isWebAutoStart() && !webServerManager.isRunning()) {
            webServerManager.start(config.getWebPort());
            sendFeedback(sender, "§aВеб-интерфейс запущен: §e" + webServerManager.getWebUrl());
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

            try {
                List<RegionTask> tasks = collectRuntimeRegionTasks();
                int totalTasks = tasks.size();

                // Phase 1: Fast existence pass (reads MCA headers / BLinear section sizes without NBT parsing)
                long quickStartMs = System.currentTimeMillis();
                AtomicLong existingChunksTotal = new AtomicLong(0);
                runParallelScanBatch(pool, tasks, task -> {
                    byte[] states = new byte[1024];
                    int found = ChunkFormatHandler.scanChunkExistence(task.file(), states);
                    if (found > 0) {
                        existingChunksTotal.addAndGet(found);
                    }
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
                    List<Vector> badChunks = ChunkFormatHandler.processAnyRegionFile(task.file(), config, true, chunkStates);
                    if (!badChunks.isEmpty()) {
                        currentCycleCandidates.addAndGet(badChunks.size());
                    }
                    recordAndQueueWeb(task.world().getName(), task.regX(), task.regZ(), chunkStates);
                    currentCycleFiles.incrementAndGet();
                }, false);

                if (webServerManager != null && webServerManager.isRunning()) {
                    webServerManager.flushPendingBatchesNow();
                }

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

    private void recordAndQueueWeb(String worldName, int regX, int regZ, byte[] chunkStates) {
        RegionChunkData regionData = null;
        if (tracker != null) {
            regionData = tracker.recordRegion(worldName, regX, regZ, chunkStates);
        }
        if (webServerManager != null && webServerManager.isRunning() && regionData != null) {
            webServerManager.queueRegionUpdate(worldName, regX, regZ, regionData);
        }
    }

    private void runRuntimeCleanup(CommandSender sender) {
        this.isDryRunCurrent = false;
        this.currentPhase = "CLEAN";
        this.currentCycleFiles.set(0);
        this.currentCycleCandidates.set(0);
        this.currentCycleDeleted.set(0);
        this.currentCycleSkipped.set(0);
        this.startTimeMs = System.currentTimeMillis();

        if (webServerManager != null && webServerManager.isRunning()) {
            webServerManager.broadcastStatus();
        }

        Bukkit.getAsyncScheduler().runNow(plugin, _ -> {
            long lastProgressReport = System.currentTimeMillis();
            AtomicLong chunkErrorsCount = new AtomicLong(0);

            try {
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
                                if (!isRunning.get()) break;

                                File file = path.toFile();
                                Matcher matcher = REGION_PATTERN.matcher(file.getName());
                                if (!matcher.matches()) continue;

                                int regX = Integer.parseInt(matcher.group(1));
                                int regZ = Integer.parseInt(matcher.group(2));

                                // Flush buffered .swp data to master .b_linear before inspecting InhabitedTime
                                if (file.getName().endsWith(".b_linear")) {
                                    syncLoadedBufferedLinearIfNeeded(regionStorage, regX, regZ);
                                }

                                byte[] chunkStates = new byte[1024];
                                List<Vector> badChunks = ChunkFormatHandler.processAnyRegionFile(file, config, true, chunkStates);

                                for (Vector chunk : badChunks) {
                                    if (!isRunning.get()) break;
                                    int worldChunkX = (regX << 5) + chunk.getBlockX();
                                    int worldChunkZ = (regZ << 5) + chunk.getBlockZ();
                                    int localIndex = (chunk.getBlockZ() << 5) | chunk.getBlockX();

                                    if (isChunkSafeToDelete(world, serverLevel, worldChunkX, worldChunkZ)) {
                                        ChunkPos pos = new ChunkPos(worldChunkX, worldChunkZ);
                                        if (regionStorage != null) {
                                            try {
                                                regionStorage.write(pos, null);
                                                currentCycleDeleted.incrementAndGet();
                                                chunkStates[localIndex] = ChunkState.DELETED;
                                            } catch (Exception e) {
                                                long errCount = chunkErrorsCount.incrementAndGet();
                                                if (errCount <= 5) {
                                                    plugin.getLogger().warning(LanguageUtil.msg(config,
                                                            "Ошибка очистки чанка " + pos + ": " + e.getMessage(),
                                                            "Error cleaning chunk " + pos + ": " + e.getMessage()));
                                                }
                                            }
                                        }
                                    } else {
                                        currentCycleSkipped.incrementAndGet();
                                        chunkStates[localIndex] = ChunkState.KEPT;
                                    }
                                }

                                recordAndQueueWeb(world.getName(), regX, regZ, chunkStates);
                                currentCycleFiles.incrementAndGet();

                                long currentDelay = config.getRegionDelayMs();
                                if (currentDelay > 0) {
                                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(currentDelay));
                                }

                                long now = System.currentTimeMillis();
                                long intervalMs = config.getProgressFeedbackSeconds() * 1000L;
                                if (now - lastProgressReport >= intervalMs) {
                                    lastProgressReport = now;
                                    long elapsedSec = Math.max(1, (now - startTimeMs) / 1000);
                                    double speed = (double) currentCycleFiles.get() / elapsedSec;

                                    if (webServerManager != null && webServerManager.isRunning()) {
                                        webServerManager.broadcastProgress(
                                                currentCycleFiles.get(),
                                                currentCycleDeleted.get(),
                                                currentCycleSkipped.get(),
                                                speed,
                                                0
                                        );
                                    }

                                    if (config.isProgressFeedbackEnabled()) {
                                        String msg = LanguageUtil.msg(config,
                                                "§eПрогресс: %d файлов | Удалено: %d | Пропущено: %d | Скорость: %.1f рег/сек",
                                                "§eProgress: %d files | Deleted: %d | Skipped: %d | Speed: %.1f reg/sec",
                                                currentCycleFiles.get(), currentCycleDeleted.get(), currentCycleSkipped.get(), speed);
                                        sendFeedback(sender, msg);
                                    }
                                }
                            }
                        } catch (IOException e) {
                            plugin.getLogger().warning(LanguageUtil.msg(config,
                                    "Ошибка чтения папки регионов " + regionDir.getPath() + ": " + e.getMessage(),
                                    "Error reading region folder " + regionDir.getPath() + ": " + e.getMessage()));
                        }
                    }

                    if (regionStorage != null) {
                        try {
                            regionStorage.flush();
                        } catch (Exception ignored) {}
                    }
                }

                if (webServerManager != null && webServerManager.isRunning()) {
                    webServerManager.flushPendingBatchesNow();
                }

                long totalTimeSec = Math.max(1, (System.currentTimeMillis() - startTimeMs) / 1000);
                String finishMsg = LanguageUtil.msg(config,
                        "§aОчистка успешно завершена за %d сек! Удалено чанков: %d (обработано файлов: %d).",
                        "§aCleanup successfully completed in %d s! Deleted chunks: %d (processed files: %d).",
                        totalTimeSec, currentCycleDeleted.get(), currentCycleFiles.get());
                sendFeedback(sender, finishMsg);

                if (currentCycleSkipped.get() > 0) {
                    sendFeedback(sender, LanguageUtil.msg(config,
                            "§eПропущено активных/загруженных чанков: " + currentCycleSkipped.get() + ".",
                            "§eSkipped active/loaded chunks: " + currentCycleSkipped.get() + "."));
                }
                if (chunkErrorsCount.get() > 5) {
                    plugin.getLogger().warning(LanguageUtil.msg(config,
                            "Всего ошибок при очистке чанков: " + chunkErrorsCount.get(),
                            "Total errors while cleaning chunks: " + chunkErrorsCount.get()));
                }
            } catch (Exception e) {
                plugin.getLogger().log(Level.SEVERE, LanguageUtil.msg(config,
                        "Критическая ошибка при обработке: " + e.getMessage(),
                        "Critical error during processing: " + e.getMessage()), e);
            } finally {
                currentPhase = "IDLE";
                isRunning.set(false);
                if (webServerManager != null && webServerManager.isRunning()) {
                    webServerManager.flushPendingBatchesNow();
                    webServerManager.broadcastStatus();
                }
            }
        });
    }

    public void runTaskSyncForOnLoad() {
        long start = System.currentTimeMillis();
        long totalDeleted = 0;
        int regionsProcessed = 0;

        plugin.getLogger().info(LanguageUtil.msg(config,
                "Запуск синхронной очистки файлов регионов...",
                "Starting synchronous region file cleanup..."));

        List<File> allRegionDirs = discoverAllRegionDirectories();

        plugin.getLogger().info(LanguageUtil.msg(config,
                "Обнаружено директорий с регионами: %d",
                "Found region directories: %d", allRegionDirs.size()));

        for (File regionDir : allRegionDirs) {
            if (!regionDir.exists() || !regionDir.isDirectory()) continue;

            ChunkFormatHandler.cleanStaleTempFiles(regionDir);

            try (DirectoryStream<Path> stream = Files.newDirectoryStream(regionDir.toPath(),
                    path -> {
                        String name = path.getFileName().toString();
                        return (name.endsWith(".b_linear") || name.endsWith(".mca")) && !name.endsWith(".tmp");
                    })) {

                for (Path p : stream) {
                    File file = p.toFile();
                    try {
                        List<Vector> deleted = ChunkFormatHandler.processAnyRegionFile(file, config, false);
                        totalDeleted += deleted.size();
                        regionsProcessed++;
                    } catch (Exception e) {
                        plugin.getLogger().warning(LanguageUtil.msg(config,
                                "Ошибка обработки файла " + file.getName() + ": " + e.getMessage(),
                                "Error processing file " + file.getName() + ": " + e.getMessage()));
                    }
                }
            } catch (IOException e) {
                plugin.getLogger().warning(LanguageUtil.msg(config,
                        "Ошибка обхода директории " + regionDir.getPath() + ": " + e.getMessage(),
                        "Error traversing directory " + regionDir.getPath() + ": " + e.getMessage()));
            }
        }

        long elapsedMs = System.currentTimeMillis() - start;
        plugin.getLogger().info(LanguageUtil.msg(config,
                "Очистка при запуске завершена за %d мс: обработано файлов %d, удалено чанков %d.",
                "Startup cleanup completed in %d ms: processed %d files, deleted %d chunks.",
                elapsedMs, regionsProcessed, totalDeleted));
    }

    public List<File> discoverAllRegionDirectories() {
        Set<File> regionDirs = new LinkedHashSet<>();

        try {
            for (World world : Bukkit.getWorlds()) {
                if (world != null) {
                    collectRegionDirectoriesRecursively(world.getWorldFolder(), regionDirs, 0, 5);
                }
            }
        } catch (Throwable ignored) {}

        List<File> candidateRoots = new ArrayList<>();

        try {
            File worldContainer = plugin.getServer().getWorldContainer();
            candidateRoots.add(worldContainer);
        } catch (Throwable ignored) {}

        candidateRoots.add(new File("."));

        File defaultWorld = new File("world");
        if (defaultWorld.exists() && defaultWorld.isDirectory()) {
            candidateRoots.add(defaultWorld);
        }

        try {
            File dataFolder = plugin.getDataFolder();
            if (dataFolder.getParentFile() != null && dataFolder.getParentFile().getParentFile() != null) {
                candidateRoots.add(dataFolder.getParentFile().getParentFile());
            }
        } catch (Throwable ignored) {}

        Set<String> scannedRoots = new HashSet<>();
        for (File root : candidateRoots) {
            if (root == null || !root.exists() || !root.isDirectory()) continue;
            try {
                String canonical = root.getCanonicalPath();
                if (!scannedRoots.add(canonical)) continue;
            } catch (IOException e) {
                continue;
            }

            collectRegionDirectoriesRecursively(root, regionDirs, 0, 5);
        }

        return new ArrayList<>(regionDirs);
    }

    private void collectRegionDirectoriesRecursively(File dir, Set<File> result, int currentDepth, int maxDepth) {
        if (dir == null || !dir.exists() || !dir.isDirectory() || currentDepth > maxDepth) return;

        String name = dir.getName();

        if (name.equalsIgnoreCase("region")) {
            if (hasRegionFiles(dir)) {
                try {
                    result.add(dir.getCanonicalFile());
                } catch (IOException e) {
                    result.add(dir);
                }
            }
            return;
        }

        String lowerName = name.toLowerCase(Locale.ROOT);
        if (lowerName.equals("plugins") || lowerName.equals("logs") || lowerName.equals("crash-reports")
                || lowerName.equals("libraries") || lowerName.equals("bundler") || lowerName.equals("cache")
                || lowerName.equals(".gradle") || lowerName.equals(".idea") || lowerName.equals("versions")
                || lowerName.equals("config") || lowerName.equals(".git") || lowerName.equals("temp")
                || lowerName.equals("work") || lowerName.equals("backup") || lowerName.equals("backups")
                || lowerName.equals("old") || lowerName.equals("archive") || lowerName.equals("luminol_config")
                || lowerName.equals("lophine_config")) {
            return;
        }

        File immediateRegion = new File(dir, "region");
        if (immediateRegion.exists() && immediateRegion.isDirectory() && hasRegionFiles(immediateRegion)) {
            try {
                result.add(immediateRegion.getCanonicalFile());
            } catch (IOException e) {
                result.add(immediateRegion);
            }
        }

        if (currentDepth < maxDepth) {
            File[] children = dir.listFiles(File::isDirectory);
            if (children != null) {
                for (File child : children) {
                    if (!child.getName().equalsIgnoreCase("region")) {
                        collectRegionDirectoriesRecursively(child, result, currentDepth + 1, maxDepth);
                    }
                }
            }
        }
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
