package com.August.chunkcleaner;

import com.August.chunkcleaner.command.Command;
import com.August.chunkcleaner.config.Config;
import com.August.chunkcleaner.core.ChunkActivityListener;
import com.August.chunkcleaner.core.ChunkProcessor;
import com.August.chunkcleaner.util.LanguageUtil;
import com.August.chunkcleaner.web.ChunkMapTracker;
import com.August.chunkcleaner.web.MapStore;
import com.August.chunkcleaner.web.WebServerManager;
import org.bukkit.command.PluginCommand;
import org.bukkit.plugin.java.JavaPlugin;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

public class ChunkCleanerPlugin extends JavaPlugin {

    private static final String MAP_FILE = "map.dat";
    private static final long MAP_SAVE_MINUTES = 5;

    private Config filterConfig;
    private ChunkMapTracker tracker;
    private ChunkProcessor processor;
    private WebServerManager webServerManager;

    @Override
    public void onLoad() {
        saveDefaultConfig();
        this.filterConfig = new Config(this);
        this.tracker = new ChunkMapTracker();
        this.processor = new ChunkProcessor(this, filterConfig, tracker);
        this.webServerManager = new WebServerManager(this, filterConfig, tracker);
        this.webServerManager.setProcessor(this.processor);
        this.processor.setWebServerManager(this.webServerManager);

        if ("STARTUP".equalsIgnoreCase(filterConfig.getMode())) {
            this.processor.runTaskSyncForOnLoad();
            if (!filterConfig.isPreview()) {
                // the region files just changed: a map saved before this cleanup would show deleted chunks
                deleteSavedMap();
            }
        }
    }

    @Override
    public void onEnable() {
        if (this.processor == null) {
            saveDefaultConfig();
            this.filterConfig = new Config(this);
            this.tracker = new ChunkMapTracker();
            this.processor = new ChunkProcessor(this, filterConfig, tracker);
            this.webServerManager = new WebServerManager(this, filterConfig, tracker);
            this.webServerManager.setProcessor(this.processor);
            this.processor.setWebServerManager(this.webServerManager);
        }

        loadSavedMap();

        // keep the map current between scans and let the cleanup skip chunks used after they were checked
        getServer().getPluginManager().registerEvents(
                new ChunkActivityListener(processor, tracker, webServerManager, filterConfig), this);
        // live updates change the map without a scan: save them every few minutes (runs save on their own)
        getServer().getAsyncScheduler().runAtFixedRate(this, _ -> {
            if (processor != null && !processor.isRunning() && tracker != null && tracker.takeDirty()) {
                saveMap();
            }
        }, MAP_SAVE_MINUTES, MAP_SAVE_MINUTES, TimeUnit.MINUTES);

        Command commandHandler = new Command(this, processor, filterConfig, webServerManager);
        PluginCommand cmd = getCommand("chunkcleaner");
        if (cmd != null) {
            cmd.setExecutor(commandHandler);
            cmd.setTabCompleter(commandHandler);
        }
    }

    @Override
    public void onDisable() {
        if (this.webServerManager != null) {
            this.webServerManager.stop();
        }
        if (this.processor != null) {
            this.processor.stopAllTasks();
        }
        saveMap();
    }

    private Path mapFile() {
        return getDataFolder().toPath().resolve(MAP_FILE);
    }

    private void loadSavedMap() {
        if (!filterConfig.isPersistMap() || tracker == null) return;
        try {
            long t0 = System.currentTimeMillis();
            long savedAt = MapStore.load(tracker, mapFile());
            if (savedAt > 0) {
                getLogger().info(LanguageUtil.msg(filterConfig,
                        "Карта восстановлена: %d регионов (сохранена %s, %d мс).",
                        "Map restored: %d regions (saved %s, %d ms).",
                        tracker.getTotalRegionsCount(), Instant.ofEpochMilli(savedAt),
                        System.currentTimeMillis() - t0));
            }
        } catch (IOException e) {
            getLogger().warning(LanguageUtil.msg(filterConfig,
                    "Не удалось прочитать сохранённую карту " + MAP_FILE + ": " + e.getMessage() + ". Карта пуста до следующего сканирования.",
                    "Could not read the saved map " + MAP_FILE + ": " + e.getMessage() + ". The map is empty until the next scan."));
        }
    }

    /** Writes the web map to disk. Safe to call from any thread; does nothing when persistence is off. */
    public void saveMap() {
        if (filterConfig == null || !filterConfig.isPersistMap() || tracker == null) return;
        tracker.takeDirty(); // this save includes every live update made so far
        try {
            MapStore.save(tracker, mapFile(), System.currentTimeMillis());
        } catch (IOException e) {
            getLogger().warning(LanguageUtil.msg(filterConfig,
                    "Не удалось сохранить карту: " + e.getMessage(),
                    "Could not save the map: " + e.getMessage()));
        }
    }

    public void deleteSavedMap() {
        try {
            Files.deleteIfExists(mapFile());
        } catch (IOException e) {
            getLogger().warning("Could not delete " + MAP_FILE + ": " + e.getMessage());
        }
    }
}

