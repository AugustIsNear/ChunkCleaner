package com.August.chunkcleaner.web;

import com.August.chunkcleaner.ChunkCleanerPlugin;
import com.August.chunkcleaner.config.Config;
import com.August.chunkcleaner.core.ChunkProcessor;
import com.sun.net.httpserver.HttpExchange;
import org.bukkit.Bukkit;
import org.bukkit.World;
import com.sun.net.httpserver.HttpServer;

import java.io.*;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.zip.GZIPOutputStream;

public class WebServerManager {

    private static final int SSE_BATCH_INTERVAL_MS = 100;
    private static final int SSE_MAX_ITEMS_PER_FRAME = 256;
    private static final int API_MAX_BATCH_REQUEST = 512;

    private final ChunkCleanerPlugin plugin;
    private final Config config;
    private final ChunkMapTracker tracker;
    private ChunkProcessor processor;

    private HttpServer server;
    private ExecutorService executor;
    private ScheduledExecutorService schedulerExecutor;

    private final AtomicBoolean isRunning = new AtomicBoolean(false);
    private int boundPort = 8765;

    /*
     * Access control. The map shows where players are, so access must not outlive the admin who asked for it:
     * - every printed link carries a one-time token that expires after LINK_TTL_MS; it can only be exchanged once
     *   for a session (a link copied from chat history or latest.log afterwards is useless);
     * - the session id lives only in an HttpOnly cookie, never in a URL, and dies when the web server stops;
     * - the API accepts nothing but that cookie.
     */
    private static final long LINK_TTL_MS = 10 * 60 * 1000L;
    private static final int MAX_LINKS = 32;
    private static final int MAX_SESSIONS = 16;
    private static final String SESSION_COOKIE = "ccleaner_session";
    private static final SecureRandom RANDOM = new SecureRandom();
    private final Map<String, Long> linkTokens = new ConcurrentHashMap<>();
    private final Map<String, Long> sessions = new ConcurrentHashMap<>();

    private final List<OutputStream> sseClients = new CopyOnWriteArrayList<>();

    private final Map<String, ConcurrentHashMap<Long, RegionChunkData>> pendingRegionBatches = new ConcurrentHashMap<>();
    private final Object sseFlushLock = new Object();
    private volatile long lastHeartbeatMs = 0L;
    private volatile long lastPlayersMs = 0L;

    /** Last known position of each online player (and Lophine/Leaves bot), refreshed on the player's own thread. */
    private record PlayerPos(String name, String world, double x, double z, int viewDistance, boolean bot) {}
    private final Map<UUID, PlayerPos> playerPositions = new ConcurrentHashMap<>();

    private static class IpAttempt {
        int count = 0;
        long blockedUntil = 0;
    }

    private final Map<String, IpAttempt> failedAttempts = new ConcurrentHashMap<>();

    public WebServerManager(ChunkCleanerPlugin plugin, Config config, ChunkMapTracker tracker) {
        this.plugin = plugin;
        this.config = config;
        this.tracker = tracker;
    }

    public void setProcessor(ChunkProcessor processor) {
        this.processor = processor;
    }

    public synchronized boolean start(int port) {
        if (isRunning.get()) {
            return false;
        }

        try {
            linkTokens.clear();
            sessions.clear();
            this.boundPort = port > 0 ? port : config.getWebPort();

            String host = config.getWebHost();
            InetSocketAddress address = host.isBlank() || "0.0.0.0".equals(host)
                    ? new InetSocketAddress(boundPort)
                    : new InetSocketAddress(InetAddress.getByName(host), boundPort);
            if (!address.getAddress().isLoopbackAddress()) {
                plugin.getLogger().warning("Web UI listens on " + address + " over plain HTTP: anyone on that network "
                        + "path can read the map traffic, including player positions. Prefer web.host 127.0.0.1 with an "
                        + "SSH tunnel, or put an HTTPS reverse proxy in front.");
            }

            this.server = HttpServer.create(address, 128);
            this.executor = Executors.newCachedThreadPool(r -> {
                Thread t = new Thread(r, "ChunkCleaner-WebWorker");
                t.setDaemon(true);
                return t;
            });
            this.server.setExecutor(executor);

            registerRoutes();

            this.server.start();
            this.isRunning.set(true);
            this.lastHeartbeatMs = System.currentTimeMillis();

            startSchedulerTasks();

            plugin.getLogger().info("Веб-интерфейс запущен на порту " + boundPort);
            return true;
        } catch (Exception e) {
            plugin.getLogger().log(Level.SEVERE, "Не удалось запустить веб-интерфейс: " + e.getMessage(), e);
            stop();
            return false;
        }
    }

    public synchronized void stop() {
        if (!isRunning.compareAndSet(true, false)) {
            return;
        }

        pendingRegionBatches.clear();

        for (OutputStream os : sseClients) {
            try {
                os.close();
            } catch (Exception ignored) {}
        }
        sseClients.clear();
        failedAttempts.clear();
        linkTokens.clear();
        sessions.clear();
        playerPositions.clear();

        if (schedulerExecutor != null) {
            schedulerExecutor.shutdownNow();
            schedulerExecutor = null;
        }

        if (server != null) {
            try {
                server.stop(0);
            } catch (Exception ignored) {}
            server = null;
        }

        if (executor != null) {
            executor.shutdownNow();
            executor = null;
        }

        plugin.getLogger().info("Веб-интерфейс ChunkCleaner остановлен.");
    }

    public boolean isRunning() {
        return isRunning.get();
    }

    public int getBoundPort() {
        return boundPort;
    }

    /** Returns a fresh one-time link (valid for 10 minutes, usable once). Show it only to the sender who asked. */
    public String getWebUrl() {
        long now = System.currentTimeMillis();
        linkTokens.values().removeIf(exp -> exp < now);
        if (linkTokens.size() >= MAX_LINKS) {
            linkTokens.clear(); // only admins create links; never let them pile up
        }
        String token = randomHex(16);
        linkTokens.put(token, now + LINK_TTL_MS);
        return "http://localhost:" + boundPort + "/?token=" + token;
    }

    private static String randomHex(int bytes) {
        byte[] b = new byte[bytes];
        RANDOM.nextBytes(b);
        StringBuilder sb = new StringBuilder(bytes * 2);
        for (byte x : b) sb.append(String.format("%02x", x));
        return sb.toString();
    }

    /** Consumes a one-time link token. Constant-time comparison against every live token. */
    private boolean redeemLinkToken(String presented) {
        if (presented == null) return false;
        long now = System.currentTimeMillis();
        String match = null;
        for (Map.Entry<String, Long> e : linkTokens.entrySet()) {
            if (constantTimeEquals(e.getKey(), presented) && e.getValue() >= now) {
                match = e.getKey();
            }
        }
        return match != null && linkTokens.remove(match) != null;
    }

    private String createSession() {
        if (sessions.size() >= MAX_SESSIONS) {
            // drop the oldest session
            sessions.entrySet().stream().min(Map.Entry.comparingByValue())
                    .ifPresent(e -> sessions.remove(e.getKey()));
        }
        String id = randomHex(32);
        sessions.put(id, System.currentTimeMillis());
        return id;
    }

    private void registerRoutes() {
        server.createContext("/", this::handleRoot);
        server.createContext("/api/status", this::handleStatus);
        server.createContext("/api/stream", this::handleStream);
        server.createContext("/api/regions", this::handleRegions);
        server.createContext("/api/regions-batch", this::handleRegionsBatch);
        server.createContext("/api/region-data", this::handleRegionData);
        server.createContext("/api/chunk-info", this::handleChunkInfo);
        server.createContext("/api/action", this::handleAction);
    }

    private String clientIp(HttpExchange exchange) {
        InetSocketAddress remote = exchange.getRemoteAddress();
        InetAddress addr = remote != null ? remote.getAddress() : null;
        return addr != null ? addr.getHostAddress() : "unknown";
    }

    /** Sends 429 and returns true when this IP is blocked. */
    private boolean rejectIfBlocked(HttpExchange exchange) throws IOException {
        IpAttempt attempt = failedAttempts.get(clientIp(exchange));
        long now = System.currentTimeMillis();
        if (attempt != null && now < attempt.blockedUntil) {
            long remainingSec = (attempt.blockedUntil - now) / 1000;
            sendResponse(exchange, 429, "text/plain; charset=utf-8",
                    "429 Too Many Requests: IP blocked due to repeated unauthorized attempts. Retry in " + remainingSec + "s.");
            return true;
        }
        return false;
    }

    private void recordFailure(HttpExchange exchange) {
        String ip = clientIp(exchange);
        IpAttempt att = failedAttempts.computeIfAbsent(ip, _ -> new IpAttempt());
        synchronized (att) {
            att.count++;
            if (att.count >= 20) { // tokens are 128-bit random and cannot be guessed; this only stops floods
                att.blockedUntil = System.currentTimeMillis() + 15 * 60 * 1000L;
                plugin.getLogger().warning("IP " + ip + " временно заблокирован на 15 минут за попытки подбора токена Web UI.");
            }
        }
    }

    private boolean checkAuthAndRateLimit(HttpExchange exchange) throws IOException {
        if (rejectIfBlocked(exchange)) {
            return false;
        }
        if (hasValidSession(exchange)) {
            failedAttempts.remove(clientIp(exchange));
            return true;
        }
        recordFailure(exchange);
        sendResponse(exchange, 401, "text/plain; charset=utf-8",
                "401 Unauthorized: session missing or expired. Get a new link with /cclean web status.");
        return false;
    }

    /** Only the session cookie authorizes; link tokens are accepted solely by handleRoot, once. */
    private boolean hasValidSession(HttpExchange exchange) {
        List<String> cookies = exchange.getRequestHeaders().get("Cookie");
        if (cookies == null) return false;
        for (String header : cookies) {
            for (String c : header.split(";")) {
                String[] pair = c.trim().split("=", 2);
                if (pair.length == 2 && SESSION_COOKIE.equals(pair[0])) {
                    for (String id : sessions.keySet()) {
                        if (constantTimeEquals(id, pair[1])) {
                            return true;
                        }
                    }
                }
            }
        }
        return false;
    }

    private boolean constantTimeEquals(String a, String b) {
        if (a == null || b == null) return false;
        return MessageDigest.isEqual(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
    }

    private void handleRoot(HttpExchange exchange) throws IOException {
        if (!"/".equals(exchange.getRequestURI().getPath())) {
            sendResponse(exchange, 404, "text/plain; charset=utf-8", "404 Not Found");
            return;
        }

        String linkToken = getQueryParam(exchange.getRequestURI().getRawQuery(), "token");
        if (linkToken != null) {
            if (rejectIfBlocked(exchange)) {
                return;
            }
            boolean redeemed = redeemLinkToken(linkToken);
            if (!redeemed && !hasValidSession(exchange)) {
                recordFailure(exchange);
                sendResponse(exchange, 401, "text/plain; charset=utf-8",
                        "401 Unauthorized: this link was already used or has expired (links work once, for 10 minutes). "
                                + "Get a new one with /cclean web status.");
                return;
            }
            if (redeemed) {
                failedAttempts.remove(clientIp(exchange));
                exchange.getResponseHeaders().add("Set-Cookie",
                        SESSION_COOKIE + "=" + createSession() + "; Path=/; HttpOnly; SameSite=Lax");
            }
            // Drop the token from the address bar and history.
            exchange.getResponseHeaders().set("Location", "/");
            sendResponse(exchange, 303, "text/plain; charset=utf-8", "");
            return;
        }

        if (!checkAuthAndRateLimit(exchange)) {
            return;
        }

        try (InputStream is = plugin.getResource("web/index.html")) {
            if (is == null) {
                sendResponse(exchange, 404, "text/plain; charset=utf-8", "Web UI template not found in resources!");
                return;
            }
            byte[] bytes = is.readAllBytes();
            sendResponse(exchange, 200, "text/html; charset=utf-8", bytes);
        }
    }

    private void handleStatus(HttpExchange exchange) throws IOException {
        if (!checkAuthAndRateLimit(exchange)) {
            return;
        }

        String json = buildStatusJson();
        sendResponse(exchange, 200, "application/json", json);
    }

    private void handleStream(HttpExchange exchange) throws IOException {
        if (!checkAuthAndRateLimit(exchange)) {
            return;
        }

        exchange.getResponseHeaders().set("Content-Type", "text/event-stream; charset=utf-8");
        exchange.getResponseHeaders().set("Cache-Control", "no-cache, no-transform");
        exchange.getResponseHeaders().set("Connection", "keep-alive");
        addSecurityHeaders(exchange);
        exchange.getResponseHeaders().set("Cache-Control", "no-store, no-transform");
        exchange.sendResponseHeaders(200, 0);

        OutputStream os = exchange.getResponseBody();
        sseClients.add(os);
        sendSse(os, "status", buildStatusJson());
    }

    private void handleRegions(HttpExchange exchange) throws IOException {
        if (!checkAuthAndRateLimit(exchange)) {
            return;
        }

        String query = exchange.getRequestURI().getQuery();
        String world = getQueryParam(query, "world");
        if (world == null || world.isBlank()) {
            Set<String> worlds = tracker.getWorldNames();
            world = worlds.isEmpty() ? "world" : worlds.iterator().next();
        }

        Map<Long, RegionChunkData> regions = tracker.getRegions(world);
        StringBuilder sb = new StringBuilder(regions.size() * 28 + 48);
        sb.append("{\"world\":\"").append(escapeJson(world)).append("\",\"regions\":[");

        boolean first = true;
        for (RegionChunkData r : regions.values()) {
            if (!first) sb.append(',');
            first = false;
            sb.append('[').append(r.getRegX())
                    .append(',').append(r.getRegZ())
                    .append(',').append(r.getKeptCount())
                    .append(',').append(r.getCandidateCount())
                    .append(',').append(r.getDeletedCount())
                    .append(',').append(r.getExistingCount())
                    .append(']');
        }
        sb.append("]}");

        sendResponse(exchange, 200, "application/json", sb.toString());
    }

    private void handleRegionsBatch(HttpExchange exchange) throws IOException {
        if (!checkAuthAndRateLimit(exchange)) {
            return;
        }

        if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendResponse(exchange, 405, "application/json", "{\"error\":\"method not allowed\"}");
            return;
        }

        String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        String world = extractJsonStringField(body, "world");
        if (world == null || world.isBlank()) {
            Set<String> worlds = tracker.getWorldNames();
            world = worlds.isEmpty() ? "world" : worlds.iterator().next();
        }

        List<long[]> requested = parseCoordinatePairs(body, API_MAX_BATCH_REQUEST);
        StringBuilder sb = new StringBuilder(requested.size() * 1400 + 64);
        sb.append("{\"world\":\"").append(escapeJson(world)).append("\",\"items\":[");

        boolean first = true;
        for (long[] pair : requested) {
            int rx = (int) pair[0];
            int rz = (int) pair[1];
            RegionChunkData r = tracker.getRegion(world, rx, rz);
            if (r == null) continue;
            if (!first) sb.append(',');
            first = false;
            appendRegionJsonTuple(sb, r);
        }
        sb.append("]}");

        sendResponse(exchange, 200, "application/json", sb.toString());
    }

    private void handleRegionData(HttpExchange exchange) throws IOException {
        if (!checkAuthAndRateLimit(exchange)) {
            return;
        }

        String query = exchange.getRequestURI().getQuery();
        String world = getQueryParam(query, "world");
        String rxStr = getQueryParam(query, "rx");
        String rzStr = getQueryParam(query, "rz");

        if (world == null || rxStr == null || rzStr == null) {
            sendResponse(exchange, 400, "application/json", "{\"error\":\"missing parameters\"}");
            return;
        }

        try {
            int rx = Integer.parseInt(rxStr);
            int rz = Integer.parseInt(rzStr);
            RegionChunkData r = tracker.getRegion(world, rx, rz);
            if (r == null) {
                sendResponse(exchange, 404, "application/json", "{\"error\":\"region not found\"}");
                return;
            }

            String json = "{\"world\":\"" + escapeJson(world) + "\",\"rx\":" + rx + ",\"rz\":" + rz +
                    ",\"k\":" + r.getKeptCount() + ",\"c\":" + r.getCandidateCount() +
                    ",\"d\":" + r.getDeletedCount() + ",\"e\":" + r.getExistingCount() +
                    ",\"b64\":\"" + r.toBase64() + "\"}";
            sendResponse(exchange, 200, "application/json", json);
        } catch (NumberFormatException e) {
            sendResponse(exchange, 400, "application/json", "{\"error\":\"invalid numbers\"}");
        }
    }

    /** At most this many hover lookups at once; the map asks again on the next hover. */
    private final Semaphore chunkInfoSlots = new Semaphore(4);

    /** InhabitedTime of one chunk for the hover info: {"exists","loaded","t" (ticks, -1 = no tag),"min"}. */
    private void handleChunkInfo(HttpExchange exchange) throws IOException {
        if (!checkAuthAndRateLimit(exchange)) {
            return;
        }
        String query = exchange.getRequestURI().getQuery();
        String worldName = getQueryParam(query, "world");
        int x;
        int z;
        try {
            x = Integer.parseInt(String.valueOf(getQueryParam(query, "x")));
            z = Integer.parseInt(String.valueOf(getQueryParam(query, "z")));
        } catch (NumberFormatException e) {
            sendResponse(exchange, 400, "application/json", "{\"error\":\"invalid numbers\"}");
            return;
        }
        World world = worldName == null ? null : Bukkit.getWorld(worldName);
        // chunk coordinates inside the 30 000 000-block world limit
        if (world == null || processor == null || Math.abs(x) > 1_875_000 || Math.abs(z) > 1_875_000) {
            sendResponse(exchange, 400, "application/json", "{\"error\":\"invalid chunk\"}");
            return;
        }
        if (!chunkInfoSlots.tryAcquire()) {
            sendResponse(exchange, 429, "application/json", "{\"error\":\"busy\"}");
            return;
        }
        try {
            ChunkProcessor.InhabitedInfo info = processor.lookupInhabitedTime(world, x, z).get(5, TimeUnit.SECONDS);
            sendResponse(exchange, 200, "application/json", "{\"exists\":" + info.exists() + ",\"loaded\":" + info.loaded()
                    + ",\"t\":" + info.ticks() + ",\"min\":" + config.getMinInhabitedTime() + "}");
        } catch (TimeoutException e) {
            sendResponse(exchange, 504, "application/json", "{\"error\":\"timeout\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            sendResponse(exchange, 503, "application/json", "{\"error\":\"interrupted\"}");
        } catch (Exception e) {
            sendResponse(exchange, 500, "application/json", "{\"error\":\"lookup failed\"}");
        } finally {
            chunkInfoSlots.release();
        }
    }

    private void handleAction(HttpExchange exchange) throws IOException {
        if (!checkAuthAndRateLimit(exchange)) {
            return;
        }

        if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendResponse(exchange, 405, "application/json", "{\"error\":\"method not allowed\"}");
            return;
        }

        String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8).trim();
        String action = extractJsonStringField(body, "action");
        if (action == null) action = "";

        if (processor == null) {
            sendResponse(exchange, 500, "application/json", "{\"error\":\"processor not ready\"}");
            return;
        }

        switch (action.toLowerCase(Locale.ROOT)) {
            case "quick_map" -> {
                processor.startQuickMap(plugin.getServer().getConsoleSender());
                sendResponse(exchange, 200, "application/json", "{\"status\":\"ok\",\"action\":\"quick_map\"}");
            }
            case "scan" -> {
                processor.startDryRun(plugin.getServer().getConsoleSender());
                sendResponse(exchange, 200, "application/json", "{\"status\":\"ok\",\"action\":\"scan\"}");
            }
            case "start" -> {
                processor.startProcessing(plugin.getServer().getConsoleSender());
                sendResponse(exchange, 200, "application/json", "{\"status\":\"ok\",\"action\":\"start\"}");
            }
            case "stop" -> {
                processor.stopAllTasks();
                sendResponse(exchange, 200, "application/json", "{\"status\":\"ok\",\"action\":\"stop\"}");
            }
            case "clear_map" -> {
                pendingRegionBatches.clear();
                tracker.clear();
                tracker.setLastRun(null);
                plugin.deleteSavedMap();
                broadcastStatus();
                sendResponse(exchange, 200, "application/json", "{\"status\":\"ok\",\"action\":\"clear_map\"}");
            }
            case "set_deletion" -> {
                String mode = extractJsonStringField(body, "mode");
                if (mode == null || !(mode.equalsIgnoreCase("preview") || mode.equalsIgnoreCase("delete"))) {
                    sendResponse(exchange, 400, "application/json", "{\"error\":\"mode must be preview or delete\"}");
                    return;
                }
                if (!mode.equalsIgnoreCase(config.getDeletionMode()) && processor.isRunning() && !processor.isDryRunCurrent()) {
                    processor.stopAllTasks(); // a running preview never turns into a deletion by itself
                }
                config.setDeletionMode(mode);
                plugin.getLogger().info("Deletion mode set to " + config.getDeletionMode() + " from the web map");
                broadcastStatus();
                sendResponse(exchange, 200, "application/json", "{\"status\":\"ok\",\"deletionMode\":\"" + config.getDeletionMode() + "\"}");
            }
            case "set_speed" -> {
                // chunks per second, 0 = no limit; applies at once, also to a running scan or cleanup
                String value = extractJsonStringField(body, "value");
                int rate;
                try {
                    rate = Integer.parseInt(value == null ? "" : value.trim());
                } catch (NumberFormatException e) {
                    rate = -1;
                }
                if (rate < 0 || rate > 1_000_000) {
                    sendResponse(exchange, 400, "application/json", "{\"error\":\"value must be 0..1000000\"}");
                    return;
                }
                processor.setMaxChunksPerSecond(rate);
                plugin.getLogger().info("Max chunks per second set to " + (rate == 0 ? "unlimited" : rate) + " from the web map");
                broadcastStatus();
                sendResponse(exchange, 200, "application/json", "{\"status\":\"ok\",\"maxChunksPerSecond\":" + rate + "}");
            }
            case "shutdown" -> {
                sendResponse(exchange, 200, "application/json", "{\"status\":\"ok\",\"action\":\"shutdown\"}");
                plugin.getServer().getAsyncScheduler().runDelayed(plugin, _ -> stop(), 500, TimeUnit.MILLISECONDS);
            }
            default -> sendResponse(exchange, 400, "application/json", "{\"error\":\"unknown action\"}");
        }
    }

    private void startSchedulerTasks() {
        schedulerExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "ChunkCleaner-WebScheduler");
            t.setDaemon(true);
            return t;
        });

        schedulerExecutor.scheduleAtFixedRate(() -> {
            if (!isRunning.get()) return;

            flushPendingBatchesNow();

            long now = System.currentTimeMillis();
            if (now - lastPlayersMs >= 1000L) {
                lastPlayersMs = now;
                if (!sseClients.isEmpty()) {
                    refreshPlayerPositions();
                    broadcastPlayers();
                }
            }
            if (now - lastHeartbeatMs >= 15000L) {
                lastHeartbeatMs = now;

                byte[] ping = ": ping\n\n".getBytes(StandardCharsets.UTF_8);
                for (OutputStream os : sseClients) {
                    try {
                        os.write(ping);
                        os.flush();
                    } catch (Exception e) {
                        sseClients.remove(os);
                    }
                }
            }
        }, SSE_BATCH_INTERVAL_MS, SSE_BATCH_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    /**
     * Collects online players plus Lophine/Leaves bots (found by reflection, the API is not on every server).
     * Each position is read on the player's own region thread (Folia entity scheduler); the snapshot sent to the
     * browser is therefore at most about a second old.
     */
    private void refreshPlayerPositions() {
        Map<UUID, org.bukkit.entity.Player> online = new HashMap<>();
        Set<UUID> bots = new HashSet<>();
        for (org.bukkit.entity.Player p : plugin.getServer().getOnlinePlayers()) {
            online.put(p.getUniqueId(), p);
        }
        try {
            Object manager = org.bukkit.Bukkit.class.getMethod("getBotManager").invoke(null);
            Object list = manager.getClass().getMethod("getBots").invoke(manager);
            if (list instanceof Collection<?> c) {
                for (Object o : c) {
                    if (o instanceof org.bukkit.entity.Player p) {
                        online.put(p.getUniqueId(), p);
                        bots.add(p.getUniqueId());
                    }
                }
            }
        } catch (Throwable ignored) {
            // not a Leaves/Lophine server
        }

        playerPositions.keySet().removeIf(id -> !online.containsKey(id));
        for (Map.Entry<UUID, org.bukkit.entity.Player> e : online.entrySet()) {
            UUID id = e.getKey();
            org.bukkit.entity.Player p = e.getValue();
            boolean bot = bots.contains(id);
            try {
                p.getScheduler().run(plugin, _ -> {
                    org.bukkit.Location l = p.getLocation();
                    int vd;
                    try {
                        vd = p.getViewDistance();
                    } catch (Throwable t) {
                        vd = l.getWorld().getViewDistance();
                    }
                    playerPositions.put(id, new PlayerPos(p.getName(), l.getWorld().getName(), l.getX(), l.getZ(), vd, bot));
                }, () -> playerPositions.remove(id));
            } catch (Throwable ignored) {
            }
        }
    }

    private void broadcastPlayers() {
        StringBuilder sb = new StringBuilder(64 + playerPositions.size() * 96);
        sb.append("{\"players\":[");
        boolean first = true;
        for (PlayerPos p : playerPositions.values()) {
            if (!first) sb.append(',');
            first = false;
            sb.append("{\"n\":\"").append(escapeJson(p.name()))
                    .append("\",\"w\":\"").append(escapeJson(p.world()))
                    .append("\",\"x\":").append(String.format(Locale.US, "%.1f", p.x()))
                    .append(",\"z\":").append(String.format(Locale.US, "%.1f", p.z()))
                    .append(",\"vd\":").append(p.viewDistance())
                    .append(",\"bot\":").append(p.bot())
                    .append('}');
        }
        sb.append("]}");
        broadcastSse("players", sb.toString());
    }

    public void queueRegionUpdate(String world, int regX, int regZ, RegionChunkData data) {
        if (!isRunning.get() || sseClients.isEmpty() || data == null) return;
        String worldKey = world != null ? world : "world";
        pendingRegionBatches
                .computeIfAbsent(worldKey, _ -> new ConcurrentHashMap<>())
                .put(ChunkMapTracker.packRegion(regX, regZ), data);
    }

    public void flushPendingBatchesNow() {
        if (!isRunning.get() || sseClients.isEmpty() || pendingRegionBatches.isEmpty()) {
            if (sseClients.isEmpty()) {
                pendingRegionBatches.clear();
            }
            return;
        }

        synchronized (sseFlushLock) {
            for (Map.Entry<String, ConcurrentHashMap<Long, RegionChunkData>> entry : pendingRegionBatches.entrySet()) {
                String world = entry.getKey();
                ConcurrentHashMap<Long, RegionChunkData> worldPending = entry.getValue();
                if (worldPending.isEmpty()) continue;

                List<RegionChunkData> drained = new ArrayList<>(Math.min(worldPending.size(), SSE_MAX_ITEMS_PER_FRAME));
                Iterator<Map.Entry<Long, RegionChunkData>> it = worldPending.entrySet().iterator();
                while (it.hasNext()) {
                    Map.Entry<Long, RegionChunkData> regEntry = it.next();
                    it.remove();
                    drained.add(regEntry.getValue());
                    if (drained.size() >= SSE_MAX_ITEMS_PER_FRAME) {
                        emitRegionBatch(world, drained);
                        drained.clear();
                    }
                }
                if (!drained.isEmpty()) {
                    emitRegionBatch(world, drained);
                }
            }
        }
    }

    private void emitRegionBatch(String world, List<RegionChunkData> batch) {
        StringBuilder sb = new StringBuilder(batch.size() * 1400 + 64);
        sb.append("{\"world\":\"").append(escapeJson(world)).append("\",\"items\":[");
        for (int i = 0; i < batch.size(); i++) {
            if (i > 0) sb.append(',');
            appendRegionJsonTuple(sb, batch.get(i));
        }
        sb.append("]}");
        broadcastSse("regions_batch", sb.toString());
    }

    private void appendRegionJsonTuple(StringBuilder sb, RegionChunkData data) {
        sb.append('[').append(data.getRegX())
                .append(',').append(data.getRegZ())
                .append(',').append(data.getKeptCount())
                .append(',').append(data.getCandidateCount())
                .append(',').append(data.getDeletedCount())
                .append(',').append(data.getExistingCount())
                .append(",\"").append(data.toBase64()).append("\"]");
    }

    public void broadcastProgress(long processedFiles, long deleted, long skipped, double speed, long etaSec) {
        if (sseClients.isEmpty()) return;
        String json = "{\"files\":" + processedFiles + ",\"deleted\":" + deleted +
                ",\"skipped\":" + skipped + ",\"speed\":" + String.format(Locale.US, "%.1f", speed) +
                ",\"eta\":" + etaSec + ",\"chunkSpeed\":" +
                (processor != null ? Math.round(processor.sampleChunksPerSecond()) : 0) +
                ",\"kept\":" + tracker.getGlobalKept() +
                ",\"candidates\":" + tracker.getGlobalCandidates() +
                ",\"existing\":" + tracker.getGlobalExisting() + ",\"run\":" + buildRunJson() + "}";
        broadcastSse("progress", json);
    }

    public void broadcastStatus() {
        if (sseClients.isEmpty()) return;
        broadcastSse("status", buildStatusJson());
    }

    private void broadcastSse(String event, String data) {
        byte[] payload = ("event: " + event + "\ndata: " + data + "\n\n").getBytes(StandardCharsets.UTF_8);
        for (OutputStream os : sseClients) {
            try {
                synchronized (os) {
                    os.write(payload);
                    os.flush();
                }
            } catch (Exception e) {
                sseClients.remove(os);
            }
        }
    }

    private void sendSse(OutputStream os, String event, String data) {
        try {
            byte[] payload = ("event: " + event + "\ndata: " + data + "\n\n").getBytes(StandardCharsets.UTF_8);
            synchronized (os) {
                os.write(payload);
                os.flush();
            }
        } catch (Exception e) {
            sseClients.remove(os);
        }
    }

    /**
     * The run in progress for the status bar: phase, files done / total, elapsed and estimated remaining time
     * (computed here so the browser's clock does not matter), counters, preview pass. {@code null} when idle.
     */
    private String buildRunJson() {
        if (processor == null || !processor.isRunning()) return "null";
        long now = System.currentTimeMillis();
        long started = processor.getPhaseStartedMs();
        long elapsedMs = started > 0 ? Math.max(0, now - started) : 0;
        long files = processor.getCurrentCycleFiles();
        int total = processor.getCurrentTotalFiles();
        long nextPassAt = processor.getNextPassAtMs();
        long etaSec = -1;
        if (total > 0 && files > 0 && files < total && elapsedMs >= 2000 && nextPassAt == 0) {
            etaSec = Math.round((double) (total - files) * elapsedMs / files / 1000.0);
        }
        boolean scan = processor.isDryRunCurrent();
        return "{\"phase\":\"" + processor.getCurrentPhase() + "\"" +
                ",\"files\":" + files +
                ",\"totalFiles\":" + total +
                ",\"elapsedMs\":" + elapsedMs +
                ",\"etaSec\":" + etaSec +
                ",\"candidates\":" + processor.getCurrentCycleCandidates() +
                ",\"deleted\":" + (scan ? 0 : processor.getCurrentCycleDeleted()) +
                ",\"skipped\":" + (scan ? 0 : processor.getCurrentCycleSkipped()) +
                ",\"pass\":" + processor.getCurrentPass() +
                ",\"nextPassInMs\":" + (nextPassAt > 0 ? Math.max(0, nextPassAt - now) : 0) + "}";
    }

    private String buildStatusJson() {
        boolean running = processor != null && processor.isRunning();
        boolean dryRun = processor != null && processor.isDryRunCurrent();
        String phase = processor != null ? processor.getCurrentPhase() : "IDLE";
        String state = !running ? "IDLE" : ("QUICK_MAP".equals(phase) ? "MAPPING"
                : (dryRun ? "SCANNING" : ("PREVIEW".equals(phase) ? "PREVIEW" : "CLEANING")));

        long cycleDeleted = processor != null ? (processor.isDryRunCurrent() ? 0 : processor.getCurrentCycleDeleted()) : 0;

        StringBuilder sb = new StringBuilder(256);
        sb.append('{')
                .append("\"state\":\"").append(state).append("\",")
                .append("\"phase\":\"").append(phase).append("\",")
                .append("\"isRunning\":").append(running).append(',')
                .append("\"isDryRun\":").append(dryRun).append(',')
                .append("\"deletionMode\":\"").append(config.getDeletionMode()).append("\",")
                .append("\"maxChunksPerSecond\":").append(processor != null ? processor.getMaxChunksPerSecond() : 0).append(',')
                .append("\"totalKept\":").append(tracker.getGlobalKept()).append(',')
                .append("\"totalCandidates\":").append(tracker.getGlobalCandidates()).append(',')
                .append("\"totalDeleted\":").append(cycleDeleted).append(',')
                .append("\"totalExisting\":").append(tracker.getGlobalExisting()).append(',')
                .append("\"totalRegions\":").append(tracker.getTotalRegionsCount()).append(',')
                .append("\"restoredFrom\":").append(tracker.getRestoredFrom()).append(',')
                .append("\"run\":").append(buildRunJson()).append(',')
                .append("\"lastRun\":");
        RunSummary lastRun = tracker.getLastRun();
        if (lastRun != null) lastRun.appendJson(sb); else sb.append("null");
        sb.append(',')
                .append("\"worlds\":[");

        boolean first = true;
        for (String w : tracker.getWorldNames()) {
            if (!first) sb.append(',');
            first = false;
            sb.append('"').append(escapeJson(w)).append('"');
        }
        sb.append("]}");

        return sb.toString();
    }

    private void sendResponse(HttpExchange exchange, int status, String contentType, String body) throws IOException {
        sendResponse(exchange, status, contentType, body.getBytes(StandardCharsets.UTF_8));
    }

    private void sendResponse(HttpExchange exchange, int status, String contentType, byte[] bytes) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", contentType);
        addSecurityHeaders(exchange);

        String acceptEncoding = exchange.getRequestHeaders().getFirst("Accept-Encoding");
        byte[] body = bytes;
        if (bytes.length >= 512 && acceptEncoding != null && acceptEncoding.toLowerCase(Locale.ROOT).contains("gzip")) {
            ByteArrayOutputStream baos = new ByteArrayOutputStream(bytes.length / 4 + 32);
            try (GZIPOutputStream gzip = new GZIPOutputStream(baos)) {
                gzip.write(bytes);
            }
            body = baos.toByteArray();
            exchange.getResponseHeaders().set("Content-Encoding", "gzip");
            exchange.getResponseHeaders().set("Vary", "Accept-Encoding");
        }

        exchange.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
        }
    }

    /**
     * No cross-origin access (no CORS header at all), no caching of player data, no framing, and no Referer that
     * could carry the page address elsewhere.
     */
    private static void addSecurityHeaders(HttpExchange exchange) {
        var h = exchange.getResponseHeaders();
        h.set("Cache-Control", "no-store");
        h.set("Referrer-Policy", "no-referrer");
        h.set("X-Content-Type-Options", "nosniff");
        h.set("X-Frame-Options", "DENY");
        h.set("Content-Security-Policy", "default-src 'self'; script-src 'self' 'unsafe-inline'; "
                + "style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; "
                + "frame-ancestors 'none'; base-uri 'none'; form-action 'none'");
    }

    private String getQueryParam(String query, String name) {
        if (query == null) return null;
        for (String pair : query.split("&")) {
            String[] parts = pair.split("=", 2);
            if (parts.length == 2 && parts[0].equalsIgnoreCase(name)) {
                return parts[1];
            }
        }
        return null;
    }

    private static String escapeJson(String input) {
        if (input == null) return "";
        StringBuilder sb = new StringBuilder(input.length());
        for (int i = 0; i < input.length(); i++) {
            char ch = input.charAt(i);
            switch (ch) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (ch < 0x20) {
                        sb.append(String.format("\\u%04x", (int) ch));
                    } else {
                        sb.append(ch);
                    }
                }
            }
        }
        return sb.toString();
    }

    private static String extractJsonStringField(String json, String field) {
        if (json == null || json.isEmpty()) return null;
        String needle = "\"" + field + "\"";
        int idx = json.indexOf(needle);
        if (idx == -1) return null;
        int colon = json.indexOf(':', idx + needle.length());
        if (colon == -1) return null;
        int start = json.indexOf('"', colon + 1);
        if (start == -1) return null;
        int end = start + 1;
        while (end < json.length()) {
            char c = json.charAt(end);
            if (c == '\\') {
                end += 2;
                continue;
            }
            if (c == '"') {
                return json.substring(start + 1, end);
            }
            end++;
        }
        return null;
    }

    private static List<long[]> parseCoordinatePairs(String json, int maxPairs) {
        List<long[]> result = new ArrayList<>();
        if (json == null) return result;
        int regionsKey = json.indexOf("\"regions\"");
        if (regionsKey == -1) return result;
        int arrStart = json.indexOf('[', regionsKey);
        if (arrStart == -1) return result;

        int i = arrStart + 1;
        int len = json.length();
        while (i < len && result.size() < maxPairs) {
            char c = json.charAt(i);
            if (c == ']') break;
            if (c == '[') {
                int pairEnd = json.indexOf(']', i + 1);
                if (pairEnd == -1) break;
                int comma = json.indexOf(',', i + 1);
                if (comma > i && comma < pairEnd) {
                    try {
                        int rx = Integer.parseInt(json.substring(i + 1, comma).trim());
                        int rz = Integer.parseInt(json.substring(comma + 1, pairEnd).trim());
                        result.add(new long[]{rx, rz});
                    } catch (NumberFormatException ignored) {}
                }
                i = pairEnd + 1;
            } else {
                i++;
            }
        }
        return result;
    }
}
