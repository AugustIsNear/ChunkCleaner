package com.August.chunkcleaner.web;

/**
 * What the last scan or cleanup pass did. Kept with the map (and saved with it) so the web status bar can say
 * where the map shown came from.
 *
 * @param kind      MAP (quick map), SCAN, PREVIEW or CLEAN
 * @param completed false when it was stopped before every region file was processed
 */
public record RunSummary(String kind, long startedAt, long finishedAt, long files, long totalFiles,
                         long candidates, long deleted, long skipped, boolean completed) {

    public static final int MAX_KIND = 16;

    public void appendJson(StringBuilder sb) {
        sb.append("{\"kind\":\"").append(kind).append('"')
                .append(",\"startedAt\":").append(startedAt)
                .append(",\"finishedAt\":").append(finishedAt)
                .append(",\"files\":").append(files)
                .append(",\"totalFiles\":").append(totalFiles)
                .append(",\"candidates\":").append(candidates)
                .append(",\"deleted\":").append(deleted)
                .append(",\"skipped\":").append(skipped)
                .append(",\"completed\":").append(completed)
                .append('}');
    }
}
