/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.iceberg.maintenance;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Chooses which data files of a bucket a compaction merges on a table with deletion vectors, from
 * their sizes, record counts and deleted-row counts.
 *
 * <p>Files fall into tiers by size relative to the target file size {@code T}: small below {@code
 * T/16}, medium below {@code T/4}, large below {@code T}, and full. Merging within a tier lets rows
 * climb tiers instead of rewriting one growing file with every batch of small files. Small files
 * merge together in groups of at most {@code T/4}, medium and large files {@link #FACTOR} at a
 * time, and full files only to purge deletes. A file with more than {@link #DELETED_ROWS_THRESHOLD}
 * of its rows deleted is rewritten in any tier.
 */
public final class TieredCompactionPolicy {

    /** How many medium or large files are merged at a time. */
    public static final int FACTOR = 4;

    /**
     * The small files a bucket needs before they are merged, as the {@code min-input-files} default
     * of Iceberg's {@code rewrite_data_files}. A merge hands every rewritten row's new position to
     * the round's index change, so merging every few rounds costs more than the small files do.
     */
    public static final int MIN_SMALL_FILES = 5;

    /** The share of a file's rows that, once deleted, makes the file worth rewriting. */
    public static final double DELETED_ROWS_THRESHOLD = 0.2;

    private TieredCompactionPolicy() {}

    /** The size tier of a data file. */
    public enum Tier {
        SMALL,
        MEDIUM,
        LARGE,
        FULL
    }

    /** What the policy knows of a data file. */
    public static final class FileStats {
        final String path;
        final long sizeBytes;
        final long recordCount;
        final long deletedRecords;

        public FileStats(String path, long sizeBytes, long recordCount, long deletedRecords) {
            this.path = path;
            this.sizeBytes = sizeBytes;
            this.recordCount = recordCount;
            this.deletedRecords = deletedRecords;
        }

        public String path() {
            return path;
        }

        boolean mostlyDeleted() {
            return recordCount > 0 && deletedRecords > DELETED_ROWS_THRESHOLD * recordCount;
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof FileStats)) {
                return false;
            }
            FileStats f = (FileStats) o;
            return path.equals(f.path)
                    && sizeBytes == f.sizeBytes
                    && recordCount == f.recordCount
                    && deletedRecords == f.deletedRecords;
        }

        @Override
        public int hashCode() {
            return Objects.hash(path, sizeBytes, recordCount, deletedRecords);
        }

        @Override
        public String toString() {
            return path
                    + "("
                    + sizeBytes
                    + "B, "
                    + deletedRecords
                    + "/"
                    + recordCount
                    + " deleted)";
        }
    }

    /** The tier of a file of {@code sizeBytes} at target size {@code targetSize}. */
    public static Tier tierOf(long sizeBytes, long targetSize) {
        if (sizeBytes < targetSize / 16) {
            return Tier.SMALL;
        } else if (sizeBytes < targetSize / 4) {
            return Tier.MEDIUM;
        } else if (sizeBytes < targetSize) {
            return Tier.LARGE;
        }
        return Tier.FULL;
    }

    /**
     * Whether a bucket with these files is due: its small tier holds {@code minSmallFiles} files,
     * its medium or large tier {@link #FACTOR}, or a file is mostly deleted. Without the medium and
     * large tiers, a bucket written in medium files would never be compacted.
     */
    public static boolean due(List<FileStats> files, long targetSize, int minSmallFiles) {
        int[] counts = new int[Tier.values().length];
        for (FileStats f : files) {
            if (f.mostlyDeleted()) {
                return true;
            }
            counts[tierOf(f.sizeBytes, targetSize).ordinal()]++;
        }
        return counts[Tier.SMALL.ordinal()] >= minSmallFiles
                || counts[Tier.MEDIUM.ordinal()] >= FACTOR
                || counts[Tier.LARGE.ordinal()] >= FACTOR;
    }

    /** The groups of files to merge, smallest tier first, or none if the bucket is not due. */
    public static List<List<FileStats>> select(
            List<FileStats> files, long targetSize, int minSmallFiles) {
        if (!due(files, targetSize, minSmallFiles)) {
            return Collections.emptyList();
        }
        List<FileStats> sorted = new ArrayList<>(files);
        sorted.sort(
                Comparator.comparingLong((FileStats f) -> f.sizeBytes).thenComparing(f -> f.path));
        List<List<FileStats>> byTier = new ArrayList<>();
        for (int i = 0; i < Tier.values().length; i++) {
            byTier.add(new ArrayList<>());
        }
        for (FileStats f : sorted) {
            byTier.get(tierOf(f.sizeBytes, targetSize).ordinal()).add(f);
        }

        List<List<FileStats>> groups = new ArrayList<>();
        Set<String> grouped = new HashSet<>();
        // small: together, in groups up to the medium tier's top
        List<FileStats> small = byTier.get(Tier.SMALL.ordinal());
        if (small.size() >= minSmallFiles) {
            List<FileStats> group = new ArrayList<>();
            long groupBytes = 0;
            for (FileStats f : small) {
                if (!group.isEmpty() && groupBytes + f.sizeBytes > targetSize / 4) {
                    groups.add(group);
                    group = new ArrayList<>();
                    groupBytes = 0;
                }
                group.add(f);
                groupBytes += f.sizeBytes;
            }
            if (group.size() > 1 || (group.size() == 1 && groups.isEmpty())) {
                groups.add(group);
            } else if (!group.isEmpty()) {
                // a lone leftover joins the previous group rather than waiting alone
                groups.get(groups.size() - 1).addAll(group);
            }
        }
        // medium and large: FACTOR at a time
        for (Tier tier : new Tier[] {Tier.MEDIUM, Tier.LARGE}) {
            List<FileStats> inTier = byTier.get(tier.ordinal());
            for (int from = 0; from + FACTOR <= inTier.size(); from += FACTOR) {
                groups.add(new ArrayList<>(inTier.subList(from, from + FACTOR)));
            }
        }
        for (List<FileStats> group : groups) {
            for (FileStats f : group) {
                grouped.add(f.path);
            }
        }
        // mostly deleted files left out: on their own
        for (FileStats f : sorted) {
            if (f.mostlyDeleted() && !grouped.contains(f.path)) {
                groups.add(Collections.singletonList(f));
                grouped.add(f.path);
            }
        }
        // a single small file alone is not worth a rewrite unless it purges deletes
        groups.removeIf(g -> g.size() == 1 && !g.get(0).mostlyDeleted());
        return groups;
    }
}
