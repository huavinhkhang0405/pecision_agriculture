package org.agri.precision.state;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Ephemeral In-Memory Hot Cache (K4) for 116 cells (42 active pilot cells).
 * 
 * Invariants Enforced:
 * - STATE-01: Canonical daily records come strictly from K3 (daily-features topic).
 * - STATE-02: FeatureStateStore never assigns revisions.
 * - STATE-03: Monotonic revisions (rev_new > rev_curr) overwrite existing state.
 * - STATE-04: Stale revisions (rev_new < rev_curr) are strictly rejected; equal revisions require identical payload hash.
 * 
 * Capacity: 21-day Hot-Cache Capacity.
 * Minimum required history for inference: 8 days (t-7 to t).
 */
public class FeatureStateStore {
    private static final Logger log = LoggerFactory.getLogger(FeatureStateStore.class);

    public static final int BUFFER_CAPACITY_DAYS = 21;
    public static final int REQUIRED_HISTORY_DAYS = 8;
    public static final int TOTAL_CELLS = 116;

    public static class DailyRecord {
        public final String date;
        public final int revision;
        public final boolean isFinal;
        public final Map<String, Double> metrics;
        public final String payloadHash;

        public DailyRecord(String date, Map<String, Double> metrics) {
            this(date, 1, true, metrics, null);
        }

        public DailyRecord(String date, int revision, boolean isFinal, Map<String, Double> metrics, String payloadHash) {
            this.date = date;
            this.revision = revision;
            this.isFinal = isFinal;
            this.metrics = metrics;
            this.payloadHash = payloadHash;
        }
    }

    public enum UpsertResult {
        ACCEPTED_NEW,
        ACCEPTED_SUPERSEDED,
        ACCEPTED_IDEMPOTENT_RETRY,
        REJECTED_STALE_REVISION,
        REJECTED_CONFLICTING_HASH
    }

    // Map: cell_id -> LinkedList (sorted chronologically by date)
    private final Map<Integer, LinkedList<DailyRecord>> cellBuffers = new ConcurrentHashMap<>();

    public FeatureStateStore() {
        for (int i = 0; i < TOTAL_CELLS; i++) {
            cellBuffers.put(i, new LinkedList<>());
        }
    }

    /**
     * Invariants-safe upsert of a DailyFeatureRecord into the hot cache.
     * Enforces STATE-01 to STATE-04.
     */
    public synchronized UpsertResult upsertDailyRecord(DailyFeatureRecord record) {
        if (record == null) {
            throw new IllegalArgumentException("DailyFeatureRecord cannot be null");
        }
        LinkedList<DailyRecord> buffer = cellBuffers.computeIfAbsent(record.cellId, k -> new LinkedList<>());
        String date = record.aggregationDate;
        String hash = record.computePayloadHash();

        // 1. Search for existing record for this date
        for (int i = 0; i < buffer.size(); i++) {
            DailyRecord existing = buffer.get(i);
            if (existing.date.equals(date)) {
                // Check revision (STATE-03 & STATE-04)
                if (record.revision > existing.revision) {
                    // Superseed with newer revision
                    buffer.set(i, new DailyRecord(date, record.revision, record.isFinal, record.primitives, hash));
                    log.info("Cell #{}: date {} superseded (rev {} -> {})", record.cellId, date, existing.revision, record.revision);
                    return UpsertResult.ACCEPTED_SUPERSEDED;
                } else if (record.revision == existing.revision) {
                    // Idempotent retry check
                    if (hash != null && hash.equals(existing.payloadHash)) {
                        return UpsertResult.ACCEPTED_IDEMPOTENT_RETRY;
                    } else {
                        log.warn("Cell #{}: date {} rejected conflicting payload with equal revision {}", record.cellId, date, record.revision);
                        return UpsertResult.REJECTED_CONFLICTING_HASH;
                    }
                } else {
                    // Stale revision rejection
                    log.warn("Cell #{}: date {} rejected stale revision {} < current {}", record.cellId, date, record.revision, existing.revision);
                    return UpsertResult.REJECTED_STALE_REVISION;
                }
            }
        }

        // 2. New record insertion: find insertion point to keep chronological order
        DailyRecord newRec = new DailyRecord(date, record.revision, record.isFinal, record.primitives, hash);
        int insertIdx = buffer.size();
        for (int i = 0; i < buffer.size(); i++) {
            if (buffer.get(i).date.compareTo(date) > 0) {
                insertIdx = i;
                break;
            }
        }
        buffer.add(insertIdx, newRec);

        // 3. Enforce 21-day Hot-Cache Capacity
        while (buffer.size() > BUFFER_CAPACITY_DAYS) {
            buffer.removeFirst();
        }

        return UpsertResult.ACCEPTED_NEW;
    }

    /**
     * Backward-compatible push method.
     */
    public synchronized void pushDailyRecord(int cellId, String date, Map<String, Double> metrics) {
        DailyFeatureRecord rec = new DailyFeatureRecord(cellId, date, 1, true, metrics);
        upsertDailyRecord(rec);
    }

    public synchronized boolean isReady(int cellId) {
        LinkedList<DailyRecord> buffer = cellBuffers.get(cellId);
        return buffer != null && buffer.size() >= REQUIRED_HISTORY_DAYS;
    }

    public synchronized List<DailyRecord> getHistory(int cellId, int days) {
        LinkedList<DailyRecord> buffer = cellBuffers.get(cellId);
        if (buffer == null || buffer.size() < days) {
            return Collections.emptyList();
        }
        int start = buffer.size() - days;
        return new ArrayList<>(buffer.subList(start, buffer.size()));
    }

    public synchronized int getRecordCount(int cellId) {
        LinkedList<DailyRecord> buffer = cellBuffers.get(cellId);
        return buffer != null ? buffer.size() : 0;
    }

    public synchronized void clear() {
        for (LinkedList<DailyRecord> b : cellBuffers.values()) {
            b.clear();
        }
    }
}
