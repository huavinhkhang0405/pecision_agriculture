package org.agri.precision.state;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

public class StateContractTest {

    private FeatureStateStore store;
    private static final int CELL_ID = 7;

    @BeforeEach
    public void setUp() {
        store = new FeatureStateStore();
    }

    private Map<String, Double> createSamplePrimitives(double t2m, double tp) {
        Map<String, Double> p = new HashMap<>();
        p.put("t2m", t2m);
        p.put("d2m", 23.0);
        p.put("stl1", 26.0);
        p.put("stl2", 28.0);
        p.put("ssrd", 18.0);
        p.put("tp", tp);
        p.put("et0", 3.0);
        p.put("swvl1", 0.35);
        p.put("swvl2", 0.35);
        p.put("swvl3", 0.35);
        return p;
    }

    @Test
    @DisplayName("STATE-01 & JSON: DailyFeatureRecord serialization and deserialization")
    public void testDailyFeatureRecordJsonParity() {
        DailyFeatureRecord rec = new DailyFeatureRecord(CELL_ID, "2024-05-15", 1, true, createSamplePrimitives(25.5, 12.0));
        String json = rec.toJson();
        assertNotNull(json);
        assertTrue(json.contains("daily_feature_record.v1"));

        DailyFeatureRecord parsed = DailyFeatureRecord.fromJson(json);
        assertEquals(rec.cellId, parsed.cellId);
        assertEquals(rec.aggregationDate, parsed.aggregationDate);
        assertEquals(rec.revision, parsed.revision);
        assertEquals(rec.isFinal, parsed.isFinal);
        assertEquals(rec.computePayloadHash(), parsed.computePayloadHash());
    }

    @Test
    @DisplayName("STATE-03: Monotonic Revision Overwrite (rev 2 supersedes rev 1)")
    public void testMonotonicRevisionOverwrite() {
        DailyFeatureRecord rev1 = new DailyFeatureRecord(CELL_ID, "2024-05-15", 1, true, createSamplePrimitives(25.0, 10.0));
        FeatureStateStore.UpsertResult res1 = store.upsertDailyRecord(rev1);
        assertEquals(FeatureStateStore.UpsertResult.ACCEPTED_NEW, res1);

        // Send correction with rev 2
        DailyFeatureRecord rev2 = new DailyFeatureRecord(CELL_ID, "2024-05-15", 2, true, createSamplePrimitives(25.2, 15.0));
        FeatureStateStore.UpsertResult res2 = store.upsertDailyRecord(rev2);
        assertEquals(FeatureStateStore.UpsertResult.ACCEPTED_SUPERSEDED, res2);

        // Verify buffer holds the updated value
        assertEquals(1, store.getRecordCount(CELL_ID));
        FeatureStateStore.DailyRecord current = store.getHistory(CELL_ID, 1).get(0);
        assertEquals(2, current.revision);
        assertEquals(15.0, current.metrics.get("tp"));
    }

    @Test
    @DisplayName("STATE-04: Idempotent Retry on Equal Revision")
    public void testIdempotentRetryEqualRevision() {
        DailyFeatureRecord rev1 = new DailyFeatureRecord(CELL_ID, "2024-05-15", 1, true, createSamplePrimitives(25.0, 10.0));
        assertEquals(FeatureStateStore.UpsertResult.ACCEPTED_NEW, store.upsertDailyRecord(rev1));

        // Re-send identical payload with rev 1 (simulating task/batch retry)
        DailyFeatureRecord rev1Retry = new DailyFeatureRecord(CELL_ID, "2024-05-15", 1, true, createSamplePrimitives(25.0, 10.0));
        assertEquals(FeatureStateStore.UpsertResult.ACCEPTED_IDEMPOTENT_RETRY, store.upsertDailyRecord(rev1Retry));
        assertEquals(1, store.getRecordCount(CELL_ID));
    }

    @Test
    @DisplayName("STATE-04: Reject Conflicting Payload on Equal Revision")
    public void testRejectConflictingPayloadEqualRevision() {
        DailyFeatureRecord rev1 = new DailyFeatureRecord(CELL_ID, "2024-05-15", 1, true, createSamplePrimitives(25.0, 10.0));
        store.upsertDailyRecord(rev1);

        // Re-send differing payload with same rev 1
        DailyFeatureRecord rev1Conflict = new DailyFeatureRecord(CELL_ID, "2024-05-15", 1, true, createSamplePrimitives(28.0, 99.0));
        assertEquals(FeatureStateStore.UpsertResult.REJECTED_CONFLICTING_HASH, store.upsertDailyRecord(rev1Conflict));
    }

    @Test
    @DisplayName("STATE-04: Reject Stale Out-of-Order Revision (rev 1 after rev 2)")
    public void testRejectStaleRevision() {
        DailyFeatureRecord rev2 = new DailyFeatureRecord(CELL_ID, "2024-05-15", 2, true, createSamplePrimitives(25.0, 15.0));
        assertEquals(FeatureStateStore.UpsertResult.ACCEPTED_NEW, store.upsertDailyRecord(rev2));

        // Stale rev 1 arrives late
        DailyFeatureRecord rev1Stale = new DailyFeatureRecord(CELL_ID, "2024-05-15", 1, true, createSamplePrimitives(25.0, 10.0));
        assertEquals(FeatureStateStore.UpsertResult.REJECTED_STALE_REVISION, store.upsertDailyRecord(rev1Stale));

        // Buffer state remains rev 2
        FeatureStateStore.DailyRecord current = store.getHistory(CELL_ID, 1).get(0);
        assertEquals(2, current.revision);
        assertEquals(15.0, current.metrics.get("tp"));
    }

    @Test
    @DisplayName("Capacity & Readiness: Enforce 21-day capacity and 8-day min history")
    public void testCapacityAndReadiness() {
        assertFalse(store.isReady(CELL_ID));

        // Push 7 days -> still not ready
        for (int i = 1; i <= 7; i++) {
            DailyFeatureRecord r = new DailyFeatureRecord(CELL_ID, String.format("2024-05-%02d", i), 1, true, createSamplePrimitives(25.0, 5.0));
            store.upsertDailyRecord(r);
        }
        assertFalse(store.isReady(CELL_ID));

        // 8th day -> becomes ready
        store.upsertDailyRecord(new DailyFeatureRecord(CELL_ID, "2024-05-08", 1, true, createSamplePrimitives(25.0, 5.0)));
        assertTrue(store.isReady(CELL_ID));

        // Push up to 25 days -> size capped at 21
        for (int i = 9; i <= 25; i++) {
            DailyFeatureRecord r = new DailyFeatureRecord(CELL_ID, String.format("2024-05-%02d", i), 1, true, createSamplePrimitives(25.0, 5.0));
            store.upsertDailyRecord(r);
        }
        assertEquals(21, store.getRecordCount(CELL_ID));
        // First record should be 2024-05-05 (25 - 21 + 1)
        assertEquals("2024-05-05", store.getHistory(CELL_ID, 21).get(0).date);
    }
}
