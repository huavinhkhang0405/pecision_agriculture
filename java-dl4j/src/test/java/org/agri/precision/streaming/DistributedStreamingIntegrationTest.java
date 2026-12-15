package org.agri.precision.streaming;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.agri.precision.state.DailyFeatureRecord;
import org.agri.precision.state.FeatureStateStore;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

public class DistributedStreamingIntegrationTest {

    private static InferenceForeachBatchSink sink;
    private static FeatureStateStore stateStore;
    private static Map<Integer, Map<String, Double>> staticGisMap;
    private static JsonNode smokeCase0;
    private static Map<String, Double> samplePrimitives;

    @BeforeAll
    public static void setUpAll() throws Exception {
        sink = new InferenceForeachBatchSink(
                "../configs/feature_contract.yaml",
                "../configs/routing.yaml",
                "../configs/model_registry.yaml",
                "../models",
                "../configs/agronomic_profiles/rice_alluvial.yaml"
        );
        stateStore = new FeatureStateStore();

        staticGisMap = new HashMap<>();
        Map<String, Double> cell0Gis = new HashMap<>();
        cell0Gis.put("dist_tien_km", 91.381);
        cell0Gis.put("dist_hau_km", 82.877);
        staticGisMap.put(0, cell0Gis);

        ObjectMapper mapper = new ObjectMapper();
        smokeCase0 = mapper.readTree(new File("../tests/fixtures/smoke_cases.json")).get("cases").get(0);
        JsonNode raw = smokeCase0.get("raw_features");

        samplePrimitives = new HashMap<>();
        samplePrimitives.put("t2m", raw.get("t2m").asDouble());
        samplePrimitives.put("d2m", raw.get("d2m").asDouble());
        samplePrimitives.put("stl1", raw.get("stl1").asDouble());
        samplePrimitives.put("stl2", raw.get("stl2").asDouble());
        samplePrimitives.put("ssrd", raw.get("ssrd").asDouble());
        samplePrimitives.put("tp", raw.get("tp").asDouble());
        samplePrimitives.put("et0", raw.get("et0").asDouble());
        samplePrimitives.put("swvl1", raw.get("swvl1").asDouble());
        samplePrimitives.put("swvl2", raw.get("swvl2").asDouble());
        samplePrimitives.put("swvl3", raw.get("swvl3").asDouble());
    }

    @BeforeEach
    public void setUpEach() {
        stateStore.clear();
        // Pre-populate days 1 to 7 so the 8th day triggers inference cleanly in each isolated test
        for (int day = 1; day <= 7; day++) {
            DailyFeatureRecord rec = new DailyFeatureRecord(0, String.format("2024-01-%02d", day), 1, true, samplePrimitives);
            stateStore.upsertDailyRecord(rec);
        }
    }

    @Test
    @DisplayName("Streaming Ingestion: Unfinalized record (is_final=false) must NOT trigger inference")
    public void testUnfinalizedRecordDoesNotTriggerInference() throws Exception {
        DailyFeatureRecord unfinalized = new DailyFeatureRecord(0, "2024-01-08", 1, false, samplePrimitives);
        InferenceForeachBatchSink.InferenceOutputRecord out = sink.processFinalizedRecord(unfinalized, stateStore, staticGisMap, null);
        assertNull(out, "Unfinalized record must return null (zero premature inference)");
    }

    @Test
    @DisplayName("Per-Cell Trigger & 3x3 Matrix Output: 8 days accumulated triggers full forecast and irrigation")
    public void testAccumulatedDaysTriggerInferenceAndAlert() throws Exception {
        // Feed 8th day (day 8)
        DailyFeatureRecord day8 = new DailyFeatureRecord(0, "2024-01-08", 1, true, samplePrimitives);
        InferenceForeachBatchSink.InferenceOutputRecord out = sink.processFinalizedRecord(day8, stateStore, staticGisMap, null);

        assertNotNull(out, "Day 8 must trigger full inference");
        assertEquals("0", out.cellId);
        assertEquals("CELL_000|2024-01-08", out.forecastKey);
        assertEquals(1, out.revision);
        assertNull(out.supersedesEventId);
        assertEquals(9, out.predictions.size());

        // Verify SWVL1..3 x T+1..T+3 are populated
        assertTrue(out.predictions.containsKey("target_swvl1_t1"));
        assertTrue(out.predictions.containsKey("target_swvl2_t2"));
        assertTrue(out.predictions.containsKey("target_swvl3_t3"));

        // Verify JSON payload conforms to prediction.v1.json
        assertTrue(out.predictionJson.contains("prediction.v1"));
        assertTrue(out.predictionJson.contains("CELL_000|2024-01-08"));
        assertTrue(out.predictionJson.contains("\"is_current\":true"));

        // Verify irrigation alert conforms to irrigation_alert.v1.json
        assertTrue(out.alertJson.contains("irrigation_alert.v1"));
        assertTrue(out.irrigationMm >= 0.0 && out.irrigationMm <= 45.0);
        assertNotNull(out.action);

        System.out.println("✓ Distributed Streaming Integration Test PASSED:");
        System.out.println("   Forecast Key: " + out.forecastKey);
        System.out.println("   Event ID: " + out.predictionEventId);
        System.out.println("   Rootzone Moisture: " + out.rootzoneMoisture);
        System.out.println("   Recommended Depth: " + out.irrigationMm + " mm (" + out.action + ")");
    }

    @Test
    @DisplayName("Supersession Semantics: Revision 2 supersedes Revision 1 with linked supersedes_prediction_event_id")
    public void testSupersessionSemanticsOnCorrection() throws Exception {
        // Day 8 revision 1
        DailyFeatureRecord day8Rev1 = new DailyFeatureRecord(0, "2024-01-08", 1, true, samplePrimitives);
        InferenceForeachBatchSink.InferenceOutputRecord outRev1 = sink.processFinalizedRecord(day8Rev1, stateStore, staticGisMap, null);
        assertNotNull(outRev1, "Day 8 Rev 1 must produce output");
        String eventId1 = outRev1.predictionEventId;

        // Day 8 correction arrives with revision 2 (modified precipitation or temperature)
        Map<String, Double> correctedPrims = new HashMap<>(samplePrimitives);
        correctedPrims.put("tp", 25.0); // Heavy rain correction
        DailyFeatureRecord day8Rev2 = new DailyFeatureRecord(0, "2024-01-08", 2, true, correctedPrims);

        InferenceForeachBatchSink.InferenceOutputRecord outRev2 = sink.processFinalizedRecord(day8Rev2, stateStore, staticGisMap, eventId1);
        assertNotNull(outRev2, "Day 8 Rev 2 must produce output");

        assertEquals(2, outRev2.revision);
        assertEquals(eventId1, outRev2.supersedesEventId, "Revision 2 must link to superseded Revision 1 event ID");
        assertNotEquals(eventId1, outRev2.predictionEventId, "Revision 2 must have a distinct unique prediction_event_id");
        assertTrue(outRev2.predictionJson.contains("\"feature_revision\":2"));
        assertTrue(outRev2.predictionJson.contains(eventId1));

        System.out.println("✓ Supersession Semantics PASSED: Rev 2 (" + outRev2.predictionEventId + ") successfully supersedes Rev 1 (" + eventId1 + ")");
    }
}
