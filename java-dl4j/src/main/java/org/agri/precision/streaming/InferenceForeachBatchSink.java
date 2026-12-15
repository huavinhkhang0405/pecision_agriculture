package org.agri.precision.streaming;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.agri.precision.recommendation.IrrigationRecommendationEstimator;
import org.agri.precision.router.ExecutorModelCache;
import org.agri.precision.router.PredictionRouter;
import org.agri.precision.state.DailyFeatureRecord;
import org.agri.precision.state.FeatureStateStore;
import org.agri.precision.state.InferenceFeatureBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.*;

/**
 * Phase 3: Distributed Real-Time Inference Micro-Batch Sink.
 * 
 * Rules Enforced:
 * - Triggered independently per cell when is_final == true.
 * - Uses ExecutorModelCache (lazy loading, thread-safe, SHA-256 verified).
 * - Enforces FeatureStateStore invariants STATE-01 to STATE-04.
 * - Emits versioned 3x3 prediction events with supersession semantics.
 */
public class InferenceForeachBatchSink implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger log = LoggerFactory.getLogger(InferenceForeachBatchSink.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String contractPath;
    private final String routingPath;
    private final String registryPath;
    private final String modelsDirPath;
    private final String profilePath;

    // Output event records collector (for testing or downstream Kafka production)
    public static class InferenceOutputRecord {
        public final String cellId;
        public final String forecastKey;
        public final String predictionEventId;
        public final String supersedesEventId;
        public final int revision;
        public final Map<String, Double> predictions;
        public final double rootzoneMoisture;
        public final boolean isWaterStress;
        public final double irrigationMm;
        public final String action;
        public final String predictionJson;
        public final String alertJson;

        public InferenceOutputRecord(String cellId, String forecastKey, String predictionEventId, String supersedesEventId,
                                     int revision, Map<String, Double> predictions, double rootzoneMoisture,
                                     boolean isWaterStress, double irrigationMm, String action, String predictionJson, String alertJson) {
            this.cellId = cellId;
            this.forecastKey = forecastKey;
            this.predictionEventId = predictionEventId;
            this.supersedesEventId = supersedesEventId;
            this.revision = revision;
            this.predictions = predictions;
            this.rootzoneMoisture = rootzoneMoisture;
            this.isWaterStress = isWaterStress;
            this.irrigationMm = irrigationMm;
            this.action = action;
            this.predictionJson = predictionJson;
            this.alertJson = alertJson;
        }
    }

    public InferenceForeachBatchSink(String contractPath, String routingPath, String registryPath, String modelsDirPath, String profilePath) {
        this.contractPath = contractPath;
        this.routingPath = routingPath;
        this.registryPath = registryPath;
        this.modelsDirPath = modelsDirPath;
        this.profilePath = profilePath;
    }

    /**
     * Processes a single finalized daily feature record.
     */
    public InferenceOutputRecord processFinalizedRecord(DailyFeatureRecord record, FeatureStateStore stateStore,
                                                       Map<Integer, Map<String, Double>> staticGisMap,
                                                       String previousEventId) throws Exception {
        if (!record.isFinal) {
            log.debug("Skipping unfinalized record for cell {} date {}", record.cellId, record.aggregationDate);
            return null;
        }

        // 1. Invariant-safe upsert into hot cache
        stateStore.upsertDailyRecord(record);

        // 2. Check if required history (min 8 days) is ready
        if (!stateStore.isReady(record.cellId)) {
            log.info("Cell #{}: buffer accumulating history ({}/8 days)", record.cellId, stateStore.getRecordCount(record.cellId));
            return null;
        }

        // 3. Retrieve exactly 8 days sorted history [t-7, t-6, ..., t]
        List<FeatureStateStore.DailyRecord> history = stateStore.getHistory(record.cellId, 8);
        FeatureStateStore.DailyRecord dayT = history.get(7); // current day t
        FeatureStateStore.DailyRecord dayTminus1 = history.get(6); // lag 1
        FeatureStateStore.DailyRecord dayTminus2 = history.get(5); // lag 2
        FeatureStateStore.DailyRecord dayTminus3 = history.get(4); // lag 3
        FeatureStateStore.DailyRecord dayTminus7 = history.get(0); // lag 7

        // 4. Construct 55 raw feature vector
        double[] raw55 = new double[55];

        // 00-01: Static GIS
        Map<String, Double> gis = staticGisMap != null ? staticGisMap.getOrDefault(record.cellId, Map.of("dist_tien_km", 50.0, "dist_hau_km", 50.0)) : Map.of();
        raw55[0] = gis.getOrDefault("dist_tien_km", 50.0);
        raw55[1] = gis.getOrDefault("dist_hau_km", 50.0);

        // 02-04: Calendar math
        LocalDate date = LocalDate.parse(record.aggregationDate, DateTimeFormatter.ISO_LOCAL_DATE);
        int doy = date.getDayOfYear();
        raw55[2] = Math.sin(2.0 * Math.PI * doy / 365.25);
        raw55[3] = Math.cos(2.0 * Math.PI * doy / 365.25);
        raw55[4] = date.getMonthValue();

        // 05-14: Current primitives at day t
        raw55[5] = dayT.metrics.getOrDefault("t2m", 25.0);
        raw55[6] = dayT.metrics.getOrDefault("d2m", 23.0);
        raw55[7] = dayT.metrics.getOrDefault("stl1", 26.0);
        raw55[8] = dayT.metrics.getOrDefault("stl2", 28.0);
        raw55[9] = dayT.metrics.getOrDefault("ssrd", 18.0);
        raw55[10] = dayT.metrics.getOrDefault("tp", 5.0);
        raw55[11] = dayT.metrics.getOrDefault("et0", 3.0);
        raw55[12] = dayT.metrics.getOrDefault("swvl1", 0.35);
        raw55[13] = dayT.metrics.getOrDefault("swvl2", 0.35);
        raw55[14] = dayT.metrics.getOrDefault("swvl3", 0.35);

        // 15-18: t2m lags
        raw55[15] = dayTminus1.metrics.getOrDefault("t2m", 25.0);
        raw55[16] = dayTminus2.metrics.getOrDefault("t2m", 25.0);
        raw55[17] = dayTminus3.metrics.getOrDefault("t2m", 25.0);
        raw55[18] = dayTminus7.metrics.getOrDefault("t2m", 25.0);

        // 19-22: tp lags
        raw55[19] = dayTminus1.metrics.getOrDefault("tp", 5.0);
        raw55[20] = dayTminus2.metrics.getOrDefault("tp", 5.0);
        raw55[21] = dayTminus3.metrics.getOrDefault("tp", 5.0);
        raw55[22] = dayTminus7.metrics.getOrDefault("tp", 5.0);

        // 23-26: ssrd lags
        raw55[23] = dayTminus1.metrics.getOrDefault("ssrd", 18.0);
        raw55[24] = dayTminus2.metrics.getOrDefault("ssrd", 18.0);
        raw55[25] = dayTminus3.metrics.getOrDefault("ssrd", 18.0);
        raw55[26] = dayTminus7.metrics.getOrDefault("ssrd", 18.0);

        // 27-30: et0 lags
        raw55[27] = dayTminus1.metrics.getOrDefault("et0", 3.0);
        raw55[28] = dayTminus2.metrics.getOrDefault("et0", 3.0);
        raw55[29] = dayTminus3.metrics.getOrDefault("et0", 3.0);
        raw55[30] = dayTminus7.metrics.getOrDefault("et0", 3.0);

        // 31-34: swvl1 lags
        raw55[31] = dayTminus1.metrics.getOrDefault("swvl1", 0.35);
        raw55[32] = dayTminus2.metrics.getOrDefault("swvl1", 0.35);
        raw55[33] = dayTminus3.metrics.getOrDefault("swvl1", 0.35);
        raw55[34] = dayTminus7.metrics.getOrDefault("swvl1", 0.35);

        // 35-38: swvl2 lags
        raw55[35] = dayTminus1.metrics.getOrDefault("swvl2", 0.35);
        raw55[36] = dayTminus2.metrics.getOrDefault("swvl2", 0.35);
        raw55[37] = dayTminus3.metrics.getOrDefault("swvl2", 0.35);
        raw55[38] = dayTminus7.metrics.getOrDefault("swvl2", 0.35);

        // 39-42: swvl3 lags
        raw55[39] = dayTminus1.metrics.getOrDefault("swvl3", 0.35);
        raw55[40] = dayTminus2.metrics.getOrDefault("swvl3", 0.35);
        raw55[41] = dayTminus3.metrics.getOrDefault("swvl3", 0.35);
        raw55[42] = dayTminus7.metrics.getOrDefault("swvl3", 0.35);

        // 43-46: tp rolling stats (3d = days 5,6,7; 7d = days 1..7)
        double tpSum3d = history.get(5).metrics.getOrDefault("tp", 0.0) + history.get(6).metrics.getOrDefault("tp", 0.0) + history.get(7).metrics.getOrDefault("tp", 0.0);
        double tpSum7d = 0.0;
        for (int i = 1; i <= 7; i++) tpSum7d += history.get(i).metrics.getOrDefault("tp", 0.0);
        raw55[43] = tpSum3d / 3.0;
        raw55[44] = tpSum3d;
        raw55[45] = tpSum7d / 7.0;
        raw55[46] = tpSum7d;

        // 47-50: et0 rolling stats
        double et0Sum3d = history.get(5).metrics.getOrDefault("et0", 0.0) + history.get(6).metrics.getOrDefault("et0", 0.0) + history.get(7).metrics.getOrDefault("et0", 0.0);
        double et0Sum7d = 0.0;
        for (int i = 1; i <= 7; i++) et0Sum7d += history.get(i).metrics.getOrDefault("et0", 0.0);
        raw55[47] = et0Sum3d / 3.0;
        raw55[48] = et0Sum3d;
        raw55[49] = et0Sum7d / 7.0;
        raw55[50] = et0Sum7d;

        // 51-52: t2m rolling stats
        double t2mSum3d = history.get(5).metrics.getOrDefault("t2m", 0.0) + history.get(6).metrics.getOrDefault("t2m", 0.0) + history.get(7).metrics.getOrDefault("t2m", 0.0);
        double t2mSum7d = 0.0;
        for (int i = 1; i <= 7; i++) t2mSum7d += history.get(i).metrics.getOrDefault("t2m", 0.0);
        raw55[51] = t2mSum3d / 3.0;
        raw55[52] = t2mSum7d / 7.0;

        // 53-54: water balance
        raw55[53] = tpSum3d - et0Sum3d;
        raw55[54] = tpSum7d - et0Sum7d;

        // 5. Scale vector
        InferenceFeatureBuilder builder = new InferenceFeatureBuilder(new File(contractPath));
        double[] scaledVector = builder.scaleVector(raw55);

        // 6. Execute Prediction Router via Executor-Local Lazy Cache
        PredictionRouter router = ExecutorModelCache.getOrCreateRouter(new File(routingPath), new File(registryPath), new File(modelsDirPath));
        double s1 = raw55[12], s2 = raw55[13], s3 = raw55[14];
        double[] y0 = new double[]{ s1, s2, s3, s1, s2, s3, s1, s2, s3 };

        // For SWVL1_T3 (Linear Residual) and SWVL1_T2 (DL4J LSTM), evaluate their engine predictions
        // Use router predict
        Map<String, Double> forecast = router.predict(raw55, y0, s1, s1);

        // 7. Execute Decision Policy Layer (Irrigation Estimator)
        IrrigationRecommendationEstimator estimator = new IrrigationRecommendationEstimator(new File(profilePath));
        double thetaRoot = forecast.getOrDefault("target_swvl2_t2", s2);
        IrrigationRecommendationEstimator.Recommendation rec = estimator.estimate(thetaRoot);

        // 8. Construct Output Event Identifiers
        String forecastKey = String.format("CELL_%03d|%s", record.cellId, record.aggregationDate);
        String eventIdInput = String.format("%d|%s|%d|1.0|1.0", record.cellId, record.aggregationDate, record.revision);
        String predictionEventId = computeHash(eventIdInput);

        // 9. Format JSON matching prediction.v1.json
        Map<String, Object> predPayload = new LinkedHashMap<>();
        predPayload.put("schema_version", "prediction.v1");
        predPayload.put("prediction_event_id", predictionEventId);
        predPayload.put("forecast_key", forecastKey);
        predPayload.put("cell_id", record.cellId);
        predPayload.put("forecast_date", record.aggregationDate);
        predPayload.put("feature_revision", record.revision);
        predPayload.put("supersedes_prediction_event_id", previousEventId);
        predPayload.put("is_current", true);
        predPayload.put("generated_at", java.time.Instant.now().toString());
        predPayload.put("architecture_version", "1.0");
        predPayload.put("feature_contract_version", "1.0");
        predPayload.put("model_registry_version", "1.0");

        Map<String, Map<String, Double>> matrix = new LinkedHashMap<>();
        matrix.put("SWVL1", Map.of("T+1", forecast.get("target_swvl1_t1"), "T+2", forecast.get("target_swvl1_t2"), "T+3", forecast.get("target_swvl1_t3")));
        matrix.put("SWVL2", Map.of("T+1", forecast.get("target_swvl2_t1"), "T+2", forecast.get("target_swvl2_t2"), "T+3", forecast.get("target_swvl2_t3")));
        matrix.put("SWVL3", Map.of("T+1", forecast.get("target_swvl3_t1"), "T+2", forecast.get("target_swvl3_t2"), "T+3", forecast.get("target_swvl3_t3")));
        predPayload.put("predictions", matrix);

        String predictionJson = MAPPER.writeValueAsString(predPayload);

        // 10. Format JSON matching irrigation_alert.v1.json
        Map<String, Object> alertPayload = new LinkedHashMap<>();
        alertPayload.put("schema_version", "irrigation_alert.v1");
        alertPayload.put("alert_event_id", computeHash(predictionEventId + "|alert"));
        alertPayload.put("cell_id", record.cellId);
        alertPayload.put("forecast_date", record.aggregationDate);
        alertPayload.put("feature_revision", record.revision);
        alertPayload.put("predicted_rootzone_moisture", rec.thetaRootzone);
        alertPayload.put("water_stress_flag", rec.isWaterStress);
        alertPayload.put("recommended_irrigation_mm", rec.recommendedIrrigationMm);
        alertPayload.put("action", rec.awdDecision);
        alertPayload.put("agronomic_profile", "rice_alluvial");
        alertPayload.put("generated_at", java.time.Instant.now().toString());

        String alertJson = MAPPER.writeValueAsString(alertPayload);

        return new InferenceOutputRecord(
                String.valueOf(record.cellId),
                forecastKey,
                predictionEventId,
                previousEventId,
                record.revision,
                forecast,
                rec.thetaRootzone,
                rec.isWaterStress,
                rec.recommendedIrrigationMm,
                rec.awdDecision,
                predictionJson,
                alertJson
        );
    }

    private String computeHash(String input) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(input.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder();
            for (byte b : hash) hex.append(String.format("%02x", b));
            return hex.toString();
        } catch (Exception e) {
            return Integer.toHexString(input.hashCode());
        }
    }
}
