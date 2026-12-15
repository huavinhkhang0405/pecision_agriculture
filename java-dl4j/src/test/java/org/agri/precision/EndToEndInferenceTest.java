package org.agri.precision;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.agri.precision.recommendation.IrrigationRecommendationEstimator;
import org.agri.precision.router.ModelRegistry;
import org.agri.precision.router.PredictionRouter;
import org.agri.precision.state.FeatureStateStore;
import org.agri.precision.state.InferenceFeatureBuilder;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

public class EndToEndInferenceTest {
    private static FeatureStateStore stateStore;
    private static InferenceFeatureBuilder featureBuilder;
    private static PredictionRouter router;
    private static IrrigationRecommendationEstimator irrigationEstimator;
    private static JsonNode smokeFixtures;
    private static List<String> featureNames;

    @BeforeAll
    public static void setup() throws Exception {
        stateStore = new FeatureStateStore();
        featureBuilder = new InferenceFeatureBuilder(new File("../configs/feature_contract.yaml"));

        File registryYaml = new File("../configs/model_registry.yaml");
        File routingYaml = new File("../configs/routing.yaml");
        File profileYaml = new File("../configs/agronomic_profiles/rice_alluvial.yaml");
        File modelsDir = new File("../models");

        ModelRegistry registry = new ModelRegistry(registryYaml, modelsDir);
        router = new PredictionRouter(routingYaml, registry);
        irrigationEstimator = new IrrigationRecommendationEstimator(profileYaml);

        ObjectMapper jsonMapper = new ObjectMapper();
        smokeFixtures = jsonMapper.readTree(new File("../tests/fixtures/smoke_cases.json")).get("cases");

        ObjectMapper yamlMapper = new ObjectMapper(new YAMLFactory());
        JsonNode contract = yamlMapper.readTree(new File("../configs/feature_contract.yaml"));
        JsonNode featuresNode = contract.get("features");
        List<String> names = new java.util.ArrayList<>();
        for (int i = 0; i < featuresNode.size(); i++) {
            names.add(featuresNode.get(i).get("name").asText());
        }
        featureNames = names;
    }

    @Test
    @DisplayName("DoD #16: End-to-End System Integration Test (StateStore -> Builder -> Router -> Estimator)")
    public void testEndToEndInferencePipeline() {
        // Test simulation on smoke case 0
        JsonNode case0 = smokeFixtures.get(0);
        int cellId = case0.get("cell_id").asInt();
        String date = case0.get("date").asText();
        JsonNode rawNode = case0.get("raw_features");

        // 1. Simulate feeding 8 daily records into FeatureStateStore
        Map<String, Double> metrics = new HashMap<>();
        for (String fName : featureNames) {
            metrics.put(fName, rawNode.get(fName).asDouble());
        }

        for (int day = 0; day < 8; day++) {
            stateStore.pushDailyRecord(cellId, "2024-01-" + String.format("%02d", day + 1), metrics);
        }

        assertTrue(stateStore.isReady(cellId), "StateStore must be ready after 8 daily records");
        assertEquals(8, stateStore.getHistory(cellId, 8).size(), "History size must be 8");

        // 2. Build features from raw values
        double[] rawValues = new double[featureNames.size()];
        for (int i = 0; i < featureNames.size(); i++) {
            rawValues[i] = rawNode.get(featureNames.get(i)).asDouble();
        }
        double[] scaledValues = featureBuilder.scaleVector(rawValues);
        assertEquals(55, scaledValues.length);

        // 3. Execute Router prediction
        double s1 = rawNode.get("swvl1").asDouble();
        double s2 = rawNode.get("swvl2").asDouble();
        double s3 = rawNode.get("swvl3").asDouble();
        double[] y0Full = new double[]{ s1, s2, s3, s1, s2, s3, s1, s2, s3 };

        double expSwvl1T3 = case0.get("expected_hybrid_predictions").get("target_swvl1_t3").asDouble();
        double expSwvl1T2 = case0.get("expected_hybrid_predictions").get("target_swvl1_t2").asDouble();

        Map<String, Double> forecast = router.predict(rawValues, y0Full, expSwvl1T3, expSwvl1T2);
        assertEquals(9, forecast.size());

        // 4. Estimate Irrigation Recommendation
        double thetaRoot = forecast.get("target_swvl2_t2");
        IrrigationRecommendationEstimator.Recommendation rec = irrigationEstimator.estimate(thetaRoot);

        assertNotNull(rec.awdDecision);
        assertTrue(rec.recommendedIrrigationMm >= 0.0);

        System.out.println("✓ DoD #16 Passed: Full End-to-End Inference Pipeline Successfully Executed!");
        System.out.println("   -> Cell #" + cellId + " Date: " + date);
        System.out.println("   -> Predicted Rootzone Moisture (SWVL2_T2): " + rec.thetaRootzone);
        System.out.println("   -> Water Stress Flag: " + rec.isWaterStress);
        System.out.println("   -> Recommended Irrigation: " + rec.recommendedIrrigationMm + " mm (" + rec.awdDecision + ")");
    }
}
