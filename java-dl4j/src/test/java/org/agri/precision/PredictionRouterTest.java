package org.agri.precision;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.agri.precision.recommendation.IrrigationRecommendationEstimator;
import org.agri.precision.router.ModelRegistry;
import org.agri.precision.router.PredictionRouter;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

public class PredictionRouterTest {
    private static PredictionRouter router;
    private static IrrigationRecommendationEstimator irrigationEstimator;
    private static JsonNode smokeFixtures;
    private static List<String> featureNames;

    @BeforeAll
    public static void setup() throws Exception {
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
    @DisplayName("Gate 4 & DoD 14: Router Dispatches 9 Targets & Recommendation Estimator")
    public void testRouterForecastMatrixAndIrrigation() {
        for (int i = 0; i < smokeFixtures.size(); i++) {
            JsonNode cNode = smokeFixtures.get(i);
            JsonNode rawNode = cNode.get("raw_features");
            double[] xRaw = extractRawFeatures(rawNode);
            double[] y0Full = extractY0Full(rawNode);

            double expSwvl1T3 = cNode.get("expected_hybrid_predictions").get("target_swvl1_t3").asDouble();
            double expSwvl1T2 = cNode.get("expected_hybrid_predictions").get("target_swvl1_t2").asDouble();

            Map<String, Double> matrix = router.predict(xRaw, y0Full, expSwvl1T3, expSwvl1T2);
            assertEquals(9, matrix.size(), "Forecast matrix must have exactly 9 targets");

            // Verify Rootzone moisture (SWVL2_T2) recommendation
            double thetaRoot = matrix.get("target_swvl2_t2");
            IrrigationRecommendationEstimator.Recommendation rec = irrigationEstimator.estimate(thetaRoot);

            JsonNode expRec = cNode.get("expected_irrigation_recommendation");
            assertEquals(expRec.get("water_stress_flag").asBoolean(), rec.isWaterStress);
            assertEquals(expRec.get("awd_decision").asText(), rec.awdDecision);
            assertEquals(expRec.get("recommended_irrigation_mm").asDouble(), rec.recommendedIrrigationMm, 0.1);
        }
        System.out.println("✓ Gate 4 & DoD 14 Passed: PredictionRouter and Irrigation Estimator verified on all smoke cases!");
    }

    private double[] extractRawFeatures(JsonNode rawNode) {
        double[] x = new double[featureNames.size()];
        for (int i = 0; i < featureNames.size(); i++) {
            x[i] = rawNode.get(featureNames.get(i)).asDouble();
        }
        return x;
    }

    private double[] extractY0Full(JsonNode rawNode) {
        double s1 = rawNode.get("swvl1").asDouble();
        double s2 = rawNode.get("swvl2").asDouble();
        double s3 = rawNode.get("swvl3").asDouble();
        return new double[]{ s1, s2, s3, s1, s2, s3, s1, s2, s3 };
    }
}
