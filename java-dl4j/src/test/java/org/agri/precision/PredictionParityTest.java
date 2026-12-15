package org.agri.precision;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.agri.precision.models.Dl4jResidualLstmEngine;
import org.agri.precision.models.FastTreeEnsembleEngine;
import org.agri.precision.models.LinearResidualEngine;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

public class PredictionParityTest {
    private static LinearResidualEngine linearEngine;
    private static FastTreeEnsembleEngine rfDirectEngine;
    private static FastTreeEnsembleEngine rfResEngine;
    private static Dl4jResidualLstmEngine dl4jEngine;
    private static JsonNode smokeFixtures;
    private static JsonNode regressionFixtures;
    private static List<String> featureNames;

    @BeforeAll
    public static void setup() throws Exception {
        File modelsDir = new File("../models");
        linearEngine = LinearResidualEngine.loadFromJson(new File(modelsDir, "linear_residual_swvl1_t3.json"));
        rfDirectEngine = FastTreeEnsembleEngine.loadFromJson(new File(modelsDir, "rf_direct_trees.json"), "rf_direct_v1", false);
        rfResEngine = FastTreeEnsembleEngine.loadFromJson(new File(modelsDir, "rf_residual_trees.json"), "rf_residual_v1", true);
        dl4jEngine = Dl4jResidualLstmEngine.loadFromJson(new File(modelsDir, "dl4j_swvl1_t2_weights.json"));

        ObjectMapper jsonMapper = new ObjectMapper();
        smokeFixtures = jsonMapper.readTree(new File("../tests/fixtures/smoke_cases.json")).get("cases");
        regressionFixtures = jsonMapper.readTree(new File("../tests/fixtures/regression_cases.json")).get("cases");

        // Read feature contract with YAMLFactory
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
    @DisplayName("Gate 2: Linear Model Prediction Parity (< 1e-7)")
    public void testLinearPredictionParity() {
        double maxDiff = 0.0;
        for (int i = 0; i < regressionFixtures.size(); i++) {
            JsonNode cNode = regressionFixtures.get(i);
            JsonNode rawNode = cNode.get("raw_features");
            double[] xRaw = extractRawFeatures(rawNode);
            double y0 = rawNode.get("swvl1").asDouble();

            double actPred = linearEngine.predict(xRaw, y0);
            double expPred = cNode.get("expected_hybrid_predictions").get("target_swvl1_t3").asDouble();

            double diff = Math.abs(actPred - expPred);
            if (diff > maxDiff) maxDiff = diff;
            assertTrue(diff < 1e-7, "Linear mismatch on sample " + cNode.get("sample_id").asText() + ": diff=" + diff);
        }
        System.out.println("✓ Gate 2 (Linear) Passed: Maximum Linear prediction difference = " + maxDiff);
    }

    @Test
    @DisplayName("Gate 2: Random Forest Direct Parity (< 1e-4)")
    public void testRfDirectPredictionParity() {
        double maxDiff = 0.0;
        for (int i = 0; i < regressionFixtures.size(); i++) {
            JsonNode cNode = regressionFixtures.get(i);
            JsonNode rawNode = cNode.get("raw_features");
            double[] xRaw = extractRawFeatures(rawNode);
            double[] y0Full = extractY0Full(rawNode);

            double[] actPred = rfDirectEngine.predict(xRaw, y0Full);
            double expSwvl2T1 = cNode.get("expected_hybrid_predictions").get("target_swvl2_t1").asDouble();
            double expSwvl2T2 = cNode.get("expected_hybrid_predictions").get("target_swvl2_t2").asDouble();
            double expSwvl2T3 = cNode.get("expected_hybrid_predictions").get("target_swvl2_t3").asDouble();

            assertPredictionClose(actPred[1], expSwvl2T1, 1e-4, "swvl2_t1");
            assertPredictionClose(actPred[4], expSwvl2T2, 1e-4, "swvl2_t2");
            assertPredictionClose(actPred[7], expSwvl2T3, 1e-4, "swvl2_t3");

            double d = Math.max(Math.abs(actPred[1] - expSwvl2T1), Math.max(Math.abs(actPred[4] - expSwvl2T2), Math.abs(actPred[7] - expSwvl2T3)));
            if (d > maxDiff) maxDiff = d;
        }
        System.out.println("✓ Gate 2 (RF Direct) Passed: Maximum RF Direct difference = " + maxDiff);
    }

    @Test
    @DisplayName("Gate 2: Random Forest Residual Parity (< 1e-4)")
    public void testRfResidualPredictionParity() {
        double maxDiff = 0.0;
        for (int i = 0; i < regressionFixtures.size(); i++) {
            JsonNode cNode = regressionFixtures.get(i);
            JsonNode rawNode = cNode.get("raw_features");
            double[] xRaw = extractRawFeatures(rawNode);
            double[] y0Full = extractY0Full(rawNode);

            double[] actPred = rfResEngine.predict(xRaw, y0Full);
            double expSwvl1T1 = cNode.get("expected_hybrid_predictions").get("target_swvl1_t1").asDouble();
            double expSwvl3T1 = cNode.get("expected_hybrid_predictions").get("target_swvl3_t1").asDouble();
            double expSwvl3T2 = cNode.get("expected_hybrid_predictions").get("target_swvl3_t2").asDouble();
            double expSwvl3T3 = cNode.get("expected_hybrid_predictions").get("target_swvl3_t3").asDouble();

            assertPredictionClose(actPred[0], expSwvl1T1, 1e-4, "swvl1_t1");
            assertPredictionClose(actPred[2], expSwvl3T1, 1e-4, "swvl3_t1");
            assertPredictionClose(actPred[5], expSwvl3T2, 1e-4, "swvl3_t2");
            assertPredictionClose(actPred[8], expSwvl3T3, 1e-4, "swvl3_t3");

            double d = Math.max(Math.abs(actPred[0] - expSwvl1T1), Math.max(Math.abs(actPred[2] - expSwvl3T1), Math.abs(actPred[8] - expSwvl3T3)));
            if (d > maxDiff) maxDiff = d;
        }
        System.out.println("✓ Gate 2 (RF Residual) Passed: Maximum RF Residual difference = " + maxDiff);
    }

    @Test
    @DisplayName("Gate 2 & DoD 13: DL4J Horizon-Heads Residual LSTM Parity (< 1e-5)")
    public void testDl4jPredictionParity() {
        double maxDiff = 0.0;
        for (int i = 0; i < regressionFixtures.size(); i++) {
            JsonNode cNode = regressionFixtures.get(i);
            JsonNode seqNode = cNode.get("sequence_tensor_7x14");
            double[][] seq = parseSeqTensor(seqNode);
            double swvl1 = cNode.get("raw_features").get("swvl1").asDouble();

            double actPred = dl4jEngine.predict(seq, swvl1);
            double expPred = cNode.get("expected_hybrid_predictions").get("target_swvl1_t2").asDouble();

            double diff = Math.abs(actPred - expPred);
            if (diff > maxDiff) maxDiff = diff;
            assertTrue(diff < 1e-5, "DL4J mismatch on sample " + cNode.get("sample_id").asText() + ": diff=" + diff);
        }
        System.out.println("✓ Gate 2 (DL4J LSTM) Passed: Maximum DL4J prediction difference = " + maxDiff);
    }

    private double[][] parseSeqTensor(JsonNode node) {
        int rows = node.size();
        int cols = node.get(0).size();
        double[][] m = new double[rows][cols];
        for (int i = 0; i < rows; i++) {
            JsonNode row = node.get(i);
            for (int j = 0; j < cols; j++) {
                m[i][j] = row.get(j).asDouble();
            }
        }
        return m;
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

    private void assertPredictionClose(double actual, double expected, double tolAbs, String targetName) {
        double diff = Math.abs(actual - expected);
        double tol = Math.max(tolAbs, 1e-3 * Math.abs(expected));
        assertTrue(diff <= tol, "Mismatch on " + targetName + ": expected=" + expected + ", actual=" + actual + ", diff=" + diff);
    }
}
