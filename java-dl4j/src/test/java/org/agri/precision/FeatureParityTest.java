package org.agri.precision;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.agri.precision.state.InferenceFeatureBuilder;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.Iterator;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

public class FeatureParityTest {
    private static InferenceFeatureBuilder featureBuilder;
    private static JsonNode smokeFixtures;
    private static JsonNode regressionFixtures;

    @BeforeAll
    public static void setup() throws Exception {
        File contractFile = new File("../configs/feature_contract.yaml");
        featureBuilder = new InferenceFeatureBuilder(contractFile);

        ObjectMapper mapper = new ObjectMapper();
        smokeFixtures = mapper.readTree(new File("../tests/fixtures/smoke_cases.json")).get("cases");
        regressionFixtures = mapper.readTree(new File("../tests/fixtures/regression_cases.json")).get("cases");
    }

    @Test
    @DisplayName("Gate 4.5: Feature Standardization Parity on Smoke Cases (< 1e-6)")
    public void testSmokeFeatureParity() {
        assertFeatureParityOnCases(smokeFixtures, 1e-6);
    }

    @Test
    @DisplayName("Gate 4.5: Feature Standardization Parity on 100 Regression Cases (< 1e-6)")
    public void testRegressionFeatureParity() {
        assertFeatureParityOnCases(regressionFixtures, 1e-6);
    }

    private void assertFeatureParityOnCases(JsonNode casesNode, double tolerance) {
        List<String> rawNames = featureBuilder.getRawFeatureNames();
        List<String> scaledNames = featureBuilder.getScaledFeatureNames();
        double maxAbsDiff = 0.0;

        for (int i = 0; i < casesNode.size(); i++) {
            JsonNode cNode = casesNode.get(i);
            JsonNode rawNode = cNode.get("raw_features");
            JsonNode expScaledNode = cNode.get("scaled_features");

            double[] rawValues = new double[rawNames.size()];
            for (int k = 0; k < rawNames.size(); k++) {
                rawValues[k] = rawNode.get(rawNames.get(k)).asDouble();
            }

            double[] actScaled = featureBuilder.scaleVector(rawValues);

            for (int k = 0; k < scaledNames.size(); k++) {
                String sName = scaledNames.get(k);
                double expVal = expScaledNode.get(sName).asDouble();
                double diff = Math.abs(actScaled[k] - expVal);
                if (diff > maxAbsDiff) {
                    maxAbsDiff = diff;
                }
                assertTrue(diff <= tolerance,
                    "Feature mismatch on sample " + cNode.get("sample_id").asText() +
                    ", feature: " + sName + ", expected: " + expVal + ", actual: " + actScaled[k] + ", diff: " + diff
                );
            }
        }
        System.out.println("✓ Gate 4.5 Passed: Maximum feature standardization difference = " + maxAbsDiff);
    }
}
