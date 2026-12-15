package org.agri.precision.models;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.File;
import java.io.IOException;

/**
 * Pure Java O(1) Linear Residual Engine for SWVL1_T3.
 * Formula: y_hat = y0 + dotProduct(weights, x_raw) + intercept
 */
public class LinearResidualEngine {
    private final String modelId;
    private final String target;
    private final double[] weights;
    private final double intercept;

    public LinearResidualEngine(String modelId, String target, double[] weights, double intercept) {
        this.modelId = modelId;
        this.target = target;
        this.weights = weights;
        this.intercept = intercept;
    }

    public static LinearResidualEngine loadFromJson(File jsonFile) throws IOException {
        ObjectMapper mapper = new ObjectMapper();
        JsonNode root = mapper.readTree(jsonFile);
        String modelId = root.get("model_id").asText();
        String target = root.get("target").asText();
        double intercept = root.get("intercept").asDouble();

        JsonNode weightsNode = root.get("weights");
        double[] weights = new double[weightsNode.size()];
        for (int i = 0; i < weightsNode.size(); i++) {
            weights[i] = weightsNode.get(i).asDouble();
        }

        return new LinearResidualEngine(modelId, target, weights, intercept);
    }

    public double predict(double[] featuresRaw, double y0) {
        if (featuresRaw.length != weights.length) {
            throw new IllegalArgumentException(
                "Feature vector length mismatch: expected " + weights.length + ", got " + featuresRaw.length
            );
        }
        double dot = 0.0;
        for (int i = 0; i < weights.length; i++) {
            dot += weights[i] * featuresRaw[i];
        }
        return y0 + dot + intercept;
    }

    public String getModelId() { return modelId; }
    public String getTarget() { return target; }
    public double[] getWeights() { return weights; }
    public double getIntercept() { return intercept; }
}
