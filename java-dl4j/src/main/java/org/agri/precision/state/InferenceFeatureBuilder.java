package org.agri.precision.state;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.io.File;
import java.io.IOException;
import java.util.*;

/**
 * Builds 55 standardized tabular features and sequence tensor [1, 14, 7]
 * from FeatureStateStore history according to configs/feature_contract.yaml.
 */
public class InferenceFeatureBuilder {
    private final List<String> rawFeatureNames = new ArrayList<>();
    private final List<String> scaledFeatureNames = new ArrayList<>();
    private final Map<String, Double> scaleMeans = new HashMap<>();
    private final Map<String, Double> scaleStds = new HashMap<>();

    public InferenceFeatureBuilder(File contractFile) throws IOException {
        ObjectMapper mapper = new ObjectMapper(new YAMLFactory());
        JsonNode root = mapper.readTree(contractFile);
        JsonNode featuresNode = root.get("features");

        for (int i = 0; i < featuresNode.size(); i++) {
            JsonNode fNode = featuresNode.get(i);
            String name = fNode.get("name").asText();
            String scaledName = fNode.get("scaled_name").asText();
            double mean = fNode.get("scale_params").get("mean").asDouble();
            double std = fNode.get("scale_params").get("std").asDouble();

            rawFeatureNames.add(name);
            scaledFeatureNames.add(scaledName);
            scaleMeans.put(name, mean);
            scaleStds.put(name, std);
        }
    }

    public double[] scaleVector(double[] rawValues) {
        double[] scaled = new double[rawValues.length];
        for (int i = 0; i < rawValues.length; i++) {
            String name = rawFeatureNames.get(i);
            double m = scaleMeans.get(name);
            double s = scaleStds.get(name);
            scaled[i] = (rawValues[i] - m) / s;
        }
        return scaled;
    }

    public List<String> getRawFeatureNames() { return rawFeatureNames; }
    public List<String> getScaledFeatureNames() { return scaledFeatureNames; }
}
