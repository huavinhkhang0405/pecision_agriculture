package org.agri.precision.router;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.agri.precision.models.Dl4jResidualLstmEngine;
import org.agri.precision.models.FastTreeEnsembleEngine;
import org.agri.precision.models.LinearResidualEngine;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.security.MessageDigest;
import java.util.HashMap;
import java.util.Map;
import java.util.Iterator;

/**
 * Model Registry managing loaded in-memory model engines.
 * Validates SHA-256 checksums before loading deployment artifacts (Fail-Fast).
 */
public class ModelRegistry {
    private final Map<String, Object> loadedModels = new HashMap<>();
    private final Map<String, String> expectedChecksums = new HashMap<>();

    public ModelRegistry(File registryYamlFile, File modelsDir) throws Exception {
        ObjectMapper mapper = new ObjectMapper(new YAMLFactory());
        JsonNode root = mapper.readTree(registryYamlFile);
        JsonNode modelsNode = root.get("models");

        Iterator<String> fieldNames = modelsNode.fieldNames();
        while (fieldNames.hasNext()) {
            String modelId = fieldNames.next();
            JsonNode mNode = modelsNode.get(modelId);
            String artifactFile = mNode.get("artifact_file").asText();
            String sha256 = mNode.get("sha256").asText();
            String modelType = mNode.get("model_type").asText();

            expectedChecksums.put(modelId, sha256);

            File artFile = new File(modelsDir, artifactFile);
            if (!artFile.exists()) {
                throw new IllegalStateException("Artifact file not found: " + artFile.getAbsolutePath());
            }

            // Verify SHA-256
            String computedHash = computeSha256(artFile);
            if (!computedHash.equalsIgnoreCase(sha256)) {
                throw new SecurityException("Artifact SHA-256 mismatch for " + modelId + "! Expected: " + sha256 + ", got: " + computedHash);
            }

            // Load Engine
            if ("LINEAR_RESIDUAL".equals(modelType)) {
                LinearResidualEngine engine = LinearResidualEngine.loadFromJson(artFile);
                loadedModels.put(modelId, engine);
            } else if ("RANDOM_FOREST_DIRECT".equals(modelType)) {
                FastTreeEnsembleEngine engine = FastTreeEnsembleEngine.loadFromJson(artFile, modelId, false);
                loadedModels.put(modelId, engine);
            } else if ("RANDOM_FOREST_RESIDUAL".equals(modelType)) {
                FastTreeEnsembleEngine engine = FastTreeEnsembleEngine.loadFromJson(artFile, modelId, true);
                loadedModels.put(modelId, engine);
            } else if ("DL4J_RESIDUAL_LSTM".equals(modelType)) {
                Dl4jResidualLstmEngine engine = Dl4jResidualLstmEngine.loadFromJson(artFile);
                loadedModels.put(modelId, engine);
            }
        }
    }

    public static String computeSha256(File file) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        try (FileInputStream fis = new FileInputStream(file)) {
            byte[] byteArray = new byte[8192];
            int bytesCount;
            while ((bytesCount = fis.read(byteArray)) != -1) {
                digest.update(byteArray, 0, bytesCount);
            }
        }
        byte[] bytes = digest.digest();
        StringBuilder sb = new StringBuilder();
        for (byte b : bytes) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }

    @SuppressWarnings("unchecked")
    public <T> T getModel(String modelId, Class<T> clazz) {
        Object obj = loadedModels.get(modelId);
        if (obj == null) {
            throw new IllegalArgumentException("Model not found in registry: " + modelId);
        }
        return (T) obj;
    }

    public boolean hasModel(String modelId) {
        return loadedModels.containsKey(modelId);
    }
}
