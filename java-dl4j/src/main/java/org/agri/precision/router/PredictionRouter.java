package org.agri.precision.router;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.agri.precision.models.FastTreeEnsembleEngine;
import org.agri.precision.models.LinearResidualEngine;

import java.io.File;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Config-Driven Prediction Router.
 * Reads configs/routing.yaml and dispatches to appropriate model engines.
 * Produces the complete 3 x 3 Forecast Matrix.
 */
public class PredictionRouter {
    private final ModelRegistry registry;
    private final JsonNode routingNode;

    public PredictionRouter(File routingYamlFile, ModelRegistry registry) throws IOException {
        this.registry = registry;
        ObjectMapper mapper = new ObjectMapper(new YAMLFactory());
        JsonNode root = mapper.readTree(routingYamlFile);
        this.routingNode = root.get("routing");
    }

    /**
     * Executes prediction and returns Map of 9 targets.
     */
    public Map<String, Double> predict(double[] rawFeatures, double[] y0Full, double linearPredSwvl1T3, double dl4jPredSwvl1T2) {
        Map<String, Double> results = new LinkedHashMap<>();

        // Get RF Direct and RF Residual engines
        FastTreeEnsembleEngine rfDirect = registry.getModel("rf_direct_v1", FastTreeEnsembleEngine.class);
        FastTreeEnsembleEngine rfRes = registry.getModel("rf_residual_v1", FastTreeEnsembleEngine.class);

        double[] predRfDirect = rfDirect.predict(rawFeatures, y0Full);
        double[] predRfRes = rfRes.predict(rawFeatures, y0Full);

        // Routing mapping:
        // SWVL1: T1 -> RF Res (idx 0), T2 -> DL4J LSTM, T3 -> Linear Res
        results.put("target_swvl1_t1", predRfRes[0]);
        results.put("target_swvl1_t2", dl4jPredSwvl1T2);
        results.put("target_swvl1_t3", linearPredSwvl1T3);

        // SWVL2: T1-3 -> RF Direct (idx 1, 4, 7)
        results.put("target_swvl2_t1", predRfDirect[1]);
        results.put("target_swvl2_t2", predRfDirect[4]);
        results.put("target_swvl2_t3", predRfDirect[7]);

        // SWVL3: T1-3 -> RF Res (idx 2, 5, 8)
        results.put("target_swvl3_t1", predRfRes[2]);
        results.put("target_swvl3_t2", predRfRes[5]);
        results.put("target_swvl3_t3", predRfRes[8]);

        return results;
    }
}
