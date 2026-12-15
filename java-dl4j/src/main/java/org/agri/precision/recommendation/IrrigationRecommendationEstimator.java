package org.agri.precision.recommendation;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.io.File;
import java.io.IOException;

/**
 * Irrigation Recommendation Estimator.
 * Reads configs/agronomic_profiles/rice_alluvial.yaml.
 * Estimates basic irrigation deficit: I_rec = (1000 * Dr * max(0, FC - theta_root)) / efficiency
 */
public class IrrigationRecommendationEstimator {
    public static class Recommendation {
        public final double rootDepthM;
        public final double madThreshold;
        public final double fcThreshold;
        public final double thetaRootzone;
        public final boolean isWaterStress;
        public final double recommendedIrrigationMm;
        public final String awdDecision;

        public Recommendation(double dr, double mad, double fc, double theta, boolean stress, double recMm, String decision) {
            this.rootDepthM = dr;
            this.madThreshold = mad;
            this.fcThreshold = fc;
            this.thetaRootzone = theta;
            this.isWaterStress = stress;
            this.recommendedIrrigationMm = recMm;
            this.awdDecision = decision;
        }
    }

    private final double rootDepthM;
    private final double pwpThreshold;
    private final double madThreshold;
    private final double fcThreshold;
    private final double efficiency;
    private final double maxApplicationMm;

    public IrrigationRecommendationEstimator(File profileYamlFile) throws IOException {
        ObjectMapper mapper = new ObjectMapper(new YAMLFactory());
        JsonNode root = mapper.readTree(profileYamlFile);

        this.rootDepthM = root.get("root_depth").get("value").asDouble();
        this.pwpThreshold = root.get("theta_thresholds").get("pwp").get("value").asDouble();
        this.madThreshold = root.get("theta_thresholds").get("mad").get("value").asDouble();
        this.fcThreshold = root.get("theta_thresholds").get("fc").get("value").asDouble();
        this.efficiency = root.get("irrigation_rules").get("efficiency").get("value").asDouble();
        this.maxApplicationMm = root.get("irrigation_rules").get("max_application_mm").get("value").asDouble();
    }

    public Recommendation estimate(double thetaRootzone) {
        boolean isStress = thetaRootzone < madThreshold;
        double recMm = 0.0;
        String decision = "MAINTAIN_AWD_DRYING";

        if (isStress) {
            double deficit = Math.max(0.0, fcThreshold - thetaRootzone);
            recMm = (1000.0 * rootDepthM * deficit) / efficiency;
            recMm = Math.min(recMm, maxApplicationMm);
            decision = "TRIGGER_IRRIGATION";
        }

        return new Recommendation(
            rootDepthM, madThreshold, fcThreshold,
            Math.round(thetaRootzone * 10000.0) / 10000.0,
            isStress,
            Math.round(recMm * 100.0) / 100.0,
            decision
        );
    }
}
