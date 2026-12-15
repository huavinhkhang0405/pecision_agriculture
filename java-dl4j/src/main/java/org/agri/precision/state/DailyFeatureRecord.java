package org.agri.precision.state;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Map;
import java.util.TreeMap;

/**
 * Canonical Daily Feature Record (K3: daily-features Topic).
 * Implements the contract defined in configs/schemas/daily_feature_record.v1.json.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class DailyFeatureRecord implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @JsonProperty("schema_version")
    public String schemaVersion = "daily_feature_record.v1";

    @JsonProperty("cell_id")
    public int cellId;

    @JsonProperty("aggregation_date")
    public String aggregationDate;

    @JsonProperty("window_start")
    public String windowStart;

    @JsonProperty("window_end")
    public String windowEnd;

    @JsonProperty("revision")
    public int revision = 1;

    @JsonProperty("is_final")
    public boolean isFinal = true;

    @JsonProperty("source_watermark")
    public String sourceWatermark;

    @JsonProperty("primitives")
    public Map<String, Double> primitives;

    @JsonProperty("pipeline_version")
    public String pipelineVersion = "1.0.0";

    // Default constructor for Jackson
    public DailyFeatureRecord() {}

    public DailyFeatureRecord(int cellId, String aggregationDate, int revision, boolean isFinal, Map<String, Double> primitives) {
        this.cellId = cellId;
        this.aggregationDate = aggregationDate;
        this.revision = revision;
        this.isFinal = isFinal;
        this.primitives = primitives;
    }

    /**
     * Computes a deterministic SHA-256 payload hash of the primitives map.
     */
    public String computePayloadHash() {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            // Sort keys deterministically
            TreeMap<String, Double> sorted = new TreeMap<>(primitives != null ? primitives : Map.of());
            StringBuilder sb = new StringBuilder();
            for (Map.Entry<String, Double> e : sorted.entrySet()) {
                sb.append(e.getKey()).append(":").append(String.format("%.6f", e.getValue())).append(";");
            }
            byte[] hash = digest.digest(sb.toString().getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder();
            for (byte b : hash) {
                hex.append(String.format("%02x", b));
            }
            return hex.toString();
        } catch (Exception e) {
            return Integer.toHexString(primitives != null ? primitives.hashCode() : 0);
        }
    }

    public String toJson() {
        try {
            return MAPPER.writeValueAsString(this);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize DailyFeatureRecord to JSON", e);
        }
    }

    public static DailyFeatureRecord fromJson(String json) {
        try {
            return MAPPER.readValue(json, DailyFeatureRecord.class);
        } catch (Exception e) {
            throw new RuntimeException("Failed to deserialize DailyFeatureRecord from JSON: " + json, e);
        }
    }
}
