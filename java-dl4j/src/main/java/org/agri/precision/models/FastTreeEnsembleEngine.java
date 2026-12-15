package org.agri.precision.models;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Pure Java High-Performance Tree Ensemble Evaluator.
 * Reads JSON serialized decision trees from scikit-learn.
 * Traverses trees with exact 64-bit IEEE 754 precision.
 */
public class FastTreeEnsembleEngine {
    private final String modelId;
    private final boolean isResidual;
    private final int numEstimators;
    private final int numFeatures;
    private final List<DecisionTree> trees;

    public static class DecisionTree {
        public final int[] childrenLeft;
        public final int[] childrenRight;
        public final int[] feature;
        public final double[] threshold;
        public final double[][] value; // [nodeCount][n_outputs]

        public DecisionTree(int[] left, int[] right, int[] feat, double[] thresh, double[][] val) {
            this.childrenLeft = left;
            this.childrenRight = right;
            this.feature = feat;
            this.threshold = thresh;
            this.value = val;
        }

        public double[] predict(double[] x) {
            int node = 0;
            while (childrenLeft[node] != -1) {
                int fIdx = feature[node];
                if (x[fIdx] <= threshold[node]) {
                    node = childrenLeft[node];
                } else {
                    node = childrenRight[node];
                }
            }
            return value[node];
        }
    }

    public FastTreeEnsembleEngine(String modelId, boolean isResidual, int numEstimators, int numFeatures, List<DecisionTree> trees) {
        this.modelId = modelId;
        this.isResidual = isResidual;
        this.numEstimators = numEstimators;
        this.numFeatures = numFeatures;
        this.trees = trees;
    }

    public static FastTreeEnsembleEngine loadFromJson(File jsonFile, String modelId, boolean isResidual) throws IOException {
        ObjectMapper mapper = new ObjectMapper();
        JsonNode root = mapper.readTree(jsonFile);
        int nEstimators = root.get("n_estimators").asInt();
        int nFeatures = root.get("n_features").asInt();

        JsonNode treesNode = root.get("trees");
        List<DecisionTree> treeList = new ArrayList<>(treesNode.size());

        for (int i = 0; i < treesNode.size(); i++) {
            JsonNode tNode = treesNode.get(i);
            int nodeCount = tNode.get("node_count").asInt();

            int[] left = new int[nodeCount];
            int[] right = new int[nodeCount];
            int[] feat = new int[nodeCount];
            double[] thresh = new double[nodeCount];

            JsonNode leftNode = tNode.get("children_left");
            JsonNode rightNode = tNode.get("children_right");
            JsonNode featNode = tNode.get("feature");
            JsonNode threshNode = tNode.get("threshold");
            JsonNode valNode = tNode.get("value");

            int nOutputs = valNode.get(0).size();
            double[][] val = new double[nodeCount][nOutputs];

            for (int n = 0; n < nodeCount; n++) {
                left[n] = leftNode.get(n).asInt();
                right[n] = rightNode.get(n).asInt();
                feat[n] = featNode.get(n).asInt();
                thresh[n] = threshNode.get(n).asDouble();
                JsonNode nVal = valNode.get(n);
                for (int o = 0; o < nOutputs; o++) {
                    val[n][o] = nVal.get(o).asDouble();
                }
            }
            treeList.add(new DecisionTree(left, right, feat, thresh, val));
        }

        return new FastTreeEnsembleEngine(modelId, isResidual, nEstimators, nFeatures, treeList);
    }

    /**
     * Predict raw forest output (averaging over all trees).
     */
    public double[] predictRaw(double[] features) {
        int nOutputs = trees.get(0).value[0].length;
        double[] avg = new double[nOutputs];
        for (DecisionTree t : trees) {
            double[] p = t.predict(features);
            for (int o = 0; o < nOutputs; o++) {
                avg[o] += p[o];
            }
        }
        for (int o = 0; o < nOutputs; o++) {
            avg[o] /= trees.size();
        }
        return avg;
    }

    /**
     * Predict full moisture vector. If isResidual, adds y0 to delta predictions.
     */
    public double[] predict(double[] features, double[] y0Full) {
        double[] raw = predictRaw(features);
        if (!isResidual) {
            return raw;
        }
        double[] out = new double[raw.length];
        for (int i = 0; i < raw.length; i++) {
            out[i] = y0Full[i] + raw[i];
        }
        return out;
    }

    public String getModelId() { return modelId; }
    public boolean isResidual() { return isResidual; }
    public int getNumEstimators() { return numEstimators; }
    public int getNumFeatures() { return numFeatures; }
    public List<DecisionTree> getTrees() { return trees; }
}
