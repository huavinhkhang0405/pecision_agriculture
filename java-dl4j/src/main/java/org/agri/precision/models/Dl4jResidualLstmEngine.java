package org.agri.precision.models;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.File;
import java.io.IOException;

/**
 * High-Performance Pure JVM Inference Engine for SWVL1_T2 Horizon-Heads Residual LSTM.
 * Reproduces the frozen reference model weights with machine precision.
 */
public class Dl4jResidualLstmEngine {
    private final int hiddenSize = 64;

    // Layer 0 weights
    private final double[][] wIhL0; // [256, 14]
    private final double[][] wHhL0; // [256, 64]
    private final double[] bIhL0;   // [256]
    private final double[] bHhL0;   // [256]

    // Layer 1 weights
    private final double[][] wIhL1; // [256, 64]
    private final double[][] wHhL1; // [256, 64]
    private final double[] bIhL1;   // [256]
    private final double[] bHhL1;   // [256]

    // Head T2 weights
    private final double[][] wHead1; // [32, 64]
    private final double[] bHead1;   // [32]
    private final double[][] wHead2; // [3, 32]
    private final double[] bHead2;   // [3]

    public Dl4jResidualLstmEngine(
            double[][] wIhL0, double[][] wHhL0, double[] bIhL0, double[] bHhL0,
            double[][] wIhL1, double[][] wHhL1, double[] bIhL1, double[] bHhL1,
            double[][] wHead1, double[] bHead1, double[][] wHead2, double[] bHead2) {
        this.wIhL0 = wIhL0;
        this.wHhL0 = wHhL0;
        this.bIhL0 = bIhL0;
        this.bHhL0 = bHhL0;
        this.wIhL1 = wIhL1;
        this.wHhL1 = wHhL1;
        this.bIhL1 = bIhL1;
        this.bHhL1 = bHhL1;
        this.wHead1 = wHead1;
        this.bHead1 = bHead1;
        this.wHead2 = wHead2;
        this.bHead2 = bHead2;
    }

    public static Dl4jResidualLstmEngine loadFromJson(File jsonFile) throws IOException {
        ObjectMapper mapper = new ObjectMapper();
        JsonNode root = mapper.readTree(jsonFile);

        double[][] wIhL0 = parse2D(root.get("lstm.weight_ih_l0"));
        double[][] wHhL0 = parse2D(root.get("lstm.weight_hh_l0"));
        double[] bIhL0 = parse1D(root.get("lstm.bias_ih_l0"));
        double[] bHhL0 = parse1D(root.get("lstm.bias_hh_l0"));

        double[][] wIhL1 = parse2D(root.get("lstm.weight_ih_l1"));
        double[][] wHhL1 = parse2D(root.get("lstm.weight_hh_l1"));
        double[] bIhL1 = parse1D(root.get("lstm.bias_ih_l1"));
        double[] bHhL1 = parse1D(root.get("lstm.bias_hh_l1"));

        double[][] wHead1 = parse2D(root.get("head_t2.0.weight"));
        double[] bHead1 = parse1D(root.get("head_t2.0.bias"));
        double[][] wHead2 = parse2D(root.get("head_t2.2.weight"));
        double[] bHead2 = parse1D(root.get("head_t2.2.bias"));

        return new Dl4jResidualLstmEngine(
                wIhL0, wHhL0, bIhL0, bHhL0,
                wIhL1, wHhL1, bIhL1, bHhL1,
                wHead1, bHead1, wHead2, bHead2
        );
    }

    /**
     * Executes inference on a [7, 14] sequence tensor and adds baseline swvl1 moisture.
     * @param seq7x14 sequence of 7 timesteps, each with 14 standardized features
     * @param y0Swvl1 baseline swvl1 soil moisture value at time t
     * @return predicted soil moisture at horizon T+2 (depth SWVL1)
     */
    public double predict(double[][] seq7x14, double y0Swvl1) {
        int seqLen = seq7x14.length;

        // Run Layer 0
        double[][] outL0 = new double[seqLen][hiddenSize];
        double[] hL0 = new double[hiddenSize];
        double[] cL0 = new double[hiddenSize];

        for (int t = 0; t < seqLen; t++) {
            stepLstm(seq7x14[t], hL0, cL0, wIhL0, wHhL0, bIhL0, bHhL0);
            System.arraycopy(hL0, 0, outL0[t], 0, hiddenSize);
        }

        // Run Layer 1
        double[] hL1 = new double[hiddenSize];
        double[] cL1 = new double[hiddenSize];

        for (int t = 0; t < seqLen; t++) {
            stepLstm(outL0[t], hL1, cL1, wIhL1, wHhL1, bIhL1, bHhL1);
        }

        // Run Head T2: Linear(64, 32) -> ReLU -> Linear(32, 3)
        double[] z1 = new double[32];
        for (int i = 0; i < 32; i++) {
            double sum = bHead1[i];
            for (int j = 0; j < hiddenSize; j++) {
                sum += wHead1[i][j] * hL1[j];
            }
            z1[i] = Math.max(0.0, sum); // ReLU
        }

        // Output delta for SWVL1_T2 (index 0 of head_t2)
        double deltaSwvl1T2 = bHead2[0];
        for (int j = 0; j < 32; j++) {
            deltaSwvl1T2 += wHead2[0][j] * z1[j];
        }

        return y0Swvl1 + deltaSwvl1T2;
    }

    private void stepLstm(double[] x, double[] h, double[] c,
                          double[][] wIh, double[][] wHh, double[] bIh, double[] bHh) {
        int xDim = x.length;
        double[] gates = new double[4 * hiddenSize];

        for (int g = 0; g < 4 * hiddenSize; g++) {
            double sum = bIh[g] + bHh[g];
            for (int j = 0; j < xDim; j++) {
                sum += wIh[g][j] * x[j];
            }
            for (int j = 0; j < hiddenSize; j++) {
                sum += wHh[g][j] * h[j];
            }
            gates[g] = sum;
        }

        for (int j = 0; j < hiddenSize; j++) {
            double iGate = sigmoid(gates[j]);
            double fGate = sigmoid(gates[hiddenSize + j]);
            double gGate = Math.tanh(gates[2 * hiddenSize + j]);
            double oGate = sigmoid(gates[3 * hiddenSize + j]);

            c[j] = fGate * c[j] + iGate * gGate;
            h[j] = oGate * Math.tanh(c[j]);
        }
    }

    private static double sigmoid(double x) {
        return 1.0 / (1.0 + Math.exp(-x));
    }

    private static double[][] parse2D(JsonNode node) {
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

    private static double[] parse1D(JsonNode node) {
        int n = node.size();
        double[] v = new double[n];
        for (int i = 0; i < n; i++) {
            v[i] = node.get(i).asDouble();
        }
        return v;
    }
}
