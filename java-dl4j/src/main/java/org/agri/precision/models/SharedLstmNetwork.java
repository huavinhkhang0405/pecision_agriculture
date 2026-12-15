package org.agri.precision.models;

import org.deeplearning4j.nn.conf.ComputationGraphConfiguration;
import org.deeplearning4j.nn.conf.NeuralNetConfiguration;
import org.deeplearning4j.nn.conf.inputs.InputType;
import org.deeplearning4j.nn.conf.layers.DenseLayer;
import org.deeplearning4j.nn.conf.layers.LSTM;
import org.deeplearning4j.nn.conf.layers.OutputLayer;
import org.deeplearning4j.nn.graph.ComputationGraph;
import org.deeplearning4j.nn.weights.WeightInit;
import org.deeplearning4j.util.ModelSerializer;
import org.nd4j.linalg.activations.Activation;
import org.nd4j.linalg.learning.config.Adam;
import org.nd4j.linalg.lossfunctions.LossFunctions;

import java.io.File;
import java.io.IOException;

/**
 * Shared LSTM + Spatial Embedding Architecture in Deeplearning4J.
 * 
 * Mô hình giải quyết bài toán dự báo độ ẩm đất đa tầng (0-7cm, 7-28cm, 28-100cm)
 * tại các chân trời dự báo T+1, T+2, T+3 cho 116 ô không gian tại An Giang & Đồng Tháp.
 * 
 * Kiến trúc:
 * 1. Khung xương tuần hoàn chia sẻ (Shared LSTM Backbone):
 *    - Toàn bộ 116 ô không gian dùng chung bộ trọng số LSTM -> Tận dụng ~338.000 lát cắt dữ liệu.
 * 2. Lớp nhúng không gian học được (Learnable Spatial Embedding):
 *    - Mỗi ô có 1 vector nhúng không gian d chiều để phân biệt đặc thù thổ nhưỡng/thủy văn từng ô.
 * 3. Đầu ra đa bước, đa tầng đất (Multi-horizon, Multi-depth):
 *    - 9 units dự báo: [swvl1_t1, swvl2_t1, swvl3_t1, swvl1_t2, swvl2_t2, swvl3_t2, swvl1_t3, swvl2_t3, swvl3_t3].
 */
public class SharedLstmNetwork {

    private final int numCells;
    private final int spatialEmbeddingDim;
    private final int sequenceFeatures;
    private final int lstmHidden1;
    private final int lstmHidden2;
    private final int numOutputs;
    private final double learningRate;

    private ComputationGraph network;

    public SharedLstmNetwork(int numCells, int spatialEmbeddingDim, int sequenceFeatures,
                             int lstmHidden1, int lstmHidden2, int numOutputs, double learningRate) {
        this.numCells = numCells;
        this.spatialEmbeddingDim = spatialEmbeddingDim;
        this.sequenceFeatures = sequenceFeatures;
        this.lstmHidden1 = lstmHidden1;
        this.lstmHidden2 = lstmHidden2;
        this.numOutputs = numOutputs;
        this.learningRate = learningRate;
    }

    public static SharedLstmNetwork createDefault() {
        return new SharedLstmNetwork(
                116,    // 116 land cells
                8,      // 8-dimensional spatial embedding
                55,     // 55 meteorological & soil feature inputs
                64,     // LSTM layer 1 units
                32,     // LSTM layer 2 units
                9,      // 9 target outputs (3 horizons x 3 soil depths)
                0.002   // Adam learning rate
        );
    }

    /**
     * Khởi tạo cấu hình ComputationGraph cho Shared LSTM.
     */
    public ComputationGraph buildNetwork() {
        // Tổng số chiều đặc trưng đầu vào sau khi kết hợp thời gian + không gian
        int totalInputDim = sequenceFeatures + spatialEmbeddingDim;

        ComputationGraphConfiguration conf = new NeuralNetConfiguration.Builder()
                .seed(42)
                .updater(new Adam(learningRate))
                .weightInit(WeightInit.XAVIER)
                .graphBuilder()
                .addInputs("features_input")
                // Layer 1: LSTM chia sẻ trọng số
                .addLayer("lstm_layer1", new LSTM.Builder()
                        .nIn(totalInputDim)
                        .nOut(lstmHidden1)
                        .activation(Activation.TANH)
                        .dropOut(0.1)
                        .build(), "features_input")
                // Layer 2: LSTM tầng sâu
                .addLayer("lstm_layer2", new LSTM.Builder()
                        .nIn(lstmHidden1)
                        .nOut(lstmHidden2)
                        .activation(Activation.TANH)
                        .build(), "lstm_layer1")
                // Lớp Dense tinh chỉnh đặc trưng phi tuyến
                .addLayer("dense_fusion", new DenseLayer.Builder()
                        .nIn(lstmHidden2)
                        .nOut(32)
                        .activation(Activation.RELU)
                        .build(), "lstm_layer2")
                // Lớp Output 9 targets
                .addLayer("output", new OutputLayer.Builder(LossFunctions.LossFunction.MSE)
                        .nIn(32)
                        .nOut(numOutputs)
                        .activation(Activation.IDENTITY)
                        .build(), "dense_fusion")
                .setOutputs("output")
                .setInputTypes(InputType.feedForward(totalInputDim))
                .build();

        this.network = new ComputationGraph(conf);
        this.network.init();
        return this.network;
    }

    public void saveModel(File file) throws IOException {
        ModelSerializer.writeModel(this.network, file, true);
    }

    public static ComputationGraph loadModel(File file) throws IOException {
        return ModelSerializer.restoreComputationGraph(file);
    }

    public ComputationGraph getNetwork() {
        return network;
    }
}
