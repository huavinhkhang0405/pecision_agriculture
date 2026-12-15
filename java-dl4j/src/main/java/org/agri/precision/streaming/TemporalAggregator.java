package org.agri.precision.streaming;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import static org.apache.spark.sql.functions.*;

/**
 * Temporal Aggregator Component (Spark Structured Streaming).
 * 
 * Giải quyết bài toán lệch pha thời gian (Temporal Frequency Mismatch):
 * - Dữ liệu IoT từ Wokwi ESP32 gửi qua MQTT -> Kafka có chu kỳ cao tần (1-5 phút/mẫu).
 * - Mô hình DL4J dự báo theo chu kỳ ngày (1 ngày/bước).
 * 
 * Temporal Aggregator tổng hợp các bản tin IoT trong cửa sổ 24 giờ (Tumbling / Sliding Window)
 * thành vector đặc trưng ngày hoàn chỉnh:
 * - Nhiệt độ không khí: mean, min, max
 * - Độ ẩm không khí: mean
 * - Nhiệt độ tầng đất: mean, min, max
 * - Độ ẩm đất bề mặt quan trắc: mean, delta
 */
public class TemporalAggregator {

    private final String kafkaBootstrapServers;
    private final String kafkaTopic;
    private final String checkpointLocation;

    public TemporalAggregator(String kafkaBootstrapServers, String kafkaTopic, String checkpointLocation) {
        this.kafkaBootstrapServers = kafkaBootstrapServers;
        this.kafkaTopic = kafkaTopic;
        this.checkpointLocation = checkpointLocation;
    }

    public static StructType getIotSchema() {
        return new StructType()
                .add("device_id", DataTypes.StringType, false)
                .add("cell_id", DataTypes.IntegerType, false)
                .add("timestamp", DataTypes.TimestampType, false)
                .add("air_temperature", DataTypes.DoubleType, false)
                .add("air_humidity", DataTypes.DoubleType, false)
                .add("soil_temperature", DataTypes.DoubleType, false)
                .add("soil_moisture", DataTypes.DoubleType, false);
    }

    public StreamingQuery startAggregationPipeline(SparkSession spark) throws Exception {
        StructType iotSchema = getIotSchema();

        // 1. Đọc stream từ Kafka
        Dataset<Row> rawKafkaStream = spark.readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", kafkaBootstrapServers)
                .option("subscribe", kafkaTopic)
                .option("startingOffsets", "latest")
                .load();

        // 2. Parse JSON payload theo iotSchema
        Dataset<Row> parsedStream = rawKafkaStream
                .selectExpr("CAST(value AS STRING) as json_val")
                .select(from_json(col("json_val"), iotSchema).as("data"))
                .select("data.*")
                .withWatermark("timestamp", "2 hours"); // Watermark xử lý dữ liệu đến trễ

        // 3. Thực hiện gom nhóm cửa sổ thời gian 24 giờ (Tumbling Window)
        Dataset<Row> dailyAggregations = parsedStream
                .groupBy(
                        window(col("timestamp"), "24 hours", "24 hours"),
                        col("cell_id"),
                        col("device_id")
                )
                .agg(
                        avg("air_temperature").as("t2m_daily_mean"),
                        min("air_temperature").as("t2m_daily_min"),
                        max("air_temperature").as("t2m_daily_max"),
                        avg("air_humidity").as("humidity_daily_mean"),
                        avg("soil_temperature").as("soil_temp_daily_mean"),
                        avg("soil_moisture").as("soil_moist_daily_mean"),
                        count("*").as("sample_count")
                );

        // 4. Xuất kết quả đã tổng hợp ra console hoặc downstream Kafka topic cho DL4J inference
        return dailyAggregations.writeStream()
                .outputMode("update")
                .format("console")
                .option("truncate", "false")
                .option("checkpointLocation", checkpointLocation)
                .trigger(Trigger.ProcessingTime("10 seconds"))
                .start();
    }
}
