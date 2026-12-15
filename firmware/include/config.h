#ifndef CONFIG_H
#define CONFIG_H

// ==============================================================================
// 🌾 MEKONG PRECISION AGRICULTURE — MACHINE A (EDGE SENSOR NODE CONFIG)
// Strict compliance with telemetry.v1.json & heartbeat.v1.json
// Grounded Physical Sensing: Temperature, Humidity, Solar, Rain, Soil Moisture
// ==============================================================================

// --- WiFi Settings ---
// For Wokwi Online Simulation: SSID "Wokwi-GUEST", Password ""
// For Physical ESP32 Hardware: Replace with your local WiFi credentials
#define WIFI_SSID             "Wokwi-GUEST"
#define WIFI_PASS             ""

// --- MQTT Broker Settings ---
// Public Cloud Broker (Works immediately in Wokwi browser without setup):
#define MQTT_BROKER           "broker.emqx.io"
#define MQTT_PORT             1883
// If running Mosquitto / aMQTT locally with Wokwi IoT Gateway, use:
// #define MQTT_BROKER        "host.wokwi.internal" 

#define MQTT_CLIENT_ID_PREFIX "edge_a01_wokwi"
#define MQTT_TOPIC_TELEMETRY  "edge/EDGE-A01/telemetry"
#define MQTT_TOPIC_HEARTBEAT  "edge/EDGE-A01/heartbeat"

// --- Metadata Contracts ---
#define DEVICE_ID             "EDGE-A01"
#define CELL_ID               "CELL_001"
#define RUN_ID                "demo-20261012-160000"
#define SCHEMA_TELEMETRY      "telemetry.v1"
#define SCHEMA_HEARTBEAT      "heartbeat.v1"
#define SOURCE_NAME           "WOKWI"

// --- Hardware Pin Definitions ---
#define PIN_DHT               15     // DHT22 Ambient Temperature & Relative Humidity
#define PIN_SOLAR_ADC         34     // Pyranometer / Solar Potentiometer (ADC 0..4095 -> 0..35 MJ/m2)
#define PIN_RAIN_ADC          35     // Tipping Bucket Rain Gauge Potentiometer (ADC 0..4095 -> 0..50 mm)
#define PIN_SOIL_ADC          32     // Capacitive Soil Moisture Sensor v1.2 (ADC 0..4095 -> 15..50% VWC)
#define PIN_LED_STATUS        2      // Onboard status/TX blink indicator

// --- Timing Intervals (Milliseconds) ---
#define TELEMETRY_INTERVAL_MS 2000   // Send sensor sample every 2 seconds
#define HEARTBEAT_INTERVAL_MS 5000   // Send health heartbeat every 5 seconds (DoD requirement)

// --- NTP Time Server ---
#define NTP_SERVER_1          "pool.ntp.org"
#define NTP_SERVER_2          "time.google.com"
#define GMT_OFFSET_SEC        0      // UTC zero offset for strict ISO-8601 UTC timestamps
#define DAYLIGHT_OFFSET_SEC   0

#endif // CONFIG_H
