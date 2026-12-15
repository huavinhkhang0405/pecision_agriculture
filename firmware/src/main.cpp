#include <Arduino.h>
#include <WiFi.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>
#include <DHT.h>
#include <time.h>
#include "config.h"

// --- Global Objects ---
WiFiClient espClient;
PubSubClient mqttClient(espClient);
DHT dht(PIN_DHT, DHT22);

// --- State Variables ---
unsigned long lastTelemetryTime = 0;
unsigned long lastHeartbeatTime = 0;
uint64_t telemetrySequence = 0;
uint64_t heartbeatSequence = 0;
unsigned long startTimeMs = 0;
uint32_t publishedEventsTotal = 0;

// --- Helper: Format UTC ISO-8601 Timestamp ---
void getIsoUtcTimestamp(char* buffer, size_t maxLen) {
    time_t now;
    struct tm timeinfo;
    time(&now);
    gmtime_r(&now, &timeinfo);

    if (timeinfo.tm_year > (2020 - 1900)) {
        strftime(buffer, maxLen, "%Y-%m-%dT%H:%M:%S.000Z", &timeinfo);
    } else {
        unsigned long sec = millis() / 1000;
        snprintf(buffer, maxLen, "2026-10-12T16:%02lu:%02lu.000Z", (sec / 60) % 60, sec % 60);
    }
}

// --- WiFi Connection Manager ---
void setupWiFi() {
    Serial.println();
    Serial.print("[WiFi] Connecting to SSID: ");
    Serial.println(WIFI_SSID);

    WiFi.mode(WIFI_STA);
    WiFi.begin(WIFI_SSID, WIFI_PASS);

    int attempts = 0;
    while (WiFi.status() != WL_CONNECTED && attempts < 30) {
        delay(500);
        Serial.print(".");
        attempts++;
    }

    if (WiFi.status() == WL_CONNECTED) {
        Serial.println();
        Serial.print("[WiFi] Connected! IP: ");
        Serial.println(WiFi.localIP());
    } else {
        Serial.println();
        Serial.println("[WiFi] Connection timeout, continuing in offline simulation mode...");
    }
}

// --- NTP Time Synchronization ---
void setupTime() {
    Serial.println("[NTP] Initializing UTC time sync...");
    configTime(GMT_OFFSET_SEC, DAYLIGHT_OFFSET_SEC, NTP_SERVER_1, NTP_SERVER_2);
    
    struct tm timeinfo;
    int retry = 0;
    while (!getLocalTime(&timeinfo) && retry < 10) {
        Serial.print(".");
        delay(300);
        retry++;
    }
    Serial.println();
    if (retry < 10) {
        Serial.println("[NTP] UTC Time synchronized successfully!");
    } else {
        Serial.println("[NTP] Initial sync pending, will retry in background.");
    }
}

// --- MQTT Connection Manager ---
void reconnectMQTT() {
    if (WiFi.status() != WL_CONNECTED) return;

    while (!mqttClient.connected()) {
        Serial.print("[MQTT] Connecting to Broker: ");
        Serial.print(MQTT_BROKER);
        Serial.print(":");
        Serial.println(MQTT_PORT);

        String clientId = String(MQTT_CLIENT_ID_PREFIX) + "_" + String(random(0xffff), HEX);
        if (mqttClient.connect(clientId.c_str())) {
            Serial.println("[MQTT] Connected successfully as client: " + clientId);
            digitalWrite(PIN_LED_STATUS, HIGH);
            delay(100);
            digitalWrite(PIN_LED_STATUS, LOW);
        } else {
            Serial.print("[MQTT] Failed, rc=");
            Serial.print(mqttClient.state());
            Serial.println(" -> Retrying in 3 seconds...");
            delay(3000);
            break;
        }
    }
}

// --- Task: Publish Telemetry Event ---
void publishTelemetry() {
    telemetrySequence++;
    
    // 1. Read Physical & Microclimate Sensors
    float temp = dht.readTemperature();
    float hum = dht.readHumidity();

    if (isnan(temp)) temp = 29.5f; // Plausible Mekong ambient default
    if (isnan(hum)) hum = 78.0f;

    // Analog Solar Potentiometer (ADC 0..4095 -> 0..35.0 MJ/m2)
    int rawSolar = analogRead(PIN_SOLAR_ADC);
    float solar = (rawSolar / 4095.0f) * 35.0f;

    // Analog Rain Potentiometer (ADC 0..4095 -> 0..50.0 mm)
    int rawRain = analogRead(PIN_RAIN_ADC);
    float rain = (rawRain / 4095.0f) * 50.0f;
    if (rain < 0.5f) rain = 0.0f;

    // Capacitive Soil Moisture Sensor (ADC 0..4095 -> 15% to 50% Volumetric Water Content)
    int rawSoil = analogRead(PIN_SOIL_ADC);
    float soilVwc = 0.15f + ((float)rawSoil / 4095.0f) * 0.35f;

    // Determine AWD Agronomic Status
    const char* awdStatus = "OPTIMAL";
    if (soilVwc < 0.24f) {
        awdStatus = "CRITICAL_DRY (IRRIGATE)";
    } else if (soilVwc < 0.30f) {
        awdStatus = "WATCH (SAFE_DRYING)";
    }

    // 2. Format Strict JSON Schema (telemetry.v1)
    char timeBuf[32];
    getIsoUtcTimestamp(timeBuf, sizeof(timeBuf));

    char eventId[36];
    snprintf(eventId, sizeof(eventId), "evt-esp32-%08lu-%04x", (unsigned long)telemetrySequence, (unsigned int)random(0xffff));

    StaticJsonDocument<512> doc;
    doc["schema_version"] = SCHEMA_TELEMETRY;
    doc["run_id"]         = RUN_ID;
    doc["event_id"]       = eventId;
    doc["cell_id"]        = CELL_ID;
    doc["sequence"]       = telemetrySequence;
    doc["event_time"]     = timeBuf;
    doc["temperature_c"]  = round(temp * 10.0f) / 10.0f;
    doc["humidity_pct"]   = round(hum * 10.0f) / 10.0f;
    doc["solar_mj_m2"]    = round(solar * 10.0f) / 10.0f;
    doc["rain_mm"]        = round(rain * 10.0f) / 10.0f;
    doc["source"]         = SOURCE_NAME;

    char jsonBuffer[512];
    serializeJson(doc, jsonBuffer);

    // 3. Transmit via MQTT
    if (mqttClient.connected()) {
        digitalWrite(PIN_LED_STATUS, HIGH);
        bool ok = mqttClient.publish(MQTT_TOPIC_TELEMETRY, jsonBuffer);
        digitalWrite(PIN_LED_STATUS, LOW);

        if (ok) {
            publishedEventsTotal++;
            Serial.print("[TX Telemetry #");
            Serial.print(telemetrySequence);
            Serial.print("] Temp: ");
            Serial.print(temp, 1);
            Serial.print("C | Hum: ");
            Serial.print(hum, 1);
            Serial.print("% | Solar: ");
            Serial.print(solar, 1);
            Serial.print(" MJ/m2 | Rain: ");
            Serial.print(rain, 1);
            Serial.print(" mm | Soil VWC: ");
            Serial.print(soilVwc * 100.0f, 1);
            Serial.print("% -> ");
            Serial.println(awdStatus);
        } else {
            Serial.println("[TX Telemetry] Publish error!");
        }
    } else {
        Serial.print("[Offline Telemetry #");
        Serial.print(telemetrySequence);
        Serial.print("] Soil VWC: ");
        Serial.print(soilVwc * 100.0f, 1);
        Serial.print("% | Payload: ");
        Serial.println(String(jsonBuffer));
    }
}

// --- Task: Publish Health Heartbeat ---
void publishHeartbeat() {
    heartbeatSequence++;
    unsigned long uptimeSeconds = (millis() - startTimeMs) / 1000;
    float currentRateEps = (float)publishedEventsTotal / (uptimeSeconds > 0 ? uptimeSeconds : 1);

    char timeBuf[32];
    getIsoUtcTimestamp(timeBuf, sizeof(timeBuf));

    StaticJsonDocument<512> doc;
    doc["schema_version"]      = SCHEMA_HEARTBEAT;
    doc["device_id"]           = DEVICE_ID;
    doc["run_id"]              = RUN_ID;
    doc["timestamp"]           = timeBuf;
    doc["sequence"]            = heartbeatSequence;
    doc["uptime_s"]            = uptimeSeconds;
    doc["publish_rate_eps"]    = round(currentRateEps * 100.0f) / 100.0f;
    doc["queue_depth"]         = 0;
    doc["dropped_events_total"]= 0;
    doc["status"]              = "HEALTHY";

    char jsonBuffer[512];
    serializeJson(doc, jsonBuffer);

    if (mqttClient.connected()) {
        mqttClient.publish(MQTT_TOPIC_HEARTBEAT, jsonBuffer);
        Serial.print("[TX Heartbeat #");
        Serial.print(heartbeatSequence);
        Serial.print("] Uptime: ");
        Serial.print(uptimeSeconds);
        Serial.println("s | Status: HEALTHY");
    }
}

// --- Arduino Setup ---
void setup() {
    Serial.begin(115200);
    delay(500);

    Serial.println("\n=======================================================");
    Serial.println("🌾 MEKONG PRECISION AGRICULTURE — ESP32 WOKWI NODE");
    Serial.println("🚀 Grounded Sensing: DHT22 + Solar + Rain + Soil Moisture VWC");
    Serial.println("📡 Device ID: " + String(DEVICE_ID) + " | Cell: " + String(CELL_ID));
    Serial.println("=======================================================");

    pinMode(PIN_LED_STATUS, OUTPUT);
    digitalWrite(PIN_LED_STATUS, LOW);

    dht.begin();
    setupWiFi();
    setupTime();

    mqttClient.setServer(MQTT_BROKER, MQTT_PORT);
    mqttClient.setBufferSize(1024);

    startTimeMs = millis();
}

// --- Arduino Main Loop ---
void loop() {
    if (!mqttClient.connected()) {
        reconnectMQTT();
    }
    mqttClient.loop();

    unsigned long currentMillis = millis();

    // Telemetry cycle
    if (currentMillis - lastTelemetryTime >= TELEMETRY_INTERVAL_MS) {
        lastTelemetryTime = currentMillis;
        publishTelemetry();
    }

    // Heartbeat cycle
    if (currentMillis - lastHeartbeatTime >= HEARTBEAT_INTERVAL_MS) {
        lastHeartbeatTime = currentMillis;
        publishHeartbeat();
    }
}
