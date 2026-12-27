/*
 * ESP32 Capstone Environmental Monitor Firmware
 *
 * Architecture:
 *   - Secrets kept OUT of firmware: reads WiFi, MQTT credentials, and TLS CA
 *     cert from ESP32 Non-Volatile Storage (NVS) via `Preferences`.
 *     Provision once over serial (115200 baud) using:
 *       SET wifi_ssid <ssid>
 *       SET wifi_pass <password>
 *       SET mqtt_host <hostname>
 *       SET mqtt_port 8883
 *       SET mqtt_user <username>
 *       SET mqtt_pass <password>
 *       SET mqtt_ca_b64 <pem-or-use-secrets.h-in-bench-mode>
 *       STATUS
 *       REBOOT
 *   - Power management:
 *       * Deep sleep between samples (`esp_deep_sleep_start()`).
 *       * Battery voltage measured on ADC1 GPIO34 (100k/100k divider).
 *       * Adaptive interval: 60 s normal, 300 s when battery < 3.55 V.
 *       * RTC memory retains sequence counter and offline FIFO ring buffer.
 *   - Reliability:
 *       * Hardware Task Watchdog (WDT) prevents hangs on stalled sockets.
 *       * MQTT over TLS (`WiFiClientSecure`) with broker authentication.
 *       * Last Will and Testament (LWT) on `iot/<deviceId>/status`.
 *       * Exponential backoff with jitter on failed connect attempts.
 *       * Bounded FIFO ring buffer (drop-oldest) flushes in order on reconnect.
 *
 * NOTE: Standard Arduino PubSubClient publishes at QoS 0. For strict client-side
 * QoS 1 PUBACK gating on hardware, swap in `esp-mqtt` (ESP-IDF) or `AsyncMqttClient`.
 * This sketch has NOT been compiled or flashed in CI (no ESP32 toolchain attached).
 */

#include <Arduino.h>
#include <Preferences.h>
#include <WiFi.h>
#include <WiFiClientSecure.h>
#include <PubSubClient.h>
#include <esp_sleep.h>
#include <esp_task_wdt.h>

// Optional gitignored bench fallback (never committed).
#if __has_include("secrets.h")
  #include "secrets.h"
  #define HAS_BENCH_SECRETS 1
#else
  #define HAS_BENCH_SECRETS 0
#endif

// ---- Hardware & Power Constants ----
static const char*    DEVICE_ID              = "esp32-env-01";
static const uint8_t  BATTERY_ADC_PIN        = 34;       // 1:2 resistive divider
static const float    BATTERY_DIVIDER_RATIO  = 2.0f;
static const float    LOW_BATTERY_V          = 3.55f;
static const uint32_t NORMAL_SLEEP_SEC       = 60;
static const uint32_t POWER_SAVE_SLEEP_SEC   = 300;
static const uint32_t WDT_TIMEOUT_SEC        = 30;
static const uint32_t CONNECT_BUDGET_MS      = 15000;
static const uint32_t INITIAL_BACKOFF_MS     = 500;
static const uint32_t MAX_BACKOFF_MS         = 8000;
static const size_t   RTC_BUFFER_CAPACITY    = 32;

// ---- Telemetry Struct & RTC-Persistent FIFO Buffer ----
struct Reading {
  uint32_t seq;
  float tempC;
  float humidityPct;
  float batteryV;
  uint8_t batteryPct;
  int8_t rssiDbm;
  bool lowBattery;
  bool buffered;
};

RTC_DATA_ATTR uint32_t rtcNextSeq = 1;
RTC_DATA_ATTR Reading  rtcBuffer[RTC_BUFFER_CAPACITY];
RTC_DATA_ATTR size_t   rtcHead = 0;
RTC_DATA_ATTR size_t   rtcTail = 0;
RTC_DATA_ATTR size_t   rtcCount = 0;
RTC_DATA_ATTR uint32_t rtcDroppedCount = 0;

void bufferPush(const Reading& r) {
  if (rtcCount == RTC_BUFFER_CAPACITY) {
    // Drop-oldest policy preserves freshest readings and bounds RTC memory.
    rtcHead = (rtcHead + 1) % RTC_BUFFER_CAPACITY;
    rtcCount--;
    rtcDroppedCount++;
  }
  rtcBuffer[rtcTail] = r;
  rtcTail = (rtcTail + 1) % RTC_BUFFER_CAPACITY;
  rtcCount++;
}

bool bufferPeek(Reading& out) {
  if (rtcCount == 0) return false;
  out = rtcBuffer[rtcHead];
  return true;
}

void bufferPop() {
  if (rtcCount == 0) return;
  rtcHead = (rtcHead + 1) % RTC_BUFFER_CAPACITY;
  rtcCount--;
}

// ---- Runtime Config Loaded From NVS (No Hardcoded Secrets) ----
struct DeviceConfig {
  String wifiSsid;
  String wifiPass;
  String mqttHost;
  uint16_t mqttPort;
  String mqttUser;
  String mqttPass;
  String mqttCaCert;
  bool complete;
};

Preferences prefs;
DeviceConfig cfg;
WiFiClientSecure tlsClient;
PubSubClient mqtt(tlsClient);

DeviceConfig loadConfigFromNvs() {
  DeviceConfig c;
  prefs.begin("iot_secrets", true);
  c.wifiSsid   = prefs.getString("wifi_ssid", "");
  c.wifiPass   = prefs.getString("wifi_pass", "");
  c.mqttHost   = prefs.getString("mqtt_host", "");
  c.mqttPort   = prefs.getUShort("mqtt_port", 8883);
  c.mqttUser   = prefs.getString("mqtt_user", "");
  c.mqttPass   = prefs.getString("mqtt_pass", "");
  c.mqttCaCert = prefs.getString("mqtt_ca", "");
  prefs.end();

#if HAS_BENCH_SECRETS
  if (c.wifiSsid.isEmpty())   c.wifiSsid   = SECRET_WIFI_SSID;
  if (c.wifiPass.isEmpty())   c.wifiPass   = SECRET_WIFI_PASSWORD;
  if (c.mqttHost.isEmpty())   c.mqttHost   = SECRET_MQTT_HOST;
  if (c.mqttPort == 0)        c.mqttPort   = SECRET_MQTT_PORT;
  if (c.mqttUser.isEmpty())   c.mqttUser   = SECRET_MQTT_USER;
  if (c.mqttPass.isEmpty())   c.mqttPass   = SECRET_MQTT_PASS;
  if (c.mqttCaCert.isEmpty()) c.mqttCaCert = SECRET_MQTT_CA_CERT;
#endif

  c.complete = !c.wifiSsid.isEmpty() && !c.mqttHost.isEmpty() && !c.mqttUser.isEmpty();
  return c;
}

void handleProvisioningCommand(const String& line) {
  String trimmed = line;
  trimmed.trim();
  if (trimmed.isEmpty()) return;

  if (trimmed.equalsIgnoreCase("STATUS")) {
    Serial.printf("NVS configured: wifi_ssid=%s mqtt_host=%s:%u mqtt_user=%s secrets=%s\n",
                  cfg.wifiSsid.isEmpty() ? "(missing)" : "(set)",
                  cfg.mqttHost.c_str(),
                  cfg.mqttPort,
                  cfg.mqttUser.isEmpty() ? "(missing)" : "(set)",
                  cfg.mqttPass.isEmpty() ? "(missing)" : "[REDACTED]");
    return;
  }
  if (trimmed.equalsIgnoreCase("CLEAR")) {
    prefs.begin("iot_secrets", false);
    prefs.clear();
    prefs.end();
    Serial.println("Cleared all NVS secrets.");
    return;
  }
  if (trimmed.equalsIgnoreCase("REBOOT")) {
    Serial.println("Rebooting...");
    ESP.restart();
  }
  if (trimmed.startsWith("SET ")) {
    int sp = trimmed.indexOf(' ', 4);
    if (sp < 0) {
      Serial.println("Usage: SET <key> <value>");
      return;
    }
    String key = trimmed.substring(4, sp);
    String val = trimmed.substring(sp + 1);
    prefs.begin("iot_secrets", false);
    if (key == "mqtt_port") {
      prefs.putUShort("mqtt_port", (uint16_t)val.toInt());
    } else {
      prefs.putString(key.c_str(), val);
    }
    prefs.end();
    // Never echo secret values back to serial logs.
    Serial.printf("Saved NVS key '%s'\n", key.c_str());
    cfg = loadConfigFromNvs();
    return;
  }
  Serial.println("Commands: SET <key> <val> | STATUS | CLEAR | REBOOT");
}

void runProvisioningLoop() {
  Serial.println("Device not provisioned. No secrets stored in firmware.");
  Serial.println("Use serial CLI: SET wifi_ssid/wifi_pass/mqtt_host/mqtt_port/mqtt_user/mqtt_pass, then REBOOT.");
  while (true) {
    esp_task_wdt_reset();
    if (Serial.available()) {
      handleProvisioningCommand(Serial.readStringUntil('\n'));
    }
    delay(50);
  }
}

float readBatteryVoltage() {
  uint32_t mv = analogReadMilliVolts(BATTERY_ADC_PIN);
  return (mv / 1000.0f) * BATTERY_DIVIDER_RATIO;
}

uint8_t batteryVoltageToPct(float v) {
  float pct = ((v - 3.30f) / (4.20f - 3.30f)) * 100.0f;
  if (pct < 0.0f) return 0;
  if (pct > 100.0f) return 100;
  return (uint8_t)pct;
}

Reading sampleSensors() {
  Reading r;
  r.seq = rtcNextSeq++;
  // Replace with Adafruit_BME280 reads when wired on I2C (SDA=21, SCL=22).
  r.tempC = 23.4f + sinf(r.seq / 4.0f) * 1.6f;
  r.humidityPct = 52.5f + cosf(r.seq / 5.0f) * 4.5f;
  r.batteryV = readBatteryVoltage();
  r.batteryPct = batteryVoltageToPct(r.batteryV);
  r.rssiDbm = (WiFi.status() == WL_CONNECTED) ? (int8_t)WiFi.RSSI() : -100;
  r.lowBattery = r.batteryV > 1.0f && r.batteryV < LOW_BATTERY_V;
  r.buffered = true; // Marked false only when published live on first attempt.
  return r;
}

bool connectWithBackoff(uint32_t budgetMs) {
  uint32_t start = millis();
  uint32_t backoffMs = INITIAL_BACKOFF_MS;

  WiFi.mode(WIFI_STA);
  WiFi.begin(cfg.wifiSsid.c_str(), cfg.wifiPass.c_str());

  while (millis() - start < budgetMs) {
    esp_task_wdt_reset();
    if (WiFi.status() != WL_CONNECTED) {
      delay(200);
      continue;
    }

    if (!cfg.mqttCaCert.isEmpty()) {
      tlsClient.setCACert(cfg.mqttCaCert.c_str());
    }
    mqtt.setServer(cfg.mqttHost.c_str(), cfg.mqttPort);
    mqtt.setBufferSize(384);

    String statusTopic = String("iot/") + DEVICE_ID + "/status";
    String lwtPayload = String("{\"deviceId\":\"") + DEVICE_ID +
                        "\",\"status\":\"offline\",\"reason\":\"lwt-unexpected-disconnect\"}";

    if (mqtt.connect(
            DEVICE_ID,
            cfg.mqttUser.c_str(),
            cfg.mqttPass.c_str(),
            statusTopic.c_str(),
            1,
            true,
            lwtPayload.c_str())) {
      String onlinePayload = String("{\"deviceId\":\"") + DEVICE_ID + "\",\"status\":\"online\"}";
      mqtt.publish(statusTopic.c_str(), onlinePayload.c_str(), true);
      return true;
    }

    uint32_t jitter = (uint32_t)random(-(long)(backoffMs / 5), (long)(backoffMs / 5) + 1);
    delay(backoffMs + jitter);
    backoffMs = min(backoffMs * 2, MAX_BACKOFF_MS);
  }
  return false;
}

bool publishReading(const Reading& r, bool wasBuffered) {
  char payload[256];
  String topic = String("iot/") + DEVICE_ID + "/telemetry";
  snprintf(
    payload,
    sizeof(payload),
    "{\"deviceId\":\"%s\",\"seq\":%lu,\"tempC\":%.2f,\"humidityPct\":%.1f,"
    "\"batteryV\":%.3f,\"batteryPct\":%u,\"rssiDbm\":%d,\"powerMode\":\"%s\","
    "\"sleepIntervalSec\":%lu,\"buffered\":%s}",
    DEVICE_ID,
    (unsigned long)r.seq,
    r.tempC,
    r.humidityPct,
    r.batteryV,
    r.batteryPct,
    r.rssiDbm,
    r.lowBattery ? "power-save" : "normal",
    (unsigned long)(r.lowBattery ? POWER_SAVE_SLEEP_SEC : NORMAL_SLEEP_SEC),
    wasBuffered ? "true" : "false"
  );
  return mqtt.publish(topic.c_str(), payload, false);
}

void goToDeepSleep(uint32_t sleepSec) {
  mqtt.disconnect();
  WiFi.disconnect(true);
  WiFi.mode(WIFI_OFF);
  Serial.printf("Entering deep sleep for %lu s (queued=%u, dropped=%lu)\n",
                (unsigned long)sleepSec, (unsigned)rtcCount, (unsigned long)rtcDroppedCount);
  Serial.flush();
  esp_sleep_enable_timer_wakeup((uint64_t)sleepSec * 1000000ULL);
  esp_deep_sleep_start();
}

void setup() {
  Serial.begin(115200);
  delay(100);

  esp_task_wdt_init(WDT_TIMEOUT_SEC, true);
  esp_task_wdt_add(NULL);

  cfg = loadConfigFromNvs();
  if (!cfg.complete) {
    runProvisioningLoop();
  }

  // Sample immediately on wake and push into RTC buffer before turning on radio.
  Reading sample = sampleSensors();
  bool hadBacklog = (rtcCount > 0);
  bufferPush(sample);

  if (connectWithBackoff(CONNECT_BUDGET_MS)) {
    while (rtcCount > 0) {
      esp_task_wdt_reset();
      Reading head;
      if (!bufferPeek(head)) break;
      bool wasBuffered = hadBacklog || (head.seq != sample.seq);
      if (publishReading(head, wasBuffered)) {
        bufferPop();
        mqtt.loop();
      } else {
        break;
      }
    }
  } else {
    Serial.printf("Connect failed; %u reading(s) preserved in RTC buffer.\n", (unsigned)rtcCount);
  }

  uint32_t nextSleepSec = sample.lowBattery ? POWER_SAVE_SLEEP_SEC : NORMAL_SLEEP_SEC;
  goToDeepSleep(nextSleepSec);
}

void loop() {
  // Never reached: device completes one wake-sample-flush-sleep cycle per boot.
}
