# Complete IoT System — Environmental Monitor (Capstone)

End-to-end Embedded Systems & IoT capstone implementing the full chain from **edge device → authenticated MQTT transport → live human-readable dashboard**, with power management, reliability, and strict secrets hygiene.

![System Architecture Diagram](docs/system-diagram.svg)

## What It Includes

- **Device (`firmware/` + `src/device.js`)**
  - ESP32 firmware ([`firmware/esp32_env_monitor/esp32_env_monitor.ino`](firmware/esp32_env_monitor/esp32_env_monitor.ino)) with BME280-ready telemetry, LiPo battery voltage divider reading, RTC-memory FIFO buffer, deep sleep, adaptive power-save mode, hardware task watchdog (`esp_task_wdt`), MQTT over TLS, and NVS secret provisioning.
  - Matching runnable simulator ([`src/device.js`](src/device.js)) so reviewers can run the entire system locally with zero hardware or external installs.
- **Transport (`src/broker.js` + `src/mqtt-protocol.js`)**
  - Minimal zero-dependency MQTT 3.1.1 broker with **username/password authentication** (`crypto.timingSafeEqual`), optional **TLS** (`MQTT_TLS=true`), **QoS 1 `PUBACK`**, retained messages, and **Last Will and Testament (LWT)** offline detection on `iot/<deviceId>/status`.
- **Dashboard (`src/ingest.js` + `src/server.js` + `public/`)**
  - Deduplicating ingest service + HTTP/SSE server serving a responsive live web dashboard (`http://127.0.0.1:3000`) with device status pills (LWT-driven), battery bar & power-save indicator, inline SVG time-series charts, system event feed, and a one-click **Simulate Outage (6s)** button.
- **Power & reliability considered**
  - Duty-cycled deep sleep + adaptive 5× longer sleep interval below `3.55V`, hardware watchdog, bounded `drop-oldest` FIFO buffer, atomic JSONL persistence, ACK-gated QoS 1 drain (`DUP=1` retry), exponential backoff with jitter, and subscriber `(deviceId, seq)` deduplication.
- **Secrets kept out of firmware**
  - Zero hardcoded WiFi/MQTT credentials or private keys in source or `.ino`.
  - ESP32 loads credentials at runtime from **NVS (`Preferences`)** via serial CLI (`SET`, `STATUS`, `CLEAR`, `REBOOT`). Optional bench-testing fallback uses gitignored `secrets.h` (template: [`secrets.h.example`](firmware/esp32_env_monitor/secrets.h.example)).
  - Local Node.js stack loads `.env` (template: [`.env.example`](.env.example)), redacts passwords in logs, and generates an ephemeral CSPRNG secret in memory when `.env` is absent.
  - Automated secret-hygiene check runs inside `npm test`.

## System Diagram

```mermaid
flowchart LR
    subgraph Edge["1. Device (ESP32 / src/device.js)"]
        Sensors["BME280 + Battery ADC"] --> Firmware["Deep Sleep + WDT<br/>Adaptive Power-Save"]
        Secrets["NVS / .env<br/>(No Hardcoded Secrets)"] -.-> Firmware
        Firmware --> Buffer["RTC / JSONL FIFO<br/>Offline Buffer"]
    end

    subgraph Transport["2. Transport (src/broker.js)"]
        Broker["MQTT 3.1.1 Broker<br/>Auth + Optional TLS<br/>QoS 1 + Retained LWT"]
    end

    subgraph App["3. Ingest & Dashboard"]
        Ingest["src/ingest.js<br/>Dedupe + Alerts"] --> Server["src/server.js<br/>HTTP + SSE API"]
        Server --> UI["public/<br/>Live Dashboard"]
    end

    Buffer -->|"PUBLISH (QoS 1) + Backoff"| Broker
    Broker -->|"PUBACK"| Buffer
    Broker -->|"iot/+/telemetry & iot/+/status"| Ingest
```

Standalone diagram: [`docs/system-diagram.svg`](docs/system-diagram.svg)

## Quick Start (Zero Dependencies)

Requires **Node.js 18+**. No `npm install` needed.

### 1. Run the complete live system + dashboard

```bash
npm start
```

Open **`http://127.0.0.1:3000`** in your browser. Click **Simulate Outage (6s)** to watch:
1. Device disconnects abruptly → Broker fires **MQTT LWT** → Dashboard flips to `OFFLINE (LWT)`.
2. Readings continue buffering safely on disk while offline.
3. Network restores → Device reconnects with backoff → Buffered readings flush in strict FIFO order (highlighted in amber) and status returns to `ONLINE`.

*(Optional)* Copy `.env.example` to `.env` to supply custom MQTT credentials or TLS certificate paths.

### 2. Run the automated verification demo

```bash
npm run demo
```

Executes the full pipeline (auth, live publish, LWT outage, offline persistence, FIFO recovery, low-battery power-save, and dashboard API check) and writes evidence artifacts to [`evidence/`](evidence/).

### 3. Run the test suite

```bash
npm test
```

Runs 7 tests covering backoff math, buffer overflow/reload/corrupt-tail recovery, MQTT CONNECT auth + LWT parsing over fragmented TCP chunks, broker auth rejection (`CONNACK` code 4), end-to-end outage + dashboard API integration, `DUP=1` retry before `PUBACK`, and automated secret hygiene scanning.

## Power Budget (ESP32 + BME280, 2000 mAh LiPo)

Estimated average current for a 60 s wake-sample-publish-sleep cycle (normal mode) vs 300 s (power-save mode below `3.55V`):

| State | Typical Current | Duration per Cycle | Notes |
| --- | --- | --- | --- |
| Deep sleep (`ESP32` + `BME280` sleep) | `~15 µA` | `56.0 s` (normal) / `296.0 s` (low bat) | RTC RAM retains `seq` & ring buffer |
| Wake + I2C sensor read + ADC | `~45 mA` | `0.5 s` | Radio off |
| WiFi associate + TLS + MQTT publish | `~120 mA` | `3.5 s` | Worst-case budgeted `15 s` with WDT |

- **Normal mode (60 s interval)**: `(56×0.015 + 0.5×45 + 3.5×120) / 60 ≈ 7.4 mA` avg → **~11 days** on 2000 mAh (with 80% usable capacity ≈ **~9 days**).
- **Power-save mode (300 s interval, `< 3.55V`)**: `(296×0.015 + 0.5×45 + 3.5×120) / 300 ≈ 1.49 mA` avg → **~45+ days** usable reserve, preventing brownout and preserving data delivery.
- Tuning lever: caching WiFi BSSID/channel or using static IP cuts radio-on time from `3.5 s` to `~0.8 s`, extending battery life ~3–4×.

## Flashing Real ESP32 Hardware

1. Open [`firmware/esp32_env_monitor/`](firmware/esp32_env_monitor/) in PlatformIO (`pio run -t upload`).
2. Leave `secrets.h` absent for production builds (the firmware boots into provisioning mode with zero embedded secrets).
3. Connect over serial at `115200` baud and provision NVS flash:
   ```text
   SET wifi_ssid YourNetwork
   SET wifi_pass YourPassword
   SET mqtt_host broker.example.com
   SET mqtt_port 8883
   SET mqtt_user device-01
   SET mqtt_pass YourStrongRandomPassword
   STATUS
   REBOOT
   ```

*(For private bench testing only, you may copy `secrets.h.example` to gitignored `secrets.h`.)*

## Repository Layout

```text
.
├── docs/
│   └── system-diagram.svg          # Standalone architecture diagram
├── firmware/esp32_env_monitor/
│   ├── esp32_env_monitor.ino       # ESP32 firmware (NVS secrets, deep sleep, WDT, LWT, RTC buffer)
│   ├── platformio.ini              # PlatformIO build config
│   └── secrets.h.example           # Placeholder-only template (secrets.h is gitignored)
├── public/
│   ├── index.html                  # Human-readable live dashboard
│   ├── styles.css                  # Responsive styles (no external CDN)
│   └── app.js                      # SSE live updates, inline SVG charts, outage trigger
├── src/
│   ├── config.js                   # Zero-dep .env loader, redaction, CSPRNG ephemeral secrets
│   ├── mqtt-protocol.js            # MQTT 3.1.1 codec (auth, LWT, QoS 1, retain) + TCP parser
│   ├── broker.js                   # Local MQTT 3.1.1 broker (auth, optional TLS, LWT, retain)
│   ├── backoff.js                  # Exponential backoff with symmetric jitter
│   ├── buffer.js                   # Bounded FIFO buffer with atomic JSONL persistence
│   ├── device.js                   # Simulated ESP32 node matching firmware schema & behavior
│   ├── ingest.js                   # Deduplicating telemetry/status ingest service
│   ├── server.js                   # HTTP + SSE dashboard server & REST API
│   ├── main.js                     # Single-command stack launcher (`npm start`)
│   └── demo.js                     # End-to-end verification script (`npm run demo`)
├── test/
│   └── system.test.js              # Built-in node:test suite (7 tests incl. secret scan)
├── evidence/                       # Captured output from `npm run demo`
├── .env.example                    # Environment variable template (.env is gitignored)
├── .gitignore
└── package.json
```

## Key Design Decisions & Trade-offs

1. **Zero external dependencies** — Keeping the runnable stack on Node.js built-ins (`net`, `tls`, `http`, `crypto`, `node:test`) lets any reviewer run the full pipeline immediately without external brokers, cloud keys, or `npm install`.
2. **NVS provisioning over compiled-in secrets** — Compiled-in `secrets.h` leaks credentials into shared binaries and risks accidental commits. Booting into a serial NVS provisioning loop keeps firmware binaries completely credential-free.
3. **Ephemeral CSPRNG credentials for local `npm start`** — Rather than hardcoding a default password like `admin/admin`, `src/main.js` generates a random in-memory password per run when `.env` is absent.
4. **MQTT LWT + retained status for presence** — Polling timeouts lag; MQTT Last Will lets the broker notify the dashboard instantly when a device drops unexpectedly.
5. **SSE instead of WebSockets** — Telemetry flows server → browser, so Server-Sent Events give real-time streaming with automatic browser reconnect and zero extra libraries.
6. **Hardware honesty** — `firmware/esp32_env_monitor/esp32_env_monitor.ino` uses standard Arduino `PubSubClient` (QoS 0 publish) and has **not** been compiled or flashed in this environment (no ESP32 board/toolchain attached). For hardware-enforced QoS 1 `PUBACK` gating, swap `PubSubClient` for ESP-IDF's `esp-mqtt` or `AsyncMqttClient`.

## Verification Summary

- `npm test`: **7/7 passing** (including auth rejection, LWT, offline flush, DUP retry, dashboard API, and secret scan).
- `npm run demo`: **`passed: true`** — verified outputs committed in [`evidence/summary.json`](evidence/summary.json), [`evidence/demo_log.txt`](evidence/demo_log.txt), and [`evidence/received_readings.jsonl`](evidence/received_readings.jsonl).
