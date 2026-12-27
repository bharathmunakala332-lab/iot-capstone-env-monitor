'use strict';

/**
 * Single-command launcher for the full IoT capstone stack:
 *   Broker (MQTT 3.1.1 + auth + LWT)
 *     -> Simulated Device (battery, power-save, offline FIFO buffer, backoff)
 *     -> Ingest Service (dedupe, status tracking, alerts)
 *     -> Live Web Dashboard (HTTP + SSE at http://127.0.0.1:3000)
 *
 * When `.env` credentials are not set, generates an ephemeral CSPRNG password
 * in memory so zero secrets are ever hardcoded or committed to Git.
 */

const fs = require('node:fs');
const path = require('node:path');
const { MqttBroker } = require('./broker');
const { loadConfig, redactConfig } = require('./config');
const { DeviceNode } = require('./device');
const { TelemetryIngest } = require('./ingest');
const { createDashboardServer } = require('./server');

async function main() {
  const cfg = loadConfig({ allowEphemeralAuth: true });
  const dataDir = path.resolve(__dirname, '..', 'data');
  fs.mkdirSync(dataDir, { recursive: true });

  console.log('[STACK] Starting Capstone IoT System with config:', redactConfig(cfg));

  const broker = new MqttBroker({
    host: cfg.mqttHost,
    port: cfg.mqttPort,
    auth: { username: cfg.mqttUsername, password: cfg.mqttPassword },
  });
  const brokerAddr = await broker.start();

  const ingest = new TelemetryIngest({
    host: cfg.mqttHost,
    port: brokerAddr.port,
    username: cfg.mqttUsername,
    password: cfg.mqttPassword,
    lowBatteryV: cfg.lowBatteryV,
    outputPath: path.join(dataDir, 'live_readings.jsonl'),
  });
  ingest.start();

  const bufferPath = path.join(dataDir, `${cfg.deviceId}_buffer.jsonl`);
  if (fs.existsSync(bufferPath)) fs.unlinkSync(bufferPath);

  const device = new DeviceNode({
    deviceId: cfg.deviceId,
    host: cfg.mqttHost,
    port: brokerAddr.port,
    username: cfg.mqttUsername,
    password: cfg.mqttPassword,
    sampleIntervalMs: cfg.sampleIntervalMs,
    lowBatteryV: cfg.lowBatteryV,
    initialBatteryV: 3.72, // Starts moderately charged so power-save mode is observable over time
    batteryDrainPerSample: 0.008,
    maxBufferSize: cfg.bufferMaxSize,
    bufferPath,
    backoffOptions: { initialDelayMs: 400, maxDelayMs: 4000, factor: 2, jitterRatio: 0.2 },
  });

  // Allow dashboard button to simulate a realistic network outage -> LWT -> buffering -> recovery.
  let outageTimer = null;
  const simulateOutage = (durationMs) => {
    if (outageTimer) return false;
    device.simulateOutage();
    outageTimer = setTimeout(() => {
      outageTimer = null;
      device.restoreNetwork();
    }, durationMs);
    return true;
  };

  const dashboard = createDashboardServer({
    ingest,
    host: cfg.dashboardHost,
    port: cfg.dashboardPort,
    onSimulateOutage: simulateOutage,
  });

  const dashAddr = await dashboard.start();

  // Give ingest a moment to finish SUBSCRIBE before first live reading.
  setTimeout(() => {
    device.start({ startSampling: true });
    // Trigger one initial reading promptly so the dashboard is populated immediately.
    setTimeout(() => device.publishSample(), 350);
  }, 150);

  console.log('');
  console.log(`  Open dashboard: http://${dashAddr.address}:${dashAddr.port}`);
  console.log('  Press Ctrl+C to stop cleanly.');
  console.log('');

  const shutdown = async () => {
    if (outageTimer) clearTimeout(outageTimer);
    device.stop();
    ingest.stop();
    await dashboard.stop();
    await broker.stop();
    process.exit(0);
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main().catch((err) => {
  console.error('[STACK] Fatal error:', err.message);
  process.exit(1);
});
