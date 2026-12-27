'use strict';

/**
 * Automated end-to-end verification demo for the full capstone pipeline:
 *   Broker (MQTT auth + LWT) -> Device (battery/power-save + offline buffer + backoff)
 *     -> Ingest (dedupe + status alerts) -> Dashboard HTTP API (/api/state, /api/health)
 *
 * Writes evidence artifacts into ./evidence/:
 *   - demo_log.txt
 *   - received_readings.jsonl
 *   - summary.json
 */

const fs = require('node:fs');
const path = require('node:path');
const { MqttBroker } = require('./broker');
const { generateEphemeralSecret } = require('./config');
const { DeviceNode } = require('./device');
const { TelemetryIngest } = require('./ingest');
const { createDashboardServer } = require('./server');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function waitFor(fn, timeoutMs = 10000, pollMs = 50) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (fn()) return true;
    await sleep(pollMs);
  }
  return false;
}

async function main() {
  const evidenceDir = path.resolve(__dirname, '..', 'evidence');
  const dataDir = path.resolve(__dirname, '..', 'data');
  fs.mkdirSync(evidenceDir, { recursive: true });
  fs.mkdirSync(dataDir, { recursive: true });

  const bufferPath = path.join(dataDir, 'demo_buffer.jsonl');
  const readingsPath = path.join(evidenceDir, 'received_readings.jsonl');
  const logPath = path.join(evidenceDir, 'demo_log.txt');
  const summaryPath = path.join(evidenceDir, 'summary.json');
  if (fs.existsSync(bufferPath)) fs.unlinkSync(bufferPath);

  const lines = [];
  const log = (msg) => {
    const line = `${new Date().toISOString()} ${msg}`;
    lines.push(line);
    console.log(line);
  };

  log('=== Capstone IoT End-to-End Verification ===');

  // Ephemeral CSPRNG credentials generated only in memory (never committed).
  const auth = { username: 'demo-device', password: generateEphemeralSecret() };

  const broker = new MqttBroker({ host: '127.0.0.1', port: 0, auth, logger: log });
  const { port: mqttPort } = await broker.start();

  const ingest = new TelemetryIngest({
    host: '127.0.0.1',
    port: mqttPort,
    username: auth.username,
    password: auth.password,
    lowBatteryV: 3.55,
    outputPath: readingsPath,
    backoffOptions: { initialDelayMs: 80, maxDelayMs: 300, factor: 2, jitterRatio: 0.1 },
    logger: log,
  });
  ingest.start();

  const dashboard = createDashboardServer({
    ingest,
    host: '127.0.0.1',
    port: 0,
    logger: log,
  });
  const { port: httpPort } = await dashboard.start();

  const device = new DeviceNode({
    deviceId: 'esp32-env-01',
    host: '127.0.0.1',
    port: mqttPort,
    username: auth.username,
    password: auth.password,
    lowBatteryV: 3.55,
    initialBatteryV: 3.60,
    batteryDrainPerSample: 0.015, // Crosses 3.55V low-battery threshold during demo
    maxBufferSize: 50,
    bufferPath,
    backoffOptions: { initialDelayMs: 250, maxDelayMs: 1500, factor: 2, jitterRatio: 0.15 },
    logger: log,
  });

  await waitFor(() => ingest.connected, 5000);
  await sleep(100);

  log('--- PHASE 1: Live Authenticated MQTT Publishing ---');
  device.start({ startSampling: false });
  await waitFor(() => device.connected, 5000);
  for (let i = 0; i < 3; i++) {
    device.publishSample();
    await sleep(150);
  }
  await waitFor(() => ingest.received.length >= 3, 5000);

  log('--- PHASE 2: Simulated Device Outage (LWT + Offline Buffering) ---');
  device.simulateOutage();
  const lwtObserved = await waitFor(
    () => ingest.devices.get('esp32-env-01')?.status === 'offline',
    4000
  );
  log(`[DEMO] LWT offline status observed on ingest: ${lwtObserved}`);

  for (let i = 0; i < 4; i++) {
    device.publishSample();
    await sleep(150);
  }
  await sleep(600);
  const queueDepthDuringOutage = device.buffer.size;
  log(`[DEMO] Readings persisted offline during outage: ${queueDepthDuringOutage}`);

  log('--- PHASE 3: Restore Network -> Reconnect & FIFO Flush ---');
  device.restoreNetwork();
  await waitFor(() => device.connected && device.buffer.isEmpty(), 8000);
  await waitFor(() => ingest.received.length >= device.stats.generated, 5000);

  log('--- PHASE 4: Post-Recovery Live + Low-Battery Power-Save ---');
  for (let i = 0; i < 3; i++) {
    device.publishSample();
    await sleep(150);
  }
  await waitFor(() => ingest.received.length >= device.stats.generated, 5000);

  // Verify dashboard HTTP API returns full live snapshot.
  const apiRes = await fetch(`http://127.0.0.1:${httpPort}/api/state`);
  const apiState = await apiRes.json();

  const receivedSeqs = ingest.received.map((r) => r.seq);
  const missingSeqs = [];
  for (let s = 1; s <= device.stats.generated; s++) {
    if (!receivedSeqs.includes(s)) missingSeqs.push(s);
  }
  const inStrictOrder = receivedSeqs.every((seq, idx) => idx === 0 || seq > receivedSeqs[idx - 1]);
  const bufferedRecovered = ingest.received.filter((r) => r.buffered).map((r) => r.seq);
  const powerSaveObserved = ingest.received.some((r) => r.powerMode === 'power-save');

  const summary = {
    generatedAt: new Date().toISOString(),
    deviceId: device.deviceId,
    protocol: 'MQTT 3.1.1 (Auth + QoS 1 + LWT)',
    totalGenerated: device.stats.generated,
    totalAckedByBroker: device.stats.acked,
    totalUniqueReceived: ingest.received.length,
    missingSeqs,
    inStrictOrder,
    lwtOfflineObserved: lwtObserved,
    lwtCountAtBroker: broker.stats.lwtPublished,
    queueDepthDuringOutage,
    bufferedSeqsRecovered: bufferedRecovered,
    powerSaveModeObserved: powerSaveObserved,
    finalBatteryV: device.batteryV,
    dashboardApiStatus: apiRes.status,
    dashboardApiReadings: apiState.totals.readings,
    remainingOfflineBuffer: device.buffer.size,
    passed:
      missingSeqs.length === 0 &&
      inStrictOrder &&
      lwtObserved &&
      bufferedRecovered.length > 0 &&
      powerSaveObserved &&
      apiRes.status === 200 &&
      apiState.totals.readings === device.stats.generated &&
      device.buffer.size === 0,
  };

  log('--- VERIFICATION SUMMARY ---');
  log(JSON.stringify(summary, null, 2));

  device.stop();
  ingest.stop();
  await dashboard.stop();
  await broker.stop();

  fs.writeFileSync(logPath, `${lines.join('\n')}\n`, 'utf8');
  fs.writeFileSync(summaryPath, `${JSON.stringify(summary, null, 2)}\n`, 'utf8');

  if (!summary.passed) {
    process.exitCode = 1;
  }
}

main().catch((err) => {
  console.error('[DEMO] Fatal error:', err);
  process.exit(1);
});
