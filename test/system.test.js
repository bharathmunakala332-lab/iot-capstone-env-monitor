'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');

const { Backoff } = require('../src/backoff');
const { OfflineBuffer } = require('../src/buffer');
const { MqttBroker } = require('../src/broker');
const { generateEphemeralSecret } = require('../src/config');
const { DeviceNode } = require('../src/device');
const { TelemetryIngest } = require('../src/ingest');
const { createDashboardServer } = require('../src/server');
const {
  MqttFrameParser,
  encodeConnack,
  encodeConnect,
  encodePuback,
  encodePublish,
  topicMatches,
} = require('../src/mqtt-protocol');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function waitFor(fn, timeoutMs = 6000, pollMs = 30) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (fn()) return true;
    await sleep(pollMs);
  }
  return false;
}

function makeTempDir() {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'iot-capstone-test-'));
}

test('Backoff grows exponentially, caps, respects jitter bounds, and resets', () => {
  const b = new Backoff({ initialDelayMs: 100, maxDelayMs: 350, factor: 2, jitterRatio: 0 });
  assert.equal(b.nextDelayMs(), 100);
  assert.equal(b.nextDelayMs(), 200);
  assert.equal(b.nextDelayMs(), 350);
  assert.equal(b.nextDelayMs(), 350);
  b.reset();
  assert.equal(b.nextDelayMs(), 100);

  const hi = new Backoff({ initialDelayMs: 1000, maxDelayMs: 5000, jitterRatio: 0.2, randomFn: () => 1 });
  assert.equal(hi.nextDelayMs(), 1200);
});

test('OfflineBuffer enforces FIFO, drop-oldest, reload, and corrupt-tail recovery', () => {
  const dir = makeTempDir();
  const filePath = path.join(dir, 'buf.jsonl');
  try {
    const buf = new OfflineBuffer({ maxSize: 3, persistPath: filePath });
    buf.push({ seq: 1, buffered: false });
    buf.push({ seq: 2, buffered: false });
    buf.push({ seq: 3, buffered: false });
    const res = buf.push({ seq: 4, buffered: false });
    assert.equal(res.dropped.seq, 1);
    assert.equal(buf.droppedCount, 1);
    buf.markAllBuffered();

    const reloaded = new OfflineBuffer({ maxSize: 3, persistPath: filePath });
    assert.deepEqual(reloaded.items.map((x) => x.seq), [2, 3, 4]);
    assert.equal(reloaded.peek().buffered, true);

    fs.writeFileSync(filePath, '{"seq":10}\n{"seq":11\n', 'utf8');
    const recovered = new OfflineBuffer({ maxSize: 3, persistPath: filePath });
    assert.equal(recovered.size, 1);
    assert.equal(recovered.peek().seq, 10);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('MQTT codec round-trips CONNECT with username, password, and LWT across fragmented TCP chunks', () => {
  const pkt = encodeConnect({
    clientId: 'esp32-01',
    keepAlive: 20,
    username: 'lab-user',
    password: 'test-only-password',
    will: { topic: 'iot/esp32-01/status', payload: '{"status":"offline"}', qos: 1, retain: true },
  });
  const parser = new MqttFrameParser();
  const out = [];
  for (let i = 0; i < pkt.length; i += 2) {
    out.push(...parser.push(pkt.subarray(i, i + 2)));
  }
  assert.equal(out.length, 1);
  assert.equal(out[0].type, 'CONNECT');
  assert.equal(out[0].username, 'lab-user');
  assert.equal(out[0].password, 'test-only-password');
  assert.equal(out[0].will.topic, 'iot/esp32-01/status');
  assert.equal(out[0].will.retain, true);
  assert.equal(out[0].will.qos, 1);
  assert.equal(out[0].will.payload.toString('utf8'), '{"status":"offline"}');
  assert.equal(topicMatches('iot/+/status', 'iot/esp32-01/status'), true);
});

test('Broker rejects bad MQTT credentials with CONNACK code 4', async () => {
  const auth = { username: 'device-ok', password: generateEphemeralSecret() };
  const broker = new MqttBroker({ host: '127.0.0.1', port: 0, auth, logger: () => {} });
  const { port } = await broker.start();

  try {
    const returnCode = await new Promise((resolve, reject) => {
      const sock = net.createConnection({ host: '127.0.0.1', port });
      const parser = new MqttFrameParser();
      sock.on('connect', () => {
        sock.write(encodeConnect({ clientId: 'bad', username: 'device-ok', password: 'wrong' }));
      });
      sock.on('data', (chunk) => {
        const pkts = parser.push(chunk);
        if (pkts[0] && pkts[0].type === 'CONNACK') {
          sock.destroy();
          resolve(pkts[0].returnCode);
        }
      });
      sock.on('error', reject);
    });
    assert.equal(returnCode, 4);
    assert.equal(broker.stats.authRejections, 1);
  } finally {
    await broker.stop();
  }
});

test('End-to-end chain: auth, LWT offline, offline buffer, FIFO flush, power-save, and dashboard API', async () => {
  const dir = makeTempDir();
  const bufferPath = path.join(dir, 'dev.jsonl');
  const auth = { username: 'capstone', password: generateEphemeralSecret() };
  const noop = () => {};

  const broker = new MqttBroker({ host: '127.0.0.1', port: 0, auth, logger: noop });
  const { port: mqttPort } = await broker.start();

  const ingest = new TelemetryIngest({
    host: '127.0.0.1',
    port: mqttPort,
    username: auth.username,
    password: auth.password,
    lowBatteryV: 3.55,
    backoffOptions: { initialDelayMs: 60, maxDelayMs: 250, factor: 2, jitterRatio: 0 },
    logger: noop,
  });
  const dashboard = createDashboardServer({ ingest, host: '127.0.0.1', port: 0, logger: noop });
  const { port: httpPort } = await dashboard.start();

  const device = new DeviceNode({
    deviceId: 'node-a',
    host: '127.0.0.1',
    port: mqttPort,
    username: auth.username,
    password: auth.password,
    lowBatteryV: 3.55,
    initialBatteryV: 3.58,
    batteryDrainPerSample: 0.02,
    bufferPath,
    backoffOptions: { initialDelayMs: 80, maxDelayMs: 300, factor: 2, jitterRatio: 0 },
    logger: noop,
  });

  try {
    ingest.start();
    assert.equal(await waitFor(() => ingest.connected), true);
    await sleep(50);

    device.start({ startSampling: false });
    assert.equal(await waitFor(() => device.connected), true);

    device.publishSample();
    assert.equal(await waitFor(() => device.stats.acked === 1 && ingest.received.length === 1), true);
    device.publishSample();
    assert.equal(await waitFor(() => device.stats.acked === 2 && ingest.received.length === 2), true);
    assert.equal(ingest.devices.get('node-a').status, 'online');

    // Simulate abrupt disconnect -> broker fires LWT offline
    device.simulateOutage();
    assert.equal(
      await waitFor(() => ingest.devices.get('node-a')?.status === 'offline'),
      true
    );
    assert.equal(broker.stats.lwtPublished, 1);

    // Sample while offline -> persisted to disk
    device.publishSample();
    device.publishSample();
    device.publishSample();
    assert.equal(device.buffer.size, 3);
    assert.equal(fs.readFileSync(bufferPath, 'utf8').trim().split('\n').length, 3);

    // Restore -> reconnect -> FIFO flush + low-battery power-save triggered
    device.restoreNetwork();
    assert.equal(await waitFor(() => device.connected && device.buffer.isEmpty()), true);
    assert.equal(await waitFor(() => ingest.received.length === 5), true);
    assert.deepEqual(ingest.received.map((r) => r.seq), [1, 2, 3, 4, 5]);
    assert.deepEqual(ingest.received.map((r) => r.buffered), [false, false, true, true, true]);
    assert.equal(ingest.received.some((r) => r.powerMode === 'power-save'), true);

    // Verify dashboard HTTP endpoints
    const health = await fetch(`http://127.0.0.1:${httpPort}/api/health`).then((r) => r.json());
    assert.equal(health.ok, true);
    assert.equal(health.brokerConnected, true);

    const state = await fetch(`http://127.0.0.1:${httpPort}/api/state`).then((r) => r.json());
    assert.equal(state.totals.readings, 5);
    assert.equal(state.totals.bufferedRecovered, 3);
    assert.equal(state.devices[0].status, 'online');
  } finally {
    device.stop();
    ingest.stop();
    await dashboard.stop();
    await broker.stop();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('Device retries with DUP=1 when connection drops before PUBACK arrives', async () => {
  const dir = makeTempDir();
  const bufferPath = path.join(dir, 'retry.jsonl');
  const attempts = [];
  let connIdx = 0;

  const server = net.createServer((socket) => {
    connIdx += 1;
    const isFirst = connIdx === 1;
    const parser = new MqttFrameParser();
    socket.on('data', (chunk) => {
      for (const pkt of parser.push(chunk)) {
        if (pkt.type === 'CONNECT') {
          socket.write(encodeConnack({ returnCode: 0 }));
        } else if (pkt.type === 'PUBLISH' && pkt.topic.endsWith('/telemetry')) {
          attempts.push({ dup: pkt.dup, body: JSON.parse(pkt.payload.toString('utf8')) });
          if (isFirst) socket.destroy();
          else socket.write(encodePuback(pkt.packetId));
        } else if (pkt.type === 'PUBLISH' && pkt.qos === 1) {
          socket.write(encodePuback(pkt.packetId));
        }
      }
    });
  });

  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address();
  const device = new DeviceNode({
    deviceId: 'dup-dev',
    host: '127.0.0.1',
    port,
    bufferPath,
    backoffOptions: { initialDelayMs: 60, maxDelayMs: 200, factor: 2, jitterRatio: 0 },
    logger: () => {},
  });

  try {
    device.start({ startSampling: false });
    assert.equal(await waitFor(() => device.connected), true);
    device.publishSample();
    assert.equal(await waitFor(() => device.stats.acked === 1), true);
    assert.equal(attempts.length, 2);
    assert.equal(attempts[0].dup, false);
    assert.equal(attempts[1].dup, true);
    assert.equal(attempts[1].body.buffered, true);
  } finally {
    device.stop();
    await new Promise((resolve) => server.close(resolve));
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('Secrets hygiene: no private keys or hardcoded credentials in firmware or source', () => {
  const root = path.resolve(__dirname, '..');
  const gitignore = fs.readFileSync(path.join(root, '.gitignore'), 'utf8');
  assert.match(gitignore, /^\.env$/m);
  assert.match(gitignore, /secrets\.h/);

  const filesToScan = [
    'firmware/esp32_env_monitor/esp32_env_monitor.ino',
    'firmware/esp32_env_monitor/secrets.h.example',
    '.env.example',
    'src/config.js',
    'src/broker.js',
    'src/device.js',
    'src/main.js',
  ];

  const forbidden = [
    /BEGIN (RSA |EC |OPENSSH )?PRIVATE KEY/,
    /ghp_[A-Za-z0-9]{20,}/,
    /AKIA[0-9A-Z]{16}/,
    /const\s+char\*\s+WIFI_PASSWORD\s*=\s*"[^Y"]/,
  ];

  for (const rel of filesToScan) {
    const content = fs.readFileSync(path.join(root, rel), 'utf8');
    for (const pattern of forbidden) {
      assert.equal(pattern.test(content), false, `Potential secret matched in ${rel}`);
    }
  }
});
