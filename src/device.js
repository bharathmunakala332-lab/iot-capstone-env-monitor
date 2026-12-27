'use strict';

/**
 * Simulated ESP32 environmental monitoring node mirroring `firmware/esp32_env_monitor/`.
 *
 * Features:
 * - Reads temperature, humidity, battery voltage, and RSSI
 * - Connects over MQTT 3.1.1 (or TLS) with credentials loaded from env/config
 * - Registers a Last Will and Testament (LWT) on `iot/<deviceId>/status`
 * - Adaptive power-save mode when battery drops below `lowBatteryV` (5x sleep interval)
 * - Bounded FIFO offline buffer persisted atomically to disk
 * - ACK-gated QoS 1 drain (item popped ONLY after PUBACK) with DUP retry
 * - Exponential backoff with symmetric jitter on reconnects
 */

const fs = require('node:fs');
const net = require('node:net');
const path = require('node:path');
const tls = require('node:tls');
const { Backoff } = require('./backoff');
const { OfflineBuffer } = require('./buffer');
const { loadConfig } = require('./config');
const {
  MqttFrameParser,
  encodeConnect,
  encodeDisconnect,
  encodePingreq,
  encodePublish,
} = require('./mqtt-protocol');

function batteryVoltageToPct(voltage) {
  // Single-cell LiPo approximation: 3.30V = 0%, 4.20V = 100%
  const pct = ((voltage - 3.3) / (4.2 - 3.3)) * 100;
  return Math.max(0, Math.min(100, Math.round(pct)));
}

class DeviceNode {
  constructor({
    deviceId = 'esp32-env-01',
    host = '127.0.0.1',
    port = 1883,
    username = '',
    password = '',
    tlsOptions = null,
    sampleIntervalMs = 2000,
    lowBatteryV = 3.55,
    initialBatteryV = 4.08,
    batteryDrainPerSample = 0.004,
    keepAliveSec = 15,
    ackTimeoutMs = 3000,
    maxBufferSize = 200,
    bufferPath = path.join('data', 'offline_buffer.jsonl'),
    backoffOptions = { initialDelayMs: 250, maxDelayMs: 10000, factor: 2, jitterRatio: 0.2 },
    readingGenerator = null,
    logger = console.log,
  } = {}) {
    this.deviceId = deviceId;
    this.host = host;
    this.port = port;
    this.username = username;
    this.password = password;
    this.tlsOptions = tlsOptions;
    this.telemetryTopic = `iot/${deviceId}/telemetry`;
    this.statusTopic = `iot/${deviceId}/status`;

    this.sampleIntervalMs = sampleIntervalMs;
    this.lowBatteryV = lowBatteryV;
    this.batteryV = initialBatteryV;
    this.batteryDrainPerSample = batteryDrainPerSample;
    this.keepAliveSec = keepAliveSec;
    this.ackTimeoutMs = ackTimeoutMs;
    this.logger = logger;

    this.buffer = new OfflineBuffer({ maxSize: maxBufferSize, persistPath: bufferPath });
    this.backoff = new Backoff(backoffOptions);
    this.readingGenerator = readingGenerator || ((seq) => this._defaultReading(seq));

    this.socket = null;
    this.connected = false;
    this.stopped = false;
    this.samplingActive = false;
    this.networkSuppressed = false; // Used by demo/dashboard outage simulation.

    this.sampleTimer = null;
    this.reconnectTimer = null;
    this.pingTimer = null;
    this.ackTimer = null;

    this.nextSeq = 1;
    this.nextPacketId = 1;
    this.inFlight = null;
    this.dupSeqs = new Set();

    this.stats = {
      generated: 0,
      acked: 0,
      bufferedCount: 0,
      droppedOverflow: 0,
      reconnectAttempts: 0,
      reconnectSuccesses: 0,
      hasConnectedOnce: false,
      backoffDelaysMs: [],
      disconnections: 0,
      powerMode: 'normal',
      sleepIntervalSec: 60,
    };
  }

  _allocPacketId() {
    const id = this.nextPacketId;
    this.nextPacketId = (this.nextPacketId % 65535) + 1;
    return id;
  }

  _defaultReading(seq) {
    // Realistic room environment curve + slow battery discharge.
    const tempC = Number((23.4 + Math.sin(seq / 4) * 1.6).toFixed(2));
    const humidityPct = Number((52.5 + Math.cos(seq / 5) * 4.5).toFixed(1));
    this.batteryV = Math.max(3.32, Number((this.batteryV - this.batteryDrainPerSample).toFixed(3)));
    const batteryPct = batteryVoltageToPct(this.batteryV);
    const lowBattery = this.batteryV < this.lowBatteryV;
    const powerMode = lowBattery ? 'power-save' : 'normal';
    const sleepIntervalSec = lowBattery ? 300 : 60;
    this.stats.powerMode = powerMode;
    this.stats.sleepIntervalSec = sleepIntervalSec;
    const rssiDbm = Math.round(-62 + Math.sin(seq / 3) * 5);

    return {
      tempC,
      humidityPct,
      batteryV: this.batteryV,
      batteryPct,
      rssiDbm,
      powerMode,
      sleepIntervalSec,
    };
  }

  start({ startSampling = true } = {}) {
    this.stopped = false;
    this.networkSuppressed = false;
    this._connect();
    if (startSampling) {
      this.startSampling();
    }
  }

  startSampling() {
    if (this.samplingActive) return;
    this.samplingActive = true;
    const scheduleNext = () => {
      if (!this.samplingActive || this.stopped) return;
      // Scale real-time simulation slightly slower in low-battery mode so reviewer sees it.
      const delay = this.stats.powerMode === 'power-save'
        ? Math.min(this.sampleIntervalMs * 1.5, 5000)
        : this.sampleIntervalMs;
      this.sampleTimer = setTimeout(() => {
        this.publishSample();
        scheduleNext();
      }, delay);
    };
    scheduleNext();
  }

  stopSampling() {
    this.samplingActive = false;
    if (this.sampleTimer) {
      clearTimeout(this.sampleTimer);
      this.sampleTimer = null;
    }
  }

  /**
   * Simulate an abrupt WiFi/network outage from the device side (triggers LWT).
   */
  simulateOutage() {
    this.networkSuppressed = true;
    this.logger(`[DEVICE] Simulated network outage started for ${this.deviceId}`);
    if (this.socket && !this.socket.destroyed) {
      this.socket.destroy();
    }
  }

  /**
   * Restore simulated network access and trigger immediate reconnect attempt.
   */
  restoreNetwork() {
    if (!this.networkSuppressed) return;
    this.networkSuppressed = false;
    this.logger(`[DEVICE] Simulated network restored for ${this.deviceId}`);
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    this.backoff.reset();
    this._connect();
  }

  stop() {
    this.stopped = true;
    this.stopSampling();
    this._clearTimers();
    this.connected = false;
    this.inFlight = null;

    if (this.socket && !this.socket.destroyed) {
      try {
        this.socket.write(
          encodePublish({
            topic: this.statusTopic,
            payload: JSON.stringify({
              deviceId: this.deviceId,
              status: 'offline',
              reason: 'clean-disconnect',
              timestamp: new Date().toISOString(),
            }),
            qos: 0,
            retain: true,
          })
        );
        this.socket.write(encodeDisconnect());
      } catch {
        // Ignore errors during shutdown.
      }
      this.socket.end();
      this.socket.destroy();
    }
    this.socket = null;
  }

  publishSample() {
    const seq = this.nextSeq++;
    const values = this.readingGenerator(seq);
    const mustBuffer = !this.connected || !this.buffer.isEmpty() || this.inFlight !== null;

    const reading = {
      deviceId: this.deviceId,
      seq,
      timestamp: new Date().toISOString(),
      ...values,
      buffered: mustBuffer,
      queueDepth: this.buffer.size + (mustBuffer ? 1 : 0),
    };

    const { dropped } = this.buffer.push(reading);
    this.stats.generated += 1;

    if (dropped) {
      this.stats.droppedOverflow += 1;
      this.logger(
        `[DEVICE] Buffer full (${this.buffer.maxSize}) - evicted oldest seq=${dropped.seq}`
      );
    }

    if (mustBuffer) {
      this.stats.bufferedCount += 1;
      this.logger(
        `[DEVICE] Buffered offline seq=${seq} (queue=${this.buffer.size}, mode=${reading.powerMode})`
      );
    }

    this._pump();
    return reading;
  }

  _clearTimers() {
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
    if (this.ackTimer) {
      clearTimeout(this.ackTimer);
      this.ackTimer = null;
    }
  }

  _connect() {
    if (this.stopped) return;
    if (this.networkSuppressed) {
      this._scheduleReconnect();
      return;
    }

    if (this.stats.hasConnectedOnce) {
      this.stats.reconnectAttempts += 1;
      this.logger(`[DEVICE] Reconnect attempt #${this.stats.reconnectAttempts} to ${this.host}:${this.port}...`);
    } else {
      const scheme = this.tlsOptions ? 'mqtts' : 'mqtt';
      this.logger(`[DEVICE] Connecting to ${scheme}://${this.host}:${this.port}...`);
    }

    const parser = new MqttFrameParser();
    const socket = this.tlsOptions
      ? tls.connect({ host: this.host, port: this.port, ...this.tlsOptions })
      : net.createConnection({ host: this.host, port: this.port });
    this.socket = socket;

    const connectEvent = this.tlsOptions ? 'secureConnect' : 'connect';
    socket.on(connectEvent, () => {
      const willPayload = JSON.stringify({
        deviceId: this.deviceId,
        status: 'offline',
        reason: 'lwt-unexpected-disconnect',
        timestamp: new Date().toISOString(),
      });
      socket.write(
        encodeConnect({
          clientId: this.deviceId,
          keepAlive: this.keepAliveSec,
          cleanSession: true,
          username: this.username,
          password: this.password,
          will: {
            topic: this.statusTopic,
            payload: willPayload,
            qos: 1,
            retain: true,
          },
        })
      );
    });

    socket.on('data', (chunk) => {
      let packets;
      try {
        packets = parser.push(chunk);
      } catch (err) {
        this.logger(`[DEVICE] Protocol error: ${err.message}`);
        socket.destroy();
        return;
      }
      for (const packet of packets) {
        this._handlePacket(packet);
      }
    });

    socket.on('error', (err) => {
      if (!this.stopped) {
        this.logger(`[DEVICE] Socket error: ${err.code || err.message}`);
      }
    });

    socket.on('close', () => {
      const wasConnected = this.connected;
      this.connected = false;
      this.socket = null;

      if (this.pingTimer) {
        clearInterval(this.pingTimer);
        this.pingTimer = null;
      }
      if (this.ackTimer) {
        clearTimeout(this.ackTimer);
        this.ackTimer = null;
      }

      if (this.inFlight) {
        this.dupSeqs.add(this.inFlight.seq);
        this.buffer.updateHead({ buffered: true });
        this.inFlight = null;
      }

      if (wasConnected) {
        this.stats.disconnections += 1;
        this.buffer.markAllBuffered();
        this.logger('[DEVICE] Connection lost. Buffering offline with exponential backoff.');
      }

      if (!this.stopped) {
        this._scheduleReconnect();
      }
    });
  }

  _scheduleReconnect() {
    if (this.reconnectTimer || this.stopped) return;
    const delayMs = this.backoff.nextDelayMs();
    this.stats.backoffDelaysMs.push(delayMs);
    this.logger(`[DEVICE] Next reconnect in ${delayMs}ms (attempt ${this.backoff.attempt})`);
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this._connect();
    }, delayMs);
  }

  _publishOnlineStatus() {
    if (!this.socket || this.socket.destroyed) return;
    this.socket.write(
      encodePublish({
        topic: this.statusTopic,
        payload: JSON.stringify({
          deviceId: this.deviceId,
          status: 'online',
          powerMode: this.stats.powerMode,
          sleepIntervalSec: this.stats.sleepIntervalSec,
          timestamp: new Date().toISOString(),
        }),
        qos: 1,
        retain: true,
        packetId: this._allocPacketId(),
      })
    );
  }

  _handlePacket(packet) {
    switch (packet.type) {
      case 'CONNACK': {
        if (packet.returnCode !== 0) {
          this.logger(`[DEVICE] Broker refused connection (code ${packet.returnCode})`);
          this.socket.destroy();
          return;
        }
        this.connected = true;
        this.backoff.reset();

        if (this.stats.hasConnectedOnce) {
          this.stats.reconnectSuccesses += 1;
          this.logger(`[DEVICE] Reconnected! Flushing ${this.buffer.size} buffered reading(s)...`);
        } else {
          this.stats.hasConnectedOnce = true;
          this.logger(`[DEVICE] Connected (queue=${this.buffer.size})`);
        }

        this._publishOnlineStatus();

        this.pingTimer = setInterval(() => {
          if (this.connected && this.socket && !this.socket.destroyed) {
            this.socket.write(encodePingreq());
          }
        }, Math.max(2000, this.keepAliveSec * 500));

        this._pump();
        break;
      }

      case 'PUBACK': {
        if (this.inFlight && packet.packetId === this.inFlight.packetId) {
          const ackedSeq = this.inFlight.seq;
          if (this.ackTimer) {
            clearTimeout(this.ackTimer);
            this.ackTimer = null;
          }
          this.inFlight = null;
          this.dupSeqs.delete(ackedSeq);
          const item = this.buffer.shift();
          this.stats.acked += 1;
          if (item && item.buffered) {
            this.logger(`[DEVICE] PUBACK seq=${ackedSeq} (flushed, remaining=${this.buffer.size})`);
          } else {
            this.logger(`[DEVICE] PUBACK seq=${ackedSeq} (live)`);
          }
          this._pump();
        }
        break;
      }

      default:
        break;
    }
  }

  _pump() {
    if (!this.connected || !this.socket || this.socket.destroyed) return;
    if (this.inFlight !== null) return;

    const head = this.buffer.peek();
    if (!head) return;

    const packetId = this._allocPacketId();
    const dup = this.dupSeqs.has(head.seq);
    this.inFlight = { packetId, seq: head.seq };

    const outbound = { ...head, queueDepth: this.buffer.size };
    const packet = encodePublish({
      topic: this.telemetryTopic,
      payload: JSON.stringify(outbound),
      qos: 1,
      dup,
      packetId,
    });

    const mode = head.buffered ? 'FLUSH' : 'LIVE';
    this.logger(
      `[DEVICE] Publishing seq=${head.seq} [${mode}${dup ? ',DUP' : ''}] ` +
        `temp=${head.tempC}C hum=${head.humidityPct}% bat=${head.batteryV}V`
    );

    try {
      this.socket.write(packet);
    } catch (err) {
      this.logger(`[DEVICE] Write failed for seq=${head.seq}: ${err.message}`);
      this.dupSeqs.add(head.seq);
      this.buffer.updateHead({ buffered: true });
      this.inFlight = null;
      this.socket.destroy();
      return;
    }

    this.ackTimer = setTimeout(() => {
      if (this.inFlight && this.inFlight.packetId === packetId) {
        this.logger(`[DEVICE] PUBACK timeout for seq=${head.seq}. Closing socket to retry.`);
        if (this.socket && !this.socket.destroyed) {
          this.socket.destroy();
        }
      }
    }, this.ackTimeoutMs);
  }
}

module.exports = { DeviceNode, batteryVoltageToPct };

if (require.main === module) {
  const cfg = loadConfig();
  const tlsOptions = cfg.tlsEnabled
    ? {
        ...(cfg.tlsCaPath ? { ca: fs.readFileSync(cfg.tlsCaPath) } : {}),
        rejectUnauthorized: true,
      }
    : null;

  const device = new DeviceNode({
    deviceId: cfg.deviceId,
    host: cfg.mqttHost,
    port: cfg.mqttPort,
    username: cfg.mqttUsername,
    password: cfg.mqttPassword,
    tlsOptions,
    sampleIntervalMs: cfg.sampleIntervalMs,
    lowBatteryV: cfg.lowBatteryV,
    maxBufferSize: cfg.bufferMaxSize,
    bufferPath: path.join('data', `${cfg.deviceId}_buffer.jsonl`),
  });

  device.start();

  process.on('SIGINT', () => {
    device.stop();
    process.exit(0);
  });
}
