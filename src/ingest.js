'use strict';

/**
 * MQTT telemetry & status ingest service.
 *
 * Subscribes to:
 *   - iot/+/telemetry  (QoS 1 JSON readings)
 *   - iot/+/status     (retained online/offline/LWT state)
 *
 * Deduplicates readings by (deviceId, seq), maintains bounded per-device history
 * and system event logs, optionally writes JSONL evidence, and emits updates
 * for real-time SSE streaming to the dashboard.
 */

const { EventEmitter } = require('node:events');
const fs = require('node:fs');
const net = require('node:net');
const path = require('node:path');
const tls = require('node:tls');
const { Backoff } = require('./backoff');
const {
  MqttFrameParser,
  encodeConnect,
  encodeDisconnect,
  encodePingreq,
  encodePuback,
  encodeSubscribe,
} = require('./mqtt-protocol');

class TelemetryIngest extends EventEmitter {
  constructor({
    host = '127.0.0.1',
    port = 1883,
    username = '',
    password = '',
    tlsOptions = null,
    clientId = 'telemetry-ingest-01',
    telemetryTopic = 'iot/+/telemetry',
    statusTopic = 'iot/+/status',
    historyLimit = 120,
    eventLimit = 40,
    lowBatteryV = 3.55,
    outputPath = null,
    keepAliveSec = 15,
    backoffOptions = { initialDelayMs: 200, maxDelayMs: 5000, factor: 2, jitterRatio: 0.2 },
    logger = console.log,
  } = {}) {
    super();
    this.host = host;
    this.port = port;
    this.username = username;
    this.password = password;
    this.tlsOptions = tlsOptions;
    this.clientId = clientId;
    this.telemetryTopic = telemetryTopic;
    this.statusTopic = statusTopic;
    this.historyLimit = historyLimit;
    this.eventLimit = eventLimit;
    this.lowBatteryV = lowBatteryV;
    this.outputPath = outputPath;
    this.keepAliveSec = keepAliveSec;
    this.backoff = new Backoff(backoffOptions);
    this.logger = logger;

    this.socket = null;
    this.connected = false;
    this.stopped = false;
    this.reconnectTimer = null;
    this.pingTimer = null;
    this.nextPacketId = 1;

    this.seenKeys = new Set();
    this.received = [];
    this.duplicateCount = 0;
    this.bufferedRecoveredCount = 0;
    this.devices = new Map(); // deviceId -> device snapshot
    this.events = [];
  }

  _allocPacketId() {
    const id = this.nextPacketId;
    this.nextPacketId = (this.nextPacketId % 65535) + 1;
    return id;
  }

  _pushEvent(type, message, deviceId = null) {
    const ev = {
      timestamp: new Date().toISOString(),
      type, // info | ok | warn | error
      deviceId,
      message,
    };
    this.events.unshift(ev);
    if (this.events.length > this.eventLimit) {
      this.events.length = this.eventLimit;
    }
    this.emit('event', ev);
    return ev;
  }

  _getOrCreateDevice(deviceId) {
    let dev = this.devices.get(deviceId);
    if (!dev) {
      dev = {
        deviceId,
        status: 'unknown',
        statusReason: null,
        lastSeenAt: null,
        lastReading: null,
        totalReadings: 0,
        bufferedRecovered: 0,
        lowBattery: false,
      };
      this.devices.set(deviceId, dev);
    }
    return dev;
  }

  getSnapshot() {
    return {
      brokerConnected: this.connected,
      lowBatteryV: this.lowBatteryV,
      totals: {
        readings: this.received.length,
        duplicatesIgnored: this.duplicateCount,
        bufferedRecovered: this.bufferedRecoveredCount,
      },
      devices: Array.from(this.devices.values()),
      readings: this.received.slice(-this.historyLimit),
      events: this.events.slice(0, 25),
      updatedAt: new Date().toISOString(),
    };
  }

  start() {
    this.stopped = false;
    if (this.outputPath) {
      fs.mkdirSync(path.dirname(this.outputPath), { recursive: true });
      fs.writeFileSync(this.outputPath, '', 'utf8');
    }
    this._connect();
  }

  stop() {
    this.stopped = true;
    this.connected = false;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
    if (this.socket && !this.socket.destroyed) {
      try {
        this.socket.write(encodeDisconnect());
      } catch {
        // Ignore close errors.
      }
      this.socket.end();
      this.socket.destroy();
    }
    this.socket = null;
  }

  _connect() {
    if (this.stopped) return;
    const parser = new MqttFrameParser();
    const socket = this.tlsOptions
      ? tls.connect({ host: this.host, port: this.port, ...this.tlsOptions })
      : net.createConnection({ host: this.host, port: this.port });
    this.socket = socket;

    const connectEvent = this.tlsOptions ? 'secureConnect' : 'connect';
    socket.on(connectEvent, () => {
      socket.write(
        encodeConnect({
          clientId: this.clientId,
          keepAlive: this.keepAliveSec,
          cleanSession: true,
          username: this.username,
          password: this.password,
        })
      );
    });

    socket.on('data', (chunk) => {
      let packets;
      try {
        packets = parser.push(chunk);
      } catch (err) {
        this.logger(`[INGEST] Protocol error: ${err.message}`);
        socket.destroy();
        return;
      }
      for (const packet of packets) {
        this._handlePacket(packet);
      }
    });

    socket.on('error', () => {
      // Handled in close listener.
    });

    socket.on('close', () => {
      const wasConnected = this.connected;
      this.connected = false;
      this.socket = null;
      if (this.pingTimer) {
        clearInterval(this.pingTimer);
        this.pingTimer = null;
      }
      if (wasConnected) {
        this._pushEvent('warn', 'Ingest disconnected from MQTT broker');
        this.emit('state', this.getSnapshot());
      }
      if (!this.stopped) {
        const delayMs = this.backoff.nextDelayMs();
        this.reconnectTimer = setTimeout(() => {
          this.reconnectTimer = null;
          this._connect();
        }, delayMs);
      }
    });
  }

  _handlePacket(packet) {
    switch (packet.type) {
      case 'CONNACK': {
        if (packet.returnCode !== 0) {
          this.logger(`[INGEST] Broker rejected connection (code ${packet.returnCode})`);
          this.socket.destroy();
          return;
        }
        this.connected = true;
        this.backoff.reset();
        this.socket.write(
          encodeSubscribe({
            packetId: this._allocPacketId(),
            subscriptions: [
              { topic: this.telemetryTopic, qos: 1 },
              { topic: this.statusTopic, qos: 1 },
            ],
          })
        );
        this.pingTimer = setInterval(() => {
          if (this.connected && this.socket && !this.socket.destroyed) {
            this.socket.write(encodePingreq());
          }
        }, Math.max(2000, this.keepAliveSec * 500));
        this._pushEvent('ok', 'Ingest connected to MQTT broker');
        this.emit('state', this.getSnapshot());
        break;
      }

      case 'SUBACK': {
        this.logger(
          `[INGEST] Subscribed to "${this.telemetryTopic}" and "${this.statusTopic}"`
        );
        break;
      }

      case 'PUBLISH': {
        if (packet.qos === 1 && packet.packetId !== null && this.socket && !this.socket.destroyed) {
          this.socket.write(encodePuback(packet.packetId));
        }
        if (packet.topic.endsWith('/status')) {
          this._recordStatus(packet);
        } else {
          this._recordReading(packet);
        }
        break;
      }

      default:
        break;
    }
  }

  _recordStatus(packet) {
    let msg;
    try {
      msg = JSON.parse(packet.payload.toString('utf8'));
    } catch {
      return;
    }
    const deviceId = msg.deviceId || packet.topic.split('/')[1] || 'unknown';
    const dev = this._getOrCreateDevice(deviceId);
    const prevStatus = dev.status;
    dev.status = msg.status || 'unknown';
    dev.statusReason = msg.reason || null;
    dev.lastSeenAt = msg.timestamp || new Date().toISOString();

    if (dev.status !== prevStatus) {
      if (dev.status === 'offline') {
        const suffix = msg.reason === 'lwt-unexpected-disconnect' ? ' (LWT)' : '';
        this._pushEvent('error', `${deviceId} went offline${suffix}`, deviceId);
      } else if (dev.status === 'online') {
        this._pushEvent('ok', `${deviceId} is online`, deviceId);
      }
    }
    this.emit('state', this.getSnapshot());
  }

  _recordReading(packet) {
    const receivedAt = new Date().toISOString();
    let reading;
    try {
      reading = JSON.parse(packet.payload.toString('utf8'));
    } catch {
      this.logger(`[INGEST] Ignored non-JSON payload on ${packet.topic}`);
      return;
    }

    const deviceId = reading.deviceId || packet.topic.split('/')[1] || 'unknown';
    const key = `${deviceId}:${reading.seq}`;
    if (this.seenKeys.has(key)) {
      this.duplicateCount += 1;
      this._pushEvent('info', `Deduplicated retry ${key} (DUP=${packet.dup})`, deviceId);
      return;
    }

    this.seenKeys.add(key);
    const entry = {
      topic: packet.topic,
      receivedAt,
      qos: packet.qos,
      dup: packet.dup,
      ...reading,
      deviceId,
    };

    this.received.push(entry);
    if (this.outputPath) {
      fs.appendFileSync(this.outputPath, `${JSON.stringify(entry)}\n`, 'utf8');
    }

    const dev = this._getOrCreateDevice(deviceId);
    const wasLow = dev.lowBattery;
    dev.status = 'online';
    dev.lastSeenAt = receivedAt;
    dev.lastReading = entry;
    dev.totalReadings += 1;
    dev.lowBattery = typeof entry.batteryV === 'number' && entry.batteryV < this.lowBatteryV;

    if (entry.buffered) {
      this.bufferedRecoveredCount += 1;
      dev.bufferedRecovered += 1;
      this._pushEvent(
        'warn',
        `Recovered buffered seq=${entry.seq} from ${deviceId}`,
        deviceId
      );
    }
    if (dev.lowBattery && !wasLow) {
      this._pushEvent(
        'error',
        `Low battery alert: ${deviceId} at ${entry.batteryV}V (entering power-save)`,
        deviceId
      );
    }

    const mode = entry.buffered ? 'BUFFERED' : 'LIVE';
    this.logger(
      `[INGEST] ${deviceId} seq=${entry.seq} [${mode}] temp=${entry.tempC}C hum=${entry.humidityPct}% bat=${entry.batteryV ?? 'n/a'}V`
    );
    this.emit('reading', entry);
    this.emit('state', this.getSnapshot());
  }
}

module.exports = { TelemetryIngest };
