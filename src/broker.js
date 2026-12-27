'use strict';

/**
 * Minimal MQTT 3.1.1 broker with:
 * - Optional/enforced username & password auth (constant-time comparison)
 * - Optional TLS listener (`tlsOptions: { key, cert, ca }`)
 * - Last Will and Testament (LWT) publishing on abrupt disconnects
 * - Retained messages (so late subscribers receive latest device status)
 * - QoS 1 PUBACK & wildcard topic routing (+, #)
 */

const fs = require('node:fs');
const net = require('node:net');
const tls = require('node:tls');
const { loadConfig, secretsEqual } = require('./config');
const {
  MqttFrameParser,
  encodeConnack,
  encodePuback,
  encodePublish,
  encodeSuback,
  encodePingresp,
  topicMatches,
} = require('./mqtt-protocol');

class MqttBroker {
  constructor({
    host = '127.0.0.1',
    port = 1883,
    auth = null, // { username, password }
    tlsOptions = null, // { key, cert, ca }
    logger = console.log,
  } = {}) {
    this.host = host;
    this.port = port;
    this.auth = auth && auth.username && auth.password ? auth : null;
    this.tlsOptions = tlsOptions;
    this.logger = logger;

    this.server = null;
    this.clients = new Set();
    this.retained = new Map(); // topic -> { topic, payload, qos }
    this.nextPacketId = 1;
    this.stats = {
      connections: 0,
      authRejections: 0,
      publishesReceived: 0,
      publishesForwarded: 0,
      lwtPublished: 0,
      forcedDrops: 0,
    };
  }

  _allocPacketId() {
    const id = this.nextPacketId;
    this.nextPacketId = (this.nextPacketId % 65535) + 1;
    return id;
  }

  start() {
    if (this.server) return Promise.resolve(this.address());

    return new Promise((resolve, reject) => {
      const onConn = (socket) => this._handleConnection(socket);
      const server = this.tlsOptions
        ? tls.createServer(this.tlsOptions, onConn)
        : net.createServer(onConn);

      server.on('error', reject);
      server.listen(this.port, this.host, () => {
        server.off('error', reject);
        this.server = server;
        const addr = server.address();
        const scheme = this.tlsOptions ? 'mqtts' : 'mqtt';
        const authLabel = this.auth ? 'auth=required' : 'auth=off';
        this.logger(`[BROKER] Listening on ${scheme}://${addr.address}:${addr.port} (${authLabel})`);
        resolve(addr);
      });
    });
  }

  address() {
    return this.server ? this.server.address() : null;
  }

  /**
   * Drop client sockets abruptly (triggers LWT for clients that did not send DISCONNECT).
   */
  dropAllClients() {
    const count = this.clients.size;
    const snapshot = Array.from(this.clients);
    for (const client of snapshot) {
      client.socket.destroy();
    }
    this.stats.forcedDrops += count;
    if (count > 0) {
      this.logger(`[BROKER] Abruptly dropped ${count} active client socket(s)`);
    }
  }

  stop() {
    if (!this.server) return Promise.resolve();
    const server = this.server;
    this.server = null;

    for (const client of Array.from(this.clients)) {
      // Suppress LWT on intentional broker shutdown so state reflects server stop cleanly.
      client.cleanDisconnect = true;
      client.socket.destroy();
    }
    this.clients.clear();

    return new Promise((resolve) => {
      server.close(() => {
        this.logger('[BROKER] Stopped');
        resolve();
      });
    });
  }

  _handleConnection(socket) {
    const parser = new MqttFrameParser();
    const client = {
      socket,
      clientId: null,
      authenticated: false,
      subscriptions: [],
      will: null,
      cleanDisconnect: false,
    };
    this.clients.add(client);

    socket.on('data', (chunk) => {
      let packets;
      try {
        packets = parser.push(chunk);
      } catch (err) {
        this.logger(`[BROKER] Protocol error from ${client.clientId || 'unknown'}: ${err.message}`);
        socket.destroy();
        return;
      }
      for (const packet of packets) {
        this._handlePacket(client, packet);
      }
    });

    socket.on('close', () => {
      const wasActive = this.clients.delete(client);
      if (wasActive && client.authenticated && client.will && !client.cleanDisconnect) {
        this.stats.lwtPublished += 1;
        this.logger(`[BROKER] LWT triggered for ${client.clientId} on "${client.will.topic}"`);
        this._storeAndForward({
          topic: client.will.topic,
          payload: client.will.payload,
          qos: client.will.qos,
          retain: client.will.retain,
          dup: false,
        });
      }
      if (client.clientId) {
        this.logger(`[BROKER] Client disconnected: ${client.clientId}`);
      }
    });

    socket.on('error', () => {
      // Close handler performs cleanup and LWT dispatch.
    });
  }

  _handlePacket(client, packet) {
    switch (packet.type) {
      case 'CONNECT': {
        if (this.auth) {
          const userOk = secretsEqual(packet.username, this.auth.username);
          const passOk = secretsEqual(packet.password, this.auth.password);
          if (!userOk || !passOk) {
            this.stats.authRejections += 1;
            this.logger(`[BROKER] Rejected unauthorized client "${packet.clientId}"`);
            // MQTT 3.1.1 CONNACK return code 4 = bad username or password
            client.socket.write(encodeConnack({ sessionPresent: false, returnCode: 4 }));
            client.socket.end();
            return;
          }
        }
        client.clientId = packet.clientId;
        client.authenticated = true;
        client.will = packet.will || null;
        this.stats.connections += 1;
        this.logger(
          `[BROKER] Client connected: ${client.clientId}${client.will ? ' (LWT armed)' : ''}`
        );
        client.socket.write(encodeConnack({ sessionPresent: false, returnCode: 0 }));
        break;
      }

      case 'SUBSCRIBE': {
        if (!client.authenticated) {
          client.socket.destroy();
          return;
        }
        const returnCodes = [];
        for (const sub of packet.subscriptions) {
          client.subscriptions.push(sub);
          const granted = Math.min(sub.qos, 1);
          returnCodes.push(granted);
          this.logger(`[BROKER] ${client.clientId} subscribed to "${sub.topic}" (QoS ${granted})`);
        }
        client.socket.write(encodeSuback({ packetId: packet.packetId, returnCodes }));

        // Deliver any matching retained messages (e.g., latest device online/offline status).
        for (const entry of this.retained.values()) {
          const matched = packet.subscriptions.find((sub) => topicMatches(sub.topic, entry.topic));
          if (!matched) continue;
          const qos = Math.min(entry.qos, matched.qos, 1);
          client.socket.write(
            encodePublish({
              topic: entry.topic,
              payload: entry.payload,
              qos,
              retain: true,
              packetId: qos > 0 ? this._allocPacketId() : 0,
            })
          );
        }
        break;
      }

      case 'PUBLISH': {
        if (!client.authenticated) {
          client.socket.destroy();
          return;
        }
        this.stats.publishesReceived += 1;
        if (packet.qos === 1 && packet.packetId !== null) {
          client.socket.write(encodePuback(packet.packetId));
        }
        this._storeAndForward(packet);
        break;
      }

      case 'PUBACK':
        break;

      case 'PINGREQ':
        client.socket.write(encodePingresp());
        break;

      case 'DISCONNECT':
        client.cleanDisconnect = true;
        client.socket.end();
        break;

      default:
        break;
    }
  }

  _storeAndForward(packet) {
    if (packet.retain) {
      if (packet.payload.length === 0) {
        this.retained.delete(packet.topic);
      } else {
        this.retained.set(packet.topic, {
          topic: packet.topic,
          payload: Buffer.from(packet.payload),
          qos: packet.qos,
        });
      }
    }

    for (const client of this.clients) {
      if (!client.authenticated || client.socket.destroyed) continue;
      const matched = client.subscriptions.find((sub) => topicMatches(sub.topic, packet.topic));
      if (!matched) continue;

      const qos = Math.min(packet.qos, matched.qos, 1);
      const out = encodePublish({
        topic: packet.topic,
        payload: packet.payload,
        qos,
        dup: packet.dup,
        retain: packet.retain,
        packetId: qos > 0 ? this._allocPacketId() : 0,
      });
      client.socket.write(out);
      this.stats.publishesForwarded += 1;
    }
  }
}

module.exports = { MqttBroker };

if (require.main === module) {
  const cfg = loadConfig();
  const auth = cfg.authRequired
    ? { username: cfg.mqttUsername, password: cfg.mqttPassword }
    : null;
  let tlsOptions = null;
  if (cfg.tlsEnabled) {
    if (!cfg.tlsKeyPath || !cfg.tlsCertPath) {
      console.error('[BROKER] MQTT_TLS=true requires MQTT_TLS_KEY_PATH and MQTT_TLS_CERT_PATH');
      process.exit(1);
    }
    tlsOptions = {
      key: fs.readFileSync(cfg.tlsKeyPath),
      cert: fs.readFileSync(cfg.tlsCertPath),
      ...(cfg.tlsCaPath ? { ca: fs.readFileSync(cfg.tlsCaPath) } : {}),
    };
  }

  const broker = new MqttBroker({
    host: cfg.mqttHost,
    port: cfg.mqttPort,
    auth,
    tlsOptions,
  });

  broker.start().catch((err) => {
    console.error('[BROKER] Failed to start:', err.message);
    process.exit(1);
  });

  process.on('SIGINT', async () => {
    await broker.stop();
    process.exit(0);
  });
}
