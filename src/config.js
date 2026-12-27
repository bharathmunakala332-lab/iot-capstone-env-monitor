'use strict';

/**
 * Zero-dependency configuration and secret loader.
 *
 * Reads optional `.env` from the repository root (without overriding already
 * set environment variables). Never prints or exposes secret values in logs.
 */

const crypto = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');

const DEFAULT_ENV_PATH = path.resolve(__dirname, '..', '.env');

function parseEnvFile(content) {
  const vars = {};
  for (const rawLine of content.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith('#')) continue;
    const eqIdx = line.indexOf('=');
    if (eqIdx <= 0) continue;
    const key = line.slice(0, eqIdx).trim();
    let value = line.slice(eqIdx + 1).trim();
    if (
      (value.startsWith('"') && value.endsWith('"')) ||
      (value.startsWith("'") && value.endsWith("'"))
    ) {
      value = value.slice(1, -1);
    }
    vars[key] = value;
  }
  return vars;
}

function loadEnvFile(envPath = DEFAULT_ENV_PATH) {
  if (!fs.existsSync(envPath)) return false;
  const parsed = parseEnvFile(fs.readFileSync(envPath, 'utf8'));
  for (const [key, value] of Object.entries(parsed)) {
    if (process.env[key] === undefined) {
      process.env[key] = value;
    }
  }
  return true;
}

function parseBool(value, fallback = false) {
  if (value === undefined || value === null || value === '') return fallback;
  return ['1', 'true', 'yes', 'on'].includes(String(value).toLowerCase());
}

/**
 * Constant-time credential comparison to avoid timing side channels.
 */
function secretsEqual(actual, expected) {
  const a = Buffer.from(String(actual ?? ''), 'utf8');
  const b = Buffer.from(String(expected ?? ''), 'utf8');
  if (a.length !== b.length) return false;
  return crypto.timingSafeEqual(a, b);
}

/**
 * Generate an ephemeral CSPRNG secret for local single-process runs when no
 * `.env` password is supplied, ensuring zero hardcoded passwords live in code.
 */
function generateEphemeralSecret() {
  return crypto.randomBytes(24).toString('base64url');
}

function loadConfig({ allowEphemeralAuth = false } = {}) {
  loadEnvFile();

  const tlsEnabled = parseBool(process.env.MQTT_TLS, false);
  const mqttHost = process.env.MQTT_HOST || '127.0.0.1';
  const mqttPort = Number(process.env.MQTT_PORT || (tlsEnabled ? 8883 : 1883));
  let mqttUsername = process.env.MQTT_USERNAME || '';
  let mqttPassword = process.env.MQTT_PASSWORD || '';
  let authSource = 'env';

  if ((!mqttUsername || !mqttPassword) && allowEphemeralAuth) {
    mqttUsername = mqttUsername || 'ephemeral-local';
    mqttPassword = mqttPassword || generateEphemeralSecret();
    authSource = 'ephemeral';
  }

  return {
    mqttHost,
    mqttPort,
    mqttUsername,
    mqttPassword,
    authRequired: Boolean(mqttUsername && mqttPassword),
    authSource,
    tlsEnabled,
    tlsKeyPath: process.env.MQTT_TLS_KEY_PATH || '',
    tlsCertPath: process.env.MQTT_TLS_CERT_PATH || '',
    tlsCaPath: process.env.MQTT_TLS_CA_PATH || '',
    deviceId: process.env.DEVICE_ID || 'esp32-env-01',
    sampleIntervalMs: Number(process.env.SAMPLE_INTERVAL_MS || 2000),
    lowBatteryV: Number(process.env.LOW_BATTERY_V || 3.55),
    bufferMaxSize: Number(process.env.BUFFER_MAX_SIZE || 200),
    dashboardHost: process.env.DASHBOARD_HOST || '127.0.0.1',
    dashboardPort: Number(process.env.DASHBOARD_PORT || 3000),
  };
}

/**
 * Redact sensitive fields before printing configuration diagnostics.
 */
function redactConfig(config) {
  return {
    mqttHost: config.mqttHost,
    mqttPort: config.mqttPort,
    mqttUsername: config.mqttUsername || '(none)',
    mqttPassword: config.mqttPassword ? '[REDACTED]' : '(none)',
    authSource: config.authSource,
    tlsEnabled: config.tlsEnabled,
    deviceId: config.deviceId,
    sampleIntervalMs: config.sampleIntervalMs,
    lowBatteryV: config.lowBatteryV,
    bufferMaxSize: config.bufferMaxSize,
    dashboardHost: config.dashboardHost,
    dashboardPort: config.dashboardPort,
  };
}

module.exports = {
  parseEnvFile,
  loadEnvFile,
  loadConfig,
  redactConfig,
  secretsEqual,
  generateEphemeralSecret,
};
