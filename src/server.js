'use strict';

/**
 * Zero-dependency HTTP + Server-Sent Events (SSE) server serving the
 * human-readable IoT monitoring dashboard and JSON telemetry API.
 */

const fs = require('node:fs');
const http = require('node:http');
const path = require('node:path');
const { loadConfig } = require('./config');
const { TelemetryIngest } = require('./ingest');

const PUBLIC_DIR = path.resolve(__dirname, '..', 'public');

const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.json': 'application/json; charset=utf-8',
};

function sendJson(res, status, payload) {
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
    'X-Content-Type-Options': 'nosniff',
  });
  res.end(JSON.stringify(payload));
}

function createDashboardServer({
  ingest,
  host = '127.0.0.1',
  port = 3000,
  onSimulateOutage = null,
  logger = console.log,
}) {
  const sseClients = new Set();

  const broadcast = (eventName, payload) => {
    const chunk = `event: ${eventName}\ndata: ${JSON.stringify(payload)}\n\n`;
    for (const res of sseClients) {
      res.write(chunk);
    }
  };

  const handleState = (snapshot) => {
    broadcast('state', { ...snapshot, simulationAvailable: Boolean(onSimulateOutage) });
  };
  ingest.on('state', handleState);

  const server = http.createServer((req, res) => {
    const url = new URL(req.url || '/', `http://${req.headers.host || '127.0.0.1'}`);

    if (url.pathname === '/api/health') {
      return sendJson(res, 200, {
        ok: true,
        brokerConnected: ingest.connected,
        devices: ingest.devices.size,
        uptimeSec: Math.round(process.uptime()),
      });
    }

    if (url.pathname === '/api/state') {
      return sendJson(res, 200, {
        ...ingest.getSnapshot(),
        simulationAvailable: Boolean(onSimulateOutage),
      });
    }

    if (url.pathname === '/api/readings') {
      const limit = Math.max(1, Math.min(200, Number(url.searchParams.get('limit') || 50)));
      return sendJson(res, 200, {
        readings: ingest.received.slice(-limit),
        total: ingest.received.length,
      });
    }

    if (url.pathname === '/api/simulate/outage' && req.method === 'POST') {
      if (!onSimulateOutage) {
        return sendJson(res, 404, { error: 'Outage simulation not enabled in this mode' });
      }
      const durationMs = Math.max(2000, Math.min(15000, Number(url.searchParams.get('ms') || 6000)));
      const started = onSimulateOutage(durationMs);
      return sendJson(res, started ? 202 : 409, { started, durationMs });
    }

    if (url.pathname === '/api/events') {
      res.writeHead(200, {
        'Content-Type': 'text/event-stream; charset=utf-8',
        'Cache-Control': 'no-cache, no-transform',
        Connection: 'keep-alive',
        'X-Content-Type-Options': 'nosniff',
      });
      res.write(`event: state\ndata: ${JSON.stringify({ ...ingest.getSnapshot(), simulationAvailable: Boolean(onSimulateOutage) })}\n\n`);
      sseClients.add(res);
      const keepAlive = setInterval(() => {
        res.write(': keepalive\n\n');
      }, 15000);
      req.on('close', () => {
        clearInterval(keepAlive);
        sseClients.delete(res);
      });
      return;
    }

    // Serve static files from public/ with strict path traversal protection.
    let relPath = url.pathname === '/' ? 'index.html' : url.pathname.replace(/^\/+/, '');
    if (relPath === 'docs/system-diagram.svg') {
      const diagramPath = path.resolve(__dirname, '..', 'docs', 'system-diagram.svg');
      if (fs.existsSync(diagramPath)) {
        res.writeHead(200, {
          'Content-Type': 'image/svg+xml',
          'X-Content-Type-Options': 'nosniff',
        });
        return fs.createReadStream(diagramPath).pipe(res);
      }
    }

    const filePath = path.resolve(PUBLIC_DIR, relPath);
    if (!filePath.startsWith(PUBLIC_DIR + path.sep) && filePath !== path.join(PUBLIC_DIR, 'index.html')) {
      res.writeHead(403);
      return res.end('Forbidden');
    }

    if (!fs.existsSync(filePath) || fs.statSync(filePath).isDirectory()) {
      res.writeHead(404);
      return res.end('Not found');
    }

    const ext = path.extname(filePath).toLowerCase();
    res.writeHead(200, {
      'Content-Type': MIME_TYPES[ext] || 'application/octet-stream',
      'X-Content-Type-Options': 'nosniff',
      'Content-Security-Policy':
        "default-src 'self'; img-src 'self' data:; style-src 'self'; script-src 'self'; connect-src 'self'",
    });
    fs.createReadStream(filePath).pipe(res);
  });

  const start = () =>
    new Promise((resolve, reject) => {
      server.on('error', reject);
      server.listen(port, host, () => {
        server.off('error', reject);
        const addr = server.address();
        logger(`[DASHBOARD] Live at http://${addr.address}:${addr.port}`);
        resolve(addr);
      });
    });

  const stop = () => {
    ingest.off('state', handleState);
    for (const res of sseClients) {
      res.end();
    }
    sseClients.clear();
    return new Promise((resolve) => {
      server.close(() => resolve());
    });
  };

  return { server, start, stop };
}

module.exports = { createDashboardServer };

if (require.main === module) {
  const cfg = loadConfig();
  const tlsOptions = cfg.tlsEnabled
    ? {
        ...(cfg.tlsCaPath ? { ca: fs.readFileSync(cfg.tlsCaPath) } : {}),
        rejectUnauthorized: true,
      }
    : null;

  const ingest = new TelemetryIngest({
    host: cfg.mqttHost,
    port: cfg.mqttPort,
    username: cfg.mqttUsername,
    password: cfg.mqttPassword,
    tlsOptions,
    lowBatteryV: cfg.lowBatteryV,
  });

  const dashboard = createDashboardServer({
    ingest,
    host: cfg.dashboardHost,
    port: cfg.dashboardPort,
  });

  ingest.start();
  dashboard.start().catch((err) => {
    console.error('[DASHBOARD] Failed to start:', err.message);
    process.exit(1);
  });

  process.on('SIGINT', async () => {
    ingest.stop();
    await dashboard.stop();
    process.exit(0);
  });
}
