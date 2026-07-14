#!/usr/bin/env node
'use strict';

const http = require('http');
const fs = require('fs');
const net = require('net');
const path = require('path');

const PORT = Number(process.env.PORTAL_PORT || 3000);
const ROOT = path.resolve(__dirname, '..');
const FILES = {
  '/': { file: path.join(__dirname, 'index.html'), type: 'text/html; charset=utf-8' },
  '/index.html': { file: path.join(__dirname, 'index.html'), type: 'text/html; charset=utf-8' },
  '/style.css': { file: path.join(__dirname, 'style.css'), type: 'text/css; charset=utf-8' },
  '/app.js': { file: path.join(__dirname, 'app.js'), type: 'application/javascript; charset=utf-8' },
  '/assets/ringring-live.jpg': { file: path.join(ROOT, 'ringring.jpg'), type: 'image/jpeg' },
  '/assets/ringring-vidus1.png': { file: path.join(ROOT, 'streamers', 'vidus1', 'ringring_new.png'), type: 'image/png' },
};

const SERVICES = [
  {
    id: 'live',
    name: '凑企鹅直播间',
    port: 8000,
    path: '/',
  },
  {
    id: 'vidus1',
    name: '铃铃实时互动',
    port: 3070,
    healthPorts: [3070, 3080],
    path: '/',
  },
];

function probe(port, timeoutMs = 700) {
  return new Promise((resolve) => {
    const socket = net.createConnection({ host: '127.0.0.1', port });
    let done = false;
    const finish = (online) => {
      if (done) return;
      done = true;
      socket.destroy();
      resolve(online);
    };
    socket.setTimeout(timeoutMs);
    socket.once('connect', () => finish(true));
    socket.once('timeout', () => finish(false));
    socket.once('error', () => finish(false));
  });
}

function requestHostname(req) {
  try {
    return new URL(`http://${req.headers.host || `localhost:${PORT}`}`).hostname;
  } catch (_) {
    return 'localhost';
  }
}

function serviceUrl(hostname, service) {
  const host = hostname.includes(':') ? `[${hostname}]` : hostname;
  return `http://${host}:${service.port}${service.path}`;
}

function sendJson(res, status, data) {
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
  });
  res.end(JSON.stringify(data));
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://localhost:${PORT}`);
  if (req.method === 'GET' && url.pathname === '/api/services') {
    const hostname = requestHostname(req);
    const states = await Promise.all(SERVICES.map(async (service) => {
      const healthPorts = service.healthPorts || [service.port];
      const checks = await Promise.all(healthPorts.map((port) => probe(port)));
      return {
        ...service,
        online: checks.every(Boolean),
        url: serviceUrl(hostname, service),
      };
    }));
    return sendJson(res, 200, { services: states });
  }

  const entry = FILES[url.pathname];
  if (req.method !== 'GET' || !entry || !fs.existsSync(entry.file)) {
    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('404 Not Found');
    return;
  }
  res.writeHead(200, {
    'Content-Type': entry.type,
    'Cache-Control': url.pathname.startsWith('/assets/') ? 'public, max-age=3600' : 'no-store',
  });
  fs.createReadStream(entry.file).pipe(res);
});

if (require.main === module) {
  server.listen(PORT, '0.0.0.0', () => {
    console.log(`主播选择入口: http://localhost:${PORT}`);
  });
}

module.exports = { server, probe };
