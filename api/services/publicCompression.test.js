'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const express = require('express');
const http = require('node:http');
const { once } = require('node:events');
const zlib = require('node:zlib');
const publicCompression = require('./publicCompression');

test('compresses only large successful public JSON and negotiates with clients', async t => {
  const app = express();
  const body = { name: 'community'.repeat(1000) };
  app.use(publicCompression);
  app.use((req, res) => {
    if (req.query.cookie) res.cookie('x', '1');
    if (req.query.error) res.status(400);
    res.json(req.query.small ? { ok: true } : body);
  });
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => server.close());
  function get(path, encoding, method = 'GET') {
    return new Promise((resolve, reject) => {
      const options = { hostname: '127.0.0.1', port: server.address().port, path, method,
        headers: { 'Accept-Encoding': encoding } };
      http.request(options, res => {
        const chunks = [];
        res.on('data', chunk => chunks.push(chunk));
        res.on('end', () => resolve({ headers: res.headers, bytes: Buffer.concat(chunks) }));
      }).on('error', reject).end();
    });
  }
  for (const encoding of ['gzip', 'br']) {
    const { headers, bytes } = await get('/api/trusted-resources/public?view=map', encoding);
    assert.match(headers.vary, /Accept-Encoding/i);
    assert.equal(headers['content-encoding'], encoding);
    const decode = encoding === 'br' ? zlib.brotliDecompressSync : zlib.gunzipSync;
    assert.deepEqual(JSON.parse(decode(bytes)), body);
  }
  for (const path of ['/api/signin', '/api/calendar/events?cookie=1', '/api/calendar/events?small=1',
    '/api/calendar/events?error=1', '/api/trusted-resources/public-admin', '/api/health-events/mine']) {
    assert.equal((await get(path, 'br, gzip')).headers['content-encoding'], undefined);
  }
  assert.equal((await get('/api/calendar/events', 'gzip', 'POST')).headers['content-encoding'], undefined);
  assert.equal((await get('/api/calendar/events', 'identity')).headers['content-encoding'], undefined);
});
