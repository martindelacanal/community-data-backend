'use strict';

const { test } = require('node:test');
const { once } = require('node:events');
const assert = require('node:assert/strict');
const express = require('express');
const configureRequestParsing = require('./requestParsing');

test('query filters, empty bodies and CSV-only JSON limits are preserved', async t => {
  const app = express();
  configureRequestParsing(app);
  const csv = '/api/article/bulk/validate';
  app.post(['/ordinary', csv], (req, res) => res.json({ query: req.query, body: req.body }));
  app.use((err, _req, res, _next) => res.status(err.status || 500).end());
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise(resolve => server.close(resolve)));
  const post = (path, body) => fetch('http://127.0.0.1:' + server.address().port + path, {
    method: 'POST', headers: body ? { 'content-type': 'application/json' } : {}, body
  });
  const empty = await post('/ordinary?items[]=1&items[]=2&filter[id]=3');
  assert.deepEqual(await empty.json(), { query: { items: ['1', '2'], filter: { id: '3' } }, body: {} });
  const payload = JSON.stringify({ csv: 'x'.repeat(110 * 1024) });
  assert.equal((await post('/ordinary', payload)).status, 413);
  assert.deepEqual((await (await post(csv, payload)).json()).body, JSON.parse(payload));
  assert.equal((await post(csv, '{')).status, 400);
  assert.equal((await post(csv, JSON.stringify({ csv: 'x'.repeat(5 * 1024 * 1024) }))).status, 413);
});
