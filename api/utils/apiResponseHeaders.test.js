'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const express = require('express');
const { once } = require('node:events');
const apiResponseHeaders = require('./apiResponseHeaders');

test('private responses and errors cannot be cached, explicit public policies are preserved', async t => {
  const app = express();
  app.use('/api', apiResponseHeaders);
  app.get('/api/public', (req, res) => res.set('Cache-Control', 'public, max-age=15').json({}));
  app.get('/api/private', (req, res) => res.json({}));
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise(resolve => server.close(resolve)));
  const base = 'http://127.0.0.1:' + server.address().port + '/api/';
  for (const path of ['private', 'missing', 'public']) {
    const response = await fetch(base + path);
    await response.text();
    assert.equal(response.headers.get('cache-control'), path === 'public' ? 'public, max-age=15' : 'private, no-store');
    assert.equal(response.headers.get('x-content-type-options'), 'nosniff');
    assert.equal(response.headers.get('referrer-policy'), 'no-referrer');
  }
});
