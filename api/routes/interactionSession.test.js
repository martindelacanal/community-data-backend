'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const crypto = require('node:crypto');
const { createInteractionSession } = require('../services/interactionSession');

// Load the deployed handler and its input normalization without connecting to
// MySQL, IP services, email, or any authenticated application.
const src = fs.readFileSync(path.join(__dirname, 'user.js'), 'utf8');
const start = src.indexOf('const INTERACTION_PAGE_TYPE_ROUTE_GROUPS =');
const end = src.indexOf("router.post('/interaction/session/ping',", start);
const id = '56452f22-45ef-4db6-b393-1c7db2bb4461';
const payload = {
  sessionPublicId: id, visitorId: 'test-visitor', pageType: 'article_detail',
  routePath: '/article/test', entityType: 'article', entityId: 31
};

function app(query) {
  assert.ok(start > 0 && end > start);
  let handler;
  const log = [];
  const logger = { error: (...args) => log.push(args) };
  const calls = [];
  const db = { query: async (sql, args) => {
    calls.push({ sql, args });
    return query(sql, args);
  } };
  let geo = 0;
  vm.runInNewContext(src.slice(start, end), {
    router: { post: (name, _, fn) => {
      assert.equal(name, '/interaction/session/start');
      handler = fn;
    } },
    crypto, console: logger, logger, createInteractionSession,
    mysqlConnection: { promise: () => db },
    resolveInteractionGeoFromIp: async () => { geo++; return { status: 'local', source: 'fixture' }; }
  });
  return {
    calls, log, geolocations: () => geo,
    async post(body = payload, userId = null) {
      const res = {
        status(code) { this.code = code; return this; },
        json(value) { this.body = JSON.parse(JSON.stringify(value)); }
      };
      const data = userId ? { data: JSON.stringify({ id: userId }) } : null;
      await handler({ body, data, headers: {}, ip: '127.0.0.1', query: {} }, res);
      return res;
    }
  };
}

test('a normal visit needs only one parameterized insert with server-defined fields', async () => {
  const server = app(async () => [{ affectedRows: 1 }]);
  const res = await server.post({ ...payload, metadata: { sample: 'ok' }, user_id: 921 }, 17);
  assert.equal(res.code, 201);
  assert.deepEqual(res.body, { sessionPublicId: id });
  assert.equal(server.calls.length, 1);
  const [{ sql, args }] = server.calls;
  assert.match(sql, /^INSERT INTO interaction_sessions /);
  assert.equal(sql.match(/\?/g).length, 33);
  assert.equal(args.length, 33);
  assert.deepEqual(args.slice(0, 5), [id, 'test-visitor', 17, 1, '127.0.0.1']);
  assert.deepEqual(args.slice(8, 15), ['/article/test', null, '/article/:slug', 'article_detail', null, 'article', 31]);
  assert.equal(args.at(-1), '{"sample":"ok"}');
  assert.equal(server.log.length, 0);
});

test('concurrent starts create one visit and acknowledge retries without resetting timing or attribution', async () => {
  let created = 0;
  const server = app(async sql => {
    if (sql.startsWith('INSERT')) {
      if (created) throw Object.assign(new Error('duplicate'), { code: 'ER_DUP_ENTRY' });
      created++;
      return [{ affectedRows: 1 }];
    }
    assert.match(sql, /^SELECT /);
    assert.match(sql, /WHERE public_id = \? LIMIT 1/);
    assert.doesNotMatch(sql, /UPDATE|DELETE|INSERT/);
    return [[{ same_visit: 1 }]];
  });
  const responses = await Promise.all([server.post(), server.post(), server.post()]);
  assert.deepEqual(responses.map(r => r.code).sort(), [200, 200, 201]);
  for (const r of responses) assert.deepEqual(r.body, { sessionPublicId: id });
  assert.equal(created, 1);
  assert.equal(server.calls.length, 5);
  assert.equal(server.log.length, 0);
  const check = server.calls.find(c => c.sql.startsWith('SELECT'));
  assert.deepEqual(check.args, [id, 'test-visitor', null, '/article/test', '/article/:slug', 'article_detail', 'article', 31, id]);
});

test('reject a collision from a different visitor, account or page without revealing the stored visit', async () => {
  const server = app(async sql => {
    if (sql.startsWith('INSERT')) throw { code: 'ER_DUP_ENTRY' };
    return [[{ same_visit: 0 }]];
  });
  const res = await server.post(payload, 99);
  assert.equal(res.code, 409);
  assert.deepEqual(res.body, { error: 'Interaction session conflict' });
  assert.equal(server.calls.length, 2);
  const { sql, args } = server.calls[1];
  assert.equal(args[2], 99);
  assert.match(sql, /CAST\(visitor_id AS BINARY\)/);
  assert.match(sql, /user_id <=> \?/);
  assert.match(sql, /entity_id <=> \?/);
  assert.equal(server.log.length, 0);
});

test('invalid or oversized session inputs never cause a write or geolocation lookup', async () => {
  const server = app(async () => { throw new Error('unexpected query'); });
  for (const body of [{}, { ...payload, sessionPublicId: 'x'.repeat(37) }, { ...payload, routePath: 'invalid' }]) {
    assert.equal((await server.post(body)).code, 400);
  }
  assert.equal(server.calls.length, 0);
  assert.equal(server.geolocations(), 0);
});

test('a missing client ID gets a generated UUID and anonymous visits retain null identity fields', async () => {
  const server = app(async () => [{ affectedRows: 1 }]);
  const res = await server.post({ pageType: 'calendar_month', visitorId: 'fixture', routePath: '/calendar' });
  assert.equal(res.code, 201);
  assert.match(res.body.sessionPublicId, /^[a-f0-9-]{36}$/);
  const [{ args }] = server.calls;
  assert.deepEqual(args.slice(0, 4), [res.body.sessionPublicId, 'fixture', null, 0]);
  assert.deepEqual(args.slice(13, 15), [null, null]);
});

test('unrelated SQL failures remain errors without logging raw identifiers or request data', async () => {
  for (const code of ['ER_DUP_ENTRY', 'ER_LOCK_WAIT_TIMEOUT']) {
    const server = app(async sql => {
      if (sql.startsWith('INSERT')) throw Object.assign(new Error(payload.visitorId), { code, sql: id });
      return [[]];
    });
    const res = await server.post();
    assert.equal(res.code, 500);
    assert.equal(server.calls.length, code === 'ER_DUP_ENTRY' ? 2 : 1);
    assert.equal(server.log.length, 2);
    assert.ok(server.log.every(([, reason]) => reason === code));
    assert.doesNotMatch(JSON.stringify([server.log, res.body]), /test-visitor|56452f22/);
  }
});
