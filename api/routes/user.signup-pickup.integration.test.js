'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { once } = require('node:events');
const mysql = require('mysql2');
const express = require('express');
const jwt = require('jsonwebtoken');
const { databaseConfig } = require('../../scripts/migrateHealthWristbands');

const pickup = '/delivery/signup-with-pickup';
const fixedEpoch = Date.parse('2026-12-04T08:30:00Z') / 1000; // 00:30 in California
const syntheticSecret = 'pickup-registration-integration-fixture';

test('food pickup registration through HTTP and MySQL', {
  skip: process.env.RUN_PICKUP_SIGNUP_INTEGRATION !== 'development'
}, async t => {
  const config = databaseConfig('development');
  assert.ok(['localhost', '127.0.0.1', '::1'].includes(config.host), 'Use a loopback MySQL fixture');
  const schema = 'test_food_pickup_' + randomUUID().replaceAll('-', '');
  const admin = await mysql.createConnection(config).promise();
  let pool, server, created = false;
  t.after(async () => {
    try {
      if (server) await new Promise(resolve => server.close(resolve));
      if (pool) await pool.promise().end();
      if (created) await admin.query('DROP DATABASE ??', [schema]);
    } finally {
      await admin.end();
    }
  });
  await admin.query('CREATE DATABASE ??', [schema]);
  created = true;
  for (const table of ['user', 'role', 'delivery_log', 'client_location', 'client_user',
    'delivery_beneficiary', 'user_question', 'question', 'question_location']) {
    // LIKE copies the app's column types, indexes and defaults, without copying rows.
    await admin.query('CREATE TABLE ??.?? LIKE ??.??', [schema, table, config.database, table]);
  }

  pool = mysql.createPool({ ...config, database: schema, connectionLimit: 5, dateStrings: true });
  pool.on('connection', conn => {
    conn.query("SET SESSION time_zone = '-03:00'");
    conn.query('SET TIMESTAMP = ?', [fixedEpoch]);
  });
  const db = pool.promise();
  const connectionPath = require.resolve('../connection/connection');
  require.cache[connectionPath] = { id: connectionPath, loaded: true, exports: pool };
  process.env.JWT_SECRET = syntheticSecret;
  const app = express();
  app.use(express.json(), require('./user'));
  server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');

  const staffId = 17, siteId = 31, partnerId = 41;
  await db.query("INSERT INTO role (id, name) VALUES (3,'delivery'), (4,'stocker'), (5,'beneficiary')");
  await db.query("INSERT INTO user (id, role_id, client_id, location_id, user_status_id) VALUES (?,3,?,?,3)",
    [staffId, partnerId, siteId]);
  await db.query('INSERT INTO client_location (client_id, location_id) VALUES (?,?),(?,?)',
    [partnerId, siteId, partnerId + 1, siteId]);

  async function setShift(seconds, { closed = false, keepPrevious = false } = {}) {
    if (!keepPrevious) await db.query('DELETE FROM delivery_log');
    await db.query(`INSERT INTO delivery_log
      (user_id, operation_id, location_id, client_id, creation_date, offboarding_date)
      VALUES (?,3,?,?,DATE_SUB(NOW(), INTERVAL ? SECOND), IF(?,NOW(),NULL))`,
    [staffId, siteId, partnerId, seconds, closed]);
  }

  async function submit(name, route = pickup, { role = 'delivery', destination = siteId,
    client = partnerId, dateOfBirth = '1980-01-10', authenticated = true } = {}) {
    const headers = { 'Content-Type': 'application/json' };
    if (authenticated) headers.Authorization = 'Bearer ' + jwt.sign(
      { data: JSON.stringify({ id: staffId, role }) }, syntheticSecret);
    const body = {
      firstForm: { firstName: name, lastName: 'Synthetic', password: 'fixture', legalConsentAccepted: true,
        householdSize: 2, destination, dateOfBirth },
      pickupClientId: client, secondForm: []
    };
    const res = await fetch('http://127.0.0.1:' + server.address().port + route,
      { method: 'POST', headers, body: JSON.stringify(body) });
    const text = await res.text();
    const payload = res.headers.get('content-type')?.includes('application/json') ? JSON.parse(text) : text;
    return { status: res.status, code: payload?.code };
  }

  async function saved(name) {
    const [rows] = await db.query(`SELECT u.id, cu.checked, d.id receipt, d.approved,
        d.delivering_user_id, d.location_id, d.client_id, d.creation_date
      FROM user u LEFT JOIN client_user cu ON cu.user_id = u.id
      LEFT JOIN delivery_beneficiary d ON d.receiving_user_id = u.id WHERE u.firstname = ?`, [name]);
    return rows;
  }

  await t.test('ordinary registration with no birth date does not issue a pickup', async () => {
    assert.equal((await submit('Ordinary', '/signup', { dateOfBirth: null, authenticated: false })).status, 200);
    const rows = await saved('Ordinary');
    assert.equal(rows.length, 1);
    assert.equal(rows[0].checked, 'N');
    assert.equal(rows[0].receipt, null);
  });

  await t.test('authenticated pickup uses the shift partner, approves once and serializes concurrent retries', async () => {
    // This valid shift crossed California midnight. Its age is computed in the database session zone.
    await setShift(8 * 3600 - 1);
    const attempts = await Promise.all([submit('Concurrent'), submit('Concurrent')]);
    assert.deepEqual(attempts.map(r => r.status).sort(), [200, 409]);
    assert.equal(attempts.find(r => r.status === 409).code, 'PARTICIPANT_EXISTS');
    const rows = await saved('Concurrent');
    assert.equal(rows.length, 1);
    const row = rows[0];
    assert.ok(row.receipt);
    assert.deepEqual([row.checked, row.approved, row.delivering_user_id, row.location_id, row.client_id],
      ['Y', 'Y', staffId, siteId, partnerId]);
    assert.equal(row.creation_date, '2026-12-04 05:30:00');
  });

  await t.test('expired, superseded and closed shifts cannot authorize new pickups', async () => {
    await setShift(8 * 3600);
    assert.deepEqual(await submit('Expired'), { status: 409, code: 'PICKUP_SHIFT_CHANGED' });
    await setShift(300);
    await setShift(60, { closed: true, keepPrevious: true });
    assert.deepEqual(await submit('Closed'), { status: 409, code: 'PICKUP_SHIFT_CHANGED' });
    assert.deepEqual(await saved('Expired'), []);
    assert.deepEqual(await saved('Closed'), []);
  });

  await t.test('requires a delivery session, current database role, exact site and partner, and valid birth date', async () => {
    await setShift(60);
    assert.equal((await submit('Denied', pickup, { authenticated: false })).status, 401);
    assert.equal((await submit('Denied', pickup, { role: 'stocker' })).status, 403);
    for (const scope of [{ destination: siteId + 1 }, { client: partnerId + 1 }]) {
      assert.deepEqual(await submit('Denied', pickup, scope), { status: 409, code: 'PICKUP_SHIFT_CHANGED' });
    }
    assert.deepEqual(await submit('Denied', pickup, { dateOfBirth: '1980-02-31' }),
      { status: 400, code: 'INVALID_BIRTH_DATE' });
    await db.query('UPDATE user SET role_id = 4 WHERE id = ?', [staffId]);
    assert.deepEqual(await submit('Denied'), { status: 409, code: 'PICKUP_SHIFT_CHANGED' });
    await db.query('UPDATE user SET role_id = 3 WHERE id = ?', [staffId]);
    assert.deepEqual(await saved('Denied'), []);
  });

  await t.test('a pickup write failure rolls back the beneficiary and client link; retry succeeds once', async () => {
    await setShift(60);
    await db.query(`CREATE TRIGGER fixture_pickup_failure BEFORE INSERT ON delivery_beneficiary
      FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='Synthetic failure'`);
    try {
      assert.equal((await submit('Retry')).status, 500);
      assert.deepEqual(await saved('Retry'), []);
      const [[{ orphans }]] = await db.query(
        'SELECT COUNT(*) orphans FROM client_user cu LEFT JOIN user u ON u.id=cu.user_id WHERE u.id IS NULL');
      assert.equal(orphans, 0);
    } finally {
      await db.query('DROP TRIGGER fixture_pickup_failure');
    }
    assert.equal((await submit('Retry')).status, 200);
    assert.deepEqual(await submit('Retry'), { status: 409, code: 'PARTICIPANT_EXISTS' });
    assert.equal((await saved('Retry')).length, 1);
  });
});
