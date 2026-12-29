'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { once } = require('node:events');
const { Resolver } = require('node:dns/promises');
const { DatabaseSync } = require('node:sqlite');
const express = require('express');
const jwt = require('jsonwebtoken');

test('volunteers apply for another clinic with their own login and staff review only that clinic', async t => {
  const db = new DatabaseSync(':memory:');
  t.after(() => db.close());
  db.exec(`
    CREATE TABLE user(id INTEGER PRIMARY KEY, email TEXT, role_id INTEGER, enabled TEXT, deleted TEXT DEFAULT 'N', password TEXT,
      username TEXT UNIQUE, client_id, firstname, lastname, date_of_birth, phone, zipcode, first_location_id, location_id,
      household_size, language, legal_consent_accepted, legal_consent_accepted_at, legal_consent_version, reset_password);
    CREATE TABLE role(id INTEGER PRIMARY KEY, name TEXT);
    CREATE TABLE health_event(id INTEGER PRIMARY KEY, enabled TEXT DEFAULT 'Y', timezone TEXT DEFAULT 'America/Los_Angeles',
      start_date TEXT DEFAULT '2099-01-01', end_date TEXT DEFAULT '2099-01-01', registration_opens_at TEXT, registration_closes_at TEXT,
      beneficiary_registration_paused TEXT DEFAULT 'N');
    INSERT INTO health_event(id) VALUES (1),(2),(3),(4),(5),(6);
    UPDATE health_event SET registration_closes_at = '2000-01-01 00:00:00' WHERE id IN (5,6);
    CREATE TABLE health_event_registration(id INTEGER PRIMARY KEY, health_event_id INTEGER, user_id INTEGER,
      registration_role TEXT, status TEXT, contact_email TEXT, source TEXT, submitted_at TEXT,
      UNIQUE(health_event_id,user_id,registration_role));
    CREATE TABLE volunteer_privacy_consent(user_id, volunteer_id, registration_id, document_version, document_path,
      full_name, participant_role, email, device_model, accepted_at);
    INSERT INTO role VALUES (1,'admin'),(4,'delivery'),(11,'eventvolunteer');
    INSERT INTO user(id,email,role_id,enabled,deleted,password) VALUES (1,'manager@example.test',1,'Y','N','manager'),(2,'returning@example.test',11,'Y','N','original'),
      (3,'new@example.test',11,'N','N','initial'),(4,'other@example.test',11,'Y','N','other');
    INSERT INTO health_event_registration VALUES (1,1,2,'volunteer','registered','returning@example.test','web',NULL),
      (2,2,3,'volunteer','pending_activation','new@example.test','web',NULL);
  `);
  db.function('GET_LOCK', { varargs: true }, () => 1);
  db.function('RELEASE_LOCK', { varargs: true }, () => 1);
  // Exercise the real SQL predicates and transactions in an isolated database.
  // SQLite serializes writers at database level and has no per-row lock syntax.
  const connection = {
    async query(sql, params = []) {
      if (sql.includes('WHERE he.slug = ?') || sql.includes('WHERE he.id = ?')) {
        const event = db.prepare('SELECT * FROM health_event WHERE id=?').get(Number(params[0]));
        // Event 6 was still open at the preliminary read, then closed before the write.
        if (event?.id === 6) event.registration_closes_at = null;
        return [event ? [{ ...event, location_id: 1 }] : []];
      }
      if (/FROM (?:health_event_form f|health_event_notification_recipient|client_location)/.test(sql)) return [[]];
      const stmt = db.prepare(sql.replace(/ FOR UPDATE| LOCK IN SHARE MODE/g, '').replace(/NOW\(\d*\)/g, 'CURRENT_TIMESTAMP'));
      if (/^\s*SELECT/.test(sql)) return [stmt.all(...params)];
      const result = stmt.run(...params.map(value => value instanceof Date ? value.toISOString() : value));
      return [{ insertId: result.lastInsertRowid, affectedRows: result.changes }];
    },
    beginTransaction: async () => db.exec('BEGIN'),
    commit: async () => db.exec('COMMIT'),
    rollback: async () => db.exec('ROLLBACK'),
    release() {}
  };
  const pool = { ...connection, getConnection: async () => connection };
  const sent = [];
  function replaceModule(path, exports) {
    const id = require.resolve(path);
    const original = require.cache[id];
    require.cache[id] = { id, filename: id, loaded: true, exports };
    t.after(() => { if (original) require.cache[id] = original; else delete require.cache[id]; });
  }
  replaceModule('../connection/connection', { promise: () => pool });
  replaceModule('../email/email', { sendVolunteerConfirmation: async email => { sent.push(email); } });
  replaceModule('../services/imageVariants', {});
  replaceModule('../utils/logger', { error: console.error });
  t.mock.method(Resolver.prototype, 'resolveMx', async domain => {
    if (domain === 'bad-domain.test') throw Object.assign(new Error(), { code: 'ENOTFOUND' });
    assert.equal(domain, 'example.test');
    return [{ priority: 10, exchange: 'mx.example.test' }];
  });
  const secret = 'synthetic-volunteer-clinic-test-secret';
  const oldSecret = process.env.JWT_SECRET;
  process.env.JWT_SECRET = secret;
  t.after(() => { if (oldSecret == null) delete process.env.JWT_SECRET; else process.env.JWT_SECRET = oldSecret; });
  const app = express();
  app.use(express.json(), require('./healthEvents'));
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise(resolve => server.close(resolve)));
  const url = 'http://127.0.0.1:' + server.address().port + '/health-events';
  const token = (id, role) => jwt.sign({ data: JSON.stringify({ id, role }) }, secret, { expiresIn: '5m' });
  const volunteer = token(2, 'eventvolunteer'), manager = token(1, 'admin');
  const body = { use_existing_account: true, user_id: 4, account: { id: 4, email: 'other@example.test',
    legalConsentAccepted: true, privacyConsent: { accepted: true, fullName: 'Synthetic Volunteer',
      role: 'volunteer', version: '2026-10-30', deviceModel: 'Test device' } }, answers: [] };
  async function request(method, route, auth, payload) {
    const response = await fetch(url + route, { method, headers: {
      'Content-Type': 'application/json', ...(auth ? { Authorization: 'Bearer ' + auth } : {}) },
      body: payload ? JSON.stringify(payload) : undefined });
    return { status: response.status, body: await response.json() };
  }
  const apply = (event, auth = volunteer, data = body) => request('POST', '/' + event + '/register/volunteer', auth, data);
  const decide = (event, user, decision, auth = manager) =>
    request('PUT', (event ? '/' + event : '') + '/volunteers/' + user + '/' + decision, auth);
  const status = (event, user) => db.prepare('SELECT status FROM health_event_registration WHERE health_event_id=? AND user_id=?')
    .get(event, user)?.status;

  assert.equal((await apply(2, null)).status, 401);
  assert.equal((await apply(2, manager)).status, 403);
  assert.equal((await apply(2, token(3, 'eventvolunteer'))).status, 403);
  assert.equal((await apply(2, volunteer, { ...body, account: { ...body.account, legalConsentAccepted: false } })).status, 400);
  const submitted = await apply(2);
  assert.deepEqual(submitted, { status: 200, body: { registration_id: 3, credentials: null, already_registered: false,
    approval_status: 'pending', pending_approval: true } });
  assert.equal((await apply(2)).body.already_registered, true);
  assert.deepEqual(sent, ['returning@example.test']);
  assert.deepEqual({ ...db.prepare('SELECT email,user_id,COUNT(*) AS total FROM volunteer_privacy_consent').get() },
    { email: 'returning@example.test', user_id: 2, total: 1 });
  assert.equal(status(2, 4), undefined);
  // These must miss the route before authentication or any approval write.
  for (const path of ['/2/volunteers/2/other', '/2/volunteers/2/reject-more',
    '/x/volunteers/2/approve', '/2/volunteers/2.0/approve',
    '/volunteers/-2/approve', '/2/volunteers/2%2F3/approve']) {
    const response = await fetch(url + path, { method: 'PUT',
      headers: { Authorization: 'Bearer ' + manager } });
    assert.equal(response.status, 404, path);
    await response.text();
    assert.equal(status(2, 2), 'pending');
  }
  assert.equal((await decide(2, 2, 'approve', volunteer)).status, 403);
  assert.equal((await decide(null, 2, 'approve')).status, 409);
  assert.equal((await decide(3, 2, 'approve')).status, 404);
  assert.equal(status(1, 2), 'registered');
  assert.equal(status(2, 2), 'pending');
  assert.equal((await decide(2, 2, 'approve')).body.approval_status, 'approved');
  assert.equal((await decide(2, 2, 'approve')).status, 200);
  assert.equal((await apply(2)).body.approval_status, 'approved');
  assert.equal((await apply(3)).body.pending_approval, true);
  assert.equal((await decide(3, 2, 'reject')).body.approval_status, 'rejected');
  assert.equal((await apply(3)).body.approval_status, 'rejected');
  assert.equal((await decide(3, 2, 'approve')).status, 409);
  assert.equal(status(1, 2), 'registered');
  assert.equal(status(2, 2), 'registered');
  assert.deepEqual({ ...db.prepare('SELECT enabled,password FROM user WHERE id=2').get() }, { enabled: 'Y', password: 'original' });
  assert.equal((await decide(null, 3, 'approve')).status, 200);
  assert.equal(db.prepare('SELECT enabled FROM user WHERE id=3').get().enabled, 'Y');
  assert.equal(status(2, 3), 'registered');

  const anonymous = { account: { ...body.account, firstName: 'New', lastName: 'Applicant',
    email: 'newapplicant@example.test', phone: '9515550100' }, answers: [] };
  for (const [email, error] of [['bad..address@example.test', 'INVALID_EMAIL'], ['new@bad-domain.test', 'EMAIL_DOMAIN_UNDELIVERABLE']]) {
    const account = { ...anonymous.account, email, dateOfBirth: '1985-04-14' };
    const expected = { status: 400, body: { error } };
    assert.deepEqual(await apply(3, null, { account }), expected);
    assert.deepEqual(await request('POST', '/3/register', null, { account }), expected);
    assert.deepEqual(await request('POST', '/3/volunteers', manager, account), expected);
  }
  const newSignup = await apply(3, null, anonymous);
  assert.equal(newSignup.status, 200);
  assert.equal(newSignup.body.credentials.username, 'new.applicant');
  const account = db.prepare('SELECT id,enabled FROM user WHERE email=?').get(anonymous.account.email);
  assert.equal(account.enabled, 'N');
  assert.equal(status(3, account.id), 'pending_activation');
  assert.equal((await apply(3, null, anonymous)).body.error, 'EMAIL_TAKEN');
  assert.equal((await decide(3, account.id, 'reject')).body.approval_status, 'rejected');
  assert.equal(db.prepare('SELECT enabled FROM user WHERE id=?').get(account.id).enabled, 'N');

  assert.equal((await apply(4)).status, 200);
  db.exec("UPDATE user SET enabled='N' WHERE id=2");
  assert.equal((await decide(4, 2, 'approve')).body.error, 'ACCOUNT_DISABLED');
  assert.equal((await decide(1, 2, 'approve')).body.error, 'ACCOUNT_DISABLED');
  assert.equal(status(4, 2), 'pending');
  assert.equal(db.prepare('SELECT enabled FROM user WHERE id=2').get().enabled, 'N');

  await t.test('internal registrations use a dedicated volunteer login and respect an existing approval decision', async () => {
    const internal = (fields, auth = manager) => request('POST', '/5/volunteers', auth, fields);
    const person = { firstName: 'Robin', lastName: 'Clinic', dateOfBirth: '1981-02-03', email: 'staff@example.test' };
    db.prepare(`INSERT INTO user(email,role_id,enabled,password,firstname,lastname,date_of_birth)
      VALUES ('delivery@example.test',4,'Y','delivery-original','Robin','Clinic','1981-02-03')`).run();
    assert.equal((await apply(5)).body.error, 'REGISTRATION_CLOSED');
    assert.equal((await apply(6)).body.error, 'REGISTRATION_CLOSED');
    assert.equal((await internal(person, volunteer)).status, 403);
    assert.equal((await internal(person, token(2, 'admin'))).status, 403);
    assert.equal((await internal({ ...person, email: 'delivery@example.test' })).body.error, 'ACCOUNT_ROLE_CONFLICT');
    const fresh = await internal(person);
    assert.equal(fresh.status, 200);
    assert.equal(fresh.body.approval_status, 'approved');
    assert.equal(fresh.body.already_registered, false);
    assert.ok(fresh.body.credentials?.username);
    assert.deepEqual({ ...db.prepare("SELECT role_id,password FROM user WHERE email='delivery@example.test'").get() },
      { role_id: 4, password: 'delivery-original' });
    const again = await internal(person);
    assert.deepEqual(again.body, { ...fresh.body, credentials: null, already_registered: true });
    assert.equal((await internal({ ...person, firstName: 'Other' })).body.error, 'IDENTITY_MISMATCH');
    assert.equal((await internal({ ...person, email: 'different@example.test' })).body.error, 'DUPLICATE_IDENTITY');
    const anotherClinic = await request('POST', '/6/volunteers', manager, person);
    assert.equal(anotherClinic.body.user_id, fresh.body.user_id);
    assert.equal(anotherClinic.body.credentials, null);
    assert.equal(anotherClinic.body.already_registered, false);
    db.prepare("UPDATE health_event_registration SET status='pending' WHERE id=?").run(fresh.body.registration_id);
    assert.equal((await internal(person)).body.approval_status, 'pending');
    db.prepare("UPDATE health_event_registration SET status='rejected' WHERE id=?").run(fresh.body.registration_id);
    assert.equal((await internal(person)).body.approval_status, 'rejected');
    db.prepare("UPDATE user SET enabled='N' WHERE id=?").run(fresh.body.user_id);
    assert.equal((await internal(person)).body.approval_status, 'rejected');
    assert.equal((await request('POST', '/2/volunteers', manager, person)).body.error, 'ACCOUNT_DISABLED');
    assert.equal(status(2, fresh.body.user_id), undefined);
    assert.equal(db.prepare("SELECT COUNT(*) AS total FROM health_event_registration WHERE health_event_id=6").get().total, 1);
  });

  await t.test('managers find existing volunteer accounts and add the selected identity without issuing new credentials', async () => {
    db.exec(`INSERT INTO user(id,firstname,lastname,username,email,role_id,enabled,password) VALUES
      (501,'Sam','Search','sam.noemail',NULL,11,'Y','keep-me'),
      (502,'Sam','Search','sam.delivery','delivery2@example.test',4,'Y','original'),
      (503,'Sam','Search','sam.inactive',NULL,11,'N','original'),
      (504,'Sam','Search','sam.pending','pending@example.test',11,'N','original'),
      (505,'Sam','Search','sam.deleted','removed@example.test',11,'Y','original');
      UPDATE user SET deleted='Y' WHERE id=505;
      INSERT INTO health_event_registration(health_event_id,user_id,registration_role,status) VALUES (5,504,'volunteer','pending_activation');`);
    const search = (value, auth = manager, event = 5) => request('GET',
      '/' + event + '/volunteer-accounts?search=' + encodeURIComponent(value), auth);
    const add = (data, auth = manager, event = 5) => request('POST', '/' + event + '/volunteers', auth, data);
    assert.equal((await search('Sam', null)).status, 401);
    assert.equal((await search('Sam', volunteer)).status, 403);
    assert.equal((await search('Sam', token(502, 'admin'))).status, 403);
    assert.equal((await search('S')).body.error, 'INVALID_SEARCH');
    assert.equal((await search('%_')).body.rows.length, 0);
    const result = await search('  Search   Sam  ');
    assert.equal(result.status, 200);
    assert.deepEqual(result.body.rows.map(r => r.user_id), [501, 504]);
    assert.deepEqual(result.body.rows[0], { user_id: 501, firstname: 'Sam', lastname: 'Search', username: 'sam.noemail',
      email_hint: null, registration_id: null, registration_status: null, approval_status: null });
    assert.equal((await search('pending@example.test')).body.rows[0].email_hint, 'p***@example.test');
    assert.equal((await search('sam.noemail')).body.rows[0].user_id, 501);
    assert.equal((await search('sam.pending', manager, 6)).body.rows.length, 0);
    assert.equal((await add({ user_id: 501, email: 'replacement@example.test' })).body.error, 'INVALID_DATA');
    assert.equal((await add({ user_id: 502 })).body.error, 'VOLUNTEER_NOT_FOUND');
    assert.equal((await add({ user_id: 505 })).body.error, 'VOLUNTEER_NOT_FOUND');
    assert.equal((await add({ user_id: 503 })).body.error, 'ACCOUNT_DISABLED');
    assert.equal((await add({ user_id: 504 })).body.registration_status, 'pending_activation');
    assert.equal(db.prepare("SELECT enabled FROM user WHERE id=504").get().enabled, 'N');
    const added = await add({ user_id: 501 });
    assert.equal(added.status, 200);
    assert.equal(added.body.credentials, null);
    assert.equal(added.body.approval_status, 'approved');
    assert.equal(added.body.already_registered, false);
    assert.equal((await add({ user_id: 501 })).body.already_registered, true);
    assert.deepEqual({ ...db.prepare('SELECT password,email,role_id FROM user WHERE id=501').get() },
      { password: 'keep-me', email: null, role_id: 11 });
    db.prepare("UPDATE health_event_registration SET status='cancelled' WHERE id=?").run(added.body.registration_id);
    assert.equal((await add({ user_id: 501 })).body.registration_status, 'cancelled');
    assert.equal((await search('sam.noemail')).body.rows[0].registration_status, 'cancelled');
    db.exec("UPDATE health_event SET enabled='N' WHERE id=5");
    assert.equal((await add({ user_id: 501 })).body.error, 'EVENT_INACTIVE');
    assert.equal((await search('sam')).body.error, 'EVENT_INACTIVE');
    db.exec("UPDATE health_event SET enabled='Y',end_date='2000-01-01' WHERE id=5");
    assert.equal((await add({ user_id: 501 })).body.error, 'EVENT_INACTIVE');
    const insert = db.prepare("INSERT INTO user(firstname,lastname,role_id,enabled) VALUES ('Sample','Bulk',11,'Y')");
    for (let i = 0; i < 22; i++) insert.run();
    const limited = (await search('Bulk', manager, 6)).body;
    assert.equal(limited.rows.length, 20);
    assert.equal(limited.has_more, true);
  });
});
