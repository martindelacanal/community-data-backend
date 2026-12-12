'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { once } = require('node:events');
const { DatabaseSync } = require('node:sqlite');
const express = require('express');
const jwt = require('jsonwebtoken');

test('only a staffed entrance can check in a verified directory match, including without QR or phone', async t => {
  const db = new DatabaseSync(':memory:');
  t.after(() => db.close());
  db.exec(`
    CREATE TABLE user (id INTEGER PRIMARY KEY, role_id, firstname, lastname, deleted DEFAULT 'N', enabled DEFAULT 'Y',
      email, username, phone, reset_password, password);
    CREATE TABLE role(id, name);
    CREATE TABLE health_event (id, enabled, location_id, start_date, end_date, timezone, beneficiary_registration_paused DEFAULT 'N');
    CREATE TABLE health_event_stand (id, health_event_id, is_entry, is_exit DEFAULT 'N', enabled DEFAULT 'Y');
    CREATE TABLE health_event_registration (id INTEGER PRIMARY KEY, health_event_id, user_id, registration_role, status, source, submitted_at, reservation_version DEFAULT 1);
    CREATE TABLE health_event_form(id, health_event_id, audience, enabled, stand_id, title_en, title_es, intro_en, intro_es, section_order, required_before_qr);
    CREATE TABLE health_event_question(id, form_id, question_type, required, enabled, sort_order, depends_on_question_id, depends_on_option_id);
    CREATE TABLE health_event_question_option(id, question_id, enabled, sort_order);
    CREATE TABLE health_event_answer(id INTEGER PRIMARY KEY, registration_id, question_id, answer_text, answer_number, answer_date, other_text, source);
    CREATE TABLE health_event_answer_option(answer_id, option_id);
    CREATE TABLE health_event_volunteer_assignment(id, health_event_id, stand_id, user_id, ended_at);
    CREATE TABLE health_event_registration_date(registration_id, event_date, priority_service);
    CREATE TABLE health_event_appointment(registration_id, slot_id, status, id);
    CREATE TABLE health_event_slot(id, slot_date, start_time, end_time, service_key);
    CREATE TABLE health_event_scan(id INTEGER PRIMARY KEY, health_event_id, stand_id, service_id, registration_id,
      scanned_user_id, volunteer_user_id, scan_type, paired_scan_id, scanned_at DEFAULT CURRENT_TIMESTAMP);
    INSERT INTO role VALUES (1,'admin'), (11,'eventvolunteer');
    INSERT INTO user(id, role_id, firstname) VALUES (1,1,'Manager'), (2,11,'Helper'), (3,5,'Guest'), (4,5,'Family');
    INSERT INTO health_event VALUES (5,'Y',1,'2000-01-01','2099-01-01','UTC','N');
    INSERT INTO health_event_stand(id,health_event_id,is_entry) VALUES (6,5,'Y'), (7,5,'N'), (8,5,'Y');
    INSERT INTO health_event_registration(id,health_event_id,user_id,registration_role,status)
      VALUES (9,5,2,'volunteer','registered'), (10,5,3,'beneficiary','registered');
    INSERT INTO health_event_volunteer_assignment VALUES (11,5,6,2,NULL);
    INSERT INTO health_event_slot VALUES (1,'2030-01-02','10:00','10:30','dental'), (2,'2030-01-02','10:30','11:00','vision');
    INSERT INTO health_event_appointment VALUES (10,1,'cancelled',1), (10,2,'booked',2);
    INSERT INTO health_event_scan(health_event_id, stand_id, registration_id, scanned_user_id, scan_type, scanned_at)
      VALUES (5,6,10,3,'checkin','2001-01-01'), (5,7,10,3,'checkin',CURRENT_TIMESTAMP);
  `);
  db.function('DATE_FORMAT', (date, format) => format === '%m/%d' ? date.slice(5).replace('-', '/') : date);
  db.function('TIME_FORMAT', (time, format) => time);
  db.function('CONVERT_TZ', (time, source, target) => time);
  db.function('CONCAT', { varargs: true }, (...parts) => parts.join(''));
  const connection = {
    async query(sql, params = []) {
      const statement = db.prepare(sql.replace(/ FOR UPDATE| LOCK IN SHARE MODE/g, '')
        .replace('INSERT IGNORE', 'INSERT OR IGNORE')
        .replace(/ ORDER BY ([\w., ]+) SEPARATOR ('[^']*')/g, ', $2 ORDER BY $1')
        .replaceAll('@@session.time_zone', "'UTC'").replaceAll('NOW()', 'CURRENT_TIMESTAMP')
        .replace('(NOW(3) - INTERVAL ? SECOND)', "datetime('now', '-' || ? || ' seconds')")
        .replaceAll('"N"', "'N'").replaceAll('"Y"', "'Y'"));
      if (/^\s*SELECT/.test(sql)) return [statement.all(...params)];
      return [{ insertId: statement.run(...params).lastInsertRowid }];
    },
    beginTransaction: async () => db.exec('BEGIN'),
    commit: async () => db.exec('COMMIT'),
    rollback: async () => db.exec('ROLLBACK'),
    release() {}
  };
  const pool = { ...connection, getConnection: async () => connection };
  for (const [moduleName, stub] of Object.entries({
    '../connection/connection': { promise: () => pool },
    '../utils/logger': { error: console.error }, '../email/email': {}, '../services/imageVariants': {}
  })) {
    const id = require.resolve(moduleName);
    const original = require.cache[id];
    require.cache[id] = { id, filename: id, loaded: true, exports: stub };
    t.after(() => { if (original) require.cache[id] = original; else delete require.cache[id]; });
  }
  const secret = 'synthetic-clinic-directory-test';
  const old = process.env.JWT_SECRET;
  process.env.JWT_SECRET = secret;
  t.after(() => { if (old == null) delete process.env.JWT_SECRET; else process.env.JWT_SECRET = old; });
  const server = express().use(express.json(), require('./healthEvents')).listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise(resolve => { server.closeAllConnections(); server.close(resolve); }));
  const base = 'http://127.0.0.1:' + server.address().port + '/health-events';
  const headers = { Authorization: 'Bearer ' + jwt.sign({ data: JSON.stringify({ id: 2, role: 'eventvolunteer' }) }, secret),
    'Content-Type': 'application/json' };
  const directory = async () => (await (await fetch(base + '/5/registrants', { headers })).json()).rows[0];
  const scan = async (extra = {}) => (await fetch(base + '/scan', { method: 'POST', headers, body: JSON.stringify({
    event_id: 5, stand_id: 6, registration_id: 10, user_id: 3, confirmed: false, ...extra
  }) })).json();
  assert.equal((await directory()).appointment_summary, 'vision 01/02 10:30');
  assert.equal((await directory()).checkins, 0);
  for (const extra of [{ registration_id: 11 }, { user_id: 4 }]) assert.equal((await scan(extra)).error, 'NOT_REGISTERED');
  for (const extra of [{ phone: '5550000000' }, { qr: 'test' }, { service_id: 7 }]) {
    assert.equal((await scan(extra)).error, 'INVALID_DATA');
  }
  for (const stand_id of [7,8]) assert.equal((await scan({ stand_id })).error, 'FORBIDDEN');
  db.exec("UPDATE health_event SET enabled='N'");
  assert.equal((await scan()).error, 'EVENT_INACTIVE');
  db.exec("UPDATE health_event SET enabled='Y', start_date='2099-01-01'");
  assert.equal((await scan({ registration_id: null, phone: '5550000000' })).error, 'EVENT_INACTIVE');
  db.exec("UPDATE health_event SET start_date='2000-01-01'; UPDATE health_event_registration SET status='cancelled' WHERE id=10");
  assert.equal((await scan()).error, 'NOT_REGISTERED');
  db.exec("UPDATE health_event_registration SET status='registered' WHERE id=10");
  assert.equal((await directory()).checkins, 0);
  db.exec(`
    INSERT INTO health_event_form(id,health_event_id,audience,enabled,required_before_qr) VALUES (1,5,'beneficiary','Y','Y');
    INSERT INTO health_event_question VALUES (12,1,'text','Y','Y',1,NULL,NULL), (13,1,'consent','Y','Y',2,NULL,NULL),
      (14,1,'text','N','Y',3,NULL,NULL), (15,1,'text','Y','Y',4,NULL,NULL), (16,1,'single','Y','Y',5,NULL,NULL),
      (17,1,'text','Y','Y',6,16,101);
    INSERT INTO health_event_question_option VALUES (101,16,'Y',1);
    INSERT INTO health_event_answer(registration_id,question_id,answer_text) VALUES (10,12,'private answer');
  `);
  const pending = await scan();
  assert.equal(pending.registration_id, 10);
  assert.equal(pending.pending_required_questions, 3);
  const endpoint = base + '/5/registrants/10/pending-questions';
  const forms = async (standId = 6) => (await fetch(endpoint + '?stand_id=' + standId, { headers })).json();
  const submit = async (question_id, answer, override = {}) => (await fetch(endpoint, { headers, method: 'POST',
    body: JSON.stringify({ stand_id: 6, reservation_version: 1, participant_permission: true,
      answers: [{ question_id, answer }], ...override }) })).json();
  assert.equal((await forms(8)).error, 'FORBIDDEN');
  const first = await forms();
  assert.deepEqual(first.forms[0].questions.map(q => q.id), [15,16]);
  assert.ok(!JSON.stringify(first).includes('private answer'));
  assert.equal((await submit(15, 'test', { participant_permission: false })).error, 'PERMISSION_REQUIRED');
  assert.equal((await submit(15, 'test', { stand_id: 8 })).error, 'FORBIDDEN');
  assert.equal((await submit(15, 'test', { reservation_version: 2 })).error, 'REGISTRATION_CHANGED');
  for (const id of [12,13,14,17]) assert.equal((await submit(id, true)).error, 'REGISTRATION_CHANGED');
  assert.equal((await submit(16, 999)).error, 'INVALID_ANSWERS');
  assert.equal((await submit(15, 'provided')).pending_required_questions, 2);
  assert.equal((await submit(15, 'replacement')).error, 'REGISTRATION_CHANGED');
  assert.equal(db.prepare('SELECT answer_text FROM health_event_answer WHERE question_id = 15').get().answer_text, 'provided');
  assert.equal((await submit(16, 101)).pending_required_questions, 2);
  const dependent = await forms();
  assert.deepEqual(dependent.forms[0].questions.map(q => q.id), [17]);
  assert.equal(dependent.forms[0].questions[0].depends_on_question_id, null);
  assert.equal((await submit(17, 'follow-up')).pending_required_questions, 1);
  assert.deepEqual((await forms()).forms, []);
  assert.equal((await directory()).checkins, 0);
  assert.equal((await scan({ confirmed: true })).scan_type, 'checkin');
  assert.equal((await scan()).duplicate, true);
  assert.equal((await directory()).checkins, 1);
  assert.equal(db.prepare('SELECT COUNT(*) AS total FROM health_event_registration').get().total, 2);
});
