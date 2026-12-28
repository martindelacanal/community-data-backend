'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { once } = require('node:events');
const { DatabaseSync } = require('node:sqlite');
const express = require('express');
const jwt = require('jsonwebtoken');
const { parse } = require('csv-parse/sync');

test('registration list and CSV filter active appointments across all pages', async t => {
  const db = new DatabaseSync(':memory:');
  t.after(() => db.close());
  db.exec(`
    CREATE TABLE user(id INTEGER PRIMARY KEY, firstname, lastname, email, username, phone, enabled, date_of_birth, zipcode, reset_password, password);
    CREATE TABLE health_event_registration(id INTEGER PRIMARY KEY, user_id, health_event_id, registration_role, status, source, contact_email, submitted_at);
    CREATE TABLE health_event_slot(id INTEGER PRIMARY KEY, health_event_id, service_key, slot_date, start_time);
    CREATE TABLE health_event_appointment(id INTEGER PRIMARY KEY, registration_id, slot_id, medical_service, status);
    CREATE TABLE health_event_scan(id, stand_id, registration_id, scan_type);
    CREATE TABLE health_event_stand(id, health_event_id);
    CREATE TABLE health_event_stand_adjustment(id, stand_id, registration_id, excluded_scan_id);
    INSERT INTO health_event_stand VALUES (10,1),(11,2);
    INSERT INTO health_event_scan VALUES (50,10,1,'checkin'),(51,10,2,'checkin');
    INSERT INTO health_event_stand_adjustment VALUES (1,10,1,NULL),(2,10,NULL,51),(3,10,NULL,NULL),(4,11,1,NULL);
    CREATE TABLE health_event_registration_date(registration_id, event_date, priority_service);
    CREATE TABLE health_event_answer(id, registration_id, question_id, answer_text, answer_number, answer_date, other_text);
    CREATE TABLE health_event_answer_option(answer_id, option_id);
    CREATE TABLE health_event_question_option(id, name_en, name_es, sort_order);
    INSERT INTO user(id, firstname) VALUES (1, 'Alex'), (2, 'Sam'), (3, 'Lee'), (4, 'Kim');
    INSERT INTO health_event_registration(id,user_id,health_event_id,registration_role,status) VALUES
      (1,1,1,'beneficiary','registered'), (2,2,1,'beneficiary','registered'), (3,3,1,'beneficiary','cancelled'),
      (4,4,1,'beneficiary','registered'), (5,1,2,'beneficiary','registered'), (6,2,1,'volunteer','registered');
    INSERT INTO health_event_slot VALUES (1,1,'medical','2026-12-05','09:00'), (2,1,'medical','2026-12-06','10:00'),
      (3,1,'dental','2026-12-06','11:00'), (4,2,'medical','2026-12-05','09:00');
    INSERT INTO health_event_appointment VALUES
      (1,1,1,'flu_shot','booked'), (2,1,2,'flu_shot','booked'), (3,2,1,'flu_shot','booked'),
      (4,2,2,'child_immunization','booked'), (5,3,1,'flu_shot','booked'), (6,4,1,'flu_shot','cancelled'),
      (7,4,2,NULL,'booked'), (8,4,3,NULL,'booked'), (9,5,4,'flu_shot','booked');
  `);
  db.function('DATE_FORMAT', (date, format) => format === '%m/%d' ? date.slice(5).replace('-', '/') : date);
  db.function('TIME_FORMAT', (time, format) => time);
  db.function('CONCAT', { varargs: true }, (...parts) => parts.includes(null) ? null : parts.join(''));
  const connection = {
    async query(sql, params) {
      if (sql.includes('FROM user u INNER JOIN role')) return [[{ id: 1 }]];
      if (sql.includes('WHERE he.id = ?')) return [[{ id: 1 }]];
      if (sql.includes('FROM health_event_form f')) return [[]];
      // SQLite uses a second aggregate argument where MySQL spells SEPARATOR.
      const statement = sql.replace(/ ORDER BY ([\w., ]+) SEPARATOR ('[^']*')/g, ', $2 ORDER BY $1');
      return [db.prepare(statement).all(...params)];
    }
  };
  for (const [moduleName, stub] of Object.entries({
    '../connection/connection': { promise: () => connection },
    '../utils/logger': { error: console.error },
    '../email/email': {},
    '../services/imageVariants': {}
  })) {
    const id = require.resolve(moduleName);
    const original = require.cache[id];
    require.cache[id] = { id, filename: id, loaded: true, exports: stub };
    t.after(() => { if (original) require.cache[id] = original; else delete require.cache[id]; });
  }
  const secret = 'synthetic-registration-filter-secret';
  const oldSecret = process.env.JWT_SECRET;
  process.env.JWT_SECRET = secret;
  t.after(() => { if (oldSecret == null) delete process.env.JWT_SECRET; else process.env.JWT_SECRET = oldSecret; });
  const app = express();
  app.use(require('./healthEvents'));
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise(resolve => { server.closeAllConnections(); server.close(resolve); }));
  const token = jwt.sign({ data: JSON.stringify({ id: 1, role: 'admin' }) }, secret, { expiresIn: '5m' });
  async function request(query = {}, path = '', status = 200) {
    const url = `http://127.0.0.1:${server.address().port}/health-events/1/registrations${path}?${new URLSearchParams(query)}`;
    const response = await fetch(url, { headers: { authorization: 'Bearer ' + token } });
    const body = await response.text();
    assert.equal(response.status, status, body);
    return path && status === 200 ? parse(body, { bom: true, columns: true, delimiter: ';' }) : JSON.parse(body);
  }
  const flu = { appointment_type: 'medical:flu_shot', pageSize: 1 };
  const first = await request(flu);
  assert.deepEqual([first.total, first.appointment_total], [2, 3]);
  assert.deepEqual(first.rows.map(r => r.registration_id), [2]);
  assert.equal(first.rows[0].checkins, 0, 'excluded setup scan');
  assert.doesNotMatch(first.rows[0].appointment_summary, /child immunization/);
  const second = await request({ ...flu, page: 2 });
  assert.deepEqual([second.total, second.appointment_total], [2, 3]);
  assert.deepEqual(second.rows.map(r => r.registration_id), [1]);
  assert.equal(second.rows[0].checkins, 2, 'scan plus linked paper visit from this event');
  assert.equal(second.rows[0].appointment_summary.split(' | ').length, 2);
  const all = await request();
  assert.equal(all.total, 4);
  assert.match(all.rows[0].appointment_summary, /cancelled/);
  assert.equal((await request({ role: 'volunteer' })).total, 1);
  for (const [appointment_type, ids, appointments] of [
    ['medical:child_immunization', [2], 1], ['slot:dental', [4], 1], ['slot:medical', [4, 2, 1], 5],
    ['medical:general_health_consultation', [], 0], ["slot:x' OR 1=1", [], 0]
  ]) {
    const filtered = await request({ appointment_type });
    assert.deepEqual(filtered.rows.map(r => r.registration_id), ids);
    assert.deepEqual([filtered.total, filtered.appointment_total], [ids.length, appointments]);
  }
  const searched = await request({ ...flu, search: 'Alex' });
  assert.deepEqual([searched.total, searched.appointment_total], [1, 2]);
  const csv = await request({ ...flu, search: 'Alex' }, '/csv');
  assert.deepEqual(csv.map(row => row['Registration ID']), ['1']);
  assert.equal(csv[0]['Check-ins'], '2');
  assert.equal(csv[0].Appointments, second.rows[0].appointment_summary);
  assert.deepEqual((await request(flu, '/csv')).map(row => row['Registration ID']), ['2', '1']);
  for (const path of ['', '/csv']) {
    for (const options of [{ appointment_type: 'medical:other' }, { appointment_type: 'slot:' },
      { appointment_type: 'slot:' + 'a'.repeat(41) }, { appointment_type: 'slot:dental', role: 'volunteer' }]) {
      assert.equal((await request(options, path, 400)).error, 'INVALID_APPOINTMENT_TYPE');
    }
  }
});
