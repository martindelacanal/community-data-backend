'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { DatabaseSync } = require('node:sqlite');
const { changeAppointment } = require('./healthEventAppointmentChange');

function clinic(t) {
  const sql = new DatabaseSync(':memory:');
  t.after(() => sql.close());
  sql.function('DATE_FORMAT', (value, _format) => value);
  sql.function('TIME_FORMAT', (value, _format) => value);
  sql.function('JSON_UNQUOTE', value => value);
  sql.function('JSON_CONTAINS', (json, expected, path) =>
    Number(JSON.stringify(JSON.parse(json)?.[path.slice(2)]) === expected));
  sql.exec(`
    CREATE TABLE user (id INTEGER, deleted TEXT);
    CREATE TABLE health_event (id INTEGER, enabled TEXT, start_date TEXT, end_date TEXT, timezone TEXT);
    CREATE TABLE health_event_registration (id INTEGER, user_id INTEGER, health_event_id INTEGER, registration_role TEXT, status TEXT, reservation_version INTEGER, submitted_at TEXT);
    CREATE TABLE health_event_scan (id INTEGER, registration_id INTEGER, scan_type TEXT, scanned_at TEXT DEFAULT CURRENT_TIMESTAMP);
    CREATE TABLE health_event_slot (id INTEGER, health_event_id INTEGER, service_key TEXT, enabled TEXT, capacity INTEGER, slot_date TEXT, start_time TEXT, end_time TEXT);
    CREATE TABLE health_event_appointment (id INTEGER PRIMARY KEY AUTOINCREMENT, registration_id INTEGER, slot_id INTEGER, medical_service TEXT, status TEXT DEFAULT 'booked', modification_date TEXT DEFAULT CURRENT_TIMESTAMP, UNIQUE(registration_id, slot_id));
    CREATE TABLE health_event_registration_date (id INTEGER PRIMARY KEY, registration_id INTEGER, event_date TEXT, priority_service TEXT, UNIQUE(registration_id, event_date));
    CREATE TABLE health_event_form (id INTEGER, health_event_id INTEGER, audience TEXT, enabled TEXT);
    CREATE TABLE health_event_question (id INTEGER, form_id INTEGER, maps_to TEXT, question_type TEXT, config_json TEXT, enabled TEXT);
    CREATE TABLE health_event_question_option (id INTEGER, question_id INTEGER, service_key TEXT, name_en TEXT, event_date TEXT, enabled TEXT);
    CREATE TABLE health_event_answer (id INTEGER PRIMARY KEY, registration_id INTEGER, question_id INTEGER, source TEXT);
    CREATE TABLE health_event_answer_option (answer_id INTEGER, option_id INTEGER, PRIMARY KEY(answer_id, option_id));
    INSERT INTO user VALUES (9,'N');
    INSERT INTO health_event VALUES (5,'Y','2099-12-05','2099-12-06','America/Los_Angeles');
    INSERT INTO health_event_registration VALUES (7,9,5,'beneficiary','registered',1,'2099-11-20');
    INSERT INTO health_event_slot VALUES
      (1,5,'medical','Y',5,'2099-12-05','10:00:00','10:30:00'),
      (2,5,'medical','Y',5,'2099-12-06','10:00:00','10:30:00'),
      (3,5,'vision','Y',5,'2099-12-05','12:00:00','12:30:00');
    INSERT INTO health_event_appointment (id,registration_id,slot_id,medical_service) VALUES (10,7,1,'flu_shot');
    INSERT INTO health_event_registration_date VALUES (1,7,'2099-12-05','medical');
    INSERT INTO health_event_form VALUES (1,5,'beneficiary','Y');
    INSERT INTO health_event_question VALUES
      (11,1,NULL,'appointment','{"service_key":"medical","requires_medical_service":true}','Y'),
      (12,1,'attend_date','single',NULL,'Y'),
      (13,1,'priority_service','single','{"event_date":"2099-12-05"}','Y'),
      (14,1,'priority_service','single','{"event_date":"2099-12-06"}','Y');
    INSERT INTO health_event_question_option VALUES
      (21,12,NULL,'Saturday','2099-12-05','Y'), (22,12,NULL,'Sunday','2099-12-06','Y'),
      (23,13,'medical','Medical',NULL,'Y'), (24,14,'medical','Medical',NULL,'Y');
    INSERT INTO health_event_answer VALUES (41,7,12,'web'),(42,7,13,'web');
    INSERT INTO health_event_answer_option VALUES (41,21),(42,23);
  `);
  const db = {
    beginTransaction: () => sql.exec('BEGIN'), commit: () => sql.exec('COMMIT'),
    rollback: () => sql.exec('ROLLBACK'), release() {},
    async query(mysql, args) {
      const statement = sql.prepare(mysql.replace(' FOR UPDATE', '').replace('INSERT IGNORE', 'INSERT OR IGNORE')
        .replace('ON DUPLICATE KEY UPDATE', 'ON CONFLICT(registration_id,event_date) DO UPDATE SET'));
      if (mysql.startsWith('SELECT')) return [statement.all(...args)];
      const { lastInsertRowid } = statement.run(...args);
      return [{ insertId: Number(lastInsertRowid) }];
    }
  };
  const pool = { getConnection: async () => db };
  const change = (id, action, expectedSlot, target, version = 1) =>
    changeAppointment(pool, 7, id, { action, expected_slot_id: expectedSlot, slot_id: target }, { reservationVersion: version });
  const choices = () => sql.prepare('SELECT question_id, option_id FROM health_event_answer JOIN health_event_answer_option ON answer_id = id ORDER BY question_id, option_id')
    .all().map(row => [row.question_id, row.option_id]);
  const days = () => sql.prepare('SELECT event_date FROM health_event_registration_date ORDER BY event_date').all().map(row => row.event_date);
  return { sql, change, choices, days };
}

test('moving back and rebooking the same slot invalidate old requests and preserve the medical choice', async t => {
  const { sql, change, choices, days } = clinic(t);
  const moved = await change(10, 'reschedule', 1, 2);
  assert.deepEqual(choices(), [[12,22],[14,24]]);
  assert.deepEqual(days(), ['2099-12-06']);
  const returned = await change(moved.appointment_id, 'reschedule', 2, 1);
  assert.deepEqual(choices(), [[12,21],[13,23]]);
  await assert.rejects(change(10, 'cancel', 1), { code: 'APPOINTMENT_CHANGED' });
  await change(returned.appointment_id, 'cancel', 1);
  const booked = await change(returned.appointment_id, 'rebook', 1, 1);
  await assert.rejects(change(returned.appointment_id, 'cancel', 1), { code: 'APPOINTMENT_CHANGED' });
  assert.deepEqual([...sql.prepare('SELECT id, slot_id, medical_service, status FROM health_event_appointment').iterate()]
    .map(a => [a.id,a.slot_id,a.medical_service,a.status]), [[booked.appointment_id,1,'flu_shot','booked']]);
  assert.deepEqual(days(), ['2099-12-05']);
});

test('a second appointment on the original single-choice day rolls the entire attempted move back', async t => {
  const { sql, change, choices, days } = clinic(t);
  sql.exec('INSERT INTO health_event_appointment (registration_id,slot_id) VALUES (7,3)');
  await assert.rejects(change(10, 'reschedule', 1, 2), { code: 'SCHEDULE_CONFLICT' });
  assert.deepEqual(choices(), [[12,21],[13,23]]);
  assert.deepEqual(days(), ['2099-12-05']);
  assert.equal(sql.prepare("SELECT COUNT(*) n FROM health_event_appointment WHERE status='booked' AND slot_id IN (1,3)").get().n, 2);
});

test('a full slot or a check-in preserves the original booking and attendance answers', async t => {
  const { sql, change, choices, days } = clinic(t);
  sql.exec("UPDATE health_event_slot SET capacity = 1 WHERE id = 2");
  sql.exec("INSERT INTO health_event_appointment (registration_id, slot_id) VALUES (8, 2)");
  await assert.rejects(change(10, 'reschedule', 1, 2), { code: 'SLOT_FULL' });
  sql.exec("INSERT INTO health_event_scan (id,registration_id,scan_type) VALUES (1, 7, 'checkin')");
  await assert.rejects(change(10, 'cancel', 1), { code: 'RESERVATION_CLOSED' });
  assert.equal(sql.prepare("SELECT status FROM health_event_appointment WHERE id = 10 AND slot_id = 1").get().status, 'booked');
  assert.deepEqual(choices(), [[12,21],[13,23]]);
  assert.deepEqual(days(), ['2099-12-05']);
});

test('re-enrollment prevents reactivating an old cancellation even with the latest signed link', async t => {
  const { sql, change } = clinic(t);
  sql.exec(`UPDATE health_event_registration SET reservation_version = 2, submitted_at = '2099-12-01';
    UPDATE health_event_appointment SET status = 'cancelled', modification_date = '2099-11-28'`);
  await assert.rejects(change(10, 'rebook', 1, 2, 1), { code: 'INVALID_RESERVATION' });
  await assert.rejects(change(10, 'rebook', 1, 2, 2), { code: 'APPOINTMENT_CHANGED' });
  assert.equal(sql.prepare('SELECT status FROM health_event_appointment WHERE id = 10').get().status, 'cancelled');
});
