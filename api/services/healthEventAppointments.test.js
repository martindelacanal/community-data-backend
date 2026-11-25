'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { DatabaseSync } = require('node:sqlite');
const { bookAppointments, readMedicalServiceCounts } = require('./healthEventAppointments');

test('medical bookings validate the configured group and report active choices by date', async t => {
  const sqlite = new DatabaseSync(':memory:');
  t.after(() => sqlite.close());
  sqlite.function('DATE_FORMAT', (date, format) => {
    assert.equal(format, '%Y-%m-%d');
    return date;
  });
  sqlite.function('JSON_CONTAINS', (json, expected, path) =>
    Number(JSON.stringify(JSON.parse(json)?.[path.slice(2)]) === expected));
  sqlite.function('JSON_UNQUOTE', value => value);
  sqlite.exec(`
    CREATE TABLE health_event_slot (id INTEGER, health_event_id INTEGER, service_key TEXT, slot_date TEXT, capacity INTEGER, enabled TEXT DEFAULT 'Y');
    CREATE TABLE health_event_form (id INTEGER, health_event_id INTEGER, audience TEXT, enabled TEXT);
    CREATE TABLE health_event_question (form_id INTEGER, question_type TEXT, config_json TEXT, enabled TEXT);
    CREATE TABLE health_event_registration (id INTEGER, status TEXT);
    CREATE TABLE health_event_appointment (registration_id INTEGER, slot_id INTEGER, medical_service TEXT, status TEXT DEFAULT 'booked', UNIQUE(registration_id, slot_id));
    INSERT INTO health_event_form VALUES (1,1,'beneficiary','Y'),(2,2,'volunteer','Y');
    INSERT INTO health_event_question VALUES
      (1,'appointment','{"service_key":"Primary Care","event_date":"2026-12-05","requires_medical_service":true}','Y'),
      (1,'appointment','{"service_key":"dental","requires_medical_service":true}','N'),
      (2,'appointment','{"service_key":"Primary Care","requires_medical_service":true}','Y');
    INSERT INTO health_event_slot(id, health_event_id, service_key, slot_date) VALUES
      (1,1,'Primary Care','2026-12-05'), (2,1,'dental','2026-12-05'),
      (3,1,'Primary Care','2026-12-06'), (4,2,'Primary Care','2026-12-05');
    INSERT INTO health_event_registration VALUES (10,'registered'), (11,'registered'), (12,'cancelled'), (13,'registered');
    INSERT INTO health_event_appointment VALUES
      (11,1,NULL,'booked'), (12,1,'flu_shot','booked'), (13,1,'child_immunization','cancelled');
  `);
  const db = {
    async query(mysql, args) {
      const sql = mysql.replace(' FOR UPDATE', '').replace('ON DUPLICATE KEY UPDATE', 'ON CONFLICT(registration_id, slot_id) DO UPDATE SET');
      const statement = sqlite.prepare(sql);
      return [sql.startsWith('SELECT') ? statement.all(...args).map(row => ({ ...row })) : statement.run(...args)];
    }
  };
  const book = (event, slot, service) => bookAppointments(db, 10, [{ slot_id: slot, medical_service: service }], event);
  const services = ['general_health_consultation', 'flu_shot', 'child_immunization'];
  const expectedCounts = medicalChoice => [
    ...services.map(medical_service => ({ slot_date: '2026-12-05', medical_service, booked: Number(medical_service === medicalChoice) })),
    { slot_date: '2026-12-05', medical_service: null, booked: 1 }
  ];
  await assert.rejects(book(1, 1), { code: 'MEDICAL_SERVICE_REQUIRED', slot_id: 1 });
  await assert.rejects(book(1, 1, 'unknown'), { code: 'INVALID_MEDICAL_SERVICE', slot_id: 1 });
  for (const [event, slot] of [[1, 2], [1, 3], [2, 4]]) {
    await assert.rejects(book(event, slot, 'flu_shot'), { code: 'INVALID_MEDICAL_SERVICE', slot_id: slot });
    await book(event, slot);
  }
  await assert.rejects(book(2, 1, 'flu_shot'), { code: 'SLOT_NOT_FOUND', slot_id: 1 });
  for (const medical_service of services) {
    await book(1, 1, medical_service);
    assert.deepEqual(await readMedicalServiceCounts(db, 1), expectedCounts(medical_service));
  }
  sqlite.exec("UPDATE health_event_appointment SET status = 'cancelled' WHERE slot_id = 1 AND registration_id = 10");
  assert.deepEqual(await readMedicalServiceCounts(db, 1), expectedCounts(null));
  assert.deepEqual(await readMedicalServiceCounts(db, 2), []);
  sqlite.exec("DELETE FROM health_event_appointment");
  assert.deepEqual(await readMedicalServiceCounts(db, 1),
    services.map(medical_service => ({ slot_date: '2026-12-05', medical_service, booked: 0 })));
});
