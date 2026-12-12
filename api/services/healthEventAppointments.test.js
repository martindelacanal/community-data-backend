'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { DatabaseSync } = require('node:sqlite');
const { bookAppointments, readMedicalServiceCounts, fetchPublicSlots, validateSlotSchedule } = require('./healthEventAppointments');
const days = { timezone: 'America/Los_Angeles', start_date: '2026-12-05', end_date: '2026-12-06' };

test('slot generation validates dates, times and every capacity before writing anything', () => {
  const generate = { service_key: 'vision', dates: ['2026-12-05'], from: '08:00', to: '10:00', interval_minutes: 30 };
  const check = extra => validateSlotSchedule({ generate: { ...generate, ...extra } }, days);
  for (const interval_minutes of [0, -15, 0.1, '15m', null, '', '0', 121, Infinity]) {
    assert.equal(check({ interval_minutes }), null);
  }
  for (const [from, to] of [['11:00', '10:00'], ['09:00', '09:00'], ['08:60', '10:00'], ['08:00','24:01'], ['', '11:00']]) {
    assert.equal(check({ from, to }), null);
  }
  for (const dates of [[], ['2026-12-04'], ['2026-12-05','2026-12-07'], ['2026-12-05extra']]) {
    assert.equal(check({ dates }), null);
  }
  for (const capacity of [-1, 1.5, '5a', false, '']) {
    assert.equal(check({ capacity }), null);
    assert.equal(validateSlotSchedule({ generate, update: [{ id: 1, capacity: 5 }, { id: 2, capacity }] }, days), null);
  }
  for (const capacity of [null, 0, 10, '10']) {
    assert.ok(check({ capacity, interval_minutes: '30' }));
    assert.ok(validateSlotSchedule({ update: [{ id: 1, capacity }] }, days));
  }
});

function fixture(t) {
  t.mock.timers.enable({ apis: ['Date'], now: new Date('2026-12-01T15:00:00Z') });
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
    CREATE TABLE health_event_slot (id INTEGER, health_event_id INTEGER, service_key TEXT, slot_date TEXT, capacity INTEGER,
      enabled TEXT DEFAULT 'Y', start_time TEXT DEFAULT '09:00:00', end_time TEXT DEFAULT '09:30:00');
    CREATE TABLE health_event_scan (registration_id INTEGER);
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
  return { db, sqlite };
}

test('medical bookings validate the configured group and report active choices by date', async t => {
  const { db, sqlite } = fixture(t);
  const book = (event, slot, service) => bookAppointments(db, 10, [{ slot_id: slot, medical_service: service }], event, days);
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

test('stale registration, duplicate and overlapping time slots cannot create extra bookings', async t => {
  const { db, sqlite } = fixture(t);
  const attempt = (...ids) => bookAppointments(db, 10, ids.map(slot_id => ({ slot_id })), 1, days);
  await assert.rejects(attempt(2, 2), { code: 'APPOINTMENT_CONFLICT', slot_id: 2 });
  await assert.rejects(bookAppointments(db, 10, [{ slot_id: 2 }], 1, days, true), { code: 'ALREADY_REGISTERED' });
  await assert.rejects(attempt('2abc'), { code: 'SLOT_NOT_FOUND' });
  sqlite.exec("DELETE FROM health_event_appointment; INSERT INTO health_event_scan VALUES (10)");
  await assert.rejects(bookAppointments(db, 10, [{ slot_id: 2 }], 1, days, true), { code: 'ALREADY_REGISTERED' });
  sqlite.exec("INSERT INTO health_event_slot(id, health_event_id, service_key, slot_date) VALUES (5,1,'vision','2026-12-05')");
  await assert.rejects(attempt(2, 5), { code: 'APPOINTMENT_CONFLICT', slot_id: 5 });
  sqlite.exec("UPDATE health_event_slot SET start_time = '09:30:00', end_time = '10:00:00' WHERE id = 5");
  await attempt(2, 5, 3);
  t.mock.timers.setTime(new Date('2026-12-05T17:00:00Z').getTime());
  await assert.rejects(attempt(2), { code: 'SLOT_NOT_FOUND', slot_id: 2 });
  await attempt(5);
});

test('public choices exclude past and started sessions in clinic time and dates outside the event', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: new Date('2026-12-05T17:00:00Z') });
  const slots = [
    { id: 1, slot_date: '2026-12-04', start_time: '14:00' },
    { id: 2, slot_date: '2026-12-05', start_time: '09:00' },
    { id: 3, slot_date: '2026-12-05', start_time: '09:01' },
    { id: 4, slot_date: '2026-12-06', start_time: '08:00' },
    { id: 5, slot_date: '2026-12-07', start_time: '08:00' }
  ];
  assert.deepEqual((await fetchPublicSlots({ query: async () => [slots] }, 1, days)).map(s => s.id), [3, 4]);
});
