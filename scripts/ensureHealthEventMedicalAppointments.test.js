'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { DatabaseSync } = require('node:sqlite');
const { ensureMedicalAppointments } = require('./ensureHealthEventMedicalAppointments');

function fixture(t) {
  const sql = new DatabaseSync(':memory:');
  t.after(() => sql.close());
  sql.exec(`
    CREATE TABLE health_event (id INTEGER PRIMARY KEY, slug TEXT, enabled TEXT, end_date TEXT, timezone TEXT);
    CREATE TABLE health_event_form (id INTEGER PRIMARY KEY, health_event_id INTEGER, audience TEXT, enabled TEXT);
    CREATE TABLE health_event_stand (id INTEGER PRIMARY KEY, health_event_id INTEGER);
    CREATE TABLE health_event_stand_service (id INTEGER PRIMARY KEY, stand_id INTEGER);
    CREATE TABLE health_event_slot (id INTEGER PRIMARY KEY, health_event_id INTEGER, service_key TEXT, slot_date TEXT, enabled TEXT);
    CREATE TABLE health_event_question (id INTEGER PRIMARY KEY, form_id INTEGER, question_type TEXT, maps_to TEXT,
      name_en TEXT, name_es TEXT, required TEXT, config_json TEXT, depends_on_question_id INTEGER,
      depends_on_option_id INTEGER, sort_order INTEGER, enabled TEXT DEFAULT 'Y');
    CREATE TABLE health_event_question_option (id INTEGER PRIMARY KEY, question_id INTEGER, service_key TEXT, event_date TEXT,
      name_en TEXT, name_es TEXT, sort_order INTEGER, enabled TEXT DEFAULT 'Y');
    INSERT INTO health_event VALUES (1, 'san-jacinto', 'Y', '2099-12-06', 'America/Los_Angeles');
    INSERT INTO health_event_form VALUES (10, 1, 'beneficiary', 'Y');
    INSERT INTO health_event_question (id,form_id,question_type,maps_to,config_json,depends_on_question_id,depends_on_option_id,sort_order) VALUES
      (20,10,'single','attend_date',NULL,NULL,NULL,1),
      (25,10,'single','priority_service','{"event_date":"2099-12-05"}',20,31,2),
      (26,10,'appointment',NULL,'{"service_key":"vision","event_date":"2099-12-05"}',25,33,3),
      (27,10,'single','priority_service','{"event_date":"2099-12-06"}',20,32,4);
    INSERT INTO health_event_question_option (id,question_id,service_key,event_date,sort_order) VALUES
      (31,20,NULL,'2099-12-05',1),(32,20,NULL,'2099-12-06',2),(33,25,'vision',NULL,1),(34,27,'dental',NULL,1);
    INSERT INTO health_event_slot VALUES (41,1,'Primary Care','2099-12-05','Y'),(42,1,'Primary Care','2099-12-06','Y'),
      (43,1,'Primary Care','2099-12-05','Y'),(44,1,'vision','2099-12-05','Y'),(45,1,'Primary Care','2099-12-07','N');
  `);
  const connection = { async query(raw, params = []) {
    const statement = sql.prepare(raw.replace(/ FOR UPDATE$/, '').replace(/DATE_FORMAT\((\w+(?:\.\w+)?), '%Y-%m-%d'\)/g, '$1'));
    if (raw.startsWith('SELECT')) return [statement.all(...params)];
    const result = statement.run(...params);
    return [{ insertId: result.lastInsertRowid }];
  } };
  const run = () => ensureMedicalAppointments(connection, 'san-jacinto', 'Primary Care');
  return { sql, run };
}

test('links both real slot dates to their own priority choice and leaves existing slots and questions intact on retry', async t => {
  const { sql, run } = fixture(t);
  const slotsBefore = sql.prepare('SELECT * FROM health_event_slot').all();
  const questionsBefore = sql.prepare('SELECT * FROM health_event_question').all();
  assert.equal((await run()).status, 'applied');
  const newQuestions = sql.prepare(`SELECT q.*, o.service_key, o.question_id AS option_parent, o.name_es AS option_es
    FROM health_event_question q JOIN health_event_question_option o ON o.id=q.depends_on_option_id
    WHERE q.name_en='Medical appointment' ORDER BY q.id`).all();
  assert.deepEqual(newQuestions.map(q => q.depends_on_question_id), [25, 27]);
  for (const [index, q] of newQuestions.entries()) {
    const date = ['2099-12-05', '2099-12-06'][index];
    assert.equal(q.depends_on_question_id, q.option_parent);
    assert.equal(q.option_es, 'Atención primaria');
    assert.deepEqual(JSON.parse(q.config_json), { service_key: q.service_key, event_date: date, requires_medical_service: true });
  }
  assert.deepEqual(sql.prepare('SELECT * FROM health_event_question WHERE id <= 27').all(), questionsBefore);
  assert.deepEqual(sql.prepare('SELECT * FROM health_event_slot').all(), slotsBefore);
  assert.deepEqual((await run()).changes, []);
});

test('adopts already linked appointments without overwriting labels, IDs or additional config; respects retired choices', async t => {
  const { sql, run } = fixture(t);
  sql.exec(`INSERT INTO health_event_question_option (id, question_id, name_en, service_key, sort_order) VALUES
      (35,25,'Primary Care','Primary Care',2),(36,27,'Primary Care','Primary Care',2);
    UPDATE health_event_question_option SET enabled='N' WHERE id=36;
    INSERT INTO health_event_question (id,form_id,question_type,name_en,config_json,depends_on_question_id,depends_on_option_id,sort_order) VALUES
      (45,10,'appointment','Customized text','{"event_date":"2099-12-05","service_key":"Primary Care","custom":1}',25,35,3)`);
  assert.deepEqual((await run()).changes, ['enabled medical service question for 2099-12-05']);
  const existing = sql.prepare('SELECT name_en, config_json FROM health_event_question WHERE id=45').get();
  assert.equal(existing.name_en, 'Customized text');
  assert.deepEqual(JSON.parse(existing.config_json), { event_date: '2099-12-05', service_key: 'Primary Care', custom: 1, requires_medical_service: true });
  assert.deepEqual((await run()).changes, []);
});

test('does not apply to ended events; an inconsistent date dependency fails instead of misplacing appointments', async t => {
  const { sql, run } = fixture(t);
  sql.exec("UPDATE health_event SET end_date='2000-12-05'");
  assert.equal((await run()).skipped, 'event unavailable');
  sql.exec("UPDATE health_event SET end_date='2099-12-06'; UPDATE health_event_question SET depends_on_option_id=32 WHERE id=25");
  await assert.rejects(run(), /Missing reachable priority question for 2099-12-05/);
});
