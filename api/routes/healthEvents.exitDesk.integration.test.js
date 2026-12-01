'use strict';

/** Exit-desk checks use temporary fixtures in the development database only. */

const test = require('node:test');
const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const path = require('node:path');
const jwt = require('jsonwebtoken');
const express = require('express');
const { databaseConfig } = require('../../scripts/migrateHealthWristbands');

const RUN = process.env.RUN_HEALTH_EXIT_DESK_INTEGRATION === 'development';

test('Health Events exit desk: survey-gated exit, wristband release, missed entry and manual return rule', {
  skip: RUN ? false : 'Set RUN_HEALTH_EXIT_DESK_INTEGRATION=development after the exit stand migration.', timeout: 90000
}, async () => {
  require('dotenv').config({ path: path.resolve(__dirname, '..', '..', '.env') });
  const development = databaseConfig('development');
  const production = databaseConfig('production');
  assert.notEqual(development.host.toLowerCase(), production.host.toLowerCase(), 'Refuse tests when development host equals production host.');
  const expected = { DB_HOST: development.host, DB_USER: development.user, DB_PASSWORD: development.password,
    DB_DATABASE: development.database, DB_PORT: String(development.port) };
  for (const [key, value] of Object.entries(expected)) process.env[key] = value;
  const pool = require('../connection/connection');
  const db = pool.promise();
  const suffix = crypto.randomBytes(8).toString('hex');
  const users = [];
  let eventId, server, failure;
  const cleanupFailures = [];
  try {
    const [[location]] = await db.query('SELECT id FROM location ORDER BY id LIMIT 1');
    assert.ok(location, 'Development database needs a location.');
    const [roleRows] = await db.query("SELECT id, name FROM role WHERE name IN ('admin','beneficiary','eventvolunteer')");
    const roles = Object.fromEntries(roleRows.map(row => [row.name, row.id]));
    assert.ok(roles.admin && roles.beneficiary && roles.eventvolunteer);
    async function user(name, role = 'beneficiary') {
      const [result] = await db.query(
        `INSERT INTO user(username, firstname, lastname, role_id, enabled, deleted, language)
         VALUES (?, ?, 'Synthetic Exit Test', ?, 'Y', 'N', 'en')`, [`__exit_${suffix}_${name}`, name, roles[role]]);
      const item = { id: Number(result.insertId), role };
      users.push(item);
      return item;
    }
    const admin = await user('Admin', 'admin');
    const operator = await user('Operator', 'eventvolunteer');
    const onTime = await user('Scanned On Arrival'), missed = await user('Missed Arrival');
    const idle = await user('Never Scanned'), noDesk = await user('No Exit Desk');

    const [eventInsert] = await db.query(
      `INSERT INTO health_event(slug,name_en,name_es,location_id,start_date,end_date,timezone,enabled,landing_enabled,created_by_user_id)
       VALUES (?, 'Exit desk test', 'Prueba de salida', ?, CURDATE(), DATE_ADD(CURDATE(), INTERVAL 1 DAY), 'America/Los_Angeles', 'Y', 'N', ?)`,
      [`exit-test-${suffix}`, location.id, admin.id]);
    eventId = Number(eventInsert.insertId);
    async function stand(name, flags = {}) {
      const [result] = await db.query(
        `INSERT INTO health_event_stand(health_event_id,name_en,name_es,is_entry,is_exit,has_checkout,enabled) VALUES (?,?,?,?,?,'N','Y')`,
        [eventId, name, name, flags.entry ? 'Y' : 'N', flags.exit ? 'Y' : 'N']);
      return Number(result.insertId);
    }
    const entry = await stand('Entry', { entry: true }), exit = await stand('Exit', { exit: true }), booth = await stand('Booth');
    async function register(person) {
      const [result] = await db.query(
        `INSERT INTO health_event_registration(health_event_id,user_id,registration_role,status,source) VALUES (?,?,?,'registered','admin')`,
        [eventId, person.id, person.role === 'eventvolunteer' ? 'volunteer' : 'beneficiary']);
      return Number(result.insertId);
    }
    await register(operator);
    const regOnTime = await register(onTime), regMissed = await register(missed), regIdle = await register(idle), regNoDesk = await register(noDesk);
    await db.query('INSERT INTO health_event_volunteer_assignment(health_event_id,user_id,stand_id) VALUES (?,?,?), (?,?,?)',
      [eventId, operator.id, entry, eventId, operator.id, exit]);
    const [form] = await db.query(
      `INSERT INTO health_event_form(health_event_id,audience,title_en,title_es,required_before_qr,enabled) VALUES (?,'beneficiary','Survey','Encuesta','Y','Y')`, [eventId]);
    const [question] = await db.query(
      `INSERT INTO health_event_question(form_id,question_type,name_en,name_es,required,enabled) VALUES (?,'single','Insured?','¿Seguro?','Y','Y')`, [form.insertId]);
    const [option] = await db.query(
      `INSERT INTO health_event_question_option(question_id,name_en,name_es,enabled) VALUES (?,'Yes','Sí','Y')`, [question.insertId]);
    const survey = [{ question_id: question.insertId, answer: option.insertId }];

    const app = express();
    app.use(express.json());
    app.use('/api', require('./healthEvents'));
    server = await new Promise((resolve, reject) => { const s = app.listen(0, '127.0.0.1', () => resolve(s)); s.once('error', reject); });
    const baseUrl = `http://127.0.0.1:${server.address().port}/api/health-events`;
    function token(person) { return jwt.sign({ data: JSON.stringify({ id: person.id, role: person.role }) }, process.env.JWT_SECRET, { expiresIn: '5m' }); }
    async function request(route, person, payload) {
      const response = await fetch(baseUrl + route, { method: payload === undefined ? 'GET' : 'POST',
        headers: { authorization: `Bearer ${token(person)}`, 'content-type': 'application/json' },
        ...(payload === undefined ? {} : { body: JSON.stringify(payload) }) });
      return { status: response.status, body: await response.json() };
    }
    function ok(result, status = 200, code) { assert.equal(result.status, status, `Unexpected status: ${JSON.stringify(result.body)}`); if (code) assert.equal(result.body.error, code); return result.body; }
    const { formatDailyQrDate } = require('../utils/dailyBeneficiaryQr');
    const qr = person => `B${person.id}.${formatDailyQrDate(new Date(), 'America/Los_Angeles')}`;
    const uid = () => '04' + crypto.randomBytes(6).toString('hex').toUpperCase();
    const wristbands = `/${eventId}/wristbands`;
    // A wristband handed out a moment ago may still be corrected at the entrance; these were handed out earlier.
    async function handOut(registrationId) {
      const tag = uid();
      const { credential } = ok(await request(`${wristbands}/assign`, operator, { registration_id: registrationId, uid: tag, source: 'usb' }));
      await db.query('UPDATE health_event_wristband SET assigned_at = DATE_SUB(NOW(3), INTERVAL 20 MINUTE) WHERE id = ?', [credential.id]);
      return { tag, id: credential.id };
    }
    const activeUid = async id => (await db.query('SELECT active_uid, release_reason FROM health_event_wristband WHERE id = ?', [id]))[0][0];

    const context = ok(await request('/volunteer/context', operator));
    const contextStands = context.events.find(event => event.id === eventId).stands;
    assert.equal(contextStands.find(s => s.id === exit).is_exit, 'Y');
    assert.equal(contextStands.find(s => s.id === entry).is_exit, 'N');

    // 1. Scanned on arrival: the exit desk asks for the survey and releases the wristband with the exit.
    const bandOnTime = await handOut(regOnTime);
    const arrival = ok(await request('/scan', operator, { event_id: eventId, stand_id: entry, wristband_uid: bandOnTime.tag, wristband_source: 'usb', confirmed: true }));
    assert.equal(arrival.scan_type, 'checkin');
    ok(await request(`${wristbands}/${bandOnTime.id}/return`, operator, {}), 409, 'EVENT_CHECKOUT_REQUIRED');
    assert.equal((await activeUid(bandOnTime.id)).active_uid, bandOnTime.tag);
    // Older app versions do not send event_checkout: the desk itself makes every scan an event exit.
    const preview = ok(await request('/scan', operator, { event_id: eventId, stand_id: exit, wristband_uid: bandOnTime.tag, wristband_source: 'nfc_native', confirmed: false, allow_repeat: false }));
    assert.equal(preview.pending_event_checkout, true);
    assert.equal(preview.event_checkout, true);
    assert.equal(preview.entry_missing, false);
    assert.equal(preview.scan_type, 'checkout');
    assert.equal(preview.checkout_form.questions.length, 1);
    const closing = { event_id: eventId, stand_id: exit, registration_id: regOnTime };
    ok(await request('/event-checkout', operator, { ...closing, answers: [] }), 400, 'MISSING_REQUIRED_ANSWERS');
    assert.equal((await activeUid(bandOnTime.id)).active_uid, bandOnTime.tag, 'An unanswered survey keeps the wristband assigned.');
    const exits = (await Promise.all(Array.from({ length: 4 }, () => request('/event-checkout', operator, { ...closing, answers: survey })))).map(result => ok(result));
    assert.equal(new Set(exits.map(result => result.scan_id)).size, 1);
    const firstExit = exits.find(result => !result.duplicate);
    assert.deepEqual({ released: firstExit.wristband_released, recorded: firstExit.entry_recorded }, { released: true, recorded: false });
    const [[exitScan]] = await db.query('SELECT stand_id, scan_type, paired_scan_id FROM health_event_scan WHERE id = ?', [firstExit.scan_id]);
    assert.deepEqual({ ...exitScan }, { stand_id: exit, scan_type: 'checkout', paired_scan_id: arrival.scan_id });
    assert.deepEqual({ ...(await activeUid(bandOnTime.id)) }, { active_uid: null, release_reason: 'returned' });
    ok(await request(`${wristbands}/resolve`, operator, { uid: bandOnTime.tag }), 404, 'WRISTBAND_NOT_ASSIGNED');
    const replay = ok(await request('/scan', operator, { event_id: eventId, stand_id: exit, qr: qr(onTime) }));
    assert.deepEqual({ pending: replay.pending_event_checkout, duplicate: replay.duplicate }, { pending: false, duplicate: true });

    // 2. Arrival scan missed: the entrance desk still requires it, the exit desk records it with the exit.
    const bandMissed = await handOut(regMissed);
    const service = ok(await request('/scan', admin, { event_id: eventId, stand_id: booth, qr: qr(missed), confirmed: true }));
    await db.query('UPDATE health_event_scan SET scanned_at = DATE_SUB(NOW(3), INTERVAL 15 MINUTE) WHERE id = ?', [service.scan_id]);
    ok(await request('/scan', operator, { event_id: eventId, stand_id: entry, qr: qr(missed), event_checkout: true }), 409, 'EVENT_ENTRY_REQUIRED');
    ok(await request(`${wristbands}/${bandMissed.id}/return`, operator, {}), 409, 'EVENT_CHECKOUT_REQUIRED');
    const lateDesk = ok(await request('/scan', operator, { event_id: eventId, stand_id: exit, qr: qr(missed) }));
    assert.deepEqual({ pending: lateDesk.pending_event_checkout, missing: lateDesk.entry_missing, scan: lateDesk.scan_id }, { pending: true, missing: true, scan: null });
    const [[beforeConfirm]] = await db.query("SELECT COUNT(*) total FROM health_event_scan WHERE health_event_id = ? AND scanned_user_id = ? AND stand_id = ?", [eventId, missed.id, entry]);
    assert.equal(Number(beforeConfirm.total), 0, 'Opening the survey records nothing.');
    const lateExit = ok(await request('/event-checkout', operator, { event_id: eventId, stand_id: exit, registration_id: regMissed, answers: survey }));
    assert.deepEqual({ released: lateExit.wristband_released, recorded: lateExit.entry_recorded }, { released: true, recorded: true });
    // The arrival is dated at the wristband hand-out (20 minutes ago), the earliest moment the event saw them.
    const [[inferred]] = await db.query(
      `SELECT e.stand_id, e.scan_type, TIMESTAMPDIFF(MINUTE, e.scanned_at, NOW(3)) AS minutes_ago
       FROM health_event_scan c INNER JOIN health_event_scan e ON e.id = c.paired_scan_id WHERE c.id = ?`, [lateExit.scan_id]);
    assert.deepEqual({ stand: inferred.stand_id, type: inferred.scan_type }, { stand: entry, type: 'checkin' });
    assert.ok(Number(inferred.minutes_ago) >= 19 && Number(inferred.minutes_ago) <= 21, `Unexpected arrival time: ${inferred.minutes_ago} minutes ago`);

    // 3. Never scanned today (handed out by mistake, or kept from another day): the entrance may take it back.
    const bandIdle = await handOut(regIdle);
    assert.equal(ok(await request(`${wristbands}/${bandIdle.id}/return`, operator, {})).already_returned, false);

    // 4. A wristband handed out a moment ago can be corrected, and administrators can always recover hardware.
    const bandNoDesk = await handOut(regNoDesk);
    ok(await request('/scan', operator, { event_id: eventId, stand_id: entry, wristband_uid: bandNoDesk.tag, wristband_source: 'usb', confirmed: true }));
    ok(await request(`${wristbands}/${bandNoDesk.id}/return`, operator, {}), 409, 'EVENT_CHECKOUT_REQUIRED');
    await db.query('UPDATE health_event_wristband SET assigned_at = NOW(3) WHERE id = ?', [bandNoDesk.id]);
    assert.equal(ok(await request(`${wristbands}/${bandNoDesk.id}/return`, operator, {})).already_returned, false);
    const again = await handOut(regNoDesk);
    ok(await request(`${wristbands}/${again.id}/return`, operator, {}), 409, 'EVENT_CHECKOUT_REQUIRED');
    assert.equal(ok(await request(`${wristbands}/${again.id}/return`, admin, {})).already_returned, false);
    // 5. Without an enabled exit desk the event keeps the previous free return.
    const last = await handOut(regNoDesk);
    await db.query("UPDATE health_event_stand SET enabled = 'N' WHERE id = ?", [exit]);
    assert.equal(ok(await request(`${wristbands}/${last.id}/return`, operator, {})).already_returned, false);
  } catch (error) {
    failure = error;
  } finally {
    if (server) await new Promise(resolve => server.close(resolve));
    if (eventId) {
      try {
        await db.query('UPDATE health_event_scan SET paired_scan_id=NULL WHERE health_event_id = ?', [eventId]);
        await db.query('DELETE FROM health_event_scan WHERE health_event_id = ?', [eventId]);
        await db.query('DELETE FROM health_event WHERE id = ? AND slug = ?', [eventId, `exit-test-${suffix}`]);
      } catch (error) { cleanupFailures.push(error); }
    }
    for (const person of users) {
      try { await db.query('DELETE FROM user WHERE id = ? AND username LIKE ?', [person.id, `__exit_${suffix}_%`]); }
      catch (error) { cleanupFailures.push(error); }
    }
    if (!cleanupFailures.length) {
      const [[leftovers]] = await db.query('SELECT COUNT(*) AS total FROM user WHERE username LIKE ?', [`__exit_${suffix}_%`]);
      assert.equal(Number(leftovers.total), 0, 'Synthetic users must be fully removed.');
    }
    await db.end();
  }
  if (cleanupFailures.length) throw new AggregateError([...(failure ? [failure] : []), ...cleanupFailures], 'Exit desk fixture cleanup failed.');
  if (failure) throw failure;
});
