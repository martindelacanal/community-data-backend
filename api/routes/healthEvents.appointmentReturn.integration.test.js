'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { randomBytes } = require('node:crypto');
const { once } = require('node:events');
const path = require('node:path');
const express = require('express');
const jwt = require('jsonwebtoken');
const { databaseConfig } = require('../../scripts/migrateHealthWristbands');
const { buildReservationUrl } = require('../services/healthEventReservation');

test(
  'clinic managers can return a checked-in patient to a pending appointment on the next clinic day',
  {
    skip: process.env.RUN_HEALTH_SCAN_INTEGRATION !== 'development' && 'Set RUN_HEALTH_SCAN_INTEGRATION=development'
  },
  async t => {
    require('dotenv').config({ path: path.resolve(__dirname, '../../.env') });
    const dev = databaseConfig('development');
    assert.notEqual(dev.host.toLowerCase(), databaseConfig('production').host.toLowerCase());
    Object.assign(process.env, {
      DB_HOST: dev.host,
      DB_PORT: String(dev.port),
      DB_USER: dev.user,
      DB_PASSWORD: dev.password,
      DB_DATABASE: dev.database,
      JWT_SECRET: randomBytes(32).toString('hex')
    });
    // The return window is local to the event, independent of when this test runs.
    t.mock.timers.enable({ apis: ['Date'], now: new Date('2026-12-06T16:00:00Z') });
    const db = require('../connection/connection').promise();
    const slug = 'return-test-' + randomBytes(8).toString('hex');
    const users = [];
    let eventId, server;
    t.after(async () => {
      if (server) {
        const closed = once(server, 'close');
        server.close();
        server.closeAllConnections();
        await closed;
      }
      try {
        if (eventId) {
          await db.query('UPDATE health_event_scan SET paired_scan_id=NULL WHERE health_event_id=?', [eventId]);
          await db.query('DELETE FROM health_event_scan WHERE health_event_id=?', [eventId]);
          await db.query('DELETE FROM health_event WHERE id=? AND slug=?', [eventId, slug]);
        }
        if (users.length) await db.query('DELETE FROM user WHERE id IN (?) AND username LIKE ?', [users, slug + '%']);
        const [[remaining]] = await db.query(
          'SELECT (SELECT COUNT(*) FROM health_event WHERE slug=?) + (SELECT COUNT(*) FROM user WHERE username LIKE ?) n',
          [slug, slug + '%']
        );
        assert.equal(remaining.n, 0, 'The test must remove all of its synthetic event and user records');
      } finally {
        await db.end();
      }
    });
    const ins = async (table, row) => (await db.query('INSERT INTO ?? SET ?', [table, row]))[0].insertId;
    const [roleRows] = await db.query(
      "SELECT id,name FROM role WHERE name IN ('beneficiary','opsmanager','admin','eventvolunteer')"
    );
    const roles = Object.fromEntries(roleRows.map(row => [row.name, row.id]));
    async function user(role) {
      const id = await ins('user', {
        role_id: roles[role],
        firstname: 'Synthetic',
        username: slug + '-' + users.length,
        enabled: 'Y',
        deleted: 'N'
      });
      users.push(id);
      return { id, role };
    }
    const manager = await user('opsmanager'),
      admin = await user('admin'),
      volunteer = await user('eventvolunteer');
    const [[location]] = await db.query('SELECT id FROM location ORDER BY id LIMIT 1');
    const sat = '2026-12-05',
      sun = '2026-12-06';
    eventId = await ins('health_event', {
      slug,
      name_en: 'Synthetic clinic',
      name_es: 'Prueba',
      location_id: location.id,
      start_date: sat,
      end_date: '2026-12-07',
      timezone: 'America/Los_Angeles',
      enabled: 'Y',
      landing_enabled: 'N'
    });
    const stand = (name, isEntry) =>
      ins('health_event_stand', {
        health_event_id: eventId,
        name_en: name,
        name_es: name,
        is_entry: isEntry ? 'Y' : 'N',
        has_checkout: isEntry ? 'N' : 'Y',
        enabled: 'Y'
      });
    const entry = await stand('Entry Check-in', true),
      dental = await stand('Dental', false),
      vision = await stand('Vision', false);
    const slot = (day, start, service, capacity = 12, enabled = 'Y') =>
      ins('health_event_slot', {
        health_event_id: eventId,
        slot_date: day,
        start_time: start + ':00:00',
        end_time: start + ':30:00',
        service_key: service,
        capacity,
        enabled
      });
    const oldSlot = await slot(sat, '12', 'dental'),
      otherOld = await slot(sat, '13', 'vision');
    const target = await slot(sun, '09', 'dental', 1, 'N'),
      past = await slot(sun, '07', 'dental');
    const nextDay = await slot('2026-12-07', '09', 'dental'),
      wrong = await slot(sun, '10', 'vision');
    const open = await slot(sun, '11', 'dental');
    const form = await ins('health_event_form', {
      health_event_id: eventId,
      audience: 'beneficiary',
      title_en: 'Schedule',
      title_es: 'Agenda'
    });
    const dateQ = await ins('health_event_question', {
      form_id: form,
      question_type: 'single',
      maps_to: 'attend_date',
      name_en: 'Day',
      name_es: 'Día'
    });
    const option = await ins('health_event_question_option', {
      question_id: dateQ,
      name_en: 'Saturday',
      name_es: 'Sábado',
      event_date: sat
    });
    const checkoutForm = await ins('health_event_form', {
      health_event_id: eventId,
      stand_id: dental,
      audience: 'checkout',
      title_en: 'Dental visit',
      title_es: 'Dental'
    });
    const resultQ = await ins('health_event_question', {
      form_id: checkoutForm,
      question_type: 'single',
      name_en: 'Service status',
      name_es: 'Estado del servicio'
    });
    const completed = await ins('health_event_question_option', {
      question_id: resultQ,
      name_en: 'Completed',
      name_es: 'Completado'
    });
    const left = await ins('health_event_question_option', {
      question_id: resultQ,
      name_en: 'Left before service',
      name_es: 'Se retiró antes de ser atendido/a'
    });
    const scan = (p, sid, type = 'checkin', pair = null, at = '2026-12-05 20:00:00') =>
      ins('health_event_scan', {
        health_event_id: eventId,
        registration_id: p.reg,
        stand_id: sid,
        scanned_user_id: p.id,
        volunteer_user_id: manager.id,
        scan_type: type,
        paired_scan_id: pair,
        scanned_at: at
      });
    const booking = (p, s) => ins('health_event_appointment', { registration_id: p.reg, slot_id: s, status: 'booked' });
    async function dentalOutcome(p, status) {
      const checkin = await scan(p, dental);
      const checkout = await scan(p, dental, 'checkout', checkin);
      const ans = await ins('health_event_scan_answer', { scan_id: checkout, question_id: resultQ });
      await ins('health_event_scan_answer_option', { scan_answer_id: ans, option_id: status });
    }
    async function participant() {
      const p = await user('beneficiary');
      p.reg = await ins('health_event_registration', {
        health_event_id: eventId,
        user_id: p.id,
        status: 'registered',
        submitted_at: '2026-12-01 10:00:00',
        registration_role: 'beneficiary'
      });
      await ins('health_event_registration_date', { registration_id: p.reg, event_date: sat, priority_service: 'dental' });
      const answer = await ins('health_event_answer', { registration_id: p.reg, question_id: dateQ, source: 'web' });
      await ins('health_event_answer_option', { answer_id: answer, option_id: option });
      p.appt = await booking(p, oldSlot);
      await scan(p, entry);
      return p;
    }
    const app = express();
    app.use(express.json());
    app.use('/api', require('./healthEvents'));
    server = app.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const base = 'http://127.0.0.1:' + server.address().port + '/api/health-events';
    async function request(route, actor, body) {
      const headers = { 'content-type': 'application/json' };
      if (actor)
        headers.authorization =
          'Bearer ' + jwt.sign({ data: JSON.stringify(actor) }, process.env.JWT_SECRET, { expiresIn: '10m' });
      const res = await fetch(base + route, {
        method: body ? 'POST' : 'GET',
        headers,
        body: body ? JSON.stringify(body) : undefined
      });
      return { status: res.status, body: await res.json() };
    }
    const detail = p => request('/registrations/' + p.reg, manager);
    const change = (p, dest, actor = manager, overrides = {}) =>
      request('/registrations/' + p.reg + '/appointments/' + p.appt + '/change', actor, {
        action: 'reschedule_return',
        expected_slot_id: oldSlot,
        slot_id: dest,
        ...overrides
      });
    function denied(result, status, code) {
      assert.equal(result.status, status, JSON.stringify(result.body));
      if (code) assert.equal(result.body.error, code);
    }
    const history = async p =>
      (await db.query('SELECT * FROM health_event_scan WHERE registration_id=? ORDER BY id', [p.reg]))[0];
    const activeSlots = async p =>
      (
        await db.query(
          "SELECT slot_id FROM health_event_appointment WHERE registration_id=? AND status='booked' ORDER BY slot_id",
          [p.reg]
        )
      )[0].map(row => row.slot_id);
    const a = await participant(),
      b = await participant(),
      finish = await participant(),
      uncertain = await participant();
    await booking(a, otherOld);
    await booking(b, otherOld);
    for (const p of [a, b]) {
      const otherVisit = await scan(p, vision);
      await scan(p, vision, 'checkout', otherVisit);
    }
    const before = new Map([
      [a.reg, await history(a)],
      [b.reg, await history(b)]
    ]);
    await t.test('eligibility is visible only for the pending service, with same-day manager slots', async () => {
      const result = await detail(a);
      assert.equal(result.status, 200);
      assert.equal(result.body.can_manage_appointments, false);
      const appt = result.body.appointments.find(row => row.id === a.appt);
      assert.equal(appt.can_reschedule_return, true);
      assert.ok(appt.return_slot_ids.includes(target));
      for (const excluded of [past, nextDay, wrong]) assert.ok(!appt.return_slot_ids.includes(excluded));
    });
    await t.test('public links and volunteers cannot request this action, and ordinary cancellations remain closed', async () => {
      const token = new URL(buildReservationUrl({ id: a.reg, reservation_version: 1 })).hash.slice(1);
      denied(
        await request('/reservation/change', null, {
          token,
          appointment_id: a.appt,
          action: 'reschedule_return',
          expected_slot_id: oldSlot,
          slot_id: target
        }),
        400,
        'INVALID_DATA'
      );
      denied(await change(a, target, volunteer), 403, 'FORBIDDEN');
      denied(await change(a, target, { id: volunteer.id, role: 'admin' }), 403, 'FORBIDDEN');
      denied(await change(a, target, manager, { action: 'cancel' }), 409, 'RESERVATION_CLOSED');
      denied(await change(a, target, manager, { action: 'reschedule' }), 409, 'RESERVATION_CLOSED');
      for (const dest of [past, nextDay]) denied(await change(a, dest), 409, 'SLOT_NOT_FOUND');
      denied(await change(a, wrong), 409, 'SERVICE_MISMATCH');
    });
    await t.test(
      'a completed dental visit blocks its return even with confirmation; an open visit requires confirmation',
      async () => {
        await dentalOutcome(finish, completed);
        denied(await change(finish, open, manager, { confirm_pending: true }), 409, 'RETURN_NOT_ELIGIBLE');
        assert.deepEqual(await activeSlots(finish), [oldSlot]);
        await scan(uncertain, dental);
        const pending = (await detail(uncertain)).body.appointments.find(row => row.id === uncertain.appt);
        assert.equal(pending.return_requires_confirmation, true);
        denied(await change(uncertain, open), 409, 'RETURN_CONFIRMATION_REQUIRED');
        assert.equal((await change(uncertain, open, admin, { confirm_pending: true })).status, 200);
      }
    );
    await t.test(
      'a left-before-service outcome permits a return, whereas an open visit today or a cancelled booking does not',
      async () => {
        const leftBefore = await participant(),
          inCare = await participant(),
          cancelled = await participant();
        await dentalOutcome(leftBefore, left);
        assert.equal((await change(leftBefore, open)).status, 200);
        await scan(inCare, dental, 'checkin', null, '2026-12-06 15:30:00');
        denied(await change(inCare, open, manager, { confirm_pending: true }), 409, 'RETURN_NOT_ELIGIBLE');
        await db.query("UPDATE health_event_appointment SET status='cancelled' WHERE id=?", [cancelled.appt]);
        denied(await change(cancelled, open, manager, { confirm_pending: true }), 409);
        assert.deepEqual(await activeSlots(cancelled), []);
      }
    );
    await t.test('competing returns cannot overbook and preserve scans, other appointments and Saturday answers', async () => {
      const sameSlot = await Promise.all([change(a, target), change(b, target, admin)]);
      assert.deepEqual(sameSlot.map(v => v.status).sort(), [200, 409], JSON.stringify(sameSlot));
      const winner = sameSlot[0].status === 200 ? a : b,
        loser = winner === a ? b : a;
      denied(
        sameSlot.find(v => v.status === 409),
        409,
        'SLOT_FULL'
      );
      denied(await change(loser, target), 409, 'SLOT_FULL');
      assert.deepEqual(
        await activeSlots(winner),
        [otherOld, target].sort((x, y) => x - y)
      );
      assert.deepEqual(
        await activeSlots(loser),
        [oldSlot, otherOld].sort((x, y) => x - y)
      );
      const [[original]] = await db.query('SELECT status FROM health_event_appointment WHERE id=?', [winner.appt]);
      assert.equal(original.status, 'rescheduled');
      denied(await change(winner, open, manager, { action: 'rebook' }), 409);
      const [[counts]] = await db.query("SELECT COUNT(*) n FROM health_event_appointment WHERE slot_id=? AND status='booked'", [
        target
      ]);
      assert.equal(counts.n, 1);
      const [[targetSlot]] = await db.query('SELECT enabled,capacity FROM health_event_slot WHERE id=?', [target]);
      assert.deepEqual([targetSlot.enabled, targetSlot.capacity], ['N', 1]);
      for (const p of [winner, loser]) {
        assert.deepEqual(await history(p), before.get(p.reg));
        const [dates] = await db.query(
          "SELECT DATE_FORMAT(event_date,'%Y-%m-%d') day FROM health_event_registration_date WHERE registration_id=? ORDER BY event_date",
          [p.reg]
        );
        assert.deepEqual(
          dates.map(v => v.day),
          p === winner ? [sat, sun] : [sat]
        );
        const [answers] = await db.query(
          'SELECT ao.option_id FROM health_event_answer a JOIN health_event_answer_option ao ON ao.answer_id=a.id WHERE a.registration_id=? AND a.question_id=?',
          [p.reg, dateQ]
        );
        assert.deepEqual(
          answers.map(v => v.option_id),
          [option]
        );
      }
    });
  }
);
