'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { randomBytes, randomInt } = require('node:crypto');
const { once } = require('node:events');
const path = require('node:path');
const express = require('express');
const jwt = require('jsonwebtoken');
const { databaseConfig } = require('../../scripts/migrateHealthWristbands');

test(
  'paused clinic admits patients only through an authorized onsite booking with an actual slot',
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
      DB_DATABASE: dev.database,
      DB_USER: dev.user,
      DB_PASSWORD: dev.password,
      JWT_SECRET: randomBytes(32).toString('hex')
    });
    t.mock.timers.enable({ apis: ['Date'], now: new Date('2026-12-06T16:00:00Z') });
    const db = require('../connection/connection').promise();
    const stamp = Array.from(randomBytes(14), x => String.fromCharCode(97 + (x % 26))).join('');
    const slug = 'onsite-test-' + stamp;
    const lastName = 'Onsitefixture ' + stamp;
    const [[unused]] = await db.query('SELECT COUNT(*) n FROM user WHERE lastname=?', [lastName]);
    assert.equal(unused.n, 0);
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
          await db.query('DELETE FROM health_event_scan WHERE health_event_id=?', [eventId]);
          await db.query('DELETE FROM health_event WHERE id=? AND slug=?', [eventId, slug]);
        }
        await db.query('DELETE p FROM beneficiary_delivery_pin p JOIN user u ON u.id=p.user_id WHERE u.lastname=?', [lastName]);
        await db.query('DELETE FROM user WHERE lastname=?', [lastName]);
        const [[left]] = await db.query(
          'SELECT (SELECT COUNT(*) FROM health_event WHERE slug=?) + (SELECT COUNT(*) FROM user WHERE lastname=?) n',
          [slug, lastName]
        );
        assert.equal(left.n, 0, 'All synthetic local users and the clinic must be removed');
      } finally {
        await db.end();
      }
    });
    const ins = async (table, row) => (await db.query('INSERT INTO ?? SET ?', [table, row]))[0].insertId;
    const count = async (sql, args) => Number((await db.query(sql, args))[0][0].n);
    const [roleRows] = await db.query(
      "SELECT name,id FROM role WHERE name IN ('admin','opsmanager','eventvolunteer','beneficiary')"
    );
    const roles = Object.fromEntries(roleRows.map(r => [r.name, r.id]));
    const day = '2026-12-06',
      birth = '1981-01-17';
    const identity = firstName => ({ firstName, lastName, dateOfBirth: birth });
    let phone;
    do {
      phone = '999' + randomInt(0, 10000000).toString().padStart(7, '0');
    } while (
      await count("SELECT COUNT(*) n FROM user WHERE RIGHT(REGEXP_REPLACE(COALESCE(phone,''),'[^0-9]',''),10)=? OR username=?", [phone, phone])
    );
    let number = 0;
    async function user(name, role = 'beneficiary') {
      const username = slug + '-' + ++number;
      const id = await ins('user', {
        firstname: name,
        lastname: lastName,
        date_of_birth: birth,
        username,
        role_id: roles[role],
        enabled: 'Y',
        deleted: 'N',
        phone
      });
      return { id, role, username };
    }
    const manager = await user('Management', 'opsmanager'),
      admin = await user('Administrator', 'admin');
    const entrance = await user('Entrance', 'eventvolunteer'),
      otherStand = await user('Service', 'eventvolunteer');
    const claimant = await user('Twin'),
      otherTwin = await user('Twin'),
      unregistered = await user('Unregistered');
    const [[location]] = await db.query('SELECT id FROM location ORDER BY id LIMIT 1');
    eventId = await ins('health_event', {
      slug,
      name_en: 'Onsite test',
      name_es: 'Prueba presencial',
      location_id: location.id,
      start_date: '2026-12-05',
      end_date: '2026-12-07',
      timezone: 'America/Los_Angeles',
      enabled: 'Y',
      landing_enabled: 'Y',
      beneficiary_registration_paused: 'Y'
    });
    const stand = (name, entry) =>
      ins('health_event_stand', {
        health_event_id: eventId,
        name_en: name,
        name_es: name,
        is_entry: entry ? 'Y' : 'N',
        has_checkout: 'N',
        enabled: 'Y'
      });
    const entry = await stand('Entry', true),
      clinical = await stand('Dental', false);
    const reg = (actor, role, status = 'registered') =>
      ins('health_event_registration', {
        health_event_id: eventId,
        user_id: actor.id,
        registration_role: role,
        status,
        source: 'web',
        submitted_at: '2026-12-06 15:00:00'
      });
    for (const [actor, standId] of [
      [entrance, entry],
      [otherStand, clinical]
    ]) {
      await reg(actor, 'volunteer');
      await ins('health_event_volunteer_assignment', { health_event_id: eventId, user_id: actor.id, stand_id: standId });
    }
    const existing = await reg(claimant, 'beneficiary');
    const slot = (slotDate, hour, service, capacity, enabled = 'N') =>
      ins('health_event_slot', {
        health_event_id: eventId,
        slot_date: slotDate,
        start_time: hour + ':00:00',
        end_time: hour + ':30:00',
        capacity,
        enabled,
        service_key: service
      });
    const dental = await slot(day, '09', 'dental', 10),
      vision = await slot(day, '11', 'vision', 1);
    const past = await slot(day, '07', 'dental', 10),
      later = await slot('2026-12-07', '10', 'dental', 10);
    const medical = await slot(day, '12', 'Primary Care', 10);
    const form = await ins('health_event_form', {
      health_event_id: eventId,
      audience: 'beneficiary',
      title_en: 'Schedule',
      title_es: 'Agenda'
    });
    await ins('health_event_question', {
      form_id: form,
      question_type: 'appointment',
      name_en: 'Medical appointment',
      name_es: 'Turno médico',
      enabled: 'Y',
      config_json: JSON.stringify({ event_date: day, service_key: 'Primary Care', requires_medical_service: true })
    });

    const app = express();
    app.use(express.json());
    app.use('/api', require('./healthEvents'));
    server = app.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const base = 'http://127.0.0.1:' + server.address().port + '/api/health-events';
    async function request(route, actor, body, method = body == null ? 'GET' : 'POST') {
      const headers = { 'content-type': 'application/json' };
      if (actor)
        headers.authorization =
          'Bearer ' + jwt.sign({ data: JSON.stringify(actor) }, process.env.JWT_SECRET, { expiresIn: '5m' });
      const res = await fetch(base + route, { method, headers, body: body == null ? undefined : JSON.stringify(body) });
      const data = await res.text();
      return { status: res.status, body: data.startsWith('{') ? JSON.parse(data) : null };
    }
    const options = actor => request('/' + eventId + '/onsite-options', actor);
    const lookup = (actor, who) => request('/' + eventId + '/onsite-lookup', actor, who);
    const book = (actor, payload) => request('/' + eventId + '/onsite-registration', actor, payload);
    function expected(result, status, code) {
      assert.equal(result.status, status, result.body?.error);
      if (code) assert.equal(result.body.error, code);
      return result.body;
    }
    const newBooking = (firstName, slotId) => ({
      identity: identity(firstName),
      account: { phone, uiLanguage: 'es', legal_consent: true },
      slot_id: slotId
    });
    const scan = actor =>
      request('/scan', entrance, { event_id: eventId, stand_id: entry, phone, user_id: actor.id, confirmed: true });
    const scanCount = () => count('SELECT COUNT(*) n FROM health_event_scan WHERE health_event_id=?', [eventId]);
    const registrationCount = id =>
      count('SELECT COUNT(*) n FROM health_event_registration WHERE health_event_id=? AND user_id=?', [eventId, id]);
    await t.test(
      'managers can pause and reopen public beneficiary intake independently from the landing and volunteers',
      async () => {
        const change = (actor, paused) => request('/' + eventId + '/participant-intake', actor, { paused }, 'PUT');
        expected(await change(entrance, false), 403, 'FORBIDDEN');
        assert.equal(expected(await change(manager, false), 200).beneficiary_registration_paused, false);
        assert.equal(expected(await request('/' + slug + '/forms', null), 200).event.registration_open, true);
        assert.equal(expected(await change(admin, true), 200).beneficiary_registration_paused, true);
        const published = expected(await request('/landing/' + slug, null), 200);
        assert.equal(published.event.landing_enabled, 'Y');
        assert.equal(published.event.registration_open, false);
        const staff = expected(await request('/' + slug + '/forms?audience=volunteer', null), 200);
        assert.equal(staff.event.registration_open, true);
      }
    );
    await t.test('public signup and entrance auto-enrollment are closed, while existing patients can check in', async () => {
      const publicForms = expected(await request('/' + slug + '/forms?audience=beneficiary', null), 200);
      assert.equal(publicForms.event.registration_open, false);
      expected(await request('/' + slug + '/register', null, {}), 410, 'REGISTRATION_CLOSED');
      expected(await request('/' + eventId + '/self-register', unregistered, {}), 410, 'REGISTRATION_CLOSED');
      expected(await scan(unregistered), 409, 'ONSITE_REGISTRATION_REQUIRED');
      assert.equal(await registrationCount(unregistered.id), 0);
      assert.equal(await scanCount(), 0);
      const admitted = expected(await scan(claimant), 200);
      assert.equal(admitted.registration.id, existing);
      assert.equal(await scanCount(), 1);
    });
    await t.test('only managers and the active entrance operator can list, look up or book', async () => {
      for (const actor of [null, claimant, otherStand]) {
        const status = actor ? 403 : 401;
        expected(await options(actor), status);
        expected(await lookup(actor, identity('Twin')), status);
        expected(await book(actor, { registration_id: existing, slot_id: dental }), status);
      }
      for (const actor of [manager, admin, entrance]) {
        const opts = expected(await options(actor), 200);
        assert.equal(opts.day, day);
        const ids = opts.slots.map(s => s.id);
        assert.ok(ids.includes(dental));
        assert.ok(ids.includes(vision));
        assert.ok(!ids.includes(past));
        assert.ok(!ids.includes(later));
      }
    });
    await t.test('resolves a shared identity explicitly and books the existing enrollment exactly once', async () => {
      const matches = expected(await lookup(entrance, identity('Twin')), 200).people;
      assert.deepEqual(
        matches.map(p => p.user_id).sort((a, b) => a - b),
        [claimant.id, otherTwin.id].sort((a, b) => a - b)
      );
      assert.equal(matches.find(p => p.user_id === claimant.id).registration_id, existing);
      assert.ok(matches.every(p => !('phone' in p) && !('username' in p)));
      const verify = account_identifier => lookup(entrance, { ...identity('Twin'), account_identifier });
      const normalizedUsername = '  ' + claimant.username.toUpperCase() + ' ';
      assert.deepEqual(expected(await verify(normalizedUsername), 200).people, matches.filter(p => p.user_id === claimant.id));
      for (const identifier of [phone, phone.slice(-4), null, '', 'unknown-user']) {
        expected(await verify(identifier), 409, 'ACCOUNT_IDENTIFIER_NOT_UNIQUE');
      }
      expected(await lookup(entrance, { ...identity('Nobody'), account_identifier: claimant.username }), 409, 'ACCOUNT_IDENTIFIER_NOT_UNIQUE');
      expected(await book(entrance, newBooking('Twin', dental)), 409, 'PARTICIPANT_EXISTS');
      expected(
        await book(entrance, { identity: identity('Twin'), user_id: unregistered.id, slot_id: dental }),
        409,
        'PARTICIPANT_MISMATCH'
      );
      const selected = { identity: identity('Twin'), user_id: claimant.id, slot_id: dental };
      expected(await book(entrance, selected), 409, 'ACCOUNT_IDENTIFIER_NOT_UNIQUE');
      expected(await book(entrance, { ...selected, account_identifier: phone }), 409, 'ACCOUNT_IDENTIFIER_NOT_UNIQUE');
      expected(await book(entrance, { ...selected, account_identifier: otherTwin.username }), 409, 'ACCOUNT_IDENTIFIER_NOT_UNIQUE');
      // Two different full phones can end in the same four digits.
      const alternate = '998' + phone.slice(3);
      await db.query('UPDATE user SET phone=? WHERE id=?', [alternate, otherTwin.id]);
      const formatted = '+1 (' + phone.slice(0, 3) + ') ' + phone.slice(3, 6) + '-' + phone.slice(6);
      assert.deepEqual(expected(await verify(formatted), 200).people, matches.filter(p => p.user_id === claimant.id));
      expected(await verify('2' + phone), 409, 'ACCOUNT_IDENTIFIER_NOT_UNIQUE');
      // A phone and another participant's numeric username must not resolve to either account.
      await db.query('UPDATE user SET username=? WHERE id=?', [phone, otherTwin.id]);
      expected(await verify(phone), 409, 'ACCOUNT_IDENTIFIER_NOT_UNIQUE');
      await db.query('UPDATE user SET username=? WHERE id=?', [otherTwin.username, otherTwin.id]);
      // Contact data changed after lookup: the previously unique identifier is now shared.
      await db.query('UPDATE user SET phone=? WHERE id=?', [phone, otherTwin.id]);
      expected(await book(entrance, { ...selected, account_identifier: formatted }), 409, 'ACCOUNT_IDENTIFIER_NOT_UNIQUE');
      assert.equal(await count('SELECT COUNT(*) n FROM health_event_appointment WHERE registration_id=?', [existing]), 0);
      const scansBefore = await scanCount();
      await db.query('UPDATE user SET phone=? WHERE id=?', [alternate, otherTwin.id]);
      const verified = expected(await verify(formatted), 200).people;
      assert.deepEqual(verified.map(person => person.user_id), [claimant.id]);
      const byPhone = { identity: identity('Twin'), user_id: verified[0].user_id, slot_id: dental, account_identifier: formatted };
      const first = expected(await book(entrance, byPhone), 200);
      assert.equal(first.user_id, claimant.id);
      assert.equal(first.already_booked, false);
      const retryByPhone = expected(await book(entrance, byPhone), 200);
      assert.equal(retryByPhone.appointment_id, first.appointment_id);
      assert.equal(retryByPhone.already_booked, true);
      const second = expected(await book(manager, { ...selected, account_identifier: normalizedUsername }), 200);
      assert.equal(expected(await book(manager, { registration_id: existing, slot_id: dental }), 200).appointment_id, first.appointment_id);
      const distinctHint = phone.endsWith('0000') ? '9999' : '0000';
      await db.query('UPDATE user SET phone=? WHERE id=?', ['998000' + distinctHint, otherTwin.id]);
      assert.equal(expected(await book(entrance, selected), 200).appointment_id, first.appointment_id);
      await db.query('UPDATE user SET phone=? WHERE id=?', [phone, otherTwin.id]);
      assert.equal(first.registration_id, existing);
      assert.equal(second.appointment_id, first.appointment_id);
      assert.equal(second.already_booked, true);
      assert.equal(first.credentials, null);
      assert.equal(second.credentials, null);
      assert.equal(await registrationCount(claimant.id), 1);
      assert.equal(await registrationCount(otherTwin.id), 0);
      assert.equal(await scanCount(), scansBefore);
      assert.equal(
        await count("SELECT COUNT(*) n FROM health_event_appointment WHERE registration_id=? AND status='booked'", [existing]),
        1
      );
      assert.equal(
        await count('SELECT COUNT(*) n FROM health_event_registration_date WHERE registration_id=? AND event_date=?', [
          existing,
          day
        ]),
        1
      );
    });
    await t.test('validates the destination and consent before recording a new family member with the shared phone', async () => {
      const scansBefore = await scanCount(),
        create = newBooking('Family', medical);
      expected(await book(entrance, { ...create, medical_service: 'invalid' }), 400);
      expected(await book(entrance, create), 400);
      expected(await book(entrance, { ...newBooking('Family', dental), account: { phone, legal_consent: false } }), 400);
      for (const slot_id of [past, later]) expected(await book(entrance, newBooking('Family', slot_id)), 409, 'SLOT_NOT_FOUND');
      assert.equal(await count("SELECT COUNT(*) n FROM user WHERE firstname='Family' AND lastname=?", [lastName]), 0);
      const result = expected(await book(admin, { ...create, medical_service: 'flu_shot' }), 200);
      assert.ok(result.credentials?.username && result.credentials?.password);
      assert.equal(
        await count("SELECT COUNT(*) n FROM health_event_registration WHERE id=? AND source='walkin'", [result.registration_id]),
        1
      );
      const [[stored]] = await db.query(
        'SELECT u.phone,r.id registration_id,r.user_id,a.id appointment_id,a.medical_service,a.slot_id FROM health_event_registration r JOIN user u ON u.id=r.user_id JOIN health_event_appointment a ON a.registration_id=r.id WHERE r.id=?',
        [result.registration_id]
      );
      assert.equal(stored.user_id, result.user_id);
      assert.ok(![claimant.id, otherTwin.id].includes(result.user_id));
      assert.equal(stored.appointment_id, result.appointment_id);
      assert.equal(stored.phone.replace(/\D/g, '').slice(-10), phone);
      assert.equal(stored.medical_service, 'flu_shot');
      assert.equal(stored.slot_id, medical);
      assert.equal(await scanCount(), scansBefore);
    });
    await t.test('reactivates a cancelled registration only after an explicit decision and with a slot', async () => {
      const returning = await user('Returning'),
        cancelled = await reg(returning, 'beneficiary', 'cancelled');
      const payload = { registration_id: cancelled, slot_id: dental };
      expected(await book(manager, payload), 409, 'REACTIVATION_REQUIRED');
      assert.equal(
        await count("SELECT COUNT(*) n FROM health_event_registration WHERE id=? AND status='cancelled'", [cancelled]),
        1
      );
      const result = expected(await book(manager, { ...payload, confirm_reactivate: true }), 200);
      assert.equal(result.registration_id, cancelled);
      assert.equal(result.user_id, returning.id);
      assert.equal(await registrationCount(returning.id), 1);
      assert.equal(
        await count("SELECT COUNT(*) n FROM health_event_appointment WHERE registration_id=? AND status='booked'", [cancelled]),
        1
      );
    });
    await t.test('serializes the final on-site seat and leaves no orphan from the losing request', async () => {
      const scansBefore = await scanCount();
      const replies = await Promise.all([book(admin, newBooking('Alpha', vision)), book(entrance, newBooking('Beta', vision))]);
      assert.deepEqual(
        replies.map(r => r.status).sort(),
        [200, 409],
        replies
          .map(r => r.body?.error)
          .filter(Boolean)
          .join(', ')
      );
      expected(
        replies.find(r => r.status === 409),
        409,
        'SLOT_FULL'
      );
      const saved = replies.find(r => r.status === 200).body;
      const retry = expected(await book(manager, { registration_id: saved.registration_id, slot_id: vision }), 200);
      assert.equal(retry.already_booked, true);
      assert.equal(retry.appointment_id, saved.appointment_id);
      assert.ok(!expected(await options(entrance), 200).slots.some(s => s.id === vision));
      assert.equal(await count("SELECT count(*) n FROM user WHERE lastname=? AND firstname IN ('Alpha','Beta')", [lastName]), 1);
      assert.equal(
        await count("SELECT count(*) n FROM health_event_appointment WHERE slot_id=? AND status='booked'", [vision]),
        1
      );
      assert.equal(
        await count("SELECT count(*) n FROM health_event_slot WHERE id=? AND enabled='N' AND capacity=1", [vision]),
        1
      );
      assert.equal(
        await count("SELECT count(*) n FROM health_event WHERE id=? AND beneficiary_registration_paused='Y'", [eventId]),
        1
      );
      assert.equal(await scanCount(), scansBefore);
    });
    await t.test('the desk lists and books remaining seats in the current local time slot until its end', async () => {
      const ongoing = await slot(day, '14', 'dental', 2);
      const zeroCapacity = await slot(day, '14', 'vision', 0);
      t.mock.timers.setTime(new Date('2026-12-06T22:26:00Z').getTime());
      const listed = expected(await options(entrance), 200).slots;
      assert.ok(listed.some(s => s.id === ongoing));
      assert.ok(!listed.some(s => s.id === zeroCapacity));
      expected(await book(entrance, newBooking('Noseat', zeroCapacity)), 409, 'SLOT_FULL');
      assert.equal(expected(await book(entrance, newBooking('Walkin', ongoing)), 200).slot_id, ongoing);

      t.mock.timers.setTime(new Date('2026-12-06T22:30:00Z').getTime());
      assert.ok(!expected(await options(entrance), 200).slots.some(s => s.id === ongoing));
      expected(await book(entrance, newBooking('Late', ongoing)), 409, 'SLOT_NOT_FOUND');
      assert.equal(await count('SELECT COUNT(*) n FROM health_event_appointment WHERE slot_id=?', [ongoing]), 1);
    });
  }
);
