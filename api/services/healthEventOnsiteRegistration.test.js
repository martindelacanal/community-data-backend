'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { currentDay, openToday, validateBooking, checkBookings, book, options } = require('./healthEventOnsiteRegistration');

const today = '2026-12-06';
const now = today + ' 09:30:00';
const slot = { id: 5, service_key: 'Primary Care', slot_date: today, start_time: '11:00:00', end_time: '12:00:00', enabled: 'N' };
const identity = { firstName: 'Test', lastName: 'Family', dateOfBirth: '1980-09-14' };
const account = { phone: '5550001234', legal_consent: true };
const booking = { id: 9, slot_id: 5, status: 'booked', medical_service: 'flu_shot', ...slot };

test('onsite intake requires one stable selection or valid, explicitly consented new account details', () => {
  assert.doesNotThrow(() => validateBooking({ slot_id: 5, registration_id: 100 }));
  assert.doesNotThrow(() => validateBooking({ slot_id: 5, user_id: 100, identity }));
  assert.doesNotThrow(() => validateBooking({ slot_id: 5, account, identity }));
  assert.doesNotThrow(() => validateBooking({ without_appointment: true, account, identity }));
  assert.throws(() => validateBooking({ without_appointment: true, slot_id: 5, account, identity }), { code: 'INVALID_DATA' });
  assert.throws(() => validateBooking({ without_appointment: true, account, identity, medical_service: 'flu_shot' }), { code: 'INVALID_DATA' });
  assert.throws(() => validateBooking({ without_appointment: 'true', account, identity }), { code: 'INVALID_DATA' });
  assert.throws(() => validateBooking({ slot_id: 5, user_id: 100, identity, account }), { code: 'INVALID_DATA' });
  assert.throws(() => validateBooking({ slot_id: 5, account }), { code: 'INVALID_NAME_CHARACTERS' });
  assert.throws(() => validateBooking({ slot_id: 5, user_id: 100, identity: { ...identity, dateOfBirth: '1980-02-30' } }), { code: 'INVALID_DATE_OF_BIRTH' });
  assert.throws(() => validateBooking({ slot_id: 5, account: { ...account, legal_consent: 'true' }, identity }), { code: 'LEGAL_CONSENT_REQUIRED' });
  assert.throws(() => validateBooking({ slot_id: 5, account: { ...account, phone: '1234' }, identity }), { code: 'INVALID_PHONE' });
});

test('assisted walk-ins require a fresh no-vacancy decision, unpaused intake and explicit reactivation', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: new Date('2026-12-06T17:30:00Z') });
  const event = { id: 1, start_date: today, end_date: today, timezone: 'America/Los_Angeles', enabled: 'Y', beneficiary_registration_paused: 'Y' };
  const actor = { role: 'opsmanager', id: 2 };
  const input = { registration_id: 3, without_appointment: true };
  let slots = [], days = [], reactivated = false;
  const db = {
    getConnection: async () => db, beginTransaction() {}, rollback() {}, release() {}, commit() {},
    async query(sql, params) {
      if (sql.includes('JOIN role r')) return [[{ id: 2 }]];
      if (sql.includes('FROM health_event WHERE')) return [[event]];
      if (sql.includes('FROM health_event_slot s')) return [slots];
      if (sql.includes('SELECT user_id FROM health_event_registration')) return [[{ user_id: 4 }]];
      if (sql.includes('FROM user WHERE id')) return [[{ id: 4 }]];
      if (sql.includes('SELECT id, status FROM health_event_registration')) return [[{ id: 3, status: 'cancelled' }]];
      if (sql.includes('UPDATE health_event_registration SET')) { reactivated = true; return [{}]; }
      if (sql.includes('INSERT INTO health_event_registration_date')) { days.push(params[1]); return [{}]; }
      assert.fail(sql);
    }
  };
  assert.equal((await options(db, actor, event.id)).allow_walkin, false);
  await assert.rejects(book(db, actor, event.id, input), { code: 'SLOT_NOT_FOUND' });
  event.beneficiary_registration_paused = 'N';
  assert.equal((await options(db, actor, event.id)).allow_walkin, true);
  slots = [{ ...slot, capacity: 1, booked: 0 }];
  await assert.rejects(book(db, actor, event.id, input), { code: 'SLOT_NOT_FOUND' });
  slots[0].booked = 1;
  await assert.rejects(book(db, actor, event.id, input), { code: 'REACTIVATION_REQUIRED' });
  assert.equal(reactivated, false);
  const result = await book(db, actor, event.id, { ...input, confirm_reactivate: true });
  assert.deepEqual(days, [today]);
  assert.equal(reactivated, true);
  assert.equal(result.appointment_id, null);
  assert.equal(result.registration_id, input.registration_id);
});

test('onsite appointment times remain bookable on the active local day until the slot ends', () => {
  const event = { enabled: 'Y', start_date: '2026-12-05', end_date: today };
  assert.equal(currentDay(event, now), today);
  assert.throws(() => currentDay({ ...event, enabled: 'N' }, now), { code: 'EVENT_INACTIVE' });
  assert.throws(() => currentDay(event, '2026-12-04 12:00:00'), { code: 'EVENT_INACTIVE' });
  assert.throws(() => currentDay(event, '2026-12-07 00:00:00'), { code: 'EVENT_INACTIVE' });
  assert.equal(openToday(slot, now), true);
  for (const end_time of ['12:00', '12:00:00']) {
    const window = { ...slot, end_time };
    assert.equal(openToday(window, today + ' 11:00:00'), true);
    assert.equal(openToday(window, today + ' 11:59:59'), true);
    assert.equal(openToday(window, today + ' 12:00:00'), false);
    assert.equal(openToday(window, today + ' 12:00:01'), false);
  }
  assert.equal(openToday({ ...slot, slot_date: '2026-12-07' }, now), false);
  assert.equal(openToday({ ...slot, slot_date: '2026-12-05' }, now), false);
});

test('retries preserve appointments, cancelled bookings require a decision and prior pending returns remain manager-only', () => {
  const check = (others, confirmed = false) => checkBookings(others, slot, 'flu_shot', confirmed);
  assert.equal(check([booking]), booking);
  assert.throws(() => check([{ ...booking, medical_service: 'general_health_consultation' }]), { code: 'APPOINTMENT_CONFLICT' });
  const cancelled = { ...booking, status: 'cancelled' };
  assert.throws(() => check([cancelled]), { code: 'REACTIVATION_REQUIRED' });
  assert.equal(check([cancelled], true), cancelled);
  assert.throws(() => check([{ ...booking, status: 'rescheduled' }], true), { code: 'APPOINTMENT_CONFLICT' });
  const earlier = { ...booking, slot_id: 6, slot_date: '2026-12-05' };
  assert.throws(() => check([earlier]), { code: 'APPOINTMENT_CONFLICT' });
  const consultation = { ...booking, slot_id: 7, medical_service: 'general_health_consultation' };
  assert.throws(() => check([consultation]), { code: 'APPOINTMENT_CONFLICT' });
  assert.equal(check([{ ...consultation, start_time: '12:00:00', end_time: '13:00:00' }]), undefined);
});
