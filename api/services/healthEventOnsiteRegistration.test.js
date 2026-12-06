'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { currentDay, openToday, validateBooking, checkBookings } = require('./healthEventOnsiteRegistration');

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
  assert.throws(() => validateBooking({ slot_id: 5, user_id: 100, identity, account }), { code: 'INVALID_DATA' });
  assert.throws(() => validateBooking({ slot_id: 5, account }), { code: 'INVALID_NAME_CHARACTERS' });
  assert.throws(() => validateBooking({ slot_id: 5, user_id: 100, identity: { ...identity, dateOfBirth: '1980-02-30' } }), { code: 'INVALID_DATE_OF_BIRTH' });
  assert.throws(() => validateBooking({ slot_id: 5, account: { ...account, legal_consent: 'true' }, identity }), { code: 'LEGAL_CONSENT_REQUIRED' });
  assert.throws(() => validateBooking({ slot_id: 5, account: { ...account, phone: '1234' }, identity }), { code: 'INVALID_PHONE' });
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
