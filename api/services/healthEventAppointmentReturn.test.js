'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { returnEligibility, targetProblem } = require('./healthEventAppointmentReturn');

const saturday = '2026-12-05';
const sunday = '2026-12-06';
const event = { start_date: saturday, end_date: sunday };
const original = { slot_id: 41, service_key: 'Primary Care', status: 'booked', slot_date: saturday,
  start_time: '10:00:00', end_time: '10:30:00', medical_service: 'flu_shot' };
const target = { id: 55, service_key: 'Primary Care', enabled: 'N', capacity: 2, booked: 1, slot_date: sunday,
  start_time: '09:00:00', end_time: '09:30:00', requires_medical_service: 1 };

test('only an explicit return can use a closed slot, while preserving the original medical service', () => {
  const check = (action, slot, bookings = []) => targetProblem(action, original, slot, bookings, event, sunday + ' 08:00:00');
  assert.equal(check('reschedule', target), 'SLOT_NOT_FOUND');
  assert.equal(check('reschedule_return', target), null);
  assert.equal(check('reschedule_return', { ...target, requires_medical_service: 0 }), 'SERVICE_MISMATCH');
  assert.equal(check('reschedule_return', { ...target, booked: 2 }), 'SLOT_FULL');
  assert.equal(check('reschedule_return', { ...target, start_time: '08:00:00' }), 'SLOT_NOT_FOUND');
  assert.equal(check('reschedule_return', { ...target, slot_date: saturday }), 'SLOT_NOT_FOUND');
  const other = { slot_id: 56, slot_date: sunday, start_time: '09:15', end_time: '09:45', service_key: 'dental' };
  assert.equal(check('reschedule_return', target, [other]), 'APPOINTMENT_CONFLICT');
  assert.equal(check('reschedule_return', target, [{ ...other, start_time: '12:00', end_time: '12:30' }]), null);
  assert.equal(check('reschedule_return', target, [{ ...original, slot_date: sunday }]), 'APPOINTMENT_CONFLICT');
  const consultation = { ...original, slot_date: sunday, medical_service: 'general_health_consultation' };
  assert.equal(check('reschedule_return', target, [consultation]), null);
  assert.equal(check('reschedule_return', target, [{ ...consultation, start_time: '09:15' }]), 'APPOINTMENT_CONFLICT');
});

test('closed outcomes block only the relevant service within the original and return days', () => {
  const visit = (day, service, outcome) => ({ day, labels: new Set([service]), outcomes: new Set(outcome ? [outcome] : []) });
  const check = (...visits) => returnEligibility(original, event, sunday, visits);
  for (const outcome of ['completed', 'referred', 'declined treatment', 'no treatment needed']) {
    assert.equal(check(visit(saturday, 'primary care', outcome)), 'ineligible');
  }
  assert.equal(check(visit(saturday, 'vision', 'completed')), 'eligible');
  assert.equal(check(visit('2026-12-04', 'primary care', 'completed')), 'eligible');
  assert.equal(check(visit(saturday, 'primary care', 'left before service')), 'eligible');
  assert.equal(check(visit(saturday, 'primary care', 'na (not recorded)')), 'confirm');
  assert.equal(check(visit(saturday, 'primary care', null)), 'confirm');
  assert.equal(check(visit(sunday, 'primary care', null)), 'ineligible');
  assert.equal(returnEligibility({ ...original, status: 'cancelled' }, event, sunday, []), 'ineligible');
  assert.equal(returnEligibility({ ...original, status: 'rescheduled' }, event, sunday, []), 'ineligible');
});
