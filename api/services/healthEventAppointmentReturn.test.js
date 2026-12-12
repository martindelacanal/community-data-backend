'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { returnEligibility, targetProblem, adminReturnOptions } = require('./healthEventAppointmentReturn');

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

test('same-day desk changes use only available sessions and respect pending care after check-in', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: new Date('2026-12-06T17:15:00Z') });
  const appointment = { ...original, id: 8, slot_date: sunday };
  const visit = outcomes => ({ day: sunday, labels: new Set(['primary care']), outcomes: new Set(outcomes) });
  const eligible = (...visits) => returnEligibility(appointment, event, sunday, visits, true);
  assert.equal(returnEligibility(appointment, event, sunday, [], false), 'ineligible');
  assert.equal(eligible(), 'eligible');
  assert.equal(eligible(visit([])), 'ineligible');
  assert.equal(eligible(visit(['completed'])), 'ineligible');
  assert.equal(eligible(visit(['left before service'])), 'eligible');
  const arrival = new Date('2026-12-06T17:05:00Z');
  const previousDay = new Date('2026-12-06T02:00:00Z');
  const check = (slot, at = arrival) => targetProblem('reschedule_return', appointment, slot, [], event, sunday + ' 09:15:00', at);
  assert.equal(check(target, previousDay), 'SLOT_NOT_FOUND');
  assert.equal(check(target), null);
  assert.equal(check({ ...target, end_time: '09:15:00' }), 'SLOT_NOT_FOUND');
  assert.equal(check({ ...target, id: appointment.slot_id }), 'APPOINTMENT_CHANGED');
  assert.equal(check({ ...target, booked: 2 }), 'SLOT_FULL');
  const db = { query: async sql => [sql.includes('FROM health_event_scan') ? [] :
    [target, { ...target, id: 56, booked: 2 }, { ...target, id: 57, end_time: '09:00' }]] };
  const registration = { ...event, id: 1, health_event_id: 2, timezone: 'America/Los_Angeles' };
  const result = await adminReturnOptions(db, registration, [appointment], arrival);
  const priorArrival = await adminReturnOptions(db, registration, [appointment], previousDay);
  assert.deepEqual(priorArrival.byAppointment.get(8).return_slot_ids, []);
  assert.deepEqual(result.byAppointment.get(8), { can_reschedule_return: true, return_requires_confirmation: false,
    return_same_day: true, return_slot_ids: [55] });
  assert.equal((await adminReturnOptions(db, registration, [appointment], false)).byAppointment.size, 0);
});
