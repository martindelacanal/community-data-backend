'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { calculateCurrentStatus, resourceClock, openResourceFilter } = require('./resourceHours');

const overnight = [{ dayOfWeek: 6, isOpen: true, openTime: '22:00:00', closeTime: '02:00:00' }];

test('Saturday night carries into Sunday Pacific time, but never Saturday morning', () => {
  const early = resourceClock('2026-12-26T09:00:00Z');
  const late = resourceClock('2026-12-27T07:59:59Z');
  const after = resourceClock('2026-12-27T09:00:00Z');
  assert.equal(calculateCurrentStatus(overnight, 'en', early).isOpen, false);
  assert.equal(calculateCurrentStatus(overnight, 'en', late).isOpen, true);
  assert.deepEqual(calculateCurrentStatus(overnight, 'es', after), {
    isOpen: true, currentStatus: 'Abierto ahora', todayHours: '10:00 PM a 2:00 AM'
  });
  assert.deepEqual(openResourceFilter(after).params, [0, '01:00:00', '01:00:00', 6, '01:00:00']);
  assert.equal(calculateCurrentStatus(overnight, 'en', { ...after, time: '02:00:01' }).isOpen, false);
});

test('regular hours, closed days, missing hours and Pacific daylight saving time', () => {
  const clock = resourceClock('2026-07-06T19:00:00Z');
  assert.equal(clock.time, '12:00:00');
  const day = { dayOfWeek: 1, isOpen: true, openTime: '08:00:00', closeTime: '12:00:00' };
  assert.deepEqual(calculateCurrentStatus([day], 'en', clock), {
    isOpen: true, currentStatus: 'Open now', todayHours: '8:00 AM to 12:00 PM'
  });
  assert.equal(calculateCurrentStatus([{ ...day, isOpen: false }], 'en', clock).isOpen, false);
  assert.equal(calculateCurrentStatus([{ ...day, closeTime: null }], 'en', clock).isOpen, false);
});
