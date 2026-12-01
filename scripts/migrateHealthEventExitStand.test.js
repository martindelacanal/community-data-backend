'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { ensureExitStand } = require('./migrateHealthEventExitStand');

const upcoming = { id: 3, enabled: 'Y', end_date: '2999-12-31', timezone: 'America/Los_Angeles' };

function connectionWith(event, stands) {
  const inserts = [];
  return { inserts, query: async (sql, params) => {
    if (/FROM health_event WHERE slug/.test(sql)) return [[event].filter(Boolean)];
    if (/FROM health_event_stand/.test(sql)) return [stands];
    inserts.push({ sql, params });
    return [{ insertId: 41 }];
  } };
}

test('the exit desk is added after the last stand of an upcoming event', async () => {
  const connection = connectionWith(upcoming, [{ id: 1, is_exit: 'N', sort_order: 1 }, { id: 2, is_exit: 'N', sort_order: 9 }]);
  assert.deepEqual(await ensureExitStand(connection, 'san-jacinto'), { status: 'exit stand added', stand_id: 41 });
  assert.equal(connection.inserts.length, 1);
  assert.match(connection.inserts[0].sql, /'N', 'Y', 'N', \?, 'Y'/);
  assert.deepEqual(connection.inserts[0].params, [3, 'Exit Check-out', 'Salida / Check-out', 'logout', 10]);
});

test('an event that already has an exit desk, or is unavailable, is left untouched', async () => {
  const configured = connectionWith(upcoming, [{ id: 8, is_exit: 'Y', sort_order: 4 }]);
  assert.deepEqual(await ensureExitStand(configured, 'san-jacinto'), { status: 'exit stand already present', stand_id: 8 });
  for (const event of [null, { ...upcoming, enabled: 'N' }, { ...upcoming, end_date: '2000-01-01' }]) {
    const connection = connectionWith(event, []);
    assert.deepEqual(await ensureExitStand(connection, 'san-jacinto'), { skipped: 'event unavailable' });
    assert.equal(connection.inserts.length, 0);
  }
  assert.equal(configured.inserts.length, 0);
});
