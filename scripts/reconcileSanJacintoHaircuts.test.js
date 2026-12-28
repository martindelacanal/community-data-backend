'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { plan, reconcile } = require('./reconcileSanJacintoHaircuts');

const sat = '2026-12-05';
const sun = '2026-12-06';
const setup = { day: '2026-12-04', id: 1, scan_type: 'checkin', local_time: '20:00:03' };
const scans = [setup, ...Array.from({ length: 24 }, (_, i) =>
  ({ id: i + 2, day: sun, scan_type: 'checkin', scanned_user_id: i + 1 }))];
const registrations = [sat, sun].map((attended, i) => ({
  id: i + 1, user_id: i + 51, registration_role: 'beneficiary', status: 'registered',
  deleted: 'N', enabled: 'Y', attended
}));
const roster = [[[1, 1, 51]], [[8, 2, 52]]];

test('reconciles the daily totals net of scans, keeping unknown participants unlinked', () => {
  const result = plan(roster, scans, registrations);
  assert.deepEqual(result.filter(r => r.exclude).map(r => r.exclude), [1]);
  assert.equal(result.filter(r => r.day === sat).length, 75);
  assert.equal(result.filter(r => r.day === sun).length, 11);
  assert.equal(result.filter(r => r.registration).length, 2);
  assert.equal(result.find(r => r.day === sat && r.line === 75).registration, null);
  assert.equal(result.filter(r => r.day === sun && !r.line).length, 10);
});

test('rejects changed baselines, repeats, unrelated accounts and uncorroborated matches', () => {
  const run = (input = roster, logs = scans, people = registrations) => plan(input, logs, people);
  assert.throws(() => run(roster, scans.slice(1)), /baseline/);
  assert.throws(() => run(roster, [...scans, scans[2]]), /baseline/);
  assert.throws(() => run([roster[0], [[1, 2, 4]]]), /already/);
  assert.throws(() => run([[[1, 1, 51], [1, 2, 52]], roster[1]]), /duplicate/);
  assert.throws(() => run([[[1, 1, 51], [2, 1, 51]], roster[1]]), /already/);
  assert.throws(() => run([roster[0], [[36, 2, 52]]]), /line/);
  for (const change of [{ status: 'cancelled' }, { registration_role: 'volunteer' }, { deleted: 'Y' },
    { enabled: 'N' }, { user_id: 99 }, { attended: sun, scheduled: sat, requested: 0 }]) {
    assert.throws(() => run(roster, scans, [{ ...registrations[0], ...change }, registrations[1]]));
  }
});

test('the transaction verifies both days and the audit before commit and rejects reruns', async () => {
  const input = [37, 10].map((size, day) => Array.from({ length: size }, (_, i) =>
    [i + 1, day * 100 + i + 1, day * 100 + i + 51]));
  const people = input.flatMap((rows, day) => rows.map(([, id, user_id]) => ({
    ...registrations[day], id, user_id
  })));
  const totals = [{ day: sat, visits: 75, scans: 0, linked: 37, people: 37 },
    { day: sun, visits: 35, scans: 24, linked: 34, people: 34 }];
  const log = [];
  let audited = 87;
  let previous = [];
  const db = {
    beginTransaction() { log.push('begin'); },
    commit() { log.push('commit'); },
    rollback() { log.push('rollback'); },
    query(sql, params) {
      if (sql.startsWith('SET')) return [[]];
      if (sql.includes('WHERE slug')) return [[{ id: 3, start_date: sat, end_date: sun, timezone: 'America/Los_Angeles' }]];
      if (sql.includes("name_en = 'Haircuts'")) return [[{ id: 16, has_checkout: 'N', is_entry: 'N', is_exit: 'N' }]];
      if (sql.includes('TIME_FORMAT')) return [scans];
      if (sql.includes('GROUP_CONCAT')) return [people];
      if (sql.startsWith('SELECT id FROM health_event_stand_adjustment')) return [previous];
      if (sql.startsWith('SELECT id FROM health_event_reconciliation_audit')) return [[]];
      if (sql.startsWith('INSERT INTO health_event_stand_adjustment')) {
        assert.equal(params[0].length, 87);
        log.push('insert');
        return [{ affectedRows: 87 }];
      }
      if (sql.startsWith('INSERT INTO health_event_reconciliation_audit')) return [{ affectedRows: audited }];
      if (sql.includes('GROUP BY day')) return [totals];
      throw new Error('Unexpected query');
    }
  };
  await assert.rejects(reconcile(db, roster, '--apply'), /complete/);
  assert.deepEqual(log, []);
  await reconcile(db, input, '--dry-run');
  assert.deepEqual(log.splice(0), ['begin', 'insert', 'rollback']);
  audited = 86;
  await assert.rejects(reconcile(db, input, '--apply'), /audit/);
  assert.deepEqual(log.splice(0), ['begin', 'insert', 'rollback']);
  audited = 87;
  totals[0].visits++;
  await assert.rejects(reconcile(db, input, '--apply'), /verification/);
  assert.deepEqual(log.splice(0), ['begin', 'insert', 'rollback']);
  totals[0].visits--;
  await reconcile(db, input, '--apply');
  assert.deepEqual(log.splice(0), ['begin', 'insert', 'commit']);
  previous = [{ id: 1 }];
  await assert.rejects(reconcile(db, input, '--apply'), /already reconciled/);
  assert.deepEqual(log, ['begin', 'rollback']);
});
