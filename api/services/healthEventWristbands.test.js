'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { recordStaffAttendance, lockActiveWristband, withTransaction, returnWristband, releaseOnEventCheckout, assignWristband } = require('./healthEventWristbands');

test('staff duplicate replays its attendance and never writes a beneficiary visit', async () => {
  const sqls = [];
  const connection = { query: async sql => { sqls.push(sql); return [[{ id: 17, scan_type: 'checkin' }]]; } };
  const result = await recordStaffAttendance(connection, { eventId: 1, registration: { id: 9 }, credential: { id: 6 } });
  assert.deepEqual(result, { scan_id: 17, scan_type: 'checkin', duplicate: true, duplicate_reason: 'recent' });
  assert.equal(sqls.length, 1);
  assert.ok(sqls.every(sql => !sql.includes('health_event_scan')));
});

test('staff open checkin closes in a separate table with timezone and pairing', async () => {
  const calls = [];
  const replies = [[[]], [[{ id: 21, scan_type: 'checkin' }]], [{ insertId: 22 }]];
  const connection = { query: async (sql, params) => { calls.push({ sql, params }); return replies.shift(); } };
  const result = await recordStaffAttendance(connection, { eventId: 3, registration: { id: 9 }, credential: { id: 6 },
    standId: 2, operatorId: 5, source: 'usb', timezone: 'America/Los_Angeles' });
  assert.equal(result.scan_type, 'checkout');
  assert.deepEqual(calls[1].params, [9, 3, 'America/Los_Angeles', 'America/Los_Angeles']);
  assert.deepEqual(calls[2].params, [3, 9, 6, 2, 5, 'checkout', 21, 'usb']);
  assert.match(calls[2].sql, /INSERT INTO health_event_staff_attendance/);
});

test('scan rejects a binding that was returned or replaced after resolution', async () => {
  const connection = { query: async () => [[]] };
  await assert.rejects(() => lockActiveWristband(connection, 1, 2, 3), { code: 'WRISTBAND_NOT_ASSIGNED', status: 404 });
});

test('replacement must still refer to the reviewed credential, including when it was returned', async () => {
  for (const bindings of [[], [{ id: 11, uid: '04000000000002' }]]) {
    const responses = [[{ user_id: 2 }], [{ id: 2 }], [{ id: 3, health_event_id: 1,
      registration_role: 'beneficiary', status: 'registered', user_enabled: 'Y', user_deleted: 'N' }], bindings];
    let rolledBack = false;
    const connection = { beginTransaction: async () => {}, rollback: async () => { rolledBack = true; },
      release: () => {}, query: async sql => {
        assert.match(sql, /^\s*SELECT /);
        return [responses.shift()];
      } };
    const pool = { getConnection: async () => connection };
    await assert.rejects(assignWristband(pool, { eventId: 1, registrationId: 3, uid: '04000000000003',
      source: 'nfc_native', operatorId: 4, replace: true, expectedCredentialId: 10 }), { code: 'WRISTBAND_CHANGED', status: 409 });
    assert.equal(rolledBack, true);
  }
});

function returnScenario(owner, presence) {
  const calls = [];
  const replies = [[[{ registration_id: 9 }]], [[]], [[{ id: 4, released_at: null }]], [[owner]], [[presence]], [{ affectedRows: 1 }]];
  const connection = { beginTransaction: async () => {}, commit: async () => {}, rollback: async () => {}, release: () => {},
    query: async sql => { calls.push(sql); return /^\s*UPDATE/.test(sql) ? [{ affectedRows: 1 }] : replies[calls.length - 1]; } };
  return { calls, pool: { getConnection: async () => connection } };
}
const heldParticipant = { user_id: 7, registration_role: 'beneficiary', held_seconds: 1200, has_exit_desk: 1 };

test('an exit desk keeps the wristband of a participant seen today until the exit is recorded', async () => {
  const { calls, pool } = returnScenario(heldParticipant, { scans: 2, exits: 0 });
  await assert.rejects(() => returnWristband(pool, { eventId: 3, credentialId: 4, operatorId: 5, exitGate: { timezone: 'America/Los_Angeles' } }),
    { code: 'EVENT_CHECKOUT_REQUIRED', status: 409 });
  assert.ok(calls.every(sql => !/^\s*UPDATE/.test(sql)), 'A refused return leaves the binding untouched.');
});

test('the exit rule spares finished visits, unused or just handed-out wristbands, staff and events without an exit desk', async () => {
  const allowed = [
    [heldParticipant, { scans: 3, exits: 1 }],
    [heldParticipant, { scans: 0, exits: 0 }],
    [{ ...heldParticipant, held_seconds: 45 }, { scans: 1, exits: 0 }],
    [{ ...heldParticipant, registration_role: 'volunteer' }, { scans: 1, exits: 0 }],
    [{ ...heldParticipant, has_exit_desk: 0 }, { scans: 1, exits: 0 }]
  ];
  for (const [owner, presence] of allowed) {
    const { calls, pool } = returnScenario(owner, presence);
    const result = await returnWristband(pool, { eventId: 3, credentialId: 4, operatorId: 5, exitGate: { timezone: 'America/Los_Angeles' } });
    assert.deepEqual(result, { returned: true, already_returned: false });
    assert.equal(calls.filter(sql => /^\s*UPDATE/.test(sql)).length, 1);
  }
  // Operators exempt from the rule (administrators, finished events) never trigger its lookups.
  const { calls, pool } = returnScenario(heldParticipant, { scans: 2, exits: 0 });
  await returnWristband(pool, { eventId: 3, credentialId: 4, operatorId: 5 });
  assert.equal(calls.length, 4);
});

test('an event exit frees the active wristband of that registration only', async () => {
  const calls = [];
  const connection = { query: async (sql, params) => { calls.push({ sql, params }); return [{ affectedRows: calls.length === 1 ? 1 : 0 }]; } };
  assert.equal(await releaseOnEventCheckout(connection, { eventId: 3, registrationId: 9, operatorId: 5 }), true);
  assert.equal(await releaseOnEventCheckout(connection, { eventId: 3, registrationId: 9, operatorId: 5 }), false);
  assert.deepEqual(calls[0].params, [5, 3, 9]);
  assert.match(calls[0].sql, /release_reason = 'returned'[\s\S]*active_registration_id = \? AND released_at IS NULL/);
});

test('transaction rolls back a conflict and always releases its connection', async () => {
  const steps = [];
  const connection = { beginTransaction: async () => steps.push('begin'), commit: async () => steps.push('commit'),
    rollback: async () => steps.push('rollback'), release: () => steps.push('release') };
  const pool = { getConnection: async () => connection };
  await assert.rejects(() => withTransaction(pool, async () => { throw Object.assign(new Error('duplicate'), { code: 'ER_DUP_ENTRY' }); }),
    { code: 'WRISTBAND_IN_USE', status: 409 });
  assert.deepEqual(steps, ['begin', 'rollback', 'release']);
});

test('deadlock retry has bounded attempts and commits only the successful attempt', async () => {
  let attempts = 0, commits = 0, releases = 0, rollbacks = 0;
  const connection = { beginTransaction: async () => {}, commit: async () => commits++,
    rollback: async () => rollbacks++, release: () => releases++ };
  const result = await withTransaction({ getConnection: async () => connection }, async () => {
    if (++attempts < 3) throw Object.assign(new Error('deadlock'), { code: 'ER_LOCK_DEADLOCK' });
    return 'bound';
  });
  assert.equal(result, 'bound');
  assert.deepEqual({ attempts, commits, releases, rollbacks }, { attempts: 3, commits: 1, releases: 3, rollbacks: 2 });
});
