'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { previewFoodPickup, approveFoodPickup } = require('./foodPickup');
const { SAME_DAY_APPROVED_DELIVERIES_QUERY, LATEST_SAME_DAY_DELIVERY_QUERY } = require('./sameDayDelivery');

const pickup = { deliveringUserId: 21, receivingUserId: 42, locationId: 83, clientId: 2, expectedCount: 0 };

function fakeDatabase({ history = [], latest = [], active = true, writeSucceeds = true } = {}) {
  const calls = [];
  const writes = [];
  const connection = {
    beginTransaction: async () => calls.push('begin'),
    commit: async () => calls.push('commit'),
    rollback: async () => calls.push('rollback'),
    release: () => calls.push('release'),
    query: async (query, args) => {
      if (query === SAME_DAY_APPROVED_DELIVERIES_QUERY) { calls.push('history'); return [history]; }
      if (query === LATEST_SAME_DAY_DELIVERY_QUERY) return [latest];
      if (/FOR UPDATE/.test(query)) {
        calls.push('lock');
        return [active ? [{ id: 42, registered_today: 0 }] : []];
      }
      if (/SELECT id, firstname/.test(query)) return [active ? [{ id: 42, firstname: 'Ana' }] : []];
      writes.push([query, args]);
      return [{ affectedRows: writeSucceeds ? 1 : 0 }];
    }
  };
  return { promise: () => ({ getConnection: async () => connection, query: connection.query }), calls, writes };
}

test('QR and PIN previews show prior pickups at other sites and outstanding questions without writing', async () => {
  const db = fakeDatabase({ history: [{ location_id: 17, delivery_count: '2' }] });
  const preview = await previewFoodPickup(db, pickup, async (id, locationId) => {
    assert.equal(id, 42);
    assert.equal(locationId, 83);
    return 1;
  });
  assert.equal(preview.could_approve, 'Y');
  assert.equal(preview.beneficiary.firstname, 'Ana');
  assert.equal(preview.same_day_deliveries[0].delivery_count, 2);
  assert.equal(preview.pending_questions, 1);
  assert.deepEqual(db.writes, []);
});

test('approves an existing participant check-in once, using the staff and client who confirmed', async () => {
  const db = fakeDatabase({ latest: [{ id: 10, approved: 'N', delivering_user_id: null }] });
  assert.equal((await approveFoodPickup(db, pickup)).status, 200);
  assert.deepEqual(db.calls, ['begin', 'lock', 'history', 'commit', 'release']);
  const [query, values] = db.writes.at(-1);
  assert.match(query, /UPDATE delivery_beneficiary SET approved = 'Y'/);
  assert.deepEqual(values, [2, 21, 10, 83]);
});

test('a walk-in pickup and a deliberate second pickup create approved rows directly', async () => {
  for (const count of [0, 1]) {
    const db = fakeDatabase({
      history: count ? [{ delivery_count: count }] : [], latest: count ? [{ id: 10, approved: 'Y' }] : []
    });
    assert.equal((await approveFoodPickup(db, { ...pickup, expectedCount: count })).status, 200);
    const [query, values] = db.writes.at(-1);
    assert.match(query, /INSERT INTO delivery_beneficiary/);
    assert.match(query, /'Y'/);
    assert.deepEqual(values, [2, 21, 42, 83]);
  }
});

test('another desk already recorded a pickup or the participant changed while confirming', async () => {
  for (const [args, status] of [[{ history: [{ delivery_count: 1 }] }, 409], [{ active: false }, 400]]) {
    const db = fakeDatabase(args);
    assert.equal((await approveFoodPickup(db, pickup)).status, status);
    assert.deepEqual(db.calls.slice(-2), ['rollback', 'release']);
    assert.deepEqual(db.writes, []);
  }
});

test('older QR/PIN clients can approve a first pickup but cannot duplicate it on retry', async () => {
  const legacy = { ...pickup, expectedCount: undefined };
  assert.equal((await approveFoodPickup(fakeDatabase(), legacy)).status, 200);
  const db = fakeDatabase({ history: [{ delivery_count: 1 }] });
  assert.equal((await approveFoodPickup(db, legacy)).status, 409);
  assert.deepEqual(db.writes, []);
  assert.equal((await approveFoodPickup(db, { ...legacy, phone: '5551234567' })).status, 200);
});

test('rolls back all changes if the pickup itself cannot be recorded', async () => {
  const db = fakeDatabase({ writeSucceeds: false });
  await assert.rejects(approveFoodPickup(db, pickup), /Could not record pickup/);
  assert.deepEqual(db.calls.slice(-2), ['rollback', 'release']);
});
