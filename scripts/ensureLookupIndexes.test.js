'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { ensureLookupIndexes } = require('./ensureLookupIndexes');

function database(existing = {}) {
  const changes = [];
  const query = async (sql, args) => {
    if (sql.includes('information_schema')) return [existing[args[0]] || []];
    changes.push({ sql, args });
    if (sql.startsWith('ALTER')) {
      const [table, name, columns] = args;
      existing[table] = [{ name, cols: columns.join(',') }];
    }
  };
  return { query, changes };
}

test('lookup index migration is read-only by default, online and repeatable', async () => {
  const db = database({ client_user: [{ name: 'other', cols: 'user_id,client_id' }] });
  const log = () => {};
  await ensureLookupIndexes(db, { log });
  assert.deepEqual(db.changes, []);
  await ensureLookupIndexes(db, { log, apply: true });
  await ensureLookupIndexes(db, { log, apply: true });
  assert.match(db.changes[0].sql, /lock_wait_timeout = 5/);
  const changes = db.changes.filter(q => q.sql.startsWith('ALTER'));
  assert.deepEqual(changes.map(q => q.args[0]), ['user', 'calendar_event']);
  changes.forEach(q => assert.match(q.sql, /ALGORITHM=INPLACE, LOCK=NONE/));
});

test('a conflicting definition stops the migration without deleting or replacing anything', async () => {
  const db = database({ user: [{ name: 'idx_user_phone_role_status', cols: 'role_id,phone' }] });
  await assert.rejects(ensureLookupIndexes(db, { apply: true }), /Different index/);
  assert.equal(db.changes.length, 1);
});
