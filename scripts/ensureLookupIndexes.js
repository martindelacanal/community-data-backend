'use strict';

// Keep the most frequent equality predicates first. InnoDB appends the primary
// key, so a reverse scan also serves the most recent matching user first.
const indexes = [
  { table: 'user', name: 'idx_user_phone_role_status', columns: ['phone', 'role_id', 'enabled', 'deleted'] },
  { table: 'client_user', name: 'idx_client_user_by_user', columns: ['user_id'] },
  { table: 'calendar_event', name: 'idx_calendar_active_date', columns: ['enabled', 'date', 'time', 'location_id'] }
];

async function ensureLookupIndexes(connection, { apply = false, log = console.log } = {}) {
  if (apply) {
    // Abort on metadata contention instead of queuing application writes.
    await connection.query('SET SESSION lock_wait_timeout = 5');
  }
  for (const { table, name, columns } of indexes) {
    const [rows] = await connection.query(
      `SELECT INDEX_NAME AS name,
              GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX) AS cols
         FROM information_schema.statistics
        WHERE table_schema = DATABASE() AND table_name = ?
          AND is_visible = 'YES' AND index_type = 'BTREE'
        GROUP BY INDEX_NAME
       HAVING COUNT(SUB_PART) = 0 AND COUNT(COLUMN_NAME) = COUNT(*)`,
      [table]
    );
    const existing = rows.find(row => row.cols.split(',').slice(0, columns.length).join(',') === columns.join(','));
    if (existing) {
      log(`${table}: covered by ${existing.name}`);
      continue;
    }
    if (rows.some(row => row.name === name)) {
      throw new Error(`Different index already named ${name}`);
    }
    if (!apply) {
      log(`${table}: would add ${name} (${columns.join(', ')})`);
      continue;
    }
    // No silent fallback to a table copy or exclusive table lock.
    await connection.query('ALTER TABLE ?? ADD INDEX ?? (??), ALGORITHM=INPLACE, LOCK=NONE',
      [table, name, columns]);
    log(`${table}: added ${name}`);
  }
}

if (require.main === module) {
  require('dotenv').config();
  const pool = require('../api/connection/connection').promise();
  (async () => {
    const connection = await pool.getConnection();
    try {
      await ensureLookupIndexes(connection, { apply: process.argv.includes('--apply') });
    } finally {
      connection.release();
    }
  })().catch(error => {
    console.error('Lookup index migration failed:', error.code || error.message);
    process.exitCode = 1;
  }).finally(() => pool.end());
}

module.exports = { ensureLookupIndexes };
