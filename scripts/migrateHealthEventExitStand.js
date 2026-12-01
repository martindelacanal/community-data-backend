'use strict';

const { readFileSync } = require('node:fs');
const path = require('node:path');
const { hasEventEnded } = require('../api/services/healthEventPublicHome');

// The stand list belongs to the organizers after rollout. Record the initial setup in
// the same transaction so a later deployment cannot bring back a desk they removed.
const configurationMigration = '2026-12-01-san-jacinto-exit-stand';
const EXIT_STAND = { name_en: 'Exit Check-out', name_es: 'Salida / Check-out', icon: 'logout' };

/** Called inside the migration's transaction. Adds the exit desk only when the event has none. */
async function ensureExitStand(connection, slug) {
  const [[event]] = await connection.query('SELECT id, enabled, end_date, timezone FROM health_event WHERE slug = ? FOR UPDATE', [slug]);
  if (!event || event.enabled !== 'Y' || hasEventEnded(event)) return { skipped: 'event unavailable' };
  const [stands] = await connection.query('SELECT id, is_exit, sort_order FROM health_event_stand WHERE health_event_id = ? FOR UPDATE', [event.id]);
  const existing = stands.find(stand => stand.is_exit === 'Y');
  if (existing) return { status: 'exit stand already present', stand_id: existing.id };
  const [insert] = await connection.query(
    `INSERT INTO health_event_stand(health_event_id, name_en, name_es, icon, is_entry, is_exit, has_checkout, sort_order, enabled)
     VALUES (?, ?, ?, ?, 'N', 'Y', 'N', ?, 'Y')`,
    [event.id, EXIT_STAND.name_en, EXIT_STAND.name_es, EXIT_STAND.icon, Math.max(0, ...stands.map(stand => Number(stand.sort_order) || 0)) + 1]);
  return { status: 'exit stand added', stand_id: insert.insertId };
}

async function migrateExitStand(connection) {
  const sql = readFileSync(path.join(__dirname, '../migrations/2026-12-01_health_event_exit_stand.sql'), 'utf8');
  await connection.query(sql);
  await connection.query(`CREATE TABLE IF NOT EXISTS health_event_configuration_migration (
    name VARCHAR(100) NOT NULL PRIMARY KEY,
    applied_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
  ) ENGINE=InnoDB`);
  await connection.beginTransaction();
  try {
    const [entry] = await connection.query(
      'INSERT IGNORE INTO health_event_configuration_migration (name) VALUES (?)', [configurationMigration]);
    const result = entry.affectedRows
      ? await ensureExitStand(connection, 'san-jacinto')
      : { status: 'already applied' };
    if (result.skipped) {
      await connection.rollback();
    } else {
      await connection.commit();
    }
    return result;
  } catch (error) {
    await connection.rollback();
    throw error;
  }
}

async function main() {
  require('dotenv').config();
  if (!process.env.DB_DATABASE || !process.env.DB_HOST || !process.env.DB_USER) {
    throw new Error('Missing database configuration for the running backend.');
  }
  const pool = require('../api/connection/connection').promise();
  try {
    const connection = await pool.getConnection();
    try {
      const result = await migrateExitStand(connection);
      console.log('Exit stand migration:', JSON.stringify(result));
    } finally {
      connection.release();
    }
  } finally {
    await pool.end();
  }
}

if (require.main === module) main().catch(error => {
  console.error('Exit stand migration failed:', error.code || error.message);
  process.exitCode = 1;
});

module.exports = { migrateExitStand, ensureExitStand };
