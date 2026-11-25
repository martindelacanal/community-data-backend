'use strict';

const { readFileSync } = require('node:fs');
const path = require('node:path');
const { ensureMedicalAppointments } = require('./ensureHealthEventMedicalAppointments');

// The form belongs to the organizers after rollout. Record its initial setup in
// the same transaction so a later deployment cannot undo edits they make.
const configurationMigration = '2026-11-25-san-jacinto-medical-appointments';

async function migrateMedicalService(connection) {
  const sql = readFileSync(path.join(__dirname, '../migrations/2026-11-25_health_event_medical_service.sql'), 'utf8');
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
      ? await ensureMedicalAppointments(connection, 'san-jacinto', 'Primary Care')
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
      const result = await migrateMedicalService(connection);
      console.log('Medical appointment migration:', JSON.stringify(result));
    } finally {
      connection.release();
    }
  } finally {
    await pool.end();
  }
}

if (require.main === module) main().catch(error => {
  console.error('Medical appointment migration failed:', error.code || error.message);
  process.exitCode = 1;
});

module.exports = { migrateMedicalService };
