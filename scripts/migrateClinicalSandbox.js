'use strict';
const fs = require('node:fs');
const path = require('node:path');
const mysql = require('mysql2/promise');
const { databaseConfig } = require('./migrateHealthWristbands');
function runtimeDatabaseConfig() {
  require('dotenv').config();
  const {DB_HOST: host, DB_PORT: port, DB_USER: user, DB_PASSWORD: password, DB_DATABASE: database} = process.env;
  if (!host || !user || !database) throw new Error('Missing runtime database configuration');
  return {host, port:Number(port || 3306), user, password, database, connectTimeout:30000, multipleStatements:true};
}
async function migrate(target) {
  const connection = await mysql.createConnection(target === 'runtime' ? runtimeDatabaseConfig() : databaseConfig(target));
  try {
    await connection.query(fs.readFileSync(path.join(__dirname, '../migrations/2026-10-02_clinical_sandbox.sql'), 'utf8'));
    const [contextColumn] = await connection.query("SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='clinical_sandbox_record' AND COLUMN_NAME='finalization_context'");
    if (!contextColumn.length) await connection.query('ALTER TABLE clinical_sandbox_record ADD COLUMN finalization_context JSON NULL AFTER finalize_key');
    for (const [table, definitions] of [
      ['clinical_sandbox_patient', { deleted_at: 'DATETIME(3) NULL', deleted_by: 'INT NULL' }],
      ['clinical_sandbox_audit', { patient_id: 'INT NULL' }]
    ]) {
      const [columns] = await connection.query('SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?', [table]);
      const existing = new Set(columns.map(column => column.COLUMN_NAME));
      const additions = Object.entries(definitions).filter(([name]) => !existing.has(name)).map(([name, type]) => `ADD COLUMN ${name} ${type}`);
      if (additions.length) await connection.query(`ALTER TABLE ${table} ${additions.join(', ')}`);
    }
    const [tables] = await connection.query("SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME LIKE 'clinical_sandbox_%'");
    const required = ['event', 'patient', 'grant', 'record', 'attachment', 'revision', 'feedback', 'audit', 'vision_operations'];
    const existingTables = new Set(tables.map(table => table.TABLE_NAME));
    if (!required.every(name => existingTables.has(`clinical_sandbox_${name}`))) throw new Error('CLINICAL_SCHEMA_INCOMPLETE');
    console.log(`Clinical synthetic sandbox schema verified (${target}): ${required.length} private tables.`);
  } finally { await connection.end(); }
}
if (require.main === module) migrate(process.argv.find(x => x.startsWith('--target='))?.slice(9)).catch(e => {
  console.error('Clinical migration failed:', e.code || 'MIGRATION_ERROR'); process.exitCode = 1;
});
module.exports = { migrate };
