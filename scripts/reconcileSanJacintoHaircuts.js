'use strict';

// Run on the backend host with its existing .env. Apply the schema first
// (--schema), then pipe the reviewed two-day roster to --dry-run and --apply.
// Each day is an array of [paper line, registration ID, expected user ID].
// Keep the roster on private stdin. No patient data belongs in this file.
const fs = require('node:fs');
const path = require('node:path');
const { standActivitySql } = require('../api/services/healthEventStandActivity');

const RUN = 'san-jacinto-20261228-haircuts';
const ZONE = 'America/Los_Angeles';
const DAYS = ['2026-12-05', '2026-12-06'];
const TOTALS = [75, 35];
const SCANNED = [0, 24];
const REVIEWED = [37, 10];
const SETUP = '2026-12-04';

function check(condition, message) {
  if (!condition) throw new Error(message);
}

function plan(roster, scans, registrations) {
  check(Array.isArray(roster) && roster.length === 2, 'Expected two days');
  const setup = scans.filter(s => s.day === SETUP);
  check(scans.length === 25 && setup.length === 1 && setup[0].local_time === '20:00:03' &&
    scans.every(s => s.scan_type === 'checkin' && s.service_id == null && s.paired_scan_id == null),
    'Unexpected scan baseline');
  const changes = [{ day: SETUP, exclude: setup[0].id, registration: null, line: null }];
  const byId = new Map(registrations.map(r => [r.id, r]));
  for (const [index, day] of DAYS.entries()) {
    const existing = scans.filter(s => s.day === day);
    const users = new Set(existing.map(s => s.scanned_user_id));
    check(existing.length === SCANNED[index] && users.size === existing.length, 'Unexpected daily baseline');
    check(Array.isArray(roster[index]) && roster[index].length > 0, 'Missing reviewed matches');
    const lines = new Map();
    for (const match of roster[index]) {
      check(Array.isArray(match) && match.length === 3 && match.every(n => Number.isSafeInteger(n) && n > 0),
        'Invalid roster entry');
      const [line, registration, user] = match;
      check(line <= TOTALS[index] && !lines.has(line), 'Invalid or duplicate paper line');
      check(!users.has(user), 'User already has a check-in on this day');
      const r = byId.get(registration);
      check(r && r.user_id === user && r.registration_role === 'beneficiary' && r.status === 'registered' &&
        r.deleted === 'N' && r.enabled === 'Y', 'Registration no longer matches review');
      check(r.attended?.split(',').includes(day) || (r.requested && r.scheduled?.split(',').includes(day)),
        'No corroborating date for reviewed registration');
      users.add(user);
      lines.set(line, registration);
    }
    check(users.size <= TOTALS[index], 'Daily total exceeded');
    // Saturday has no digital scans. On Sunday the tally includes the scans,
    // so only the outstanding balance is added, without guessing its line.
    if (!existing.length) {
      for (let line = 1; line <= TOTALS[index]; line++) {
        changes.push({ day, exclude: null, registration: lines.get(line) ?? null, line });
      }
    } else {
      for (const [line, registration] of lines) changes.push({ day, exclude: null, registration, line });
      for (let n = users.size; n < TOTALS[index]; n++) {
        changes.push({ day, exclude: null, registration: null, line: null });
      }
    }
  }
  return changes;
}

async function reconcile(db, roster, mode) {
  const query = async (sql, params = []) => (await db.query(sql, params))[0];
  await query("SET time_zone = '+00:00'");
  const [event] = await query(`SELECT id, start_date, end_date, timezone FROM health_event WHERE slug = 'san-jacinto'`);
  check(event?.id === 3 && event.start_date === DAYS[0] && event.end_date === DAYS[1] &&
    event.timezone === ZONE, 'Unexpected event');
  if (mode === '--schema') {
    await query(fs.readFileSync(path.join(__dirname, '../migrations/2026-12-28_health_event_stand_adjustment.sql'), 'utf8'));
    return { schema: 'ready' };
  }
  check(mode === '--dry-run' || mode === '--apply', 'Invalid mode');
  check(Array.isArray(roster) && roster.length === DAYS.length &&
    roster.every((day, i) => Array.isArray(day) && day.length === REVIEWED[i] &&
      day.every(row => Array.isArray(row) && row.length === 3 && row.every(Number.isSafeInteger))),
    'Expected the complete reviewed roster');
  await db.beginTransaction();
  try {
    const stands = await query(`SELECT id, has_checkout, is_entry, is_exit FROM health_event_stand
      WHERE health_event_id = ? AND name_en = 'Haircuts' FOR UPDATE`, [event.id]);
    check(stands.length === 1 && stands[0].id === 16 && stands[0].has_checkout === 'N' &&
      stands[0].is_entry === 'N' && stands[0].is_exit === 'N', 'Unexpected stand');
    const stand = stands[0].id;
    const scans = await query(`SELECT id, scan_type, scanned_user_id, service_id, paired_scan_id,
        DATE(CONVERT_TZ(scanned_at,'+00:00',?)) day,
        TIME_FORMAT(CONVERT_TZ(scanned_at,'+00:00',?), '%H:%i:%s') local_time
      FROM health_event_scan WHERE health_event_id = ? AND stand_id = ? FOR UPDATE`, [ZONE, ZONE, event.id, stand]);
    const registrations = await query(`SELECT r.id, r.user_id, r.registration_role, r.status, u.enabled, u.deleted,
        (SELECT GROUP_CONCAT(DISTINCT DATE(CONVERT_TZ(s.scanned_at,'+00:00',?)))
           FROM health_event_scan s WHERE s.registration_id = r.id) attended,
        (SELECT GROUP_CONCAT(d.event_date) FROM health_event_registration_date d WHERE d.registration_id = r.id) scheduled,
        EXISTS(SELECT 1 FROM health_event_answer a JOIN health_event_answer_option o ON o.answer_id = a.id
          WHERE a.registration_id = r.id AND o.option_id IN (393,413)) requested
      FROM health_event_registration r JOIN user u ON u.id = r.user_id
      WHERE r.health_event_id = ? AND r.id IN (?) FOR UPDATE`,
      [ZONE, event.id, roster.flat().map(row => row[1])]);
    const changes = plan(roster, scans, registrations);
    const previous = await query(`SELECT id FROM health_event_stand_adjustment WHERE stand_id = ? FOR UPDATE`, [stand]);
    const history = await query(`SELECT id FROM health_event_reconciliation_audit WHERE run_key = ? FOR UPDATE`, [RUN]);
    check(!previous.length && !history.length, 'Stand already reconciled or prior audit found');
    await query(`INSERT INTO health_event_stand_adjustment
      (stand_id, event_date, registration_id, paper_line, excluded_scan_id, run_key) VALUES ?`,
      [changes.map(c => [stand, c.day, c.registration, c.line, c.exclude, RUN])]);
    const audit = await query(`INSERT INTO health_event_reconciliation_audit
      (run_key, action_key, action_type, target_table, target_id, after_json, note)
      SELECT run_key, CONCAT(run_key, '-', id), 'insert-manual', 'health_event_stand_adjustment', id,
        JSON_OBJECT('stand_id', stand_id, 'date', event_date, 'registration_id', registration_id,
          'paper_line', paper_line, 'excluded_scan_id', excluded_scan_id),
        CASE WHEN excluded_scan_id IS NOT NULL THEN 'Pre-event setup scan excluded from reports. Original retained.'
             WHEN registration_id IS NULL THEN 'Paper tally only. No participant assigned.'
             ELSE 'Reviewed paper roster match. Time and operator unknown.' END
      FROM health_event_stand_adjustment WHERE run_key = ?`, [RUN]);
    check(audit.affectedRows === changes.length, 'Incomplete audit');
    const totals = await query(`SELECT COALESCE(s.paper_day, DATE(CONVERT_TZ(s.scanned_at,'+00:00',?))) day,
        COUNT(*) visits, COUNT(s.id) scans, COUNT(s.scanned_user_id) linked,
        COUNT(DISTINCT s.scanned_user_id) people
      FROM ${standActivitySql} s WHERE s.health_event_id = ? AND s.stand_id = ?
      GROUP BY day ORDER BY day`, [ZONE, event.id, stand]);
    check(totals.length === 2 && totals.every((row, i) => row.day === DAYS[i] &&
      row.visits === TOTALS[i] && row.scans === SCANNED[i] && row.linked === row.people &&
      row.linked === SCANNED[i] + roster[i].length), 'Report verification failed');
    if (mode === '--apply') await db.commit();
    else await db.rollback();
    return { mode, totals, adjustments: changes.length, audited: audit.affectedRows };
  } catch (error) {
    await db.rollback();
    throw error;
  }
}

async function main() {
  const args = process.argv.slice(2);
  check(args.length === 1 && ['--schema', '--dry-run', '--apply'].includes(args[0]),
    'Specify --schema, --dry-run or --apply');
  require('dotenv').config();
  const env = process.env;
  check(/^database-1\.[\w-]+\.us-west-1\.rds\.amazonaws\.com$/.test(env.DB_HOST), 'Unexpected production host');
  const roster = args[0] === '--schema' ? null : JSON.parse(fs.readFileSync(0, 'utf8').trim());
  const db = await require('./mysql').createConnection({
    host: env.DB_HOST, port: Number(env.DB_PORT), database: env.DB_DATABASE,
    user: env.DB_USER, password: env.DB_PASSWORD, dateStrings: true
  });
  try {
    console.log(JSON.stringify(await reconcile(db, roster, args[0])));
  } finally {
    await db.end();
  }
}

if (require.main === module) main().catch(error => {
  console.error('Reconciliation failed:', error.code || (error instanceof SyntaxError ? 'Invalid JSON' : error.message));
  process.exitCode = 1;
});

module.exports = { plan, reconcile };
