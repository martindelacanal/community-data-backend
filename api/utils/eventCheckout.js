'use strict';

function visibleQuestions(questions, answers) {
  const byId = new Map(questions.map(q => [q.id, q]));
  const visible = (q, seen = new Set()) => {
    if (!q.depends_on_question_id) return true;
    if (seen.has(q.id)) return false;
    seen.add(q.id);
    const parent = byId.get(q.depends_on_question_id);
    if (!parent || !visible(parent, seen)) return false;
    const value = answers.get(parent.id)?.answer;
    return (Array.isArray(value) ? value : [value]).map(Number).includes(Number(q.depends_on_option_id));
  };
  return questions.filter(q => visible(q));
}
function validAnswer(q, item) {
  if (!item) return false;
  const a = item.answer;
  if (a == null || (typeof a === 'string' && !a.trim())) return false;
  switch (q.question_type) {
    case 'text': return typeof a === 'string' && a.trim().length <= 5000;
    case 'number': return (typeof a === 'number' || typeof a === 'string') && Number.isFinite(Number(a));
    case 'date': { const d = new Date(`${a}T12:00:00Z`); return /^\d{4}-\d{2}-\d{2}$/.test(a) && Number.isFinite(d.getTime()) && d.toISOString().slice(0, 10) === a; }
    case 'consent': return a === true || a === 1 || a === '1' || a === 'Y';
    case 'single':
    case 'multiple': {
      const values = q.question_type === 'multiple' ? a : [a];
      if (!Array.isArray(values) || !values.length) return false;
      return values.every(v => {
        const option = q.options.find(o => Number.isInteger(Number(v)) && o.id === Number(v));
        return option && (option.is_other !== 'Y' || !!String(item.other_text || '').trim());
      });
    }
    default: return false;
  }
}
function checkoutValidation(questions, items) {
  const answers = new Map(items.map(a => [Number(a.question_id), a]));
  const visible = visibleQuestions(questions, answers).filter(q => !['appointment', 'notice'].includes(q.question_type));
  const missing = visible.filter(q => q.required === 'Y' && !validAnswer(q, answers.get(q.id))).map(q => q.id);
  const invalid = visible.filter(q => answers.has(q.id) && !validAnswer(q, answers.get(q.id))).map(q => q.id);
  return { missing, invalid, answers: visible.filter(q => validAnswer(q, answers.get(q.id))).map(q => answers.get(q.id)) };
}
async function readRegistrationAnswers(connection, registrationId) {
  const [rows] = await connection.query(`SELECT a.*, DATE_FORMAT(a.answer_date, '%Y-%m-%d') answer_date_iso, GROUP_CONCAT(o.option_id) option_ids
    FROM health_event_answer a LEFT JOIN health_event_answer_option o ON o.answer_id = a.id
    WHERE a.registration_id = ? GROUP BY a.id`, [registrationId]);
  return rows.map(a => ({ question_id: a.question_id, answer: a.option_ids ? a.option_ids.split(',').map(Number)
    : a.answer_number != null ? a.answer_number : a.answer_date_iso || a.answer_text, other_text: a.other_text }));
}
async function findEventEntry(connection, eventId, userId, timezone) {
  const [rows] = await connection.query(`SELECT s.id, (SELECT c.id FROM health_event_scan c WHERE c.paired_scan_id=s.id LIMIT 1) checkout_id
    FROM health_event_scan s INNER JOIN health_event_stand st ON st.id=s.stand_id
    WHERE s.health_event_id=? AND s.scanned_user_id=? AND s.scan_type='checkin' AND st.is_entry='Y'
      AND DATE(CONVERT_TZ(s.scanned_at, @@session.time_zone, ?)) = DATE(CONVERT_TZ(NOW(), @@session.time_zone, ?))
    ORDER BY s.scanned_at DESC, s.id DESC LIMIT 1 FOR UPDATE`, [eventId, userId, timezone, timezone]);
  return rows[0] || null;
}
/** Same calendar day in the event timezone; the stored value is used if the server has no timezone tables. */
function sameEventDay(column) {
  return `DATE(COALESCE(CONVERT_TZ(${column}, @@session.time_zone, ?), ${column})) = DATE(COALESCE(CONVERT_TZ(NOW(), @@session.time_zone, ?), NOW()))`;
}
/** Whether the event saw this participant today, and whether their event exit is already recorded. */
async function findTodayPresence(connection, eventId, userId, timezone) {
  const [[row]] = await connection.query(`SELECT
      (SELECT COUNT(*) FROM health_event_scan s WHERE s.health_event_id=? AND s.scanned_user_id=? AND ${sameEventDay('s.scanned_at')}) scans,
      (SELECT COUNT(*) FROM health_event_scan c INNER JOIN health_event_scan e ON e.id=c.paired_scan_id
         INNER JOIN health_event_stand st ON st.id=e.stand_id
       WHERE c.health_event_id=? AND c.scanned_user_id=? AND c.scan_type='checkout' AND st.is_entry='Y' AND ${sameEventDay('c.scanned_at')}) exits`,
    [eventId, userId, timezone, timezone, eventId, userId, timezone, timezone]);
  return { attended: Number(row.scans) > 0, checkedOut: Number(row.exits) > 0 };
}
/**
 * An exit desk is away from the entrance, so a participant whose arrival scan was missed cannot be
 * sent back. Their entry is recorded at the first moment the event saw them today (earliest scan at
 * any stand, or wristband hand-out), never later than now. Returns null if the event has no entry stand.
 */
async function recordInferredEntry(connection, { eventId, registrationId, userId, operatorId, timezone }) {
  const [[entryStand]] = await connection.query(`SELECT id FROM health_event_stand WHERE health_event_id=? AND is_entry='Y'
    ORDER BY (enabled='Y') DESC, sort_order, id LIMIT 1`, [eventId]);
  if (!entryStand) return null;
  const [[seen]] = await connection.query(`SELECT DATE_FORMAT(LEAST(NOW(3),
      COALESCE((SELECT MIN(s.scanned_at) FROM health_event_scan s WHERE s.health_event_id=? AND s.scanned_user_id=? AND ${sameEventDay('s.scanned_at')}), NOW(3)),
      COALESCE((SELECT MIN(w.assigned_at) FROM health_event_wristband w WHERE w.health_event_id=? AND w.registration_id=? AND ${sameEventDay('w.assigned_at')}), NOW(3))
    ), '%Y-%m-%d %H:%i:%s.%f') first_seen`, [eventId, userId, timezone, timezone, eventId, registrationId, timezone, timezone]);
  const [insert] = await connection.query(`INSERT INTO health_event_scan(health_event_id, stand_id, registration_id, scanned_user_id, volunteer_user_id, scan_type, scanned_at)
    VALUES (?,?,?,?,?,'checkin',?)`, [eventId, entryStand.id, registrationId, userId, operatorId, seen.first_seen]);
  return { id: insert.insertId, checkout_id: null };
}
module.exports = { visibleQuestions, validAnswer, checkoutValidation, readRegistrationAnswers, findEventEntry, findTodayPresence, recordInferredEntry };
