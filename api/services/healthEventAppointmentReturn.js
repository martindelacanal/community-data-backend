'use strict';

const { nowInTimezone, toSqlDateString } = require('./healthEventPublicHome');
const { medicalServiceForBooking } = require('../utils/healthMedicalService');
const { fetchSlotsWithBooked } = require('./healthEventAppointments');

function normalized(value) {
  return String(value || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '').trim().toLowerCase().replace(/[_-]+/g, ' ');
}

// There is no foreign key from an appointment's service_key to a stand. Use exact
// stand/service labels, including the parts of bilingual or compound stand names.
function labelsOf(...values) {
  return new Set(values.flatMap(value => [value, ...String(value || '').split('/')]).map(normalized).filter(Boolean));
}

async function fetchReturnVisits(db, eventId, registrationId, timezone, lock = false) {
  const [rows] = await db.query(
    `SELECT s.id, s.paired_scan_id, s.scan_type, UNIX_TIMESTAMP(s.scanned_at) AS scanned_seconds,
            st.name_en AS stand_en, st.name_es AS stand_es, ss.name_en AS service_en, ss.name_es AS service_es,
            o.name_en AS status_en, o.name_es AS status_es
     FROM health_event_scan s JOIN health_event_stand st ON st.id = s.stand_id AND st.health_event_id = s.health_event_id
     LEFT JOIN health_event_stand_service ss ON ss.id = s.service_id AND ss.stand_id = st.id
     LEFT JOIN health_event_scan_answer sa ON sa.scan_id = s.id AND s.scan_type = 'checkout'
     LEFT JOIN health_event_question q ON q.id = sa.question_id AND (q.name_en = 'Service status' OR q.name_es = 'Estado del servicio')
     LEFT JOIN health_event_scan_answer_option ao ON ao.scan_answer_id = sa.id AND q.id IS NOT NULL
     LEFT JOIN health_event_question_option o ON o.id = ao.option_id AND o.question_id = q.id
     WHERE s.health_event_id = ? AND s.registration_id = ? AND st.is_entry = 'N' AND st.is_exit = 'N'
     ORDER BY s.id${lock ? ' FOR UPDATE' : ''}`, [eventId, registrationId]);
  const visits = new Map();
  const calendar = new Intl.DateTimeFormat('en-CA', {
    timeZone: timezone || 'America/Los_Angeles', year: 'numeric', month: '2-digit', day: '2-digit'
  });
  for (const row of rows) {
    const id = row.paired_scan_id || row.id;
    if (!visits.has(id)) visits.set(id, { labels: labelsOf(row.stand_en, row.stand_es, row.service_en, row.service_es), outcomes: new Set() });
    const visit = visits.get(id);
    const day = calendar.format(new Date(Number(row.scanned_seconds) * 1000));
    if (!visit.day || day > visit.day) visit.day = day;
    // A survey option has two translations but represents a single answer.
    const labels = [row.status_en, row.status_es].map(normalized).filter(Boolean);
    const outcome = labels.find(label => concluded.has(label)) || labels.find(label => leftBeforeService.has(label)) || labels[0];
    if (outcome) visit.outcomes.add(outcome);
  }
  return [...visits.values()];
}

const concluded = new Set(['completed', 'completado', 'referred', 'referido/a', 'declined treatment',
  'rechazo el tratamiento', 'no treatment needed', 'no necesitaba tratamiento']);
const leftBeforeService = new Set(['left before service', 'se retiro antes de ser atendido/a']);

function pendingBooking(appointment, event, today, checkedIn) {
  const day = toSqlDateString(appointment.slot_date);
  return appointment.status === 'booked' && day >= toSqlDateString(event.start_date) &&
    (day < today || (checkedIn && day === today)) &&
    today <= toSqlDateString(event.end_date);
}

function returnEligibility(appointment, event, today, visits, checkedIn = false) {
  if (!pendingBooking(appointment, event, today, checkedIn)) return 'ineligible';
  const service = normalized(appointment.service_key);
  const origin = toSqlDateString(appointment.slot_date);
  let eligibility = 'eligible';
  for (const visit of visits) {
    if (!visit.labels.has(service) || visit.day < origin || visit.day > today) continue;
    const outcomes = [...visit.outcomes];
    if (outcomes.some(label => concluded.has(label))) return 'ineligible';
    if (outcomes.length && outcomes.every(label => leftBeforeService.has(label))) continue;
    // A same-day open or unclear visit may still be under way. Only yesterday's
    // unclear record can be resolved by the operator checking with the care team.
    if (visit.day === today) return 'ineligible';
    eligibility = 'confirm';
  }
  return eligibility;
}

// Shared by the admin list and the locked write. The write also rechecks
// capacity under the slot lock, so a choice becoming full cannot overbook it.
function targetProblem(action, previous, target, otherBookings, event, now, lastCheckin) {
  const returning = action === 'reschedule_return';
  // A participant already at the desk may move to an ongoing session today.
  // Keep advance bookings and next-day returns limited to future start times.
  const atDeskToday = returning && toSqlDateString(previous.slot_date) === now.slice(0, 10) &&
    lastCheckin && nowInTimezone(event.timezone, new Date(lastCheckin)).slice(0, 10) === now.slice(0, 10);
  if (!target || (!returning && target.enabled !== 'Y') ||
      target.slot_date < toSqlDateString(event.start_date) || target.slot_date > toSqlDateString(event.end_date) ||
      (returning && target.slot_date !== now.slice(0, 10)) ||
      target.slot_date + ' ' + (atDeskToday ? target.end_time : target.start_time) <= now) return 'SLOT_NOT_FOUND';
  if (target.service_key !== previous.service_key) return 'SERVICE_MISMATCH';
  if (action !== 'rebook' && target.id === previous.slot_id) return 'APPOINTMENT_CHANGED';
  try {
    medicalServiceForBooking(target, previous.medical_service);
  } catch (error) {
    if (['INVALID_MEDICAL_SERVICE', 'MEDICAL_SERVICE_REQUIRED'].includes(error.code)) return 'SERVICE_MISMATCH';
    throw error;
  }
  const clock = time => time.length === 5 ? time + ':00' : time;
  if (otherBookings.some(a => a.slot_id === target.id || (toSqlDateString(a.slot_date) === target.slot_date &&
    ((returning && a.service_key === target.service_key && (a.medical_service ?? null) === (previous.medical_service ?? null)) ||
      (clock(a.start_time) < clock(target.end_time) && clock(a.end_time) > clock(target.start_time)))))) return 'APPOINTMENT_CONFLICT';
  if (target.capacity != null && target.booked >= target.capacity) return 'SLOT_FULL';
  return null;
}

async function adminReturnOptions(db, registration, appointments, lastCheckin) {
  const checkedIn = Boolean(lastCheckin);
  const now = nowInTimezone(registration.timezone);
  const today = now.slice(0, 10);
  const pending = appointments.filter(a => pendingBooking(a, registration, today, checkedIn));
  const byAppointment = new Map();
  const slots = new Map();
  if (pending.length) {
    const [visits, candidates] = await Promise.all([
      fetchReturnVisits(db, registration.health_event_id, registration.id, registration.timezone),
      fetchSlotsWithBooked(db, registration.health_event_id, true)
    ]);
    for (const appointment of pending) {
      const eligibility = returnEligibility(appointment, registration, today, visits, checkedIn);
      if (eligibility === 'ineligible') continue;
      const others = appointments.filter(a => a.id !== appointment.id && a.status === 'booked');
      const choices = candidates.filter(s => !targetProblem('reschedule_return', appointment, s, others, registration, now, lastCheckin) &&
        !appointments.some(a => a.slot_id === s.id && a.status !== 'cancelled'));
      for (const slot of choices) slots.set(slot.id, slot);
      byAppointment.set(appointment.id, { can_reschedule_return: true, return_requires_confirmation: eligibility === 'confirm',
        return_same_day: toSqlDateString(appointment.slot_date) === today,
        return_slot_ids: choices.map(s => s.id) });
    }
  }
  return { byAppointment, slots };
}

module.exports = { fetchReturnVisits, returnEligibility, targetProblem, adminReturnOptions };
