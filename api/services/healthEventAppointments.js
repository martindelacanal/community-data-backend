'use strict';

const { medicalServiceRequiredSql, medicalServiceForBooking, medicalServiceCodes } = require('../utils/healthMedicalService');
const { toSqlDateString, nowInTimezone } = require('./healthEventPublicHome');

function validateSlotSchedule(body, event) {
  const integer = n => (typeof n === 'number' || (typeof n === 'string' && /^\d+$/.test(n))) &&
    Number.isSafeInteger(Number(n));
  const capacity = n => n == null || (integer(n) && Number(n) >= 0 && Number(n) <= 2147483647);
  const minutes = time => {
    if (typeof time !== 'string' || !/^([01]\d|2[0-3]):[0-5]\d(:00)?$/.test(time)) return NaN;
    const [hour, minute] = time.split(':').map(Number);
    return hour * 60 + minute;
  };
  if (!event || !body || (body.generate == null && body.update == null)) return null;
  const updates = body.update ?? [];
  if (!Array.isArray(updates) || !updates.every(row => integer(row?.id) && Number(row.id) > 0 && capacity(row.capacity))) {
    return null;
  }
  if (body.generate == null) return { updates };
  const { service_key, dates, from = '08:00', to = '16:00', interval_minutes = 60 } = body.generate;
  const first = toSqlDateString(event.start_date);
  const last = toSqlDateString(event.end_date);
  const validDate = date => typeof date === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(date) &&
    date >= first && date <= last && Number.isFinite(Date.parse(date)) && new Date(date).toISOString().slice(0, 10) === date;
  if (typeof service_key !== 'string' || !service_key.trim() || !Array.isArray(dates) || !dates.length ||
      !dates.every(validDate) || !capacity(body.generate.capacity) || !integer(interval_minutes) ||
      Number(interval_minutes) < 1 || !(minutes(to) - minutes(from) >= Number(interval_minutes))) return null;
  return { updates, generate: { ...body.generate, service_key: service_key.trim(), dates: [...new Set(dates)],
    from, to, interval_minutes: Number(interval_minutes) } };
}

async function fetchSlotsWithBooked(db, eventId, includeDisabled = false) {
  const [slots] = await db.query(
    `SELECT s.id, s.service_key, s.slot_date, TIME_FORMAT(s.start_time, '%H:%i') AS start_time,
            TIME_FORMAT(s.end_time, '%H:%i') AS end_time, s.capacity, s.enabled,
            ${medicalServiceRequiredSql} AS requires_medical_service,
            (SELECT COUNT(*) FROM health_event_appointment a
             WHERE a.slot_id = s.id AND a.status = 'booked') AS booked
     FROM health_event_slot s
     WHERE s.health_event_id = ? ${includeDisabled ? '' : 'AND s.enabled = "Y"'}
     ORDER BY s.slot_date ASC, s.start_time ASC`, [eventId]);
  return slots.map(s => ({
    ...s, slot_date: toSqlDateString(s.slot_date), requires_medical_service: Boolean(s.requires_medical_service)
  }));
}

function futureSlot(slot, event, now) {
  const day = toSqlDateString(slot.slot_date);
  return day >= toSqlDateString(event.start_date) && day <= toSqlDateString(event.end_date) &&
    day + ' ' + slot.start_time.slice(0, 5) > now.slice(0, 16);
}

async function fetchPublicSlots(db, eventId, event) {
  const slots = await fetchSlotsWithBooked(db, eventId);
  const now = nowInTimezone(event.timezone);
  return slots.filter(slot => futureSlot(slot, event, now));
}

async function fetchReplacementSlots(db, eventId, event, appointments) {
  if (!appointments.length) return [];
  const services = new Set(appointments.map(slot => slot.service_key));
  const slots = await fetchPublicSlots(db, eventId, event);
  return slots.filter(slot => services.has(slot.service_key));
}

async function bookAppointments(connection, registrationId, appointments, eventId, event, alreadyRegistered = false) {
  if (!appointments?.length) return;
  if (alreadyRegistered) {
    // A delayed form must not add a second booking, undo a cancellation or
    // bypass the desk once a visit has started. Survey-only submissions still work.
    const [[existing]] = await connection.query(
      'SELECT 1 FROM health_event_appointment WHERE registration_id = ? LIMIT 1 FOR UPDATE', [registrationId]);
    const [[visit]] = await connection.query(
      'SELECT 1 FROM health_event_scan WHERE registration_id = ? LIMIT 1 FOR UPDATE', [registrationId]);
    if (existing || visit) throw Object.assign(new Error('ALREADY_REGISTERED'), { code: 'ALREADY_REGISTERED' });
  }
  const selected = [];
  // Lock appointments in a consistent order even if two forms order their questions differently.
  for (const appointment of [...appointments].sort((a, b) => a?.slot_id - b?.slot_id)) {
    const slotId = Number(appointment?.slot_id);
    if (!Number.isSafeInteger(slotId) || slotId <= 0) {
      throw Object.assign(new Error('SLOT_NOT_FOUND'), { code: 'SLOT_NOT_FOUND' });
    }
    const [[slot]] = await connection.query(
      `SELECT s.id, s.capacity, DATE_FORMAT(s.slot_date, '%Y-%m-%d') AS slot_date, s.start_time, s.end_time,
              ${medicalServiceRequiredSql} AS requires_medical_service
       FROM health_event_slot s WHERE s.id = ? AND s.health_event_id = ? AND s.enabled = 'Y' LIMIT 1 FOR UPDATE`, [slotId, eventId]);
    if (!slot || !futureSlot(slot, event, nowInTimezone(event.timezone))) {
      throw Object.assign(new Error('SLOT_NOT_FOUND'), { code: 'SLOT_NOT_FOUND', slot_id: slotId });
    }
    if (selected.some(other => other.id === slot.id ||
      (other.slot_date === slot.slot_date && other.start_time < slot.end_time && slot.start_time < other.end_time))) {
      throw Object.assign(new Error('APPOINTMENT_CONFLICT'), { code: 'APPOINTMENT_CONFLICT', slot_id: slotId });
    }
    selected.push(slot);
    const medicalService = medicalServiceForBooking(slot, appointment.medical_service);
    await connection.query(
      `INSERT INTO health_event_appointment(registration_id, slot_id, medical_service) VALUES (?,?,?)
       ON DUPLICATE KEY UPDATE status = 'booked', medical_service = ?`, [registrationId, slotId, medicalService, medicalService]);
    if (slot.capacity != null) {
      const [countRows] = await connection.query(
        'SELECT COUNT(*) AS booked FROM health_event_appointment WHERE slot_id = ? AND status = "booked" FOR UPDATE', [slotId]);
      if (countRows[0].booked > slot.capacity) {
        const err = new Error('SLOT_FULL');
        err.code = 'SLOT_FULL';
        err.slot_id = slotId;
        throw err;
      }
    }
  }
}

async function readMedicalServiceCounts(db, eventId) {
  const [rows] = await db.query(
    `SELECT DATE_FORMAT(s.slot_date, '%Y-%m-%d') AS slot_date, a.medical_service, COUNT(a.slot_id) AS booked
     FROM health_event_slot s
     LEFT JOIN (health_event_appointment a INNER JOIN health_event_registration r
       ON r.id = a.registration_id AND r.status = 'registered')
       ON a.slot_id = s.id AND a.status = 'booked'
     WHERE s.health_event_id = ? AND (a.medical_service IS NOT NULL
       OR ((s.enabled = 'Y' OR a.slot_id IS NOT NULL) AND ${medicalServiceRequiredSql}))
     GROUP BY s.slot_date, a.medical_service ORDER BY s.slot_date, a.medical_service`, [eventId]);
  const byDate = new Map();
  for (const row of rows) {
    if (!byDate.has(row.slot_date)) byDate.set(row.slot_date, new Map(medicalServiceCodes.map(code => [code, 0])));
    if (row.booked > 0) byDate.get(row.slot_date).set(row.medical_service, Number(row.booked));
  }
  return Array.from(byDate).flatMap(([slot_date, counts]) =>
    Array.from(counts, ([medical_service, booked]) => ({ slot_date, medical_service, booked })));
}

module.exports = { bookAppointments, readMedicalServiceCounts, fetchSlotsWithBooked, fetchPublicSlots, fetchReplacementSlots, validateSlotSchedule };
