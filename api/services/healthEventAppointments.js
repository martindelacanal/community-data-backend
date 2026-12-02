'use strict';

const { medicalServiceRequiredSql, medicalServiceForBooking, medicalServiceCodes } = require('../utils/healthMedicalService');
const { toSqlDateString, nowInTimezone } = require('./healthEventPublicHome');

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

async function fetchReplacementSlots(db, eventId, event, appointments) {
  if (!appointments.length) return [];
  const services = new Set(appointments.map(slot => slot.service_key));
  const now = nowInTimezone(event.timezone);
  const slots = await fetchSlotsWithBooked(db, eventId);
  return slots.filter(slot => services.has(slot.service_key) && slot.slot_date >= toSqlDateString(event.start_date)
    && slot.slot_date <= toSqlDateString(event.end_date) && slot.slot_date + ' ' + slot.start_time + ':00' > now);
}

async function bookAppointments(connection, registrationId, appointments, eventId) {
  for (const appointment of appointments || []) {
    const slotId = Number.parseInt(appointment.slot_id, 10);
    if (!Number.isInteger(slotId)) continue;
    const [slotRows] = await connection.query(
      `SELECT s.id, s.capacity, ${medicalServiceRequiredSql} AS requires_medical_service
       FROM health_event_slot s WHERE s.id = ? AND s.health_event_id = ? AND s.enabled = 'Y' LIMIT 1 FOR UPDATE`, [slotId, eventId]);
    if (!slotRows.length) {
      const err = new Error('SLOT_NOT_FOUND');
      err.code = 'SLOT_NOT_FOUND';
      err.slot_id = slotId;
      throw err;
    }
    const medicalService = medicalServiceForBooking(slotRows[0], appointment.medical_service);
    await connection.query(
      `INSERT INTO health_event_appointment(registration_id, slot_id, medical_service) VALUES (?,?,?)
       ON DUPLICATE KEY UPDATE status = 'booked', medical_service = ?`, [registrationId, slotId, medicalService, medicalService]);
    if (slotRows[0].capacity != null) {
      const [countRows] = await connection.query(
        'SELECT COUNT(*) AS booked FROM health_event_appointment WHERE slot_id = ? AND status = "booked" FOR UPDATE', [slotId]);
      if (countRows[0].booked > slotRows[0].capacity) {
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

module.exports = { bookAppointments, readMedicalServiceCounts, fetchSlotsWithBooked, fetchReplacementSlots };
