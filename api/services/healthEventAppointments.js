'use strict';

const { medicalServiceRequiredSql, medicalServiceForBooking, medicalServiceCodes } = require('../utils/healthMedicalService');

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

module.exports = { bookAppointments, readMedicalServiceCounts };
