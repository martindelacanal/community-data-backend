'use strict';

const { hasEventEnded, nowInTimezone } = require('./healthEventPublicHome');
const { lockActiveClinicManager } = require('./healthEventReservation');
const { medicalServiceRequiredSql } = require('../utils/healthMedicalService');
const { fetchReturnVisits, returnEligibility, targetProblem } = require('./healthEventAppointmentReturn');

class AppointmentChangeError extends Error {
  constructor(code, status = 409) {
    super(code);
    this.code = code;
    this.status = status;
  }
}

const validId = value => Number.isSafeInteger(value) && value > 0;

async function syncDateAnswers(db, registrationId, eventId, oldDay, targetDay, service, removeOldDay) {
  const [options] = await db.query(
    `SELECT f.id AS form_id, q.id AS question_id, q.maps_to, q.question_type,
            JSON_UNQUOTE(JSON_EXTRACT(q.config_json, '$.event_date')) AS question_date,
            o.id AS option_id, DATE_FORMAT(o.event_date, '%Y-%m-%d') AS option_date,
            COALESCE(NULLIF(o.service_key,''),o.name_en) AS service,
            (f.enabled = 'Y' AND q.enabled = 'Y' AND o.enabled = 'Y') AS selectable,
            a.id AS answer_id, (ao.answer_id IS NOT NULL) AS selected
       FROM health_event_form f JOIN health_event_question q ON q.form_id = f.id
       JOIN health_event_question_option o ON o.question_id = q.id
       LEFT JOIN health_event_answer a ON a.question_id = q.id AND a.registration_id = ?
       LEFT JOIN health_event_answer_option ao ON ao.answer_id = a.id AND ao.option_id = o.id
      WHERE f.health_event_id = ? AND f.audience = 'beneficiary'
        AND q.maps_to IN ('attend_date','priority_service')`, [registrationId, eventId]);
  // Imported participants can have attendance dates without form answers.
  for (const previous of options.filter(option => option.selected)) {
    const dateChoice = previous.maps_to === 'attend_date' && previous.option_date === oldDay;
    const priorityChoice = previous.maps_to === 'priority_service' &&
      previous.question_date === oldDay && previous.service === service;
    if (!dateChoice && !priorityChoice) continue;
    if (!removeOldDay && dateChoice && previous.question_type !== 'multiple') {
      // This clinic asks for one attendance day. Another appointment still needs that day.
      throw new AppointmentChangeError('SCHEDULE_CONFLICT');
    }
    const targets = options.filter(option => option.selectable && option.form_id === previous.form_id &&
      (dateChoice ? option.question_id === previous.question_id && option.option_date === targetDay
        : option.maps_to === 'priority_service' && option.question_date === targetDay && option.service === service));
    if (targets.length !== 1) throw new AppointmentChangeError('SCHEDULE_CONFLICT');
    const target = targets[0];
    const hasOtherChoice = options.some(option => option.question_id === target.question_id && option.selected &&
      option.option_id !== target.option_id && option.option_id !== previous.option_id);
    if (dateChoice && hasOtherChoice && target.question_type === 'single') throw new AppointmentChangeError('SCHEDULE_CONFLICT');
    if (!(hasOtherChoice && target.question_type === 'single')) {
      let answerId = target.answer_id;
      if (!answerId) {
        const [inserted] = await db.query(
          "INSERT INTO health_event_answer (registration_id, question_id, source) VALUES (?, ?, 'reservation-change')",
          [registrationId, target.question_id]);
        answerId = inserted.insertId;
      }
      await db.query('INSERT IGNORE INTO health_event_answer_option (answer_id, option_id) VALUES (?,?)',
        [answerId, target.option_id]);
    }
    if (removeOldDay) {
      await db.query('DELETE FROM health_event_answer_option WHERE answer_id = ? AND option_id = ?',
        [previous.answer_id, previous.option_id]);
      if (target.question_id !== previous.question_id) {
        await db.query(`DELETE FROM health_event_answer WHERE id = ? AND NOT EXISTS
          (SELECT 1 FROM health_event_answer_option WHERE answer_id = ?)`, [previous.answer_id, previous.answer_id]);
      }
    }
  }
}

async function moveAttendance(db, registrationId, eventId, previous, target, otherBookings) {
  if (previous.slot_date === target.slot_date) return;
  const [dates] = await db.query(
    "SELECT id, DATE_FORMAT(event_date, '%Y-%m-%d') AS event_date, priority_service FROM health_event_registration_date WHERE registration_id = ? FOR UPDATE",
    [registrationId]);
  const oldDate = dates.find(d => d.event_date === previous.slot_date);
  const removeOldDay = !otherBookings.some(a => a.slot_date === previous.slot_date) &&
    (!oldDate?.priority_service || oldDate.priority_service === previous.service_key);
  await db.query(`INSERT INTO health_event_registration_date (registration_id, event_date, priority_service)
    VALUES (?,?,?) ON DUPLICATE KEY UPDATE priority_service = COALESCE(priority_service, ?)`,
    [registrationId, target.slot_date, previous.service_key, previous.service_key]);
  if (removeOldDay && oldDate) await db.query('DELETE FROM health_event_registration_date WHERE id = ?', [oldDate.id]);
  await syncDateAnswers(db, registrationId, eventId, previous.slot_date, target.slot_date, previous.service_key, removeOldDay);
}

async function changeAppointment(pool, registrationId, appointmentId, change, actor) {
  const { action, expected_slot_id: expectedSlotId, slot_id: targetId } = change || {};
  const returning = action === 'reschedule_return';
  const privateLink = validId(actor?.reservationVersion);
  if (!validId(registrationId) || !validId(appointmentId) || !validId(expectedSlotId) ||
      !['reschedule', 'cancel', 'rebook', 'reschedule_return'].includes(action) || (action !== 'cancel' && !validId(targetId)) ||
      (returning && privateLink)) {
    throw new AppointmentChangeError('INVALID_DATA', 400);
  }
  if (!privateLink && !validId(actor?.managerId)) throw new AppointmentChangeError('FORBIDDEN', 403);
  const db = await pool.getConnection();
  try {
    await db.beginTransaction();
    if (!privateLink && !await lockActiveClinicManager(db, actor.managerId)) throw new AppointmentChangeError('FORBIDDEN', 403);
    const [[reg]] = await db.query(
      "SELECT id, user_id, health_event_id, status, reservation_version FROM health_event_registration WHERE id = ? AND registration_role = 'beneficiary' FOR UPDATE",
      [registrationId]);
    if (!reg || (privateLink && reg.reservation_version !== actor.reservationVersion)) {
      throw new AppointmentChangeError(privateLink ? 'INVALID_RESERVATION' : 'NOT_FOUND', 404);
    }
    const [[event]] = await db.query(
      `SELECT e.enabled, DATE_FORMAT(e.start_date,'%Y-%m-%d') AS start_date, DATE_FORMAT(e.end_date,'%Y-%m-%d') AS end_date, e.timezone
       FROM health_event e JOIN user u ON u.id = ? AND u.deleted = 'N' WHERE e.id = ?`, [reg.user_id, reg.health_event_id]);
    const [[checkin]] = await db.query(
      "SELECT id, scanned_at FROM health_event_scan WHERE registration_id = ? AND scan_type = 'checkin' ORDER BY scanned_at DESC LIMIT 1", [registrationId]);
    if (reg.status !== 'registered' || event?.enabled !== 'Y' || hasEventEnded(event) || (checkin && !returning)) {
      throw new AppointmentChangeError('RESERVATION_CLOSED');
    }
    // Public registrations lock these same slot rows before consuming capacity.
    const [slots] = await db.query(
      `SELECT s.id, s.service_key, s.enabled, s.capacity, DATE_FORMAT(s.slot_date,'%Y-%m-%d') AS slot_date,
              TIME_FORMAT(s.start_time,'%H:%i:%s') AS start_time, TIME_FORMAT(s.end_time,'%H:%i:%s') AS end_time,
              ${medicalServiceRequiredSql} AS requires_medical_service
       FROM health_event_slot s WHERE s.health_event_id = ? AND s.id IN (?,?) ORDER BY s.id FOR UPDATE`,
      [reg.health_event_id, expectedSlotId, action === 'cancel' ? expectedSlotId : targetId]);
    const [appointments] = await db.query(
      `SELECT a.id, a.slot_id, a.status, a.medical_service, s.service_key, DATE_FORMAT(s.slot_date,'%Y-%m-%d') AS slot_date,
              TIME_FORMAT(s.start_time,'%H:%i:%s') AS start_time, TIME_FORMAT(s.end_time,'%H:%i:%s') AS end_time,
              (r.reservation_version = 1 OR a.modification_date >= r.submitted_at) AS current_reservation
       FROM health_event_appointment a JOIN health_event_slot s ON s.id = a.slot_id
       JOIN health_event_registration r ON r.id = a.registration_id WHERE a.registration_id = ?`, [registrationId]);
    const previous = appointments.find(a => a.id === appointmentId);
    if (!previous || previous.slot_id !== expectedSlotId || !slots.some(s => s.id === expectedSlotId) ||
        previous.status !== (action === 'rebook' ? 'cancelled' : 'booked') ||
        (action === 'rebook' && !previous.current_reservation)) {
      throw new AppointmentChangeError('APPOINTMENT_CHANGED');
    }
    if (action === 'cancel') {
      // Attendance and priority are independent of the appointment.
      await db.query("UPDATE health_event_appointment SET status = 'cancelled' WHERE id = ?", [appointmentId]);
      await db.commit();
      return { appointment_id: appointmentId, slot_id: expectedSlotId, status: 'cancelled' };
    }
    const target = slots.find(s => s.id === targetId);
    const visits = returning ? await fetchReturnVisits(db, reg.health_event_id, registrationId, event.timezone, true) : [];
    const now = nowInTimezone(event.timezone);
    if (returning) {
      const eligibility = returnEligibility(previous, event, now.slice(0, 10), visits, Boolean(checkin));
      if (eligibility === 'ineligible') throw new AppointmentChangeError('RETURN_NOT_ELIGIBLE');
      if (eligibility === 'confirm' && change.confirm_pending !== true) throw new AppointmentChangeError('RETURN_CONFIRMATION_REQUIRED');
    }
    const others = appointments.filter(a => a.id !== appointmentId && a.status === 'booked');
    const problem = targetProblem(action, previous, target, others, event, now, checkin?.scanned_at);
    if (problem) throw new AppointmentChangeError(problem);
    if (target.capacity != null) {
      const [[{ booked }]] = await db.query(
        "SELECT COUNT(*) AS booked FROM health_event_appointment WHERE slot_id = ? AND status = 'booked' FOR UPDATE", [target.id]);
      if (booked >= target.capacity) throw new AppointmentChangeError('SLOT_FULL');
    }
    // Allocate a fresh id to invalidate delayed edits to a previous booking,
    // including after a sequence that moves an appointment back to its old slot.
    const priorAtTarget = appointments.find(a => a.id !== appointmentId && a.slot_id === target.id);
    if (priorAtTarget && priorAtTarget.status !== 'cancelled') throw new AppointmentChangeError('APPOINTMENT_CONFLICT');
    if (priorAtTarget) await db.query('DELETE FROM health_event_appointment WHERE id = ?', [priorAtTarget.id]);
    if (returning) {
      // A change of time on the same day never changes the participant's dates or priorities.
      if (previous.slot_date !== target.slot_date) {
        await db.query(`INSERT IGNORE INTO health_event_registration_date (registration_id,event_date,priority_service)
          VALUES (?,?,?)`, [registrationId, previous.slot_date, previous.service_key]);
        await db.query(`INSERT INTO health_event_registration_date (registration_id,event_date,priority_service)
          VALUES (?,?,?) ON DUPLICATE KEY UPDATE priority_service = COALESCE(priority_service, ?)`,
          [registrationId, target.slot_date, target.service_key, target.service_key]);
      }
      await db.query("UPDATE health_event_appointment SET status = 'rescheduled' WHERE id = ?", [appointmentId]);
    } else {
      await moveAttendance(db, registrationId, reg.health_event_id, previous, target, others);
      await db.query('DELETE FROM health_event_appointment WHERE id = ?', [appointmentId]);
    }
    const [inserted] = await db.query('INSERT INTO health_event_appointment (registration_id, slot_id, medical_service) VALUES (?,?,?)',
      [registrationId, target.id, previous.medical_service]);
    await db.commit();
    return { appointment_id: inserted.insertId, slot_id: target.id, status: 'booked' };
  } catch (error) {
    await db.rollback();
    throw error;
  } finally {
    db.release();
  }
}

module.exports = { changeAppointment, AppointmentChangeError };
