'use strict';

const { createHmac, timingSafeEqual } = require('node:crypto');
const { hasEventEnded } = require('./healthEventPublicHome');
const { medicalServiceLabel } = require('../utils/healthMedicalService');
const { fetchReplacementSlots } = require('./healthEventAppointments');

function includesReservationLinks(event, eventEnded = hasEventEnded) {
  return event.enabled === 'Y' && !eventEnded(event);
}

function signature(claims, secret) {
  return createHmac('sha256', secret).update('health-event-reservation/v1/' + claims).digest('base64url');
}

function buildReservationUrl(registration, language = 'en', secret = process.env.JWT_SECRET) {
  const claims = [registration.id, registration.reservation_version].join('.');
  if (!/^[1-9]\d{0,9}\.[1-9]\d{0,9}$/.test(claims)) throw new Error('Invalid reservation');
  const url = new URL('https://api.bienestarcommunity.org/api/health-events/reservation/open');
  url.searchParams.set('lang', language === 'es' ? 'es' : 'en');
  url.hash = claims + '.' + signature(claims, secret);
  return url.toString();
}

function readReservationToken(token, secret = process.env.JWT_SECRET) {
  if (typeof token !== 'string' || token.length > 65) return null;
  const match = /^([1-9]\d{0,9})\.([1-9]\d{0,9})\.([A-Za-z0-9_-]{43})$/.exec(token);
  if (!match) return null;
  const [, id, version, signed] = match;
  const expected = signature(id + '.' + version, secret);
  return timingSafeEqual(Buffer.from(expected), Buffer.from(signed)) ? { id: Number(id), version: Number(version) } : null;
}

async function readReservationSchedule(db, registrationId, managementView = false) {
  const [dates] = await db.query(
    "SELECT DATE_FORMAT(event_date, '%Y-%m-%d') AS event_date, priority_service FROM health_event_registration_date WHERE registration_id = ? ORDER BY event_date",
    [registrationId]);
  const [appointments] = await db.query(
    `SELECT s.service_key, ${managementView ? 'a.id, a.slot_id, a.status, a.medical_service,' : ''} DATE_FORMAT(s.slot_date, '%Y-%m-%d') AS slot_date,
            TIME_FORMAT(s.start_time, '%H:%i') AS start_time, TIME_FORMAT(s.end_time, '%H:%i') AS end_time
       FROM health_event_appointment a JOIN health_event_slot s ON s.id = a.slot_id
       JOIN health_event_registration r ON r.id = a.registration_id
      WHERE a.registration_id = ? AND (a.status = 'booked' ${managementView
        ? "OR (a.status = 'cancelled' AND (r.reservation_version = 1 OR a.modification_date >= r.submitted_at))" : ''})
      ORDER BY s.slot_date, s.start_time, a.id`,
    [registrationId]);
  return { dates, appointments };
}

class ReservationError extends Error {
  constructor(code, status) {
    super(code);
    this.code = code;
    this.status = status;
  }
}

async function lockActiveClinicManager(db, managerId) {
  const [[manager]] = await db.query(
    `SELECT u.id FROM user u JOIN role r ON r.id = u.role_id WHERE u.id = ?
       AND u.enabled = 'Y' AND u.deleted = 'N' AND r.name IN ('admin','opsmanager') LOCK IN SHARE MODE`, [managerId]);
  return Boolean(manager);
}

function manageReservation(pool, claims, cancel, eventEnded, registrationOpen) {
  return accessReservation(pool, claims, { cancel, eventEnded, registrationOpen });
}

async function cancelRegistrationAsManager(pool, registrationId, managerId, body) {
  const { reservation_version: version, expected_appointment_ids: expectedIds } = body || {};
  const validId = value => Number.isSafeInteger(value) && value > 0;
  if (!validId(managerId)) throw new ReservationError('FORBIDDEN', 403);
  if (!validId(registrationId) || !validId(version) || !Array.isArray(expectedIds) ||
      !expectedIds.every(validId) || new Set(expectedIds).size !== expectedIds.length) {
    throw new ReservationError('INVALID_DATA', 400);
  }
  return accessReservation(pool, { id: registrationId, version }, {
    cancel: true, managerId, expectedIds: new Set(expectedIds)
  });
}

async function accessReservation(pool, claims, { cancel, eventEnded, registrationOpen, managerId, expectedIds }) {
  const db = await pool.getConnection();
  try {
    await db.beginTransaction();
    if (managerId && !await lockActiveClinicManager(db, managerId)) throw new ReservationError('FORBIDDEN', 403);
    const notFound = managerId ? 'NOT_FOUND' : 'INVALID_RESERVATION';
    const [[registration]] = await db.query(
      `SELECT id, health_event_id, user_id, status, reservation_version FROM health_event_registration
        WHERE id = ? AND registration_role = 'beneficiary'
          AND status IN ('registered','cancelled')` + (cancel ? ' FOR UPDATE' : ''), [claims.id]);
    if (!registration) throw new ReservationError(notFound, 404);
    if (registration.reservation_version !== claims.version) {
      if (managerId) throw new ReservationError('REGISTRATION_CHANGED', 409);
      throw new ReservationError('INVALID_RESERVATION', 404);
    }
    const [[event]] = await db.query(
      `SELECT e.name_en, e.name_es, e.slug, e.enabled, e.registration_opens_at, e.registration_closes_at, e.beneficiary_registration_paused,
              DATE_FORMAT(e.start_date, '%Y-%m-%d') AS start_date,
              DATE_FORMAT(e.end_date, '%Y-%m-%d') AS end_date, e.timezone, l.address, u.firstname
         FROM health_event e JOIN location l ON l.id = e.location_id
         JOIN user u ON u.id = ? AND u.deleted = 'N'
        WHERE e.id = ?`, [registration.user_id, registration.health_event_id]);
    if (!event) throw new ReservationError(notFound, 404);
    const [[checkin]] = await db.query(
      "SELECT id FROM health_event_scan WHERE registration_id = ? AND scan_type = 'checkin' LIMIT 1",
      [registration.id]);
    let canCancel = registration.status === 'registered' && includesReservationLinks(event, eventEnded) && !checkin;
    if (cancel && registration.status !== 'cancelled') {
      if (!canCancel) throw new ReservationError('CANCELLATION_CLOSED', 409);
      if (expectedIds) {
        const [booked] = await db.query(
          "SELECT id FROM health_event_appointment WHERE registration_id = ? AND status = 'booked' FOR UPDATE", [registration.id]);
        if (booked.length !== expectedIds.size || booked.some(row => !expectedIds.has(row.id))) {
          throw new ReservationError('REGISTRATION_CHANGED', 409);
        }
      }
      await db.query("UPDATE health_event_appointment SET status = 'cancelled' WHERE registration_id = ? AND status = 'booked'", [registration.id]);
      await db.query("UPDATE health_event_registration SET status = 'cancelled' WHERE id = ?", [registration.id]);
      registration.status = 'cancelled';
      canCancel = false;
    }
    if (managerId) {
      await db.commit();
      return { status: registration.status };
    }
    const schedule = registration.status === 'cancelled' ? { dates: [], appointments: [] } : await readReservationSchedule(db, registration.id, true);
    const canChange = canCancel && schedule.appointments.length > 0;
    const slots = canChange ? await fetchReplacementSlots(db, registration.health_event_id, event, schedule.appointments) : [];
    await db.commit();
    const { firstname, enabled, slug, registration_opens_at, registration_closes_at, beneficiary_registration_paused, ...publicEvent } = event;
    if (registration.status === 'cancelled' && registrationOpen?.(event)) {
      publicEvent.registration_url = 'https://bienestarcommunity.org/register/health/' + encodeURIComponent(slug);
    }
    const appointments = schedule.appointments.map(slot => ({
      ...slot,
      medical_service_label: slot.medical_service ? {
        en: medicalServiceLabel(slot.medical_service, 'en'),
        es: medicalServiceLabel(slot.medical_service, 'es')
      } : null
    }));
    return { status: registration.status, can_cancel: canCancel, can_change_appointments: canChange, slots, participant_firstname: firstname,
      event: publicEvent, dates: schedule.dates.map(({ event_date }) => ({ event_date })), appointments };
  } catch (error) {
    await db.rollback();
    throw error;
  } finally {
    db.release();
  }
}

module.exports = { buildReservationUrl, includesReservationLinks, readReservationToken, readReservationSchedule, manageReservation, cancelRegistrationAsManager, lockActiveClinicManager, ReservationError };
