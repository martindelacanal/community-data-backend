'use strict';

const bcrypt = require('bcryptjs');
const { validBirthDate, validPersonName, normalizeName, lockParticipantIdentity, findDuplicateParticipant } = require('../utils/participantIdentity');
const { assignBeneficiaryUsername } = require('../utils/beneficiaryUsername');
const { isLegalConsentAccepted } = require('../utils/legalConsent');
const { medicalServiceForBooking, medicalServiceRequiredSql } = require('../utils/healthMedicalService');
const { lockActiveClinicManager } = require('./healthEventReservation');
const { DEFAULT_HEALTH_PASSWORD } = require('./healthEventConfirmation');
const { fetchSlotsWithBooked } = require('./healthEventAppointments');
const { nowInTimezone, toSqlDateString } = require('./healthEventPublicHome');

class OnsiteError extends Error {
  constructor(code, status = 409) {
    super(code);
    this.code = code;
    this.status = status;
  }
}

const validId = n => Number.isSafeInteger(n) && n > 0;

function checkIdentity(identity) {
  if (!validPersonName(identity?.firstName) || !validPersonName(identity?.lastName)) throw new OnsiteError('INVALID_NAME_CHARACTERS', 400);
  if (!validBirthDate(identity.dateOfBirth)) throw new OnsiteError('INVALID_DATE_OF_BIRTH', 400);
}

function samePerson(user, identity) {
  return normalizeName(user.firstname) === normalizeName(identity.firstName) &&
    normalizeName(user.lastname) === normalizeName(identity.lastName) && user.date_of_birth === identity.dateOfBirth;
}

function currentDay(event, now) {
  const day = now.slice(0, 10);
  if (event.enabled !== 'Y' || day < toSqlDateString(event.start_date) || day > toSqlDateString(event.end_date)) {
    throw new OnsiteError('EVENT_INACTIVE');
  }
  return day;
}

function openToday(slot, now) {
  return slot && slot.slot_date === now.slice(0, 10) && slot.end_time > now.slice(11);
}

async function deskEvent(db, actor, eventId, lock = false, standId = null) {
  // The outer route checks desk access. Check the current database role as well.
  // On POST these shared locks keep revocation/desk changes ordered with booking.
  const share = lock ? ' LOCK IN SHARE MODE' : '';
  let allowed;
  if (actor.role === 'admin' || actor.role === 'opsmanager') {
    allowed = await lockActiveClinicManager(db, actor.id);
  } else if (actor.role === 'eventvolunteer') {
    const [[desk]] = await db.query(`SELECT va.id FROM user u JOIN role roles ON roles.id = u.role_id
      JOIN health_event_registration r ON r.user_id = u.id AND r.health_event_id = ?
        AND r.registration_role = 'volunteer' AND r.status = 'registered'
      JOIN health_event_volunteer_assignment va ON va.user_id = u.id AND va.health_event_id = r.health_event_id AND va.ended_at IS NULL
      JOIN health_event_stand st ON st.id = va.stand_id AND st.health_event_id = r.health_event_id AND st.enabled = 'Y' AND st.is_entry = 'Y'
      WHERE u.id = ? AND u.enabled = 'Y' AND u.deleted = 'N' AND roles.name = 'eventvolunteer'
      ${standId == null ? '' : 'AND st.id = ?'} LIMIT 1${share}`, standId == null ? [eventId, actor.id] : [eventId, actor.id, standId]);
    allowed = Boolean(desk);
  }
  if (!allowed) throw new OnsiteError('FORBIDDEN', 403);
  const [[event]] = await db.query(`SELECT id, enabled, location_id, start_date, end_date, timezone, beneficiary_registration_paused
    FROM health_event WHERE id = ?${share}`, [eventId]);
  if (!event) throw new OnsiteError('EVENT_NOT_FOUND', 404);
  currentDay(event, nowInTimezone(event.timezone));
  return event;
}

// The directory can identify an existing participant without a phone or QR.
// Recheck the exact stand and the operator's assignment under the scan transaction.
async function lockEntryDesk(db, actor, eventId, standId) {
  if (!validId(standId)) throw new OnsiteError('INVALID_DATA', 400);
  const event = await deskEvent(db, actor, eventId, true, standId);
  const [[stand]] = await db.query(`SELECT id FROM health_event_stand WHERE health_event_id = ? AND id = ?
    AND enabled = 'Y' AND is_entry = 'Y' AND is_exit = 'N' LOCK IN SHARE MODE`, [eventId, standId]);
  if (!stand) throw new OnsiteError('FORBIDDEN', 403);
  return event;
}

async function todayOptions(db, event) {
  const all = await fetchSlotsWithBooked(db, event.id, true);
  const now = nowInTimezone(event.timezone);
  const slots = all.filter(s => openToday(s, now) && (s.capacity == null || s.booked < s.capacity));
  return { day: currentDay(event, now), slots, allow_walkin: event.beneficiary_registration_paused !== 'Y' && !slots.length };
}

async function options(db, actor, eventId) {
  return todayOptions(db, await deskEvent(db, actor, eventId));
}

const accountFields = `u.id AS user_id, u.firstname, u.lastname, u.username, u.phone,
  DATE_FORMAT(u.date_of_birth, '%Y-%m-%d') AS date_of_birth`;
const eligibleAccount = "u.role_id = 5 AND u.deleted = 'N' AND u.enabled = 'Y'";
const phoneHint = phone => (phone || '').replace(/\D/g, '').slice(-4);

function fullPhone(value) {
  if (typeof value !== 'string' || !/^[+()\d\s.-]+$/.test(value)) return '';
  const digits = value.replace(/\D/g, '');
  return /^1?\d{10}$/.test(digits) ? digits.slice(-10) : '';
}

function verifyIdentifier(accounts, identifier) {
  const username = typeof identifier === 'string' ? identifier.trim().toLowerCase() : '';
  const phone = fullPhone(username);
  const matches = accounts.filter(u => username && (
    u.username?.trim().toLowerCase() === username || (phone && fullPhone(u.phone) === phone)
  ));
  if (matches.length !== 1) throw new OnsiteError('ACCOUNT_IDENTIFIER_NOT_UNIQUE');
  return matches[0];
}

async function matchingAccounts(db, eventId, identity) {
  const [rows] = await db.query(`SELECT ${accountFields}, r.id AS registration_id, r.status
    FROM user u LEFT JOIN health_event_registration r ON r.user_id = u.id AND r.health_event_id = ? AND r.registration_role = 'beneficiary'
    WHERE u.date_of_birth = ? AND ${eligibleAccount} ORDER BY u.id`, [eventId, identity.dateOfBirth]);
  return rows.filter(u => samePerson(u, identity));
}

async function lookup(db, actor, eventId, identity) {
  await deskEvent(db, actor, eventId);
  checkIdentity(identity);
  let accounts = await matchingAccounts(db, eventId, identity);
  if (Object.hasOwn(identity, 'account_identifier')) accounts = [verifyIdentifier(accounts, identity.account_identifier)];
  return { people: accounts.map(u => ({
    user_id: u.user_id, firstname: u.firstname, lastname: u.lastname, phone_last4: phoneHint(u.phone),
    registration_id: u.registration_id, status: u.status
  })) };
}

function validateBooking(input) {
  if (!input || (input.without_appointment === true
    ? input.slot_id != null || input.medical_service != null
    : !validId(input.slot_id))) throw new OnsiteError('INVALID_DATA', 400);
  const selectors = [input.registration_id, input.user_id, input.account].filter(v => v != null);
  if (selectors.length !== 1) throw new OnsiteError('INVALID_DATA', 400);
  if (input.registration_id != null) {
    if (!validId(input.registration_id)) throw new OnsiteError('INVALID_DATA', 400);
    return;
  }
  checkIdentity(input.identity);
  if (input.user_id != null && !validId(input.user_id)) throw new OnsiteError('INVALID_DATA', 400);
  if (input.account != null) {
    if (typeof input.account.phone !== 'string' || !/^\d{10}$/.test(input.account.phone)) throw new OnsiteError('INVALID_PHONE', 400);
    if (!isLegalConsentAccepted(input.account.legal_consent)) throw new OnsiteError('LEGAL_CONSENT_REQUIRED', 400);
  }
}

async function resolveUser(db, event, input, createHealthEventUser) {
  if (input.user_id) {
    const matches = await matchingAccounts(db, event.id, input.identity);
    if (!matches.some(u => u.user_id === input.user_id)) throw new OnsiteError('PARTICIPANT_MISMATCH');
    // Lock the matching accounts in ID order, then use their current contact details.
    // Locking everyone with the same birthday would also block unrelated participants.
    const [rows] = await db.query(`SELECT ${accountFields} FROM user u
      WHERE u.id IN (?) AND ${eligibleAccount} ORDER BY u.id FOR UPDATE`, [matches.map(u => u.user_id)]);
    const accounts = rows.filter(u => samePerson(u, input.identity));
    const selected = accounts.find(u => u.user_id === input.user_id);
    if (!selected) throw new OnsiteError('PARTICIPANT_MISMATCH');
    const sharedHint = accounts.some(u => u.user_id !== selected.user_id && phoneHint(u.phone) === phoneHint(selected.phone));
    if (sharedHint || Object.hasOwn(input, 'account_identifier')) {
      if (verifyIdentifier(accounts, input.account_identifier).user_id !== selected.user_id) {
        throw new OnsiteError('ACCOUNT_IDENTIFIER_NOT_UNIQUE');
      }
    }
    return { userId: selected.user_id, credentials: null };
  }
  if (input.registration_id) {
    const [[registration]] = await db.query(`SELECT user_id FROM health_event_registration WHERE id = ? AND health_event_id = ?
      AND registration_role = 'beneficiary'`, [input.registration_id, event.id]);
    if (!registration) throw new OnsiteError('PARTICIPANT_MISMATCH');
    const [[user]] = await db.query(`SELECT id, firstname, lastname, DATE_FORMAT(date_of_birth, '%Y-%m-%d') AS date_of_birth
      FROM user WHERE id = ? AND role_id = 5 AND enabled = 'Y' AND deleted = 'N' FOR UPDATE`, [registration.user_id]);
    if (!user || (input.identity && !samePerson(user, input.identity))) throw new OnsiteError('PARTICIPANT_MISMATCH');
    return { userId: user.id, credentials: null };
  }
  if (await findDuplicateParticipant(db, input.identity)) throw new OnsiteError('PARTICIPANT_EXISTS');
  const userId = await createHealthEventUser(db, {
    firstName: input.identity.firstName.trim(), lastName: input.identity.lastName.trim(), dateOfBirth: input.identity.dateOfBirth,
    phone: input.account.phone, uiLanguage: input.account.uiLanguage, roleId: 5, locationId: event.location_id,
    passwordHash: await bcrypt.hash(DEFAULT_HEALTH_PASSWORD, 8), resetPassword: 'Y'
  });
  const username = await assignBeneficiaryUsername(db, userId, input.identity.firstName);
  return { userId, credentials: { username, password: DEFAULT_HEALTH_PASSWORD } };
}

async function registrationForBooking(db, eventId, userId, input) {
  const [[reg]] = await db.query(`SELECT id, status FROM health_event_registration
    WHERE health_event_id = ? AND user_id = ? AND registration_role = 'beneficiary' FOR UPDATE`, [eventId, userId]);
  if (input.registration_id && reg?.id !== input.registration_id) throw new OnsiteError('PARTICIPANT_MISMATCH');
  if (reg?.status === 'cancelled') {
    if (input.confirm_reactivate !== true) throw new OnsiteError('REACTIVATION_REQUIRED');
    // Preserve prior attendance dates, answers and appointment history. Old
    // participant links cannot control the new enrollment.
    await db.query(`UPDATE health_event_registration SET status = 'registered',
      reservation_version = reservation_version + 1, submitted_at = NOW() WHERE id = ?`, [reg.id]);
  } else if (reg && reg.status !== 'registered') {
    throw new OnsiteError('PARTICIPANT_MISMATCH');
  }
  if (reg) return reg.id;
  const [insert] = await db.query(`INSERT INTO health_event_registration
    (health_event_id, user_id, registration_role, source, submitted_at) VALUES (?, ?, 'beneficiary', 'walkin', NOW())`, [eventId, userId]);
  return insert.insertId;
}

function checkBookings(appointments, slot, medical, confirmReactivate) {
  const same = appointments.find(a => a.slot_id === slot.id);
  if (same?.status === 'booked') {
    if (same.medical_service !== medical) throw new OnsiteError('APPOINTMENT_CONFLICT');
    return same;
  }
  if (same && same.status !== 'cancelled') throw new OnsiteError('APPOINTMENT_CONFLICT');
  if (same && !confirmReactivate) throw new OnsiteError('REACTIVATION_REQUIRED');
  // A pending booking of this service on an earlier day goes through the
  // manager's return workflow, which checks the patient's care history.
  const conflicts = appointments.some(a => a.status === 'booked' &&
    ((a.slot_date <= slot.slot_date && a.service_key === slot.service_key && a.medical_service === medical) ||
     (a.slot_date === slot.slot_date && a.start_time < slot.end_time && a.end_time > slot.start_time)));
  if (conflicts) throw new OnsiteError('APPOINTMENT_CONFLICT');
  return same;
}

async function book(pool, actor, eventId, input, createHealthEventUser) {
  validateBooking(input);
  const db = await pool.getConnection();
  let identityLock;
  try {
    if (input.account || input.user_id) identityLock = await lockParticipantIdentity(db, input.identity);
    await db.beginTransaction();
    const event = await deskEvent(db, actor, eventId, true);
    // An explicit walk-in follows the same intake gate as a phone or QR entry.
    // Never downgrade a failed appointment to a walk-in without confirmation.
    const walkin = input.without_appointment === true ? await todayOptions(db, event) : null;
    if (walkin && !walkin.allow_walkin) throw new OnsiteError('SLOT_NOT_FOUND');
    const { userId, credentials } = await resolveUser(db, event, input, createHealthEventUser);
    const registrationId = await registrationForBooking(db, eventId, userId, input);
    if (walkin) {
      if (currentDay(event, nowInTimezone(event.timezone)) !== walkin.day) throw new OnsiteError('SLOT_NOT_FOUND');
      await db.query(`INSERT INTO health_event_registration_date (registration_id,event_date) VALUES (?,?)
        ON DUPLICATE KEY UPDATE event_date = ?`, [registrationId, walkin.day, walkin.day]);
      await db.commit();
      return { registration_id: registrationId, user_id: userId, appointment_id: null, slot_id: null,
        already_booked: false, credentials };
    }
    const [[slot]] = await db.query(`SELECT s.id, s.service_key, s.capacity, DATE_FORMAT(s.slot_date,'%Y-%m-%d') AS slot_date,
      TIME_FORMAT(s.start_time,'%H:%i:%s') AS start_time, TIME_FORMAT(s.end_time,'%H:%i:%s') AS end_time,
      ${medicalServiceRequiredSql} AS requires_medical_service
      FROM health_event_slot s WHERE s.id = ? AND s.health_event_id = ? FOR UPDATE`, [input.slot_id, eventId]);
    const now = nowInTimezone(event.timezone);
    currentDay(event, now);
    if (!openToday(slot, now)) throw new OnsiteError('SLOT_NOT_FOUND');
    const medical = medicalServiceForBooking(slot, input.medical_service);
    const [appointments] = await db.query(`SELECT a.id, a.slot_id, a.status, a.medical_service, s.service_key,
      DATE_FORMAT(s.slot_date,'%Y-%m-%d') AS slot_date, TIME_FORMAT(s.start_time,'%H:%i:%s') AS start_time,
      TIME_FORMAT(s.end_time,'%H:%i:%s') AS end_time
      FROM health_event_appointment a JOIN health_event_slot s ON s.id = a.slot_id WHERE a.registration_id = ? FOR UPDATE`, [registrationId]);
    const same = checkBookings(appointments, slot, medical, input.confirm_reactivate === true);
    let appointmentId = same?.id;
    if (same?.status !== 'booked') {
      const [[count]] = await db.query("SELECT COUNT(*) AS booked FROM health_event_appointment WHERE slot_id = ? AND status = 'booked' FOR UPDATE", [slot.id]);
      if (slot.capacity != null && count.booked >= slot.capacity) throw new OnsiteError('SLOT_FULL');
      if (same) await db.query('DELETE FROM health_event_appointment WHERE id = ?', [same.id]);
      const [inserted] = await db.query(`INSERT INTO health_event_appointment (registration_id,slot_id,medical_service)
        VALUES (?,?,?)`, [registrationId, slot.id, medical]);
      appointmentId = inserted.insertId;
    }
    await db.query(`INSERT INTO health_event_registration_date (registration_id,event_date,priority_service) VALUES (?,?,?)
      ON DUPLICATE KEY UPDATE priority_service = COALESCE(priority_service, ?)`, [registrationId, slot.slot_date, slot.service_key, slot.service_key]);
    await db.commit();
    return { registration_id: registrationId, user_id: userId, appointment_id: appointmentId, slot_id: slot.id,
      already_booked: same?.status === 'booked', credentials };
  } catch (error) {
    await db.rollback();
    if (['MEDICAL_SERVICE_REQUIRED', 'INVALID_MEDICAL_SERVICE'].includes(error.code)) throw new OnsiteError(error.code, 400);
    if (['REGISTRATION_BUSY', 'ER_LOCK_DEADLOCK', 'ER_LOCK_WAIT_TIMEOUT'].includes(error.code)) throw new OnsiteError('REGISTRATION_BUSY');
    throw error;
  } finally {
    try { if (identityLock) await db.query('SELECT RELEASE_LOCK(?)', [identityLock]); }
    finally { db.release(); }
  }
}

module.exports = { options, lookup, book, lockEntryDesk, OnsiteError, currentDay, openToday, validateBooking, checkBookings };
