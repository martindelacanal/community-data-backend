'use strict';

const { normalizeName } = require('../utils/participantIdentity');
const { toSqlDateString } = require('./healthEventPublicHome');

class VolunteerRegistrationError extends Error {
  constructor(code, status) { super(code); this.code = code; this.status = status; }
}

function volunteerApprovalStatus(status) {
  if (status === 'registered') return 'approved';
  if (status === 'pending' || status === 'pending_activation') return 'pending';
  return 'rejected';
}

async function findInternalVolunteer(db, email, { firstName, lastName, dateOfBirth }) {
  const [[user]] = await db.query(`SELECT id, firstname, lastname, date_of_birth, role_id, enabled, deleted
    FROM user WHERE email = ? LIMIT 1 FOR UPDATE`, [email]);
  if (user) {
    if (user.deleted !== 'N') throw new VolunteerRegistrationError('ACCOUNT_DISABLED', 409);
    if (user.role_id !== 11) throw new VolunteerRegistrationError('ACCOUNT_ROLE_CONFLICT', 409);
    if (normalizeName(firstName) !== normalizeName(user.firstname) ||
        (lastName && user.lastname && normalizeName(lastName) !== normalizeName(user.lastname)) ||
        (dateOfBirth && user.date_of_birth && dateOfBirth !== toSqlDateString(user.date_of_birth))) {
      throw new VolunteerRegistrationError('IDENTITY_MISMATCH', 409);
    }
  } else if (lastName && dateOfBirth) {
    // Another primary role can legitimately have its own volunteer login.
    const [others] = await db.query(`SELECT firstname, lastname FROM user WHERE role_id = 11 AND deleted = 'N'
      AND date_of_birth = ?`, [dateOfBirth]);
    if (others.some(other => normalizeName(firstName) === normalizeName(other.firstname) &&
      normalizeName(lastName) === normalizeName(other.lastname))) throw new VolunteerRegistrationError('DUPLICATE_IDENTITY', 409);
  }
  return user;
}

async function searchVolunteerAccounts(db, eventId, rawSearch) {
  if (typeof rawSearch !== 'string') throw new VolunteerRegistrationError('INVALID_SEARCH', 400);
  const search = rawSearch.trim().replace(/\s+/g, ' ');
  if (search.length < 2 || search.length > 100) throw new VolunteerRegistrationError('INVALID_SEARCH', 400);
  const pattern = part => '%' + part.replace(/[!%_]/g, '!$&') + '%';
  const words = search.split(' ');
  const names = words.map(() => "(u.firstname LIKE ? ESCAPE '!' OR u.lastname LIKE ? ESCAPE '!')").join(' AND ');
  const [rows] = await db.query(`SELECT u.id AS user_id, u.firstname, u.lastname, u.username, u.email,
       r.id AS registration_id, r.status AS registration_status
     FROM user u LEFT JOIN health_event_registration r
       ON r.user_id = u.id AND r.health_event_id = ? AND r.registration_role = 'volunteer'
     WHERE u.role_id = 11 AND u.deleted = 'N'
       AND (u.enabled = 'Y' OR r.status IN ('pending_activation','rejected'))
       AND ((${names}) OR u.username LIKE ? ESCAPE '!' OR u.email LIKE ? ESCAPE '!')
     ORDER BY CASE WHEN u.username = ? OR u.email = ? THEN 0 ELSE 1 END, u.firstname, u.lastname, u.id
     LIMIT 21`, [eventId, ...words.flatMap(word => [pattern(word), pattern(word)]), pattern(search), pattern(search), search, search]);
  return { has_more: rows.length > 20, rows: rows.slice(0, 20).map(({ email, ...row }) => {
    const at = email?.lastIndexOf('@') ?? -1;
    return { ...row, email_hint: at > 0 ? email[0] + '***' + email.slice(at) : null,
      approval_status: row.registration_id == null ? null : volunteerApprovalStatus(row.registration_status) };
  }) };
}

// Both email-assisted creation and explicit selection go through this decision.
// The caller has already locked the account or created it in this transaction.
async function enrollInternalVolunteer(db, eventId, user, contactEmail) {
  const [[existing]] = await db.query(`SELECT id, status FROM health_event_registration WHERE health_event_id = ?
    AND user_id = ? AND registration_role = 'volunteer' FOR UPDATE`, [eventId, user.id]);
  if (user.enabled !== 'Y' && (!existing || !['pending_activation', 'rejected'].includes(existing.status))) {
    throw new VolunteerRegistrationError('ACCOUNT_DISABLED', 409);
  }
  if (existing) return { registration_id: existing.id, registration_status: existing.status,
    approval_status: volunteerApprovalStatus(existing.status), already_registered: true };
  const [insert] = await db.query(`INSERT INTO health_event_registration(health_event_id, user_id, registration_role, contact_email, source, status, submitted_at)
    VALUES (?,?,'volunteer',?,'admin','registered',NOW())`, [eventId, user.id, contactEmail || null]);
  return { registration_id: insert.insertId, registration_status: 'registered', approval_status: 'approved', already_registered: false };
}

// Both operations run inside the caller's transaction and lock the user first.
// This serializes a re-submission with a decision for the same volunteer.
async function requestVolunteerRegistration(db, eventId, userId) {
  const [[user]] = await db.query(
    `SELECT id, email FROM user WHERE id = ? AND role_id = 11
       AND enabled = 'Y' AND deleted = 'N' FOR UPDATE`, [userId]);
  if (!user) throw new VolunteerRegistrationError('FORBIDDEN', 403);
  const [[existing]] = await db.query(
    `SELECT id, status FROM health_event_registration WHERE health_event_id = ?
       AND user_id = ? AND registration_role = 'volunteer' FOR UPDATE`, [eventId, userId]);
  if (existing) {
    return { registration_id: existing.id, approval_status: volunteerApprovalStatus(existing.status),
      already_registered: true, email: user.email };
  }
  if (!user.email?.trim()) throw new VolunteerRegistrationError('ACCOUNT_EMAIL_REQUIRED', 409);
  const [insert] = await db.query(
    `INSERT INTO health_event_registration(health_event_id, user_id, registration_role, status, contact_email, source, submitted_at)
     VALUES (?,?,'volunteer','pending',?,'web',NOW())`, [eventId, userId, user.email]);
  return { registration_id: insert.insertId, approval_status: 'pending', already_registered: false, email: user.email };
}

async function reviewVolunteerRegistration(db, eventId, userId, approve) {
  const [[user]] = await db.query(
    "SELECT id, enabled FROM user WHERE id = ? AND role_id = 11 AND deleted = 'N' FOR UPDATE", [userId]);
  if (!user) throw new VolunteerRegistrationError('NOT_FOUND', 404);
  // Old clients only send a user ID. Only a single registration identifies
  // the clinic unambiguously, even if just one of several is still pending.
  const [rows] = await db.query(
    `SELECT id, status FROM health_event_registration
     WHERE user_id = ? AND registration_role = 'volunteer'${eventId == null ? '' : ' AND health_event_id = ?'}
     LIMIT 2 FOR UPDATE`, eventId == null ? [userId] : [userId, eventId]);
  if (!rows.length) throw new VolunteerRegistrationError('NOT_FOUND', 404);
  if (rows.length > 1) throw new VolunteerRegistrationError('EVENT_REQUIRED', 409);
  const registration = rows[0];
  const previous = volunteerApprovalStatus(registration.status);
  const target = approve ? 'approved' : 'rejected';
  if (approve && user.enabled !== 'Y' && registration.status !== 'pending_activation') {
    throw new VolunteerRegistrationError('ACCOUNT_DISABLED', 409);
  }
  if (previous === target) return target;
  if (previous !== 'pending') throw new VolunteerRegistrationError('ALREADY_REVIEWED', 409);
  if (approve && user.enabled !== 'Y') {
    // Only first-time signups were created disabled by the registration itself.
    await db.query("UPDATE user SET enabled = 'Y' WHERE id = ?", [userId]);
  }
  await db.query('UPDATE health_event_registration SET status = ? WHERE id = ?',
    [approve ? 'registered' : 'rejected', registration.id]);
  return target;
}

module.exports = { VolunteerRegistrationError, volunteerApprovalStatus, findInternalVolunteer, searchVolunteerAccounts,
  enrollInternalVolunteer, requestVolunteerRegistration, reviewVolunteerRegistration };
