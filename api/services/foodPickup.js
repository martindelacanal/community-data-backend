'use strict';

const {
  FOOD_DELIVERY_TIME_ZONE,
  getLatestSameDayDelivery,
  getSameDayApprovedDeliveries
} = require('./sameDayDelivery');

// Reading a QR or PIN does not change the participant's site or claim their pickup.
async function previewFoodPickup(database, { receivingUserId, locationId }, countPending) {
  const [people] = await database.promise().query(
    `SELECT id, firstname, lastname FROM user
     WHERE id = ? AND role_id = 5 AND enabled = 'Y' AND deleted = 'N'`, [receivingUserId]);
  if (!people.length) return { error: 'receiving_user_null' };
  const [pending_questions, same_day_deliveries] = await Promise.all([
    countPending(receivingUserId, locationId),
    getSameDayApprovedDeliveries(database, receivingUserId)
  ]);
  return { could_approve: 'Y', beneficiary: people[0], pending_questions, same_day_deliveries };
}

async function approveFoodPickup(database, {
  deliveringUserId, receivingUserId, locationId, clientId, expectedCount, phone
}) {
  const connection = await database.promise().getConnection();
  try {
    await connection.beginTransaction();
    // Serialize confirmations for the same participant across all desks and sites.
    // Acquire this lock before the first consistent read in the transaction.
    const [users] = await connection.query(
      `SELECT id, DATE(CONVERT_TZ(creation_date, '+00:00', ?)) =
              DATE(CONVERT_TZ(UTC_TIMESTAMP(), '+00:00', ?)) AS registered_today
       FROM user WHERE id = ? AND role_id = 5 AND enabled = 'Y' AND deleted = 'N'
         AND (? IS NULL OR phone = ?) FOR UPDATE`,
      [FOOD_DELIVERY_TIME_ZONE, FOOD_DELIVERY_TIME_ZONE, receivingUserId, phone ?? null, phone ?? null]);
    if (!users.length) {
      await connection.rollback();
      return { status: 400, body: { error: 'receiving_user_null' } };
    }
    // Legacy QR/PIN clients cannot acknowledge a second pickup. Legacy phone
    // confirmations already showed the operator the prior pickups.
    const confirmedCount = expectedCount ?? (phone ? undefined : 0);
    if (confirmedCount !== undefined) {
      const deliveries = await getSameDayApprovedDeliveries(connection, receivingUserId);
      const actual = deliveries.reduce((sum, row) => sum + row.delivery_count, 0);
      if (actual !== confirmedCount) {
        await connection.rollback();
        return { status: 409, body: { error: 'delivery_history_changed' } };
      }
    }

    let setFirstLocation = false;
    if (users[0].registered_today) {
      const [prior] = await connection.query(
        "SELECT id FROM delivery_beneficiary WHERE receiving_user_id = ? AND approved = 'Y' LIMIT 1",
        [receivingUserId]);
      setFirstLocation = prior.length === 0;
    }
    await connection.query(
      'UPDATE user SET location_id = ?, client_id = ?' + (setFirstLocation ? ', first_location_id = ?' : '') + ' WHERE id = ?',
      setFirstLocation ? [locationId, clientId, locationId, receivingUserId] : [locationId, clientId, receivingUserId]);
    await connection.query(
      `DELETE FROM client_user WHERE user_id = ? AND client_id <> ? AND checked = 'N'
       AND DATE(CONVERT_TZ(creation_date, @@session.time_zone, ?)) = DATE(CONVERT_TZ(UTC_TIMESTAMP(), '+00:00', ?))`,
      [receivingUserId, clientId, FOOD_DELIVERY_TIME_ZONE, FOOD_DELIVERY_TIME_ZONE]);
    await connection.query(
      `INSERT INTO client_user(user_id, client_id, checked) VALUES(?, ?, 'Y')
       ON DUPLICATE KEY UPDATE checked = 'Y'`,
      [receivingUserId, clientId]);

    const [latest] = await getLatestSameDayDelivery(connection, { locationId, receivingUserId });
    const [result] = latest?.approved === 'N'
      ? await connection.query(
          `UPDATE delivery_beneficiary SET approved = 'Y', client_id = ?, delivering_user_id = ?
           WHERE id = ? AND approved = 'N' AND location_id = ?`,
          [clientId, deliveringUserId, latest.id, locationId])
      : await connection.query(
          `INSERT INTO delivery_beneficiary(client_id, delivering_user_id, receiving_user_id, location_id, approved)
           VALUES(?, ?, ?, ?, 'Y')`,
          [clientId, deliveringUserId, receivingUserId, locationId]);
    if (result.affectedRows !== 1) throw new Error('Could not record pickup');
    await connection.commit();
    return { status: 200, body: 'Beneficiary approved successfully' };
  } catch (error) {
    await connection.rollback();
    throw error;
  } finally {
    connection.release();
  }
}

module.exports = { previewFoodPickup, approveFoodPickup };
