'use strict';
const {fail} = require('./clinicalValidation');

const fields = ['service_value_usd', 'licensed_providers', 'volunteers', 'technicians_opticians', 'partner_staff'];

async function getVisionOperations(connection, eventId) {
  const [[row]] = await connection.query(
    `SELECT ${fields.join(', ')}, revision FROM clinical_sandbox_vision_operations WHERE event_id=?`, [eventId]
  );
  const values = {revision: row?.revision ?? 0};
  for (const key of fields) values[key] = row?.[key] == null ? null : Number(row[key]);
  return values;
}

// The caller locks the event row, including when the event has no operations entry yet.
async function saveVisionOperations(connection, eventId, body) {
  if (!body || !Number.isSafeInteger(body.revision) || body.revision < 0) fail();
  if (Object.keys(body).some(key => key !== 'revision' && !fields.includes(key))) fail();
  const values = fields.map(key => {
    const value = body[key];
    if (value === null) return null;
    if (typeof value !== 'number' || !Number.isFinite(value) || value < 0) fail();
    if (key === 'service_value_usd') {
      if (value > 9999999999.99 || Number(value.toFixed(2)) !== value) fail();
    } else if (!Number.isInteger(value) || value > 4294967295) fail();
    return value;
  });
  const previous = await getVisionOperations(connection, eventId);
  if (previous.revision !== body.revision) fail('VISION_OPERATIONS_CONFLICT',409);
  const revision = previous.revision + 1;
  if (previous.revision) {
    await connection.query(`UPDATE clinical_sandbox_vision_operations SET ${fields.map(key => key + '=?').join(', ')}, revision=? WHERE event_id=?`, [...values, revision, eventId]);
  } else {
    await connection.query(`INSERT INTO clinical_sandbox_vision_operations (event_id, ${fields.join(', ')}, revision) VALUES (?, ?, ?, ?, ?, ?, ?)`, [eventId, ...values, revision]);
  }
  return {...body, revision};
}

module.exports = {getVisionOperations, saveVisionOperations};
