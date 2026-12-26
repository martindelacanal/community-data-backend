'use strict';

// Keep column names independent of the request. Normal starts need one INSERT.
// The existing unique constraint arbitrates concurrent requests for the same ID.
const columns = [
  'public_id', 'visitor_id', 'user_id', 'is_authenticated', 'ip_address',
  'user_agent', 'referer', 'language', 'route_path', 'route_url',
  'route_group', 'page_type', 'page_title', 'entity_type', 'entity_id',
  'operating_system', 'access_channel', 'device_category', 'screen_width', 'screen_height',
  'timezone_offset_minutes', 'ip_country_code', 'ip_country_name', 'ip_region_name', 'ip_city_name',
  'ip_latitude', 'ip_longitude', 'ip_geo_status', 'ip_geo_source', 'utm_source',
  'utm_medium', 'utm_campaign', 'metadata_json'
];
const insert = 'INSERT INTO interaction_sessions (' + columns.join(', ') +
  ') VALUES (' + columns.map(() => '?').join(', ') + ')';

async function createInteractionSession(db, session) {
  try {
    await db.query(insert, columns.map(column => session[column]));
    return 'created';
  } catch (error) {
    if (error.code !== 'ER_DUP_ENTRY') throw error;

    // Match the original visit exactly, including case even on a case-insensitive
    // index. Do not return visitor details, reopen a closed visit or reset timers.
    const [rows] = await db.query(
      `SELECT (
         CAST(public_id AS BINARY) = CAST(? AS BINARY)
         AND CAST(visitor_id AS BINARY) = CAST(? AS BINARY)
         AND (user_id <=> ?)
         AND CAST(route_path AS BINARY) = CAST(? AS BINARY)
         AND CAST(route_group AS BINARY) = CAST(? AS BINARY)
         AND CAST(page_type AS BINARY) = CAST(? AS BINARY)
         AND (CAST(entity_type AS BINARY) <=> CAST(? AS BINARY))
         AND (entity_id <=> ?)
       ) AS same_visit
       FROM interaction_sessions WHERE public_id = ? LIMIT 1`,
      [
        session.public_id, session.visitor_id, session.user_id,
        session.route_path, session.route_group, session.page_type,
        session.entity_type, session.entity_id, session.public_id
      ]
    );
    if (!rows.length) throw error;
    return rows[0].same_visit === 1 ? 'replayed' : 'conflict';
  }
}

module.exports = { createInteractionSession };
