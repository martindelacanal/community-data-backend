'use strict';

// Only for reporting. Appointment changes, live scanning and wristbands must
// continue to use the original electronic log. A paper check-in has no scan ID.
const standActivitySql = `(
  SELECT s.id, s.health_event_id, s.stand_id, s.service_id, s.registration_id,
         s.scanned_user_id, s.volunteer_user_id, s.scan_type, s.paired_scan_id,
         s.scanned_at, NULL AS paper_day
    FROM health_event_scan s
    LEFT JOIN health_event_stand_adjustment x ON x.excluded_scan_id = s.id AND x.stand_id = s.stand_id
   WHERE x.id IS NULL
  UNION ALL
  SELECT NULL, st.health_event_id, st.id, NULL, r.id, r.user_id, NULL, 'checkin',
         NULL, NULL, DATE_FORMAT(p.event_date, '%Y-%m-%d')
    FROM health_event_stand_adjustment p
    JOIN health_event_stand st ON st.id = p.stand_id
    LEFT JOIN health_event_registration r ON r.id = p.registration_id AND r.health_event_id = st.health_event_id
   WHERE p.excluded_scan_id IS NULL
)`;

// The paginated registration list and CSV can use the registration indexes
// directly instead of materializing the union for every registration.
const registrationCheckinsSql = `(
  (SELECT COUNT(*) FROM health_event_scan s
     LEFT JOIN health_event_stand_adjustment x ON x.excluded_scan_id = s.id AND x.stand_id = s.stand_id
    WHERE s.registration_id = r.id AND s.scan_type = 'checkin' AND x.id IS NULL)
  + (SELECT COUNT(*) FROM health_event_stand_adjustment p
       JOIN health_event_stand st ON st.id = p.stand_id
      WHERE p.registration_id = r.id AND st.health_event_id = r.health_event_id AND p.excluded_scan_id IS NULL)
)`;

module.exports = { standActivitySql, registrationCheckinsSql };
