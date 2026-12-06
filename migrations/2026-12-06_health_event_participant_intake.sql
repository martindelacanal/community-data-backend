-- Pause new participant enrollments independently of slots, staff and volunteer sign-ups.
SET @intake_ddl = IF(
  EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'health_event' AND column_name = 'beneficiary_registration_paused'),
  'SELECT 1',
  'ALTER TABLE health_event ADD COLUMN beneficiary_registration_paused CHAR(1) NOT NULL DEFAULT ''N'''
);
PREPARE intake_stmt FROM @intake_ddl;
EXECUTE intake_stmt;
DEALLOCATE PREPARE intake_stmt;
