-- Existing and non-medical appointments have no declared medical service.
SET @medical_service_ddl = IF(
  EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'health_event_appointment' AND column_name = 'medical_service'),
  'SELECT 1',
  'ALTER TABLE health_event_appointment ADD COLUMN medical_service ENUM(''general_health_consultation'',''flu_shot'',''child_immunization'') NULL DEFAULT NULL'
);
PREPARE medical_service_stmt FROM @medical_service_ddl;
EXECUTE medical_service_stmt;
DEALLOCATE PREPARE medical_service_stmt;
