-- An exit desk is a stand where every scan is the participant's event checkout
-- (health survey + wristband release). Existing stands are not exit desks.
SET @exit_stand_ddl = IF(
  EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'health_event_stand' AND column_name = 'is_exit'),
  'SELECT 1',
  'ALTER TABLE health_event_stand ADD COLUMN is_exit CHAR(1) NOT NULL DEFAULT ''N'' AFTER is_entry'
);
PREPARE exit_stand_stmt FROM @exit_stand_ddl;
EXECUTE exit_stand_stmt;
DEALLOCATE PREPARE exit_stand_stmt;
