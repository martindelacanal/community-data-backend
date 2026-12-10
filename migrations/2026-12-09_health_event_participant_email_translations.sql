-- The existing subject and message hold the English copy of bilingual campaigns.
-- NULL translations preserve the original single-draft format.
SET @participant_translation_ddl = IF(
  EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='health_event_participant_email' AND column_name='subject_es'),
  'SELECT 1', 'ALTER TABLE health_event_participant_email ADD COLUMN subject_es VARCHAR(160) DEFAULT NULL');
PREPARE participant_translation_stmt FROM @participant_translation_ddl;
EXECUTE participant_translation_stmt;
DEALLOCATE PREPARE participant_translation_stmt;

SET @participant_translation_ddl = IF(
  EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='health_event_participant_email' AND column_name='message_es'),
  'SELECT 1', 'ALTER TABLE health_event_participant_email ADD COLUMN message_es TEXT NULL');
PREPARE participant_translation_stmt FROM @participant_translation_ddl;
EXECUTE participant_translation_stmt;
DEALLOCATE PREPARE participant_translation_stmt;

-- Pin one language to each normalized mailbox across SMTP and operator retries.
SET @participant_translation_ddl = IF(
  EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
    AND table_name='health_event_participant_delivery' AND column_name='delivery_language'),
  'SELECT 1', 'ALTER TABLE health_event_participant_delivery ADD COLUMN delivery_language ENUM(''en'',''es'') DEFAULT NULL');
PREPARE participant_translation_stmt FROM @participant_translation_ddl;
EXECUTE participant_translation_stmt;
DEALLOCATE PREPARE participant_translation_stmt;
