-- One row per additional paper visit or excluded setup scan. The original
-- scanner log is immutable. A tally without an identified person has no FK to
-- a registration, and a paper visit has a local date but no time or operator.
CREATE TABLE IF NOT EXISTS health_event_stand_adjustment (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  stand_id INT NOT NULL,
  event_date DATE NOT NULL,
  registration_id INT NULL,
  paper_line SMALLINT UNSIGNED NULL,
  excluded_scan_id BIGINT NULL,
  run_key VARCHAR(100) NOT NULL,
  created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  UNIQUE KEY uq_hesa_scan (excluded_scan_id),
  UNIQUE KEY uq_hesa_line (stand_id, event_date, paper_line),
  UNIQUE KEY uq_hesa_participant (stand_id, event_date, registration_id),
  KEY idx_hesa_run (run_key),
  CONSTRAINT fk_he_stand_adj_stand FOREIGN KEY (stand_id) REFERENCES health_event_stand(id) ON DELETE CASCADE,
  CONSTRAINT fk_he_stand_adj_registration FOREIGN KEY (registration_id) REFERENCES health_event_registration(id) ON DELETE SET NULL,
  CONSTRAINT fk_he_stand_adj_scan FOREIGN KEY (excluded_scan_id) REFERENCES health_event_scan(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_spanish_ci;
