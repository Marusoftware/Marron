DROP TRIGGER jobs_guard_terminal_state ON jobs;
DROP FUNCTION jobs_guard_terminal_state();
DROP TRIGGER event_outbox_guard_payload ON event_outbox;
DROP FUNCTION jobs_guard_outbox_payload();
DROP TRIGGER job_attempts_guard_identity ON job_attempts;
DROP FUNCTION jobs_guard_attempt_identity();
DROP TABLE event_outbox;
DROP TABLE job_attempts;
DROP TABLE jobs;
