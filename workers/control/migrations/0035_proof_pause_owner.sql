ALTER TABLE queue_control ADD COLUMN proof_pause_owner TEXT;

-- An ordinary pause, resume or timed pause replaces the proof's pause.
-- A proof that sets an ownership tag in the same statement keeps its tag.
CREATE TRIGGER release_proof_pause_ownership
AFTER UPDATE OF paused, pause_until ON queue_control
WHEN OLD.proof_pause_owner IS NOT NULL AND NEW.proof_pause_owner IS OLD.proof_pause_owner
BEGIN
    UPDATE queue_control SET proof_pause_owner = NULL WHERE id = NEW.id;
END;
