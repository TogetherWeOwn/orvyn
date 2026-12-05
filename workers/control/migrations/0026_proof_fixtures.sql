ALTER TABLE jobs ADD COLUMN proof_fixture TEXT CHECK (proof_fixture IN ('damaged', 'cancel'));
