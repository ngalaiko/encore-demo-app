ALTER TABLE admission_budget
    ADD COLUMN window_started_at timestamptz,
    DROP CONSTRAINT admission_budget_remaining_check,
    ADD CONSTRAINT admission_budget_remaining_check CHECK (remaining >= 0);
