-- ============================================================================
-- PostgreSQL Table & Index Schema: base_plan_members
-- ============================================================================

CREATE TABLE IF NOT EXISTS base_plan_members (
    plan_id uuid NOT NULL REFERENCES base_plans(id) ON DELETE CASCADE,
    accountid uuid NOT NULL REFERENCES users(accountid) ON DELETE CASCADE,
    role text NOT NULL CHECK (role IN ('viewer', 'editor')),
    invited_by uuid REFERENCES users(accountid) ON DELETE SET NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (plan_id, accountid)
);

CREATE INDEX IF NOT EXISTS idx_base_plan_members_accountid ON base_plan_members(accountid);
