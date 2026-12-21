-- ============================================================================
-- PostgreSQL Table & Index Schema: empire_members
-- ============================================================================

CREATE TABLE IF NOT EXISTS empire_members (
    empire_id uuid NOT NULL REFERENCES empires(id) ON DELETE CASCADE,
    accountid uuid NOT NULL REFERENCES users(accountid) ON DELETE CASCADE,
    role text NOT NULL CHECK (role IN ('viewer', 'editor')),
    invited_by uuid REFERENCES users(accountid) ON DELETE SET NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (empire_id, accountid)
);

CREATE INDEX IF NOT EXISTS idx_empire_members_accountid ON empire_members(accountid);
