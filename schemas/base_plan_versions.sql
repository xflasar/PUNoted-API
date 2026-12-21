-- ============================================================================
-- PostgreSQL Table & Index Schema: base_plan_versions
-- ============================================================================

CREATE TABLE IF NOT EXISTS base_plan_versions (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    plan_id uuid NOT NULL REFERENCES base_plans(id) ON DELETE CASCADE,
    version integer NOT NULL,
    label text,
    is_auto boolean NOT NULL DEFAULT false,
    summary text,
    plan_data jsonb NOT NULL,
    saved_by_accountid uuid REFERENCES users(accountid) ON DELETE SET NULL,
    saved_by_name text,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_base_plan_versions_plan_created ON base_plan_versions(plan_id, created_at DESC);
