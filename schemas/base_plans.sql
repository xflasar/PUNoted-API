-- ============================================================================
-- PostgreSQL Table & Index Schema: base_plans
-- ============================================================================

CREATE TABLE IF NOT EXISTS base_plans (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    empire_id uuid NOT NULL REFERENCES empires(id) ON DELETE CASCADE,
    owner_accountid uuid NOT NULL REFERENCES users(accountid) ON DELETE CASCADE,
    name text NOT NULL,
    description text,
    planet_id text NOT NULL,
    planet_natural_id text,
    planet_name text,
    is_public boolean NOT NULL DEFAULT false,
    version integer NOT NULL DEFAULT 1,
    plan_data jsonb NOT NULL DEFAULT '{}'::jsonb,
    last_saved_by uuid REFERENCES users(accountid) ON DELETE SET NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_base_plans_empire_id ON base_plans(empire_id);
CREATE INDEX IF NOT EXISTS idx_base_plans_owner_accountid ON base_plans(owner_accountid);
CREATE INDEX IF NOT EXISTS idx_base_plans_is_public ON base_plans(id) WHERE is_public = true;
