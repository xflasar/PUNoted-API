-- ============================================================================
-- PostgreSQL Table & Index Schema: empires
-- ============================================================================

CREATE TABLE IF NOT EXISTS empires (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_accountid uuid NOT NULL REFERENCES users(accountid) ON DELETE CASCADE,
    name text NOT NULL,
    home_planet_id text,
    home_planet_natural_id text,
    home_planet_name text,
    home_system_id text,
    primary_station text NOT NULL DEFAULT 'IC1',
    cx_settings text NOT NULL DEFAULT 'market' CHECK (cx_settings IN ('market', 'corp')),
    chain_settings jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_empires_owner_accountid ON empires(owner_accountid);
