-- ============================================================================
-- Production Migration: Empire & Collaborative Base Planner (Alpha)
-- Target: PostgreSQL 15+
-- Fully idempotent: safe to re-run without dropping or overwriting data.
-- ============================================================================

BEGIN;

-- ----------------------------------------------------------------------------
-- 1. Existing table column addition: PRUNplanner API key on users
-- ----------------------------------------------------------------------------
ALTER TABLE users
    ADD COLUMN IF NOT EXISTS prunplannerapikey TEXT;

-- ----------------------------------------------------------------------------
-- 2. Ensure site_experts table exists for live EXPERTS_EXPERTS WS sync
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS site_experts (
    id TEXT NOT NULL PRIMARY KEY,
    siteid TEXT,
    category TEXT,
    current INTEGER,
    elimit INTEGER,
    available INTEGER,
    efficiencygain DOUBLE PRECISION,
    progress DOUBLE PRECISION
);

-- ----------------------------------------------------------------------------
-- 3. Empire & Base Planner tables
-- ----------------------------------------------------------------------------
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

-- Safe upgrade if empires was created before chain_settings existed
ALTER TABLE empires
    ADD COLUMN IF NOT EXISTS chain_settings jsonb NOT NULL DEFAULT '{}'::jsonb;

CREATE INDEX IF NOT EXISTS idx_empires_owner_accountid
    ON empires(owner_accountid);

CREATE TABLE IF NOT EXISTS empire_members (
    empire_id uuid NOT NULL REFERENCES empires(id) ON DELETE CASCADE,
    accountid uuid NOT NULL REFERENCES users(accountid) ON DELETE CASCADE,
    role text NOT NULL CHECK (role IN ('viewer', 'editor')),
    invited_by uuid REFERENCES users(accountid) ON DELETE SET NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (empire_id, accountid)
);

CREATE INDEX IF NOT EXISTS idx_empire_members_accountid
    ON empire_members(accountid);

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

CREATE INDEX IF NOT EXISTS idx_base_plans_empire_id
    ON base_plans(empire_id);
CREATE INDEX IF NOT EXISTS idx_base_plans_owner_accountid
    ON base_plans(owner_accountid);
CREATE INDEX IF NOT EXISTS idx_base_plans_is_public
    ON base_plans(id) WHERE is_public = true;

CREATE TABLE IF NOT EXISTS base_plan_members (
    plan_id uuid NOT NULL REFERENCES base_plans(id) ON DELETE CASCADE,
    accountid uuid NOT NULL REFERENCES users(accountid) ON DELETE CASCADE,
    role text NOT NULL CHECK (role IN ('viewer', 'editor')),
    invited_by uuid REFERENCES users(accountid) ON DELETE SET NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (plan_id, accountid)
);

CREATE INDEX IF NOT EXISTS idx_base_plan_members_accountid
    ON base_plan_members(accountid);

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

CREATE INDEX IF NOT EXISTS idx_base_plan_versions_plan_created
    ON base_plan_versions(plan_id, created_at DESC);

-- ----------------------------------------------------------------------------
-- 4. One-time JSONB repair (safe no-op if rows are already JSON objects)
--    Fixes any rows previously double-encoded as JSON strings.
-- ----------------------------------------------------------------------------
UPDATE empires
SET chain_settings = (chain_settings #>> '{}')::jsonb
WHERE jsonb_typeof(chain_settings) = 'string'
  AND (chain_settings #>> '{}') LIKE '{%';

UPDATE base_plans
SET plan_data = (plan_data #>> '{}')::jsonb
WHERE jsonb_typeof(plan_data) = 'string'
  AND (plan_data #>> '{}') LIKE '{%';

UPDATE base_plan_versions
SET plan_data = (plan_data #>> '{}')::jsonb
WHERE jsonb_typeof(plan_data) = 'string'
  AND (plan_data #>> '{}') LIKE '{%';

COMMIT;

-- ============================================================================
-- Verification query (run after COMMIT):
-- SELECT table_name FROM information_schema.tables
-- WHERE table_schema = 'public'
--   AND table_name IN ('empires','empire_members','base_plans','base_plan_members','base_plan_versions','site_experts')
-- ORDER BY table_name;
-- ============================================================================
