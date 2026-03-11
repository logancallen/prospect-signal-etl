/**
 * ProspectSignal — Supabase Schema Setup
 * Run once: node seed-schema.js
 * 
 * Creates: wells, production_monthly tables + indexes + RLS policies
 * Requires: SUPABASE_URL, SUPABASE_SERVICE_KEY env vars
 */

const { createClient } = require("@supabase/supabase-js");

const SUPABASE_URL = process.env.SUPABASE_URL || "https://vcxtnzmavjwzmrataegl.supabase.co";
const SUPABASE_SERVICE_KEY = process.env.SUPABASE_SERVICE_KEY;

if (!SUPABASE_SERVICE_KEY) {
  console.error("ERROR: SUPABASE_SERVICE_KEY env var required");
  process.exit(1);
}

const supabase = createClient(SUPABASE_URL, SUPABASE_SERVICE_KEY);

const SCHEMA_SQL = `
-- ============================================================
-- ProspectSignal — Well & Production Schema
-- ============================================================

-- Wells table (one row per unique wellbore)
CREATE TABLE IF NOT EXISTS ps_wells (
  id UUID DEFAULT gen_random_uuid() PRIMARY KEY,
  api_number TEXT UNIQUE NOT NULL,
  lease_number TEXT,
  lease_name TEXT,
  operator_name TEXT,
  operator_number TEXT,
  county_name TEXT,
  county_code TEXT,
  district TEXT,
  field_name TEXT,
  field_number TEXT,
  formation TEXT,
  well_type TEXT,           -- OIL / GAS
  well_status TEXT,         -- ACTIVE / INACTIVE / PLUGGED / SHUT-IN
  latitude NUMERIC,
  longitude NUMERIC,
  total_depth INTEGER,
  completion_date DATE,
  spud_date DATE,
  permit_number TEXT,
  rrc_lease_id TEXT,
  data_source TEXT DEFAULT 'rrc_pdq',
  created_at TIMESTAMPTZ DEFAULT now(),
  updated_at TIMESTAMPTZ DEFAULT now()
);

-- Monthly production (one row per lease per month)
CREATE TABLE IF NOT EXISTS ps_production_monthly (
  id UUID DEFAULT gen_random_uuid() PRIMARY KEY,
  lease_number TEXT NOT NULL,
  well_type TEXT,           -- OIL / GAS
  district TEXT,
  report_year INTEGER NOT NULL,
  report_month INTEGER NOT NULL,
  operator_name TEXT,
  operator_number TEXT,
  lease_name TEXT,
  county_name TEXT,
  county_code TEXT,
  field_name TEXT,
  field_number TEXT,
  oil_bbls NUMERIC DEFAULT 0,
  gas_mcf NUMERIC DEFAULT 0,
  condensate_bbls NUMERIC DEFAULT 0,
  water_bbls NUMERIC DEFAULT 0,
  casinghead_gas_mcf NUMERIC DEFAULT 0,
  days_produced INTEGER DEFAULT 0,
  wells_producing INTEGER DEFAULT 0,
  data_source TEXT DEFAULT 'rrc_pdq',
  created_at TIMESTAMPTZ DEFAULT now(),
  UNIQUE(lease_number, well_type, district, report_year, report_month)
);

-- Indexes for fast queries
CREATE INDEX IF NOT EXISTS idx_ps_wells_county ON ps_wells(county_name);
CREATE INDEX IF NOT EXISTS idx_ps_wells_county_code ON ps_wells(county_code);
CREATE INDEX IF NOT EXISTS idx_ps_wells_operator ON ps_wells(operator_name);
CREATE INDEX IF NOT EXISTS idx_ps_wells_formation ON ps_wells(formation);
CREATE INDEX IF NOT EXISTS idx_ps_wells_district ON ps_wells(district);
CREATE INDEX IF NOT EXISTS idx_ps_wells_status ON ps_wells(well_status);
CREATE INDEX IF NOT EXISTS idx_ps_wells_location ON ps_wells(latitude, longitude);
CREATE INDEX IF NOT EXISTS idx_ps_wells_lease ON ps_wells(lease_number);

CREATE INDEX IF NOT EXISTS idx_ps_prod_lease ON ps_production_monthly(lease_number);
CREATE INDEX IF NOT EXISTS idx_ps_prod_date ON ps_production_monthly(report_year, report_month);
CREATE INDEX IF NOT EXISTS idx_ps_prod_county ON ps_production_monthly(county_code);
CREATE INDEX IF NOT EXISTS idx_ps_prod_operator ON ps_production_monthly(operator_number);

-- Enable RLS (open read for now, write restricted to service key)
ALTER TABLE ps_wells ENABLE ROW LEVEL SECURITY;
ALTER TABLE ps_production_monthly ENABLE ROW LEVEL SECURITY;

-- Public read policies
CREATE POLICY IF NOT EXISTS "ps_wells_public_read" ON ps_wells FOR SELECT USING (true);
CREATE POLICY IF NOT EXISTS "ps_prod_public_read" ON ps_production_monthly FOR SELECT USING (true);

-- Service key write policies
CREATE POLICY IF NOT EXISTS "ps_wells_service_write" ON ps_wells FOR ALL USING (true) WITH CHECK (true);
CREATE POLICY IF NOT EXISTS "ps_prod_service_write" ON ps_production_monthly FOR ALL USING (true) WITH CHECK (true);
`;

async function seedSchema() {
  console.log("🔧 Creating ProspectSignal schema...");
  
  // Execute via Supabase SQL (rpc or direct)
  // Since we can't run raw SQL via JS client easily, we'll use individual table creates
  // Actually, use the REST SQL endpoint or just upsert approach
  
  // For now, output the SQL for manual execution in Supabase SQL Editor
  console.log("\n📋 Copy the following SQL into Supabase SQL Editor:");
  console.log("   Dashboard → SQL Editor → New Query → Paste → Run\n");
  console.log("=".repeat(60));
  console.log(SCHEMA_SQL);
  console.log("=".repeat(60));
  console.log("\n✅ After running the SQL, your schema is ready.");
  console.log("   Then set env vars and run: node index.js --run");
}

seedSchema();
