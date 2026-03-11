/**
 * ProspectSignal ETL Pipeline
 * ============================
 * Downloads TX RRC Production Data Query dump (CSV) and Wellbore Query dataset,
 * filters to target N. Central TX counties, and upserts into Supabase.
 *
 * Data sources (all free):
 * - PDQ Dump: https://mft.rrc.texas.gov/link/1f5ddb8d-329a-4459-b7f8-177b4f5ee60d
 *   → Oracle table CSVs: OG_LEASE_CYCLE_DATA, OG_FIELD_DATA, OG_OPERATOR_DATA, etc.
 *   → Updated last Saturday each month
 *
 * - Wellbore Query: https://mft.rrc.texas.gov/link/... (monthly)
 *   → API#, lat/long, completion, formation, depth, status
 *
 * - Digital Map Well Layers (Shapefiles with lat/long per county):
 *   https://mft.rrc.texas.gov/link/d551fb20-442e-4b67-84fa-ac3f23ecabb4
 *
 * Deploy: Railway cron (weekly) or manual trigger
 * Env vars: SUPABASE_URL, SUPABASE_SERVICE_KEY
 */

const fetch = require("node-fetch");
const { parse } = require("csv-parse");
const { createClient } = require("@supabase/supabase-js");
const { Readable } = require("stream");
const fs = require("fs");
const path = require("path");
const { pipeline } = require("stream/promises");
const unzipper = require("unzipper");

// ============================================================
// CONFIG
// ============================================================

const SUPABASE_URL = process.env.SUPABASE_URL || "https://vcxtnzmavjwzmrataegl.supabase.co";
const SUPABASE_SERVICE_KEY = process.env.SUPABASE_SERVICE_KEY;
const BATCH_SIZE = 500;
const DATA_DIR = path.join(__dirname, "data");

// Target counties (N. Central TX) — RRC county codes
// API format: 42-XXX-XXXXX where XXX = county FIPS code
const TARGET_COUNTIES = {
  "009": "Archer",
  "023": "Baylor",
  "077": "Clay",
  "101": "Foard",
  "153": "Hardeman",
  "169": "Jack",
  "237": "Knox",
  "337": "Montague",
  "485": "Wichita",
  "487": "Wilbarger",
  "503": "Young",
  "447": "Throckmorton",
};

// RRC district 9 covers most of N. Central TX
const TARGET_DISTRICTS = ["09", "9", "7B"];

// PDQ dump download URL (CSV zip)
const PDQ_DUMP_URL = "https://mft.rrc.texas.gov/link/1f5ddb8d-329a-4459-b7f8-177b4f5ee60d";

// Well Layers by County (shapefiles — has lat/long)
const WELL_LAYERS_URL = "https://mft.rrc.texas.gov/link/d551fb20-442e-4b67-84fa-ac3f23ecabb4";

// Wellbore Query dataset
const WELLBORE_QUERY_URL = "https://mft.rrc.texas.gov/link/4f4dad0e-00f2-4552-972b-d8354c1c032b";

// Statewide API Data (dBase — has lat/long per well)
const API_DATA_URL = "https://mft.rrc.texas.gov/link/1eb94d66-461d-4114-93f7-b4bc04a70674";

// ============================================================
// SUPABASE CLIENT
// ============================================================

let supabase;

function initSupabase() {
  if (!SUPABASE_SERVICE_KEY) {
    console.error("❌ SUPABASE_SERVICE_KEY env var required");
    process.exit(1);
  }
  supabase = createClient(SUPABASE_URL, SUPABASE_SERVICE_KEY);
  console.log(`✅ Supabase client initialized: ${SUPABASE_URL}`);
}

// ============================================================
// DOWNLOAD HELPERS
// ============================================================

async function ensureDataDir() {
  if (!fs.existsSync(DATA_DIR)) {
    fs.mkdirSync(DATA_DIR, { recursive: true });
  }
}

async function downloadFile(url, filename) {
  const filepath = path.join(DATA_DIR, filename);
  
  // Skip if already downloaded today
  if (fs.existsSync(filepath)) {
    const stats = fs.statSync(filepath);
    const age = Date.now() - stats.mtimeMs;
    if (age < 24 * 60 * 60 * 1000) {
      console.log(`⏭️  Skipping download (cached <24h): ${filename}`);
      return filepath;
    }
  }

  console.log(`⬇️  Downloading: ${url}`);
  console.log(`   → ${filepath}`);
  
  const response = await fetch(url, {
    redirect: "follow",
    timeout: 600000, // 10 min timeout for large files
    headers: {
      "User-Agent": "ProspectSignal-ETL/1.0 (petroleum geology research tool)",
    },
  });

  if (!response.ok) {
    throw new Error(`Download failed: ${response.status} ${response.statusText}`);
  }

  const fileStream = fs.createWriteStream(filepath);
  await pipeline(response.body, fileStream);
  
  const size = fs.statSync(filepath).size;
  console.log(`   ✅ Downloaded: ${(size / 1024 / 1024).toFixed(1)} MB`);
  return filepath;
}

async function extractZip(zipPath, targetDir) {
  console.log(`📦 Extracting: ${zipPath}`);
  
  if (!fs.existsSync(targetDir)) {
    fs.mkdirSync(targetDir, { recursive: true });
  }

  const directory = await unzipper.Open.file(zipPath);
  let extracted = 0;
  
  for (const entry of directory.files) {
    if (entry.type === "File") {
      const outPath = path.join(targetDir, path.basename(entry.path));
      const content = await entry.buffer();
      fs.writeFileSync(outPath, content);
      extracted++;
    }
  }
  
  console.log(`   ✅ Extracted ${extracted} files to ${targetDir}`);
  return targetDir;
}

// ============================================================
// CSV PARSING — PDQ DUMP
// ============================================================

/**
 * The PDQ dump is a ZIP containing multiple CSV files representing Oracle tables:
 * - OG_COUNTY_CYCLE_DATA_TABLE.csv — county-level monthly production
 * - OG_LEASE_CYCLE_DISP_DATA_TABLE.csv — lease-level monthly disposition
 * - OG_LEASE_CYCLE_DATA_TABLE.csv — lease-level monthly production totals
 * - OG_FIELD_DW_DATA_TABLE.csv — field-level data
 * - OG_OPERATOR_DW_DATA_TABLE.csv — operator lookup
 * - OG_COUNTY_DW_DATA_TABLE.csv — county lookup
 * - OG_DISTRICT_DW_DATA_TABLE.csv — district lookup
 * 
 * Key table: OG_LEASE_CYCLE_DATA_TABLE
 * Columns include: DISTRICT, LEASE_NO, CYCLE_YEAR, CYCLE_MONTH, OPERATOR_NO,
 *   OPERATOR_NAME, LEASE_NAME, COUNTY_CODE, COUNTY_NAME, FIELD_NO, FIELD_NAME,
 *   OIL_PROD_VOL, GAS_PROD_VOL, COND_PROD_VOL, WATER_PROD_VOL, CSGD_PROD_VOL,
 *   WELL_TYPE_CODE, PROD_DAYS, WELLS_PRODUCING, etc.
 */

async function parseCSVStream(filePath, filterFn, mapFn, onBatch) {
  return new Promise((resolve, reject) => {
    let count = 0;
    let batch = [];
    let headers = null;

    const parser = parse({
      delimiter: ",",
      quote: '"',
      escape: '"',
      relax_column_count: true,
      skip_empty_lines: true,
      trim: true,
      // First row is headers
      from_line: 1,
    });

    const fileStream = fs.createReadStream(filePath, { encoding: "utf-8" });

    parser.on("readable", async function () {
      let record;
      while ((record = parser.read()) !== null) {
        if (!headers) {
          headers = record.map((h) => h.trim().toUpperCase().replace(/\s+/g, "_"));
          continue;
        }

        // Create object from headers + values
        const obj = {};
        headers.forEach((h, i) => {
          obj[h] = record[i] || "";
        });

        // Apply filter
        if (filterFn && !filterFn(obj)) continue;

        // Apply mapping
        const mapped = mapFn ? mapFn(obj) : obj;
        if (!mapped) continue;

        batch.push(mapped);
        count++;

        if (batch.length >= BATCH_SIZE) {
          parser.pause();
          await onBatch(batch);
          batch = [];
          parser.resume();
        }
      }
    });

    parser.on("end", async () => {
      if (batch.length > 0) {
        await onBatch(batch);
      }
      console.log(`   ✅ Processed ${count} records from ${path.basename(filePath)}`);
      resolve(count);
    });

    parser.on("error", reject);
    fileStream.pipe(parser);
  });
}

// ============================================================
// FILTER FUNCTIONS
// ============================================================

function isTargetCounty(record) {
  const code = (record.COUNTY_CODE || record.CNTY_CODE || "").padStart(3, "0");
  const dist = (record.DISTRICT || record.DIST || "").replace(/^0+/, "");
  
  // Match by county code (preferred)
  if (TARGET_COUNTIES[code]) return true;
  
  // Match by county name fallback
  const name = (record.COUNTY_NAME || record.CNTY_NAME || "").toUpperCase();
  const targetNames = Object.values(TARGET_COUNTIES).map((n) => n.toUpperCase());
  if (targetNames.includes(name)) return true;
  
  return false;
}

// ============================================================
// PRODUCTION DATA ETL
// ============================================================

function mapProductionRecord(rec) {
  const leaseNo = rec.LEASE_NO || rec.LEASE_NUMBER || "";
  if (!leaseNo) return null;

  const year = parseInt(rec.CYCLE_YEAR || rec.RPT_YEAR || "0");
  const month = parseInt(rec.CYCLE_MONTH || rec.RPT_MONTH || "0");
  if (year < 1993 || month < 1 || month > 12) return null;

  return {
    lease_number: leaseNo.trim(),
    well_type: (rec.WELL_TYPE_CODE || rec.WELL_TYPE || "").trim().toUpperCase() || "OIL",
    district: (rec.DISTRICT || rec.DIST || "").trim(),
    report_year: year,
    report_month: month,
    operator_name: (rec.OPERATOR_NAME || rec.OPER_NAME || "").trim().substring(0, 200),
    operator_number: (rec.OPERATOR_NO || rec.OPER_NO || "").trim(),
    lease_name: (rec.LEASE_NAME || "").trim().substring(0, 200),
    county_name: (rec.COUNTY_NAME || rec.CNTY_NAME || "").trim(),
    county_code: (rec.COUNTY_CODE || rec.CNTY_CODE || "").trim().padStart(3, "0"),
    field_name: (rec.FIELD_NAME || "").trim().substring(0, 200),
    field_number: (rec.FIELD_NO || "").trim(),
    oil_bbls: parseFloat(rec.OIL_PROD_VOL || rec.OIL_BBL || "0") || 0,
    gas_mcf: parseFloat(rec.GAS_PROD_VOL || rec.GAS_MCF || "0") || 0,
    condensate_bbls: parseFloat(rec.COND_PROD_VOL || rec.COND_BBL || "0") || 0,
    water_bbls: parseFloat(rec.WATER_PROD_VOL || rec.WATER_BBL || "0") || 0,
    casinghead_gas_mcf: parseFloat(rec.CSGD_PROD_VOL || rec.CSGD_MCF || "0") || 0,
    days_produced: parseInt(rec.PROD_DAYS || "0") || 0,
    wells_producing: parseInt(rec.WELLS_PRODUCING || rec.WELLS_PROD || "0") || 0,
    data_source: "rrc_pdq",
  };
}

async function upsertProductionBatch(records) {
  if (records.length === 0) return;

  const { error } = await supabase
    .from("ps_production_monthly")
    .upsert(records, {
      onConflict: "lease_number,well_type,district,report_year,report_month",
      ignoreDuplicates: false,
    });

  if (error) {
    console.error(`   ⚠️  Upsert error (production): ${error.message}`);
    // Retry individual records on batch failure
    let retried = 0;
    for (const rec of records) {
      const { error: e2 } = await supabase
        .from("ps_production_monthly")
        .upsert([rec], {
          onConflict: "lease_number,well_type,district,report_year,report_month",
        });
      if (!e2) retried++;
    }
    console.log(`   🔄 Retried ${retried}/${records.length} individually`);
  }

  process.stdout.write(".");
}

// ============================================================
// WELL DATA ETL
// ============================================================

/**
 * The Wellbore Query dataset is a multi-file dump with:
 * - wb_data.csv or similar — API, lease, operator, county, field, 
 *   formation, depth, status, completion date, lat/long
 * 
 * If that's not available in clean CSV, we use the Digital Map
 * Well Layers (shapefiles by county) + PDQ lease data to build
 * our well records.
 *
 * API number format: 42-XXX-XXXXX
 *   42 = Texas state code
 *   XXX = 3-digit county FIPS code
 *   XXXXX = unique well number
 */

function mapWellRecord(rec) {
  // Build API number from components if not provided directly
  let api = (rec.API_NUMBER || rec.API_NO || rec.API || "").trim().replace(/\s/g, "");
  
  // Normalize API format: ensure it's 42-XXX-XXXXX
  if (api && !api.includes("-")) {
    // Might be raw 10-digit: 42XXXXXXXXX
    if (api.length === 10 && api.startsWith("42")) {
      api = `${api.substring(0, 2)}-${api.substring(2, 5)}-${api.substring(5)}`;
    } else if (api.length === 8) {
      // County + well number without state prefix
      api = `42-${api.substring(0, 3)}-${api.substring(3)}`;
    }
  }
  
  if (!api || api.length < 8) return null;

  const lat = parseFloat(rec.LATITUDE || rec.LAT || rec.SURF_LAT || "0");
  const lng = parseFloat(rec.LONGITUDE || rec.LONG || rec.LNG || rec.SURF_LONG || "0");

  // Map well status from RRC codes
  const rawStatus = (rec.WELL_STATUS || rec.STATUS || rec.LEASE_STATUS || "").toUpperCase();
  let status = "UNKNOWN";
  if (rawStatus.includes("ACTIV") || rawStatus === "A") status = "ACTIVE";
  else if (rawStatus.includes("INACT") || rawStatus === "I") status = "INACTIVE";
  else if (rawStatus.includes("PLUG") || rawStatus === "P") status = "PLUGGED";
  else if (rawStatus.includes("SHUT") || rawStatus === "S") status = "SHUT-IN";
  else if (rawStatus.includes("NEW") || rawStatus === "N") status = "NEW";

  return {
    api_number: api,
    lease_number: (rec.LEASE_NO || rec.LEASE_NUMBER || "").trim(),
    lease_name: (rec.LEASE_NAME || "").trim().substring(0, 200),
    operator_name: (rec.OPERATOR_NAME || rec.OPER_NAME || "").trim().substring(0, 200),
    operator_number: (rec.OPERATOR_NO || rec.OPER_NO || "").trim(),
    county_name: (rec.COUNTY_NAME || rec.CNTY_NAME || "").trim(),
    county_code: (rec.COUNTY_CODE || rec.CNTY_CODE || "").trim().padStart(3, "0"),
    district: (rec.DISTRICT || rec.DIST || "").trim(),
    field_name: (rec.FIELD_NAME || "").trim().substring(0, 200),
    field_number: (rec.FIELD_NO || "").trim(),
    formation: (rec.FORMATION || rec.PRODUCING_FORMATION || "").trim().substring(0, 200),
    well_type: (rec.WELL_TYPE || rec.WELL_TYPE_CODE || "").trim().toUpperCase() || "OIL",
    well_status: status,
    latitude: lat !== 0 ? lat : null,
    longitude: lng !== 0 ? lng : null,
    total_depth: parseInt(rec.TOTAL_DEPTH || rec.DEPTH || "0") || null,
    completion_date: rec.COMPLETION_DATE || rec.COMP_DATE || null,
    spud_date: rec.SPUD_DATE || null,
    permit_number: (rec.PERMIT_NO || rec.PERMIT_NUMBER || "").trim(),
    rrc_lease_id: (rec.LEASE_NO || "").trim(),
    data_source: "rrc_wellbore",
    updated_at: new Date().toISOString(),
  };
}

async function upsertWellBatch(records) {
  if (records.length === 0) return;

  const { error } = await supabase
    .from("ps_wells")
    .upsert(records, {
      onConflict: "api_number",
      ignoreDuplicates: false,
    });

  if (error) {
    console.error(`   ⚠️  Upsert error (wells): ${error.message}`);
    let retried = 0;
    for (const rec of records) {
      const { error: e2 } = await supabase
        .from("ps_wells")
        .upsert([rec], { onConflict: "api_number" });
      if (!e2) retried++;
    }
    console.log(`   🔄 Retried ${retried}/${records.length} individually`);
  }

  process.stdout.write("█");
}

// ============================================================
// SYNTHETIC WELL ENRICHMENT (fallback if no wellbore CSV)
// ============================================================

/**
 * If the wellbore dataset isn't available as clean CSV, we can
 * derive well records from the PDQ production data. Each unique 
 * lease+district+well_type combo becomes a well record.
 * Lat/long comes from the digital map shapefiles or API data file.
 */

async function deriveWellsFromProduction() {
  console.log("\n📊 Deriving well records from production data...");

  // Query distinct leases from production data
  const { data: leases, error } = await supabase
    .from("ps_production_monthly")
    .select("lease_number, well_type, district, operator_name, operator_number, lease_name, county_name, county_code, field_name, field_number")
    .order("report_year", { ascending: false })
    .limit(50000);

  if (error) {
    console.error(`❌ Error querying production: ${error.message}`);
    return;
  }

  // Deduplicate by lease_number + well_type + district
  const seen = new Set();
  const wellRecords = [];

  for (const lease of leases) {
    const key = `${lease.lease_number}-${lease.well_type}-${lease.district}`;
    if (seen.has(key)) continue;
    seen.add(key);

    // Construct a pseudo-API from lease info
    const countyCode = (lease.county_code || "000").padStart(3, "0");
    const leaseNum = (lease.lease_number || "00000").padStart(5, "0").substring(0, 5);
    const api = `42-${countyCode}-${leaseNum}`;

    wellRecords.push({
      api_number: api,
      lease_number: lease.lease_number,
      lease_name: lease.lease_name,
      operator_name: lease.operator_name,
      operator_number: lease.operator_number,
      county_name: lease.county_name,
      county_code: lease.county_code,
      district: lease.district,
      field_name: lease.field_name,
      field_number: lease.field_number,
      well_type: lease.well_type,
      well_status: "ACTIVE", // assume active if reporting production
      data_source: "rrc_pdq_derived",
      updated_at: new Date().toISOString(),
    });
  }

  console.log(`   Found ${wellRecords.length} unique leases → well records`);

  // Batch upsert
  for (let i = 0; i < wellRecords.length; i += BATCH_SIZE) {
    const batch = wellRecords.slice(i, i + BATCH_SIZE);
    await upsertWellBatch(batch);
  }

  console.log(`\n   ✅ Derived ${wellRecords.length} well records from production data`);
}

// ============================================================
// MAIN ETL ORCHESTRATOR
// ============================================================

async function runETL() {
  const startTime = Date.now();
  console.log("═".repeat(60));
  console.log("  ProspectSignal ETL Pipeline");
  console.log("  " + new Date().toISOString());
  console.log("═".repeat(60));

  initSupabase();
  await ensureDataDir();

  // ── STEP 1: Download PDQ dump ──
  console.log("\n📥 STEP 1: Download RRC PDQ Production Data Dump");
  let pdqZipPath;
  try {
    pdqZipPath = await downloadFile(PDQ_DUMP_URL, "pdq_dump.zip");
  } catch (e) {
    console.error(`❌ PDQ download failed: ${e.message}`);
    console.log("   The RRC MFT server may be temporarily unavailable.");
    console.log("   Try again later or download manually from:");
    console.log("   https://www.rrc.texas.gov/resource-center/research/data-sets-available-for-download/");
    return;
  }

  // ── STEP 2: Extract ZIP ──
  console.log("\n📦 STEP 2: Extract PDQ dump");
  const pdqDir = path.join(DATA_DIR, "pdq");
  try {
    await extractZip(pdqZipPath, pdqDir);
  } catch (e) {
    console.error(`❌ Extract failed: ${e.message}`);
    return;
  }

  // List extracted files
  const files = fs.readdirSync(pdqDir);
  console.log(`   Files: ${files.join(", ")}`);

  // ── STEP 3: Find and parse lease-level production CSV ──
  console.log("\n📊 STEP 3: Parse lease-level production data");
  
  // Look for the lease cycle data file (various possible names)
  const prodFile = files.find((f) => {
    const up = f.toUpperCase();
    return (
      up.includes("LEASE_CYCLE") ||
      up.includes("LEASE_DATA") ||
      up.includes("OG_LEASE") ||
      up.includes("PRODUCTION")
    );
  });

  if (!prodFile) {
    // If we can't find the specific file, try all CSVs
    console.log("   ⚠️  Could not identify lease production file.");
    console.log("   Available files:", files);
    console.log("   Trying all CSV files...");
    
    for (const f of files) {
      if (f.toLowerCase().endsWith(".csv")) {
        console.log(`\n   📄 Examining: ${f}`);
        const fPath = path.join(pdqDir, f);
        
        // Read first line to check headers
        const firstLine = fs.readFileSync(fPath, "utf-8").split("\n")[0];
        console.log(`   Headers: ${firstLine.substring(0, 200)}...`);
        
        // If it has production-related columns, parse it
        const upper = firstLine.toUpperCase();
        if (
          upper.includes("LEASE") &&
          (upper.includes("OIL") || upper.includes("GAS") || upper.includes("PROD"))
        ) {
          console.log(`   ✓ Found production data in ${f}`);
          
          const totalRecords = await parseCSVStream(
            fPath,
            isTargetCounty,
            mapProductionRecord,
            upsertProductionBatch
          );
          console.log(`\n   ✅ Loaded ${totalRecords} production records`);
        }
      }
    }
  } else {
    console.log(`   Found: ${prodFile}`);
    const totalRecords = await parseCSVStream(
      path.join(pdqDir, prodFile),
      isTargetCounty,
      mapProductionRecord,
      upsertProductionBatch
    );
    console.log(`\n   ✅ Loaded ${totalRecords} production records`);
  }

  // ── STEP 4: Well data ──
  console.log("\n🛢️  STEP 4: Well data (derive from production + wellbore if available)");
  
  // Check if wellbore CSV exists in PDQ dump
  const wellFile = files.find((f) => {
    const up = f.toUpperCase();
    return up.includes("WELLBORE") || up.includes("WELL_BORE") || up.includes("WB_");
  });

  if (wellFile) {
    console.log(`   Found wellbore file: ${wellFile}`);
    await parseCSVStream(
      path.join(pdqDir, wellFile),
      isTargetCounty,
      mapWellRecord,
      upsertWellBatch
    );
    console.log("");
  } else {
    console.log("   No wellbore CSV in PDQ dump — deriving wells from production data");
    await deriveWellsFromProduction();
  }

  // ── STEP 5: Try wellbore query dataset separately ──
  console.log("\n🔍 STEP 5: Attempt Wellbore Query dataset download");
  try {
    const wbZipPath = await downloadFile(WELLBORE_QUERY_URL, "wellbore_query.zip");
    const wbDir = path.join(DATA_DIR, "wellbore");
    await extractZip(wbZipPath, wbDir);
    
    const wbFiles = fs.readdirSync(wbDir);
    console.log(`   Wellbore files: ${wbFiles.join(", ")}`);
    
    for (const f of wbFiles) {
      if (f.toLowerCase().endsWith(".csv") || f.toLowerCase().endsWith(".txt")) {
        console.log(`   📄 Parsing: ${f}`);
        
        // Read first line
        const firstLine = fs.readFileSync(path.join(wbDir, f), "utf-8").split("\n")[0];
        console.log(`   Headers: ${firstLine.substring(0, 200)}`);
        
        if (firstLine.toUpperCase().includes("API")) {
          await parseCSVStream(
            path.join(wbDir, f),
            isTargetCounty,
            mapWellRecord,
            upsertWellBatch
          );
          console.log("");
        }
      }
    }
  } catch (e) {
    console.log(`   ⚠️  Wellbore dataset not available: ${e.message}`);
    console.log("   Well records derived from production data will be used.");
  }

  // ── STEP 6: Summary ──
  const elapsed = ((Date.now() - startTime) / 1000).toFixed(1);
  console.log("\n" + "═".repeat(60));
  console.log("  ETL COMPLETE");
  console.log(`  Duration: ${elapsed}s`);
  
  // Count records in Supabase
  const { count: wellCount } = await supabase
    .from("ps_wells")
    .select("*", { count: "exact", head: true });
  const { count: prodCount } = await supabase
    .from("ps_production_monthly")
    .select("*", { count: "exact", head: true });
  
  console.log(`  Wells in DB: ${wellCount || "unknown"}`);
  console.log(`  Production records in DB: ${prodCount || "unknown"}`);
  console.log("═".repeat(60));

  // Cleanup data dir
  console.log("\n🧹 Cleaning up downloaded data...");
  fs.rmSync(DATA_DIR, { recursive: true, force: true });
  console.log("   ✅ Temp data removed");
}

// ============================================================
// RAILWAY CRON ENTRY POINT
// ============================================================

if (require.main === module) {
  const args = process.argv.slice(2);
  
  if (args.includes("--run") || args.includes("--etl")) {
    runETL().catch((err) => {
      console.error("❌ ETL failed:", err);
      process.exit(1);
    });
  } else if (args.includes("--schema")) {
    require("./seed-schema");
  } else {
    // Default: run ETL (for Railway cron)
    runETL().catch((err) => {
      console.error("❌ ETL failed:", err);
      process.exit(1);
    });
  }
}

module.exports = { runETL };
