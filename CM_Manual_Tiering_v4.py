# Databricks notebook source
# MAGIC %md
# MAGIC # CM manual tiering (v4): read the tracker, check the auth numbers, explain why each was missed, tier and send
# MAGIC
# MAGIC **v4 (12/15):** tiers each auth the same way the daily notebooks do, in the same order:
# MAGIC 1. **Auto Tier 1 diagnosis** (primary dx on `hhi_ds.inhome_tier1_override_codes`) on this auth, or a **NICU admission**
# MAGIC    (Medical, active signals in `hhi_ds.inhome_nicu_signals`, infants only) -> Tier 1, `Auto Tier 1: <dx>`
# MAGIC 2. **Auto Tier 1 diagnosis on a prior admission** of the same program within the daily window (31 days MH / 30 Medical)
# MAGIC    -> Tier 1, `Auto Tier 1: <dx> (from prior admission MM/dd/yyyy)`
# MAGIC 3. **Lookback** (only when `lookback_rule` is on - keep it the same as the daily ADF setting) -> one tier up or Tier 1
# MAGIC 4. **Risk-model tier**, otherwise **default Tier 3**
# MAGIC
# MAGIC Only the reason that set the tier is shown. `tier_source` and `model_tier` show where each tier came from.
# MAGIC The "why missed" window now uses the daily notebooks' windows (31 days MH / 30 Medical) instead of 10.
# MAGIC
# MAGIC Unchanged from v3:
# MAGIC 1. Reads the CM tiering tracker straight from SharePoint (sharing link or site path). No download/upload.
# MAGIC 2. Cleans every auth number and checks it against CareRadius (reference number, TAU_UID, DoD ID, likely typos),
# MAGIC    plus warnings for auths that look wrong (not inpatient, old, CM label != auth profile, discharge date mismatch).
# MAGIC 3. Skips anything CareRadius already has or we already sent.
# MAGIC 4. Explains why the daily model missed each auth (`why_missed`).
# MAGIC 5. Shows the final output and writes a status workbook (DBFS + SharePoint); with `write = true`, also the CR files,
# MAGIC    send log, results history and ledgers.
# MAGIC 6. Optional: landing-time check (Delta history) for auths that were in the window but never processed.
# MAGIC
# MAGIC Safe to schedule: the send log and ledgers make reruns idempotent, and `MAX_SEND` stops an unexpectedly large send.

# COMMAND ----------

# MAGIC %run "../../../HHI-AzureDatabricks/utils/Create_secret_client"

# COMMAND ----------

# MAGIC %run "../../../HHI-AzureDatabricks/utils/Write_to_sharepoint_folder"

# COMMAND ----------

# Cell 1: parameters (widgets so a scheduled job can pass them)
from datetime import datetime
from zoneinfo import ZoneInfo

dbutils.widgets.text("tracker", "https://triwesthca.sharepoint.us/:x:/r/sites/T5ClinicalOps/Shared%20Documents/Department%20Specific/PHDM/PH%20-%20DM/In-Home%20Care%20Management/Tiering%20List.xlsx?d=wd151d782901c40639a78a5437fffa3fe&csf=1&web=1&e=qaeir8")                                   # SharePoint sharing link, or path inside the T5ClinicalOps library
dbutils.widgets.text("status_sp_folder", "")                          # T5ClinicalOps folder for the status workbook; blank = DBFS only
dbutils.widgets.dropdown("write", "false", ["true", "false"])
dbutils.widgets.text("max_send", "150")
dbutils.widgets.text("fs_env", "prd")
dbutils.widgets.text("recency_days_mh", "31")                         # v4: the daily MH admit window
dbutils.widgets.text("recency_days_med", "30")                        # v4: the daily Medical admit window
dbutils.widgets.dropdown("landing_check", "false", ["true", "false"]) # Delta-history check in the last cell (slow)
# v4: lookback - keep these the same as the daily notebooks' ADF settings
dbutils.widgets.dropdown("lookback_rule", "off", ["off", "dedup", "flag"], "Lookback rule")
dbutils.widgets.text("lookback_days", "90", "Lookback window (days)")
dbutils.widgets.dropdown("lookback_bump", "one_tier", ["one_tier", "tier1"], "Lookback escalation")

TRACKER          = dbutils.widgets.get("tracker").strip()
STATUS_SP_FOLDER = dbutils.widgets.get("status_sp_folder").strip().strip("/")
WRITE            = dbutils.widgets.get("write") == "true"
MAX_SEND         = int(dbutils.widgets.get("max_send"))
fs_env           = dbutils.widgets.get("fs_env")
RECENCY_DAYS     = {"MH": int(dbutils.widgets.get("recency_days_mh")), "Medical": int(dbutils.widgets.get("recency_days_med"))}
LOOKBACK_RULE    = dbutils.widgets.get("lookback_rule")
LOOKBACK_DAYS    = int(dbutils.widgets.get("lookback_days"))
LOOKBACK_BUMP    = dbutils.widgets.get("lookback_bump")
LANDING_CHECK    = dbutils.widgets.get("landing_check") == "true"

CR_LOADED_PATH = None   # optional: latest CCTIER_SAFETY_INFO export (xlsx with TW_TAU_UID), e.g. "/dbfs/FileStore/.../CCTIER_SAFETY_INFO.xlsx"
ARCHIVE_DIRS   = {"MH": "dbfs:/mnt/hhi-ds/InHome/MH", "Medical": "dbfs:/mnt/hhi-ds/InHome/Medical"}
CR_FEED_START  = {"MH": "2026-10-22", "Medical": "2026-10-22"}
GO_LIVE        = "2026-08-26"   # auths in the ledger on or before this date were seeded at launch, never tiered

spark.conf.set("hhi.recency_days_mh", str(RECENCY_DAYS["MH"]))
spark.conf.set("hhi.recency_days_med", str(RECENCY_DAYS["Medical"]))
spark.conf.set("hhi.lookback_rule", LOOKBACK_RULE)
spark.conf.set("hhi.lookback_days", str(LOOKBACK_DAYS))
spark.conf.set("hhi.lookback_bump", LOOKBACK_BUMP)
spark.conf.set("hhi.go_live", GO_LIVE)
spark.conf.set("hhi.feed_start_mh", CR_FEED_START["MH"])
spark.conf.set("hhi.feed_start_med", CR_FEED_START["Medical"])

run_ts     = datetime.now(ZoneInfo("America/Phoenix"))
run_ts_str = run_ts.strftime("%Y-%m-%d %H:%M:%S")
spark.conf.set("hhi.run_date", run_ts.strftime("%Y-%m-%d"))
print(f"run_ts {run_ts_str} | write = {WRITE} | max_send = {MAX_SEND} | windows {RECENCY_DAYS} | "
      f"lookback {LOOKBACK_RULE} ({LOOKBACK_DAYS} days, {LOOKBACK_BUMP})")

# COMMAND ----------

# Cell 2: fileshare helpers (same as the daily notebooks)
from azure.storage.fileshare import ShareDirectoryClient

FS_ACCOUNT = f"adledp{fs_env}t4usaz"
FS_SHARE   = f"fileshare-edp-{fs_env}-t4-usaz"
FS_DIR     = "case-management-care-radius-daily-fileshare"
FS_URL     = f"https://{FS_ACCOUNT}.file.core.usgovcloudapi.net"
fs_cred    = client.get_secret("edp-fileshare-sas").value

def write_to_fileshare(file_location, file_name, directory=FS_DIR):
    d = ShareDirectoryClient(account_url=FS_URL, share_name=FS_SHARE, directory_path=directory, credential=fs_cred)
    with open(f"{file_location}/{file_name}", "rb") as data:
        d.upload_file(file_name=file_name, data=data)
    print(f"Wrote {file_name} to {FS_SHARE}/{directory}")

# COMMAND ----------

# Cell 3: read the tracker from SharePoint and clean it
import base64, io, re
import requests
import pandas as pd

def read_sharepoint_file(link_or_path):
    """Sharing link ('Copy link' in SharePoint/Excel) or a path inside the T5ClinicalOps document library.
    Uses the same app token as Write_to_sharepoint_folder (graph_base, headers, site_id)."""
    if link_or_path.lower().startswith("http"):
        share_id = "u!" + base64.urlsafe_b64encode(link_or_path.encode()).decode().rstrip("=")
        url = f"{graph_base}/v1.0/shares/{share_id}/driveItem/content"
    else:
        url = f"{graph_base}/v1.0/sites/{site_id}/drive/root:/{link_or_path.strip('/')}:/content"
    r = requests.get(url, headers=headers, timeout=120)
    if r.status_code in (401, 403, 404):
        raise RuntimeError(f"SharePoint returned {r.status_code}. If the link is right, the Databricks app "
                           f"can't see that site/file: ask for it to be granted read access. {r.text[:200]}")
    r.raise_for_status()
    return io.BytesIO(r.content)

def _norm_cols(df):
    return {c: re.sub(r"[^a-z]", "", str(c).lower()) for c in df.columns}

def _category(v):
    s = re.sub(r"[^A-Z]", "", str(v or "").upper())
    if s.startswith(("MH", "BH", "MENTAL", "BEHAV")):
        return "MH"
    if s.startswith("MED") or s == "M":
        return "Medical"
    return ""

def _sheet_date(name):
    m = re.fullmatch(r"(\d{2})(\d{2})(\d{2})", re.sub(r"\D", "", str(name)))
    return pd.to_datetime(f"20{m.group(3)}-{m.group(1)}-{m.group(2)}", errors="coerce") if m else pd.NaT

def load_tracker(src):
    sheets = pd.read_excel(src, sheet_name=None, dtype=object)
    recs = []
    for name, df in sheets.items():
        cols = _norm_cols(df)
        pick = lambda key: next((c for c, n in cols.items() if n == key), None)
        c_auth, c_dept, c_date = pick("auth"), pick("department"), pick("dateadded")
        c_cat = pick("category") or pick("authcategory")
        c_prio, c_dc = pick("priority"), pick("dischargedate")
        c_notes = [c for c, n in cols.items() if "note" in n]
        if c_auth is None:
            continue
        for _, r in df.iterrows():
            raw = r[c_auth]
            if pd.isna(raw):
                continue
            raw = str(raw).strip()
            if re.fullmatch(r"\d+\.0", raw):
                raw = raw[:-2]
            digits = re.sub(r"\D", "", raw)                  # drops '#', spaces, tabs, line breaks, dashes
            if not digits or int(digits) == 0:
                continue                                     # 'EXAMPLE', blanks, zeros
            added = pd.to_datetime(r[c_date], errors="coerce") if c_date else pd.NaT
            if pd.isna(added) or added.year < 2026:
                added = _sheet_date(name)
            cat_raw = "" if c_cat is None or pd.isna(r[c_cat]) else str(r[c_cat]).strip()
            notes = " / ".join(str(r[c]).strip() for c in c_notes if pd.notna(r[c]) and str(r[c]).strip())
            if len(cat_raw) > 8 and not re.fullmatch(r"(?i)(mental|behavioral) health|medical", cat_raw):
                notes = " / ".join(x for x in [cat_raw, notes] if x)   # e.g. "MH DC 11/10"
            dc = pd.to_datetime(r[c_dc], errors="coerce") if c_dc else pd.NaT
            recs.append({"ref_norm": digits.lstrip("0"), "auth_as_listed": raw,
                         "cm_category": _category(cat_raw),
                         "department": "" if c_dept is None or pd.isna(r[c_dept]) else str(r[c_dept]).strip(),
                         "priority": "" if c_prio is None or pd.isna(r[c_prio]) else str(r[c_prio]).strip(),
                         "cm_discharge": dc, "date_added": added, "sheet": str(name), "notes": notes})
    long = pd.DataFrame(recs)
    last = lambda s: next((x for x in reversed(list(s)) if pd.notna(x) and x != ""), None)
    out = (long.sort_values("date_added")
               .groupby("ref_norm", as_index=False)
               .agg(auth_as_listed=("auth_as_listed", "first"),
                    cm_category=("cm_category", lambda s: next((x for x in s if x), "")),
                    departments=("department", lambda s: ", ".join(sorted({x for x in s if x}))),
                    first_added=("date_added", "min"),
                    priority=("priority", last),
                    cm_discharge=("cm_discharge", last),
                    times_listed=("sheet", "count"),
                    notes=("notes", lambda s: " | ".join(dict.fromkeys(x for x in s if x)))))
    out["first_added"] = pd.to_datetime(out["first_added"]).dt.strftime("%Y-%m-%d")
    out["cm_discharge"] = pd.to_datetime(out["cm_discharge"]).dt.strftime("%Y-%m-%d")
    return out.fillna("")

if not TRACKER:
    raise ValueError("Set the 'tracker' widget to the SharePoint link or path of Tiering_List.xlsx")
tracker = load_tracker(read_sharepoint_file(TRACKER))
spark.createDataFrame(tracker.astype(str)).createOrReplaceTempView("cm_requests")
print(f"{len(tracker):,} unique auths on the tracker")

# COMMAND ----------

# Cell 4: check every auth number against CareRadius
spark.sql("""
CREATE OR REPLACE TEMP VIEW tau_latest AS
SELECT t.*, COALESCE(i.inp_flag, 0) AS inp_flag
FROM (
  SELECT CAST(TAU_UID AS STRING)                                         AS TAU_UID,
         CAST(TAU_REFERENCE_NUMBER AS STRING)                            AS tau_reference_number,
         REGEXP_REPLACE(CAST(TAU_REFERENCE_NUMBER AS STRING), '^0+', '') AS ref_norm,
         CAST(TAU_MEM_UID AS STRING)                                     AS member_uid,
         TAU_AUP_UID, TAU_STATUS_SUMMARY, TAU_POS_SUMMARY, TAU_REASON_FOR_REFERRAL,
         CAST(TAU_CREATE_DATE AS DATE)                                   AS created,
         ROW_NUMBER() OVER (PARTITION BY TAU_UID ORDER BY PROCESS_DATE_TIME DESC) AS rn
  FROM edp_silver.cr_tau_treatment_authorization
) t
LEFT JOIN (SELECT CAST(TCM_TAU_UID AS STRING) AS TAU_UID,
                  MAX(CASE WHEN TCM_AST_CODE IN ('A1', 'A6', 'A1AUTO', 'A6AUTO')
                             OR (TCM_AST_CODE <> 'CXL'
                                 AND COALESCE(TCM_INPATIENT_AUTHD_YN, TCM_INPATIENT_REQD_YN) = 'Y')
                           THEN 1 ELSE 0 END) AS inp_flag
           FROM edp_silver.cr_tcm_tau_component GROUP BY 1) i ON i.TAU_UID = t.TAU_UID
WHERE t.rn = 1
""")

# 4a. Reference number first, then TAU_UID
res = spark.sql("""
SELECT r.ref_norm,
       COALESCE(a.TAU_UID, b.TAU_UID) AS TAU_UID,
       CASE WHEN a.TAU_UID IS NOT NULL THEN 'OK'
            WHEN b.TAU_UID IS NOT NULL THEN CONCAT('OK - was a TAU_UID; reference is ', b.tau_reference_number)
       END AS id_check
FROM cm_requests r
LEFT JOIN tau_latest a ON a.ref_norm = r.ref_norm
LEFT JOIN tau_latest b ON a.TAU_UID IS NULL AND b.TAU_UID = r.ref_norm
""").toPandas().drop_duplicates("ref_norm")
unresolved = res.loc[res["TAU_UID"].isna(), "ref_norm"].tolist()
spark.createDataFrame([(u,) for u in unresolved] or [("",)], "ref_norm string").createOrReplaceTempView("_unresolved")

# 4b. DoD IDs pasted instead of an auth: list the member's auths from the last 60 days
dod = spark.sql("""
SELECT u.ref_norm,
       CONCAT_WS('; ', SLICE(ARRAY_SORT(COLLECT_LIST(
         CONCAT(DATE_FORMAT(t.created, 'yyyy-MM-dd'), ' ', t.tau_reference_number, ' (', COALESCE(t.TAU_POS_SUMMARY, '?'), ')')),
         (x, y) -> CASE WHEN x > y THEN -1 WHEN x < y THEN 1 ELSE 0 END), 1, 3)) AS recent
FROM _unresolved u
JOIN hhi_ds.memeber_bridge mb ON CAST(mb.MEM_ID AS STRING) = u.ref_norm
LEFT JOIN tau_latest t ON t.member_uid = CAST(mb.MEM_UID AS STRING) AND t.created >= DATE_SUB(CURRENT_DATE(), 60)
GROUP BY u.ref_norm
""").toPandas()

# 4c. Likely typos: one digit dropped or added, or two neighbours swapped -> real, recent, inpatient auths
def _variants(d):
    out = set()
    for i in range(len(d)):
        out.add(d[:i] + d[i + 1:])                                    # extra digit
        if i < len(d) - 1:
            out.add(d[:i] + d[i + 1] + d[i] + d[i + 2:])              # swapped pair
    for i in range(len(d) + 1):
        for c in "0123456789":
            out.add(d[:i] + c + d[i:])                                # missing digit
    return {v.lstrip("0") for v in out if v.lstrip("0") and v.lstrip("0") != d}

left = [u for u in unresolved if u not in set(dod["ref_norm"])]
pairs = [(u, v) for u in left for v in _variants(u)] or [("", "")]
spark.createDataFrame(pairs, "ref_norm string, cand string").createOrReplaceTempView("_cands")
typo = spark.sql("""
SELECT c.ref_norm, CONCAT_WS('; ', SLICE(COLLECT_LIST(CONCAT(t.tau_reference_number, ' (', t.TAU_POS_SUMMARY, ', created ',
                                                         DATE_FORMAT(t.created, 'MM/dd'), ')')), 1, 3)) AS maybe
FROM _cands c
JOIN tau_latest t ON t.ref_norm = c.cand
WHERE t.inp_flag = 1 AND t.created >= DATE_SUB(CURRENT_DATE(), 120)
GROUP BY c.ref_norm
""").toPandas()

res = res.merge(dod, on="ref_norm", how="left").merge(typo, on="ref_norm", how="left")
def _check(r):
    if pd.notna(r["id_check"]):
        return r["id_check"]
    if pd.notna(r.get("recent")):
        return ("FIX - this is a DoD ID, not an auth number. Member's recent auths: " + r["recent"]) if r["recent"] \
               else "FIX - this is a DoD ID, not an auth number (no auths in the last 60 days)"
    if pd.notna(r.get("maybe")):
        return "FIX - auth number not found. Did you mean: " + r["maybe"]
    return "FIX - auth number not found in CareRadius"
res["id_check"] = res.apply(_check, axis=1)
spark.createDataFrame(res[["ref_norm", "TAU_UID", "id_check"]].astype(str).replace("nan", None)) \
     .createOrReplaceTempView("_id_res")

# 4d. Everything about each resolved auth, plus plausibility warnings
spark.sql("""
CREATE OR REPLACE TEMP VIEW req_auths AS
WITH tcm AS (
  SELECT CAST(TCM_TAU_UID AS STRING) AS TAU_UID,
         CAST(MIN(TCM_DATE_ADMITTED) AS DATE)   AS admit_date,
         CAST(MAX(TCM_DATE_DISCHARGED) AS DATE) AS discharge_date
  FROM edp_silver.cr_tcm_tau_component GROUP BY 1
),
x AS (
  SELECT r.*, i.id_check, t.TAU_UID, t.tau_reference_number, t.member_uid, t.TAU_AUP_UID,
         t.TAU_STATUS_SUMMARY AS auth_status, t.TAU_POS_SUMMARY AS place_of_service, t.created, t.inp_flag,
         CAST(COALESCE(mb.MEM_ID, mmb.MEM_ID) AS STRING) AS DEERS_PATIENT_IDENTIFIER,
         CASE WHEN t.TAU_UID IS NULL THEN NULL
              WHEN COALESCE(apl.is_bh_auth, 0) = 1 THEN 'MH' ELSE 'Medical' END AS program,
         c.admit_date, c.discharge_date
  FROM cm_requests r
  JOIN _id_res i ON i.ref_norm = r.ref_norm
  LEFT JOIN tau_latest t ON t.TAU_UID = i.TAU_UID
  LEFT JOIN (SELECT DISTINCT AUP_UID, is_bh_auth FROM hhi_ds.auth_profile_lookup) apl ON apl.AUP_UID = t.TAU_AUP_UID
  LEFT JOIN (SELECT CAST(MEM_UID AS STRING) AS MEM_UID, MAX(MEM_ID) AS MEM_ID
             FROM hhi_ds.memeber_bridge GROUP BY 1) mb ON mb.MEM_UID = t.member_uid
  LEFT JOIN (SELECT CAST(MEM_UID AS STRING) AS MEM_UID, MAX(MEM_ID) AS MEM_ID
             FROM hhi_ds.med_memeber_bridge GROUP BY 1) mmb ON mmb.MEM_UID = t.member_uid
  LEFT JOIN tcm c ON c.TAU_UID = t.TAU_UID
)
SELECT x.*,
  CONCAT_WS('; ',
    CASE WHEN x.TAU_UID IS NOT NULL AND x.inp_flag = 0 THEN 'not an inpatient auth' END,
    CASE WHEN x.created < DATE_SUB(CURRENT_DATE(), 180) THEN CONCAT('auth created ', DATE_FORMAT(x.created, 'MM/dd/yyyy')) END,
    CASE WHEN x.cm_category <> '' AND x.program IS NOT NULL AND x.cm_category <> x.program
         THEN CONCAT('CM says ', x.cm_category, ', auth is ', x.program) END,
    CASE WHEN x.cm_discharge <> '' AND x.discharge_date IS NOT NULL
              AND ABS(DATEDIFF(x.discharge_date, TO_DATE(x.cm_discharge))) > 3
         THEN CONCAT('CM discharge ', x.cm_discharge, ' vs auth ', DATE_FORMAT(x.discharge_date, 'yyyy-MM-dd')) END
  ) AS warnings
FROM x
""")
display(spark.sql("SELECT SPLIT(id_check, ' - ')[0] AS id_check, COUNT(*) AS auths FROM req_auths GROUP BY 1 ORDER BY 2 DESC"))

# COMMAND ----------

# Cell 5: everything CareRadius already has or we already sent -> already_sent
def _uid(v):
    s = re.sub(r"\.0$", "", str(v).strip())
    return s if s and s.lower() not in ("nan", "none") else None

sent = []   # (TAU_UID, source, when, tier sent, reasons sent)
if CR_LOADED_PATH:
    sent += [(_uid(u), "In CareRadius table", None, None, None)
             for u in pd.read_excel(CR_LOADED_PATH, dtype=str)["TW_TAU_UID"] if _uid(u)]

def _read_cr_txt(text, source, when):
    hdr = None
    for line in text.splitlines():
        parts = line.split("|")
        if parts[0] == "H":
            hdr = parts[1:]
        elif parts[0] == "D" and hdr and "tau_uid" in hdr:
            row = dict(zip(hdr, parts[1:]))
            sent.append((_uid(row.get("tau_uid")), source, when, row.get("tier"), row.get("tier_reasons")))

for program, d in ARCHIVE_DIRS.items():
    try:
        files = dbutils.fs.ls(d)
    except Exception as e:
        print(f"Skipping {program} archive: {str(e)[:80]}")
        continue
    for f in files:
        when = pd.to_datetime(f.modificationTime, unit="ms")
        if f.name.endswith(".txt"):
            _read_cr_txt(dbutils.fs.head(f.path, 50_000_000), f"Archived CR file {f.name}", when)
        elif "All_Tiers" in f.name and f.name.endswith(".xlsx"):
            m = re.search(r"(\d{8})_(\d{4})", f.name)
            ts = pd.to_datetime("".join(m.groups()), format="%Y%m%d%H%M") if m else when
            if ts < pd.Timestamp(CR_FEED_START[program]):
                continue
            dbutils.fs.cp(f.path, f"file:/tmp/_mt_{f.name}")
            x = pd.read_excel(f"/tmp/_mt_{f.name}", dtype=str)
            if "auth_number" in x.columns:
                rc = next((c for c in x.columns if "reason" in c.lower()), None)
                for _, r in x.iterrows():
                    if _uid(r["auth_number"]):
                        sent.append((_uid(r["auth_number"]), f"Daily file {ts:%m/%d %H:%M}", ts,
                                     r.get("tier"), r.get(rc) if rc else None))

try:
    share = ShareDirectoryClient(account_url=FS_URL, share_name=FS_SHARE, directory_path=FS_DIR, credential=fs_cred)
    for item in share.list_directories_and_files():
        n = item["name"]
        if n.endswith(".txt") and ("CM_INHOME" in n or "CCTIERSAFETYINFO" in n):
            _read_cr_txt(share.get_file_client(n).download_file().readall().decode("utf-8", "replace"),
                         f"Fileshare {n}", None)
except Exception as e:
    print(f"Fileshare check failed: {str(e)[:120]}")

if spark.catalog.tableExists("hhi_ds.cm_manual_tier_sent_log"):
    for r in spark.table("hhi_ds.cm_manual_tier_sent_log").select("TAU_UID", "file_name", "run_ts", "tier",
                                                                  "tier_reasons").collect():
        sent.append((_uid(r.TAU_UID), f"Manual send {r.file_name}", r.run_ts, r.tier, r.tier_reasons))

sent_df = (pd.DataFrame(sent, columns=["TAU_UID", "source", "when", "sent_tier", "sent_reasons"])
             .dropna(subset=["TAU_UID"])
             .assign(_has_tier=lambda d: d["sent_tier"].notna())
             .sort_values(["_has_tier", "when"], ascending=[False, True], na_position="last")
             .drop_duplicates("TAU_UID").drop(columns="_has_tier"))
spark.createDataFrame(sent_df.astype(str).replace({"None": None, "nan": None})).createOrReplaceTempView("already_sent")

# Timestamps of the manual-send runs, so the diagnosis can ignore the ledger rows they wrote
_runs = (spark.table("hhi_ds.cm_manual_tier_sent_log").select("run_ts").distinct().toPandas()
         if spark.catalog.tableExists("hhi_ds.cm_manual_tier_sent_log") else pd.DataFrame({"run_ts": []}))
spark.createDataFrame(_runs.astype(str) if len(_runs) else pd.DataFrame({"run_ts": [""]})).createOrReplaceTempView("manual_runs")
print(f"{len(sent_df):,} auths already in CareRadius or already sent")

# COMMAND ----------

# Cell 5b (v4): auto Tier 1 inputs - same rules as the daily notebooks
#   auto_tier1      : auto Tier 1 dx on this auth, or on a prior admission in the daily window
#   nicu_hits       : Medical NICU admissions (infants only); skipped if the signals table doesn't exist
#   manual_lookback : prior facility stays (only escalates when lookback_rule is on)
spark.sql("""
CREATE OR REPLACE TEMP VIEW auto_tier1 AS
WITH req AS (
  SELECT DISTINCT TAU_UID, program, DEERS_PATIENT_IDENTIFIER AS DEERS, admit_date
  FROM req_auths
  WHERE TAU_UID IS NOT NULL AND DEERS_PATIENT_IDENTIFIER IS NOT NULL AND admit_date IS NOT NULL
),
codes AS (SELECT program, dx_prefix, label FROM hhi_ds.inhome_tier1_override_codes WHERE active),
mem AS (   -- every CareRadius member record for these members
  SELECT DISTINCT CAST(MEM_UID AS STRING) AS member_uid, CAST(MEM_ID AS STRING) AS DEERS
  FROM hhi_ds.memeber_bridge WHERE CAST(MEM_ID AS STRING) IN (SELECT DEERS FROM req)
  UNION
  SELECT DISTINCT CAST(MEM_UID AS STRING), CAST(MEM_ID AS STRING)
  FROM hhi_ds.med_memeber_bridge WHERE CAST(MEM_ID AS STRING) IN (SELECT DEERS FROM req)
),
auths AS (   -- the members' inpatient auths, requested ones included (same program rules as the daily scope)
  SELECT t.TAU_UID, m.DEERS, t.TAU_POS_SUMMARY AS pos,
         CASE WHEN COALESCE(apl.is_bh_auth, 0) = 1 THEN 'MH' ELSE 'Medical' END AS program
  FROM tau_latest t
  JOIN mem m ON m.member_uid = t.member_uid
  LEFT JOIN (SELECT DISTINCT AUP_UID, is_bh_auth FROM hhi_ds.auth_profile_lookup) apl ON apl.AUP_UID = t.TAU_AUP_UID
  WHERE t.inp_flag = 1 AND COALESCE(t.TAU_STATUS_SUMMARY, '') <> 'CXL'
),
adm AS (
  SELECT CAST(TCM_TAU_UID AS STRING) AS TAU_UID,
         CAST(MIN(CASE WHEN TCM_DATE_ADMITTED < '2099-01-01' THEN TCM_DATE_ADMITTED END) AS DATE) AS admit
  FROM edp_silver.cr_tcm_tau_component
  WHERE CAST(TCM_TAU_UID AS STRING) IN (SELECT TAU_UID FROM auths)
  GROUP BY 1
),
pdx AS (   -- primary diagnosis only (11/12 decision)
  SELECT CAST(tda.TDA_TAU_UID AS STRING) AS TAU_UID,
         UPPER(REPLACE(TRIM(MAX(CASE WHEN tda.TDA_SEQUENCE = 1 THEN d.DXC_CODE END)), '.', '')) AS dx
  FROM edp_silver.cr_tda_tau_diagnosis tda
  JOIN edp_silver.cr_dxc_diagnosis_code d ON d.DXC_UID = tda.TDA_DXC_UID
  WHERE CAST(tda.TDA_TAU_UID AS STRING) IN (SELECT TAU_UID FROM auths)
  GROUP BY 1
),
ov AS (   -- auths whose primary dx is an auto Tier 1 dx for their program
  SELECT a.TAU_UID, a.DEERS, a.program, ad.admit, CONCAT_WS('; ', SORT_ARRAY(COLLECT_SET(c.label))) AS label
  FROM auths a
  JOIN pdx p ON p.TAU_UID = a.TAU_UID
  JOIN codes c ON c.program = a.program AND p.dx LIKE CONCAT(c.dx_prefix, '%')
  LEFT JOIN adm ad ON ad.TAU_UID = a.TAU_UID
  WHERE a.program = 'MH' OR a.pos = 'Inpatient Hospital'
  GROUP BY a.TAU_UID, a.DEERS, a.program, ad.admit
)
SELECT r.TAU_UID,
       MAX(own.label)             AS own_override_label,
       MAX_BY(pr.label, pr.admit) AS prior_override_label,
       MAX(pr.admit)              AS prior_override_admit
FROM req r
LEFT JOIN ov own ON own.TAU_UID = r.TAU_UID
LEFT JOIN ov pr
  ON pr.DEERS = r.DEERS AND pr.program = r.program AND pr.TAU_UID <> r.TAU_UID
 AND pr.admit <= r.admit_date
 AND pr.admit >= DATE_SUB(r.admit_date, CASE r.program WHEN 'MH' THEN ${hhi.recency_days_mh} ELSE ${hhi.recency_days_med} END)
GROUP BY r.TAU_UID
""")

if spark.catalog.tableExists("hhi_ds.inhome_nicu_signals"):
    _dob = next((c for c in spark.table("edp_silver.cr_mem_member").columns
                 if any(k in c.upper() for k in ["DOB", "BIRTH"])), None)
    if _dob is None:
        raise Exception("No birth date column on edp_silver.cr_mem_member - the NICU age guard cannot run.")
    spark.conf.set("hhi.nicu_dob_col", _dob)
    spark.sql("""
CREATE OR REPLACE TEMP VIEW nicu_hits AS
WITH req AS (
  SELECT DISTINCT TAU_UID, member_uid, TAU_AUP_UID, admit_date
  FROM req_auths
  WHERE program = 'Medical' AND place_of_service = 'Inpatient Hospital' AND TAU_UID IS NOT NULL
),
sig AS (SELECT signal_type, UPPER(TRIM(signal_value)) AS v FROM hhi_ds.inhome_nicu_signals WHERE active),
tcp AS (
  SELECT CAST(tcm.TCM_TAU_UID AS STRING) AS TAU_UID, x.pxc_uid
  FROM edp_silver.cr_tcm_tau_component tcm
  JOIN edp_silver.cr_tcp_tcm_procedure tcp ON tcp.TCP_TCM_UID = tcm.TCM_UID
  LATERAL VIEW EXPLODE(ARRAY(tcp.TCP_PXC_UID_LOW_AUTHD, tcp.TCP_PXC_UID_LOW_REQD,
                             tcp.TCP_PXC_UID_HIGH_AUTHD, tcp.TCP_PXC_UID_HIGH_REQD)) x AS pxc_uid
  WHERE CAST(tcm.TCM_TAU_UID AS STRING) IN (SELECT TAU_UID FROM req)
),
proc AS (
  SELECT DISTINCT tcp.TAU_UID, UPPER(TRIM(px.PXC_CODE)) AS code
  FROM tcp JOIN edp_silver.cr_pxc_procedure_code px ON px.PXC_UID = tcp.pxc_uid
),
hits AS (
  SELECT p.TAU_UID FROM proc p
  JOIN sig s ON s.signal_type IN ('procedure', 'revenue')
            AND (p.code = s.v OR (p.code RLIKE '^[0-9]{3}$' AND LPAD(p.code, 4, '0') = s.v))
  UNION
  SELECT r.TAU_UID FROM req r
  JOIN edp_silver.cr_aup_authorization_profile aup ON aup.AUP_UID = r.TAU_AUP_UID
  JOIN sig s ON s.signal_type = 'profile' AND UPPER(TRIM(aup.AUP_CODE)) = s.v
  UNION
  SELECT r.TAU_UID FROM req r
  JOIN tau_latest t ON t.TAU_UID = r.TAU_UID
  JOIN sig s ON s.signal_type = 'referral_text' AND UPPER(COALESCE(t.TAU_REASON_FOR_REFERRAL, '')) LIKE CONCAT('%', s.v, '%')
),
dob AS (
  SELECT CAST(MEM_UID AS STRING) AS member_uid, MAX(CAST(${hhi.nicu_dob_col} AS DATE)) AS dob
  FROM edp_silver.cr_mem_member
  WHERE CAST(MEM_UID AS STRING) IN (SELECT member_uid FROM req)
  GROUP BY 1
)
SELECT DISTINCT h.TAU_UID
FROM hits h
JOIN req r ON r.TAU_UID = h.TAU_UID
LEFT JOIN dob d ON d.member_uid = r.member_uid
WHERE d.dob IS NULL OR r.admit_date IS NULL OR DATEDIFF(r.admit_date, d.dob) < 365   -- infants only (not the mother's record)
""")
else:
    print("hhi_ds.inhome_nicu_signals not found - NICU auto Tier 1 skipped")
    spark.sql("CREATE OR REPLACE TEMP VIEW nicu_hits AS SELECT CAST(NULL AS STRING) AS TAU_UID WHERE 1 = 0")

spark.sql("""
CREATE OR REPLACE TEMP VIEW manual_lookback AS
WITH idx AS (
  SELECT DISTINCT TAU_UID, DEERS_PATIENT_IDENTIFIER AS DEERS, admit_date AS admit
  FROM req_auths
  WHERE TAU_UID IS NOT NULL AND DEERS_PATIENT_IDENTIFIER IS NOT NULL AND admit_date IS NOT NULL
),
mem AS (
  SELECT DISTINCT CAST(MEM_UID AS STRING) AS member_uid, CAST(MEM_ID AS STRING) AS DEERS
  FROM hhi_ds.memeber_bridge WHERE CAST(MEM_ID AS STRING) IN (SELECT DEERS FROM idx)
  UNION
  SELECT DISTINCT CAST(MEM_UID AS STRING), CAST(MEM_ID AS STRING)
  FROM hhi_ds.med_memeber_bridge WHERE CAST(MEM_ID AS STRING) IN (SELECT DEERS FROM idx)
),
tau AS (   -- facility auths only, same settings as the daily lookback
  SELECT t.TAU_UID, m.DEERS, t.TAU_POS_SUMMARY AS setting
  FROM tau_latest t JOIN mem m ON m.member_uid = t.member_uid
  WHERE t.TAU_POS_SUMMARY IN ('Inpatient Hospital', 'Inpatient Psychiatric Facility',
                              'Residential Substance Use Treatment Center',
                              'Residential Substance Abuse Treatment Facility')
),
tcm AS (
  SELECT CAST(TCM_TAU_UID AS STRING) AS TAU_UID,
         CAST(MIN(CASE WHEN TCM_DATE_ADMITTED   < '2099-01-01' THEN TCM_DATE_ADMITTED   END) AS DATE) AS admit,
         CAST(MAX(CASE WHEN TCM_DATE_DISCHARGED < '2099-01-01' THEN TCM_DATE_DISCHARGED END) AS DATE) AS discharge,
         MAX(CASE WHEN TCM_AST_CODE IN ('A1','A6','A1AUTO','A6AUTO')
                    OR (TCM_AST_CODE <> 'CXL' AND COALESCE(TCM_INPATIENT_AUTHD_YN, TCM_INPATIENT_REQD_YN) = 'Y')
                  THEN 1 ELSE 0 END) AS inp_flag
  FROM edp_silver.cr_tcm_tau_component
  WHERE CAST(TCM_TAU_UID AS STRING) IN (SELECT TAU_UID FROM tau)
  GROUP BY 1
),
auths AS (
  SELECT t.DEERS, t.setting, k.admit, COALESCE(k.discharge, k.admit) AS stay_end_est
  FROM tau t JOIN tcm k ON k.TAU_UID = t.TAU_UID
  WHERE k.inp_flag = 1 AND k.admit IS NOT NULL AND k.admit <= DATE('${hhi.run_date}')
),
ordered AS (
  SELECT *, MAX(stay_end_est) OVER (PARTITION BY DEERS ORDER BY admit, stay_end_est
                                    ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prev_end
  FROM auths
),
numbered AS (
  SELECT *, SUM(CASE WHEN prev_end IS NULL OR admit > DATE_ADD(prev_end, 1) THEN 1 ELSE 0 END)
              OVER (PARTITION BY DEERS ORDER BY admit, stay_end_est ROWS UNBOUNDED PRECEDING) AS stay_seq
  FROM ordered
),
stays AS (
  SELECT DEERS, stay_seq, MIN(admit) AS stay_start, MAX(stay_end_est) AS stay_end
  FROM numbered GROUP BY DEERS, stay_seq
),
eps AS (
  SELECT DISTINCT CAST(DEERS_PATIENT_IDENTIFIER AS STRING) AS DEERS,
         CAST(EPISODE_START_DATE AS DATE) AS ep_start, CAST(EPISODE_END_DATE AS DATE) AS ep_end
  FROM hhi_silver.inpatient_hospital_episodes
  WHERE CAST(DEERS_PATIENT_IDENTIFIER AS STRING) IN (SELECT DEERS FROM idx)
),
stays_matched AS (
  SELECT s.DEERS, s.stay_seq, s.stay_start, s.stay_end, MAX(CASE WHEN e.DEERS IS NOT NULL THEN 1 ELSE 0 END) AS in_claims
  FROM stays s
  LEFT JOIN eps e ON e.DEERS = s.DEERS AND s.stay_start <= DATE_ADD(e.ep_end, 3) AND s.stay_end >= DATE_SUB(e.ep_start, 3)
  GROUP BY s.DEERS, s.stay_seq, s.stay_start, s.stay_end
),
agg AS (
  SELECT i.TAU_UID, COUNT(*) AS lb_prior_stays, SUM(CASE WHEN s.in_claims = 0 THEN 1 ELSE 0 END) AS lb_prior_stays_not_in_claims
  FROM idx i
  JOIN stays_matched s
    ON s.DEERS = i.DEERS AND s.stay_start < i.admit
   AND s.stay_end >= DATE_SUB(i.admit, ${hhi.lookback_days})
   AND NOT (i.admit BETWEEN s.stay_start AND DATE_ADD(s.stay_end, 1))   -- same stay as this auth
  GROUP BY i.TAU_UID
)
SELECT a.*,
  CASE '${hhi.lookback_rule}'
    WHEN 'flag'  THEN CASE WHEN a.lb_prior_stays > 0               THEN 1 ELSE 0 END
    WHEN 'dedup' THEN CASE WHEN a.lb_prior_stays_not_in_claims > 0 THEN 1 ELSE 0 END
    ELSE 0 END AS lookback_hit,
  CONCAT('Recent inpatient stay (last ', '${hhi.lookback_days}', ' days)') AS lookback_reason
FROM agg a
""")

print("auto Tier 1 on this auth:", spark.sql("SELECT COUNT(*) FROM auto_tier1 WHERE own_override_label IS NOT NULL").first()[0],
      "| from a prior admission:", spark.sql("SELECT COUNT(*) FROM auto_tier1 WHERE own_override_label IS NULL AND prior_override_label IS NOT NULL").first()[0],
      "| NICU:", spark.sql("SELECT COUNT(*) FROM nicu_hits").first()[0],
      "| lookback hits:", spark.sql("SELECT COUNT(*) FROM manual_lookback WHERE lookback_hit = 1").first()[0])

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 6 (v4): tier what still needs a tier, in the daily notebooks' order:
# MAGIC --   auto Tier 1 dx on this auth / NICU -> auto Tier 1 dx on a prior admission -> lookback -> risk model -> default Tier 3
# MAGIC CREATE OR REPLACE TEMP VIEW manual_tiers AS
# MAGIC WITH rs AS (
# MAGIC   SELECT CAST(DEERS_PATIENT_IDENTIFIER AS STRING) AS DEERS, MAX(Bene_risk_category) AS risk_category
# MAGIC   FROM hhi_ds.riskstratification_population GROUP BY 1
# MAGIC ),
# MAGIC mh_t AS (
# MAGIC   SELECT CAST(DEERS_PATIENT_IDENTIFIER AS STRING) AS DEERS, MIN(bh_inhome_priority_tier) AS tier
# MAGIC   FROM hhi_ds.bh_ip_tiered1 GROUP BY 1
# MAGIC ),
# MAGIC mh AS (   -- reasons row for the member's own tier
# MAGIC   SELECT t.DEERS, t.tier,
# MAGIC          MAX_BY(ARRAY_JOIN(r.tier_reasons, '^'), SIZE(r.tier_reasons))    AS reasons,
# MAGIC          MAX_BY(ARRAY_JOIN(r.reporting_flags, '^'), SIZE(r.tier_reasons)) AS flags
# MAGIC   FROM mh_t t
# MAGIC   LEFT JOIN hhi_ds.bh_tier_reasons r
# MAGIC     ON CAST(r.DEERS_PATIENT_IDENTIFIER AS STRING) = t.DEERS AND r.bh_inhome_priority_tier = t.tier
# MAGIC   GROUP BY t.DEERS, t.tier
# MAGIC ),
# MAGIC med AS (  -- fullest reason list for the member
# MAGIC   SELECT CAST(t.DEERS_PATIENT_IDENTIFIER AS STRING) AS DEERS, MIN(t.medical_inhome_priority_tier) AS tier,
# MAGIC          MAX_BY(ARRAY_JOIN(r.tier_reasons, '^'), SIZE(r.tier_reasons)) AS reasons
# MAGIC   FROM hhi_ds.medical_ip_tiered t
# MAGIC   LEFT JOIN hhi_ds.med_tier_reasons r ON r.DEERS_PATIENT_IDENTIFIER = t.DEERS_PATIENT_IDENTIFIER
# MAGIC   GROUP BY 1
# MAGIC ),
# MAGIC elig AS (
# MAGIC   SELECT 'MH' AS program, CAST(DEERS_PATIENT_IDENTIFIER AS STRING) AS DEERS FROM hhi_ds.bh_eligible_pop
# MAGIC   UNION SELECT 'Medical', CAST(DEERS_PATIENT_IDENTIFIER AS STRING) FROM hhi_ds.medical_ip_population
# MAGIC ),
# MAGIC base AS (
# MAGIC   SELECT a.*, s.source AS already_sent_via, s.sent_tier, s.sent_reasons, rs.risk_category, el.DEERS IS NOT NULL AS in_eligible_pop,
# MAGIC          CASE a.program WHEN 'MH' THEN mh.tier    ELSE med.tier    END AS model_tier,
# MAGIC          CASE a.program WHEN 'MH' THEN mh.reasons ELSE med.reasons END AS model_reasons,
# MAGIC          CASE a.program WHEN 'MH' THEN mh.flags   ELSE ''          END AS model_flags,
# MAGIC          au.own_override_label, au.prior_override_label, au.prior_override_admit,
# MAGIC          nh.TAU_UID IS NOT NULL                                  AS is_nicu,
# MAGIC          COALESCE(lb.lookback_hit, 0)                            AS lookback_hit,
# MAGIC          lb.lookback_reason
# MAGIC   FROM req_auths a
# MAGIC   LEFT JOIN already_sent s ON s.TAU_UID = a.TAU_UID
# MAGIC   LEFT JOIN rs  ON rs.DEERS  = a.DEERS_PATIENT_IDENTIFIER
# MAGIC   LEFT JOIN mh  ON mh.DEERS  = a.DEERS_PATIENT_IDENTIFIER
# MAGIC   LEFT JOIN med ON med.DEERS = a.DEERS_PATIENT_IDENTIFIER
# MAGIC   LEFT JOIN elig el ON el.program = a.program AND el.DEERS = a.DEERS_PATIENT_IDENTIFIER
# MAGIC   LEFT JOIN auto_tier1 au     ON au.TAU_UID = a.TAU_UID
# MAGIC   LEFT JOIN nicu_hits nh      ON nh.TAU_UID = a.TAU_UID
# MAGIC   LEFT JOIN manual_lookback lb ON lb.TAU_UID = a.TAU_UID
# MAGIC ),
# MAGIC b2 AS (
# MAGIC   SELECT b.*,
# MAGIC          NULLIF(CONCAT_WS('; ', b.own_override_label, CASE WHEN b.is_nicu THEN 'NICU admission' END), '') AS auto_label,
# MAGIC          COALESCE(b.model_tier, 'Tier 3') AS base_tier
# MAGIC   FROM base b
# MAGIC ),
# MAGIC b3 AS (   -- the lookback only counts when it raises the tier (same as the daily runs)
# MAGIC   SELECT b2.*, (b2.lookback_hit = 1 AND b2.base_tier <> 'Tier 1') AS lookback_raises
# MAGIC   FROM b2
# MAGIC )
# MAGIC SELECT b.*,
# MAGIC   CASE
# MAGIC     WHEN b.id_check LIKE 'FIX%'              THEN 'Check auth number'
# MAGIC     WHEN b.already_sent_via IS NOT NULL      THEN 'Already sent - no action'
# MAGIC     WHEN b.auth_status IN ('CXL')            THEN 'Cancelled auth - not sent'
# MAGIC     WHEN b.DEERS_PATIENT_IDENTIFIER IS NULL  THEN 'No member bridge match - tier by hand'
# MAGIC     ELSE 'Send now'
# MAGIC   END AS action,
# MAGIC   CASE
# MAGIC     WHEN b.auto_label IS NOT NULL OR b.prior_override_label IS NOT NULL THEN 'Tier 1'
# MAGIC     WHEN b.lookback_raises AND ('${hhi.lookback_bump}' = 'tier1' OR b.base_tier <> 'Tier 3') THEN 'Tier 1'
# MAGIC     WHEN b.lookback_raises                                               THEN 'Tier 2'
# MAGIC     ELSE b.base_tier
# MAGIC   END AS tier,
# MAGIC   CASE
# MAGIC     WHEN b.auto_label IS NOT NULL           THEN 'Auto Tier 1 - this auth'
# MAGIC     WHEN b.prior_override_label IS NOT NULL THEN 'Auto Tier 1 - prior admission'
# MAGIC     WHEN b.lookback_raises                  THEN 'Lookback'
# MAGIC     WHEN b.model_tier IS NOT NULL           THEN 'Risk model'
# MAGIC     ELSE 'Default Tier 3'
# MAGIC   END AS tier_source,
# MAGIC   CASE
# MAGIC     WHEN b.auto_label IS NOT NULL THEN CONCAT('Auto Tier 1: ', b.auto_label)
# MAGIC     WHEN b.prior_override_label IS NOT NULL
# MAGIC       THEN CONCAT('Auto Tier 1: ', b.prior_override_label, ' (from prior admission ',
# MAGIC                   DATE_FORMAT(b.prior_override_admit, 'MM/dd/yyyy'), ')')
# MAGIC     WHEN b.lookback_raises        THEN CONCAT('Escalated: ', b.lookback_reason)
# MAGIC     WHEN b.model_tier IS NOT NULL THEN COALESCE(b.model_reasons, '')
# MAGIC     WHEN b.risk_category IS NULL  THEN 'Not in risk stratification population - default Tier 3'
# MAGIC     WHEN b.risk_category NOT IN ('Highly complex', 'High risk', 'Moderate risk')
# MAGIC       THEN CONCAT(b.risk_category, ' - default Tier 3')
# MAGIC     WHEN b.program = 'MH' THEN 'No prior MH utilization in claims - default Tier 3'
# MAGIC     ELSE 'No prior qualifying medical IP in claims - default Tier 3'
# MAGIC   END AS tier_reasons,
# MAGIC   COALESCE(b.model_flags, '') AS reporting_flags
# MAGIC FROM b3 b;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 6b: why the daily model missed each auth (the diagnosis-notebook checks, for every tracker auth at once)
# MAGIC -- Pipeline tables (scope / window / flagged / output) are rebuilt each run, so those columns reflect the LATEST run.
# MAGIC CREATE OR REPLACE TEMP VIEW auth_diag AS
# MAGIC WITH ids AS (SELECT DISTINCT TAU_UID FROM manual_tiers WHERE TAU_UID IS NOT NULL),
# MAGIC dx AS (
# MAGIC   SELECT CAST(tda.TDA_TAU_UID AS STRING)                                AS TAU_UID,
# MAGIC          MAX(CASE WHEN tda.TDA_SEQUENCE = 1 THEN d.DXC_CODE END)         AS primary_dx,
# MAGIC          MAX(CASE WHEN tda.TDA_SEQUENCE = 1 THEN d.DXC_DESC_DISPLAY END) AS primary_dx_desc,
# MAGIC          CONCAT_WS(', ', SORT_ARRAY(COLLECT_SET(d.DXC_CODE)))            AS all_dx,
# MAGIC          CONCAT_WS(', ', SORT_ARRAY(COLLECT_SET(cc.category)))           AS cc_categories,
# MAGIC          COUNT(DISTINCT d.DXC_CODE)                                      AS dx_count
# MAGIC   FROM edp_silver.cr_tda_tau_diagnosis tda
# MAGIC   JOIN edp_silver.cr_dxc_diagnosis_code d ON tda.TDA_DXC_UID = d.DXC_UID
# MAGIC   LEFT JOIN hhi_ds.cc_medical_dx_codes cc ON UPPER(REPLACE(TRIM(d.DXC_CODE), '.', '')) = cc.dxc_code
# MAGIC   WHERE CAST(tda.TDA_TAU_UID AS STRING) IN (SELECT TAU_UID FROM ids)
# MAGIC   GROUP BY 1
# MAGIC ),
# MAGIC led AS (   -- ledger rows written by the daily runs only (manual sends also write the ledger)
# MAGIC   SELECT 'MH' AS program, CAST(TAU_UID AS STRING) AS TAU_UID, MIN(known_at_selection_date) AS ledger_date
# MAGIC   FROM hhi_ds.bh_inhome_selection_ledger_auths
# MAGIC   WHERE DATE_FORMAT(selection_run_ts, 'yyyy-MM-dd HH:mm:ss') NOT IN (SELECT run_ts FROM manual_runs)
# MAGIC   GROUP BY 2
# MAGIC   UNION ALL
# MAGIC   SELECT 'Medical', CAST(TAU_UID AS STRING), MIN(known_at_selection_date)
# MAGIC   FROM hhi_ds.med_inhome_selection_ledger_auths
# MAGIC   WHERE DATE_FORMAT(selection_run_ts, 'yyyy-MM-dd HH:mm:ss') NOT IN (SELECT run_ts FROM manual_runs)
# MAGIC   GROUP BY 2
# MAGIC ),
# MAGIC funnel AS (
# MAGIC   SELECT 'MH' AS program, 'scope' AS stage, CAST(TAU_UID AS STRING) AS TAU_UID FROM hhi_ds.auth_scope
# MAGIC   UNION SELECT 'MH', 'window',  CAST(TAU_UID AS STRING) FROM hhi_ds.bh_inpatient_auths
# MAGIC   UNION SELECT 'MH', 'flagged', CAST(TAU_UID AS STRING) FROM hhi_ds.bh_inpatient_auths_flagged
# MAGIC   UNION SELECT 'MH', 'output',  CAST(auth_number AS STRING) FROM hhi_ds.bh_inhome_all_tiered_members
# MAGIC   UNION SELECT 'Medical', 'scope',   CAST(TAU_UID AS STRING) FROM hhi_ds.med_auth_scope
# MAGIC   UNION SELECT 'Medical', 'window',  CAST(TAU_UID AS STRING) FROM hhi_ds.medical_inpatient_auths
# MAGIC   UNION SELECT 'Medical', 'flagged', CAST(TAU_UID AS STRING) FROM hhi_ds.medical_inpatient_auths_flagged
# MAGIC   UNION SELECT 'Medical', 'output',  CAST(auth_number AS STRING) FROM hhi_ds.med_inhome_all_tiered_members
# MAGIC ),
# MAGIC f AS (
# MAGIC   SELECT program, TAU_UID,
# MAGIC          MAX(stage = 'scope') AS in_scope, MAX(stage = 'window') AS in_window_now,
# MAGIC          MAX(stage = 'flagged') AS in_flagged_now, MAX(stage = 'output') AS in_output_now
# MAGIC   FROM funnel WHERE TAU_UID IN (SELECT TAU_UID FROM ids) GROUP BY 1, 2
# MAGIC ),
# MAGIC x AS (
# MAGIC   SELECT m.*, d.primary_dx, d.primary_dx_desc, d.all_dx, COALESCE(d.cc_categories, '') AS cc_categories,
# MAGIC          COALESCE(d.dx_count, 0) AS dx_count, COALESCE(mp.is_med_auth, 0) AS is_med_auth,
# MAGIC          l.ledger_date, COALESCE(f.in_scope, FALSE) AS in_scope, COALESCE(f.in_window_now, FALSE) AS in_window_now,
# MAGIC          COALESCE(f.in_flagged_now, FALSE) AS in_flagged_now, COALESCE(f.in_output_now, FALSE) AS in_output_now,
# MAGIC          DATEDIFF(m.created, m.admit_date) AS days_admit_to_auth,
# MAGIC          CASE m.program WHEN 'MH' THEN ${hhi.recency_days_mh} ELSE ${hhi.recency_days_med} END AS window_days,
# MAGIC          DATE(CASE m.program WHEN 'MH' THEN '${hhi.feed_start_mh}' ELSE '${hhi.feed_start_med}' END) AS feed_start
# MAGIC   FROM manual_tiers m
# MAGIC   LEFT JOIN dx d ON d.TAU_UID = m.TAU_UID
# MAGIC   LEFT JOIN (SELECT DISTINCT AUP_UID, is_med_auth FROM hhi_ds.med_auth_profile_lookup) mp ON mp.AUP_UID = m.TAU_AUP_UID
# MAGIC   LEFT JOIN led l ON l.program = m.program AND l.TAU_UID = m.TAU_UID
# MAGIC   LEFT JOIN f     ON f.program = m.program AND f.TAU_UID = m.TAU_UID
# MAGIC )
# MAGIC SELECT x.*,
# MAGIC   CASE
# MAGIC     WHEN x.id_check LIKE 'FIX%'          THEN 'Auth number problem - see id_check'
# MAGIC     WHEN x.already_sent_via IS NOT NULL  THEN CONCAT('Not missed - already sent (', x.already_sent_via, ')')
# MAGIC     WHEN x.auth_status IN ('CXL')        THEN 'Cancelled auth'
# MAGIC     -- scope
# MAGIC     WHEN x.program = 'Medical' AND COALESCE(x.place_of_service, '') <> 'Inpatient Hospital'
# MAGIC       THEN CONCAT('Outside Medical scope - place of service is ', COALESCE(x.place_of_service, 'blank'), ' (scope is Inpatient Hospital only)')
# MAGIC     WHEN x.program = 'Medical' AND x.is_med_auth <> 1
# MAGIC       THEN 'Outside Medical scope - auth profile not on the medical profile list'
# MAGIC     WHEN x.program = 'Medical' AND x.dx_count = 0
# MAGIC       THEN 'Outside Medical scope - no diagnosis on the auth'
# MAGIC     WHEN x.program = 'Medical' AND x.cc_categories = '' AND NOT x.is_nicu
# MAGIC       THEN CONCAT('Outside Medical scope - no diagnosis on the CC code list (primary ',
# MAGIC                   COALESCE(x.primary_dx, '?'), ' ', COALESCE(x.primary_dx_desc, ''), ')')
# MAGIC     WHEN NOT x.in_scope
# MAGIC       THEN CONCAT('Outside ', x.program, ' scope - excluded by the scope cell (check profile / filters)')
# MAGIC     -- timing / data
# MAGIC     WHEN x.admit_date IS NULL OR x.inp_flag = 0
# MAGIC       THEN 'No admit date or not flagged inpatient in CareRadius yet'
# MAGIC     WHEN x.admit_date > CURRENT_DATE()
# MAGIC       THEN 'Future admit date - held until the admission starts'
# MAGIC     WHEN x.ledger_date IS NOT NULL AND x.ledger_date <= DATE('${hhi.go_live}')
# MAGIC       THEN 'Stay began before go-live - recorded at launch, never tiered'
# MAGIC     WHEN x.ledger_date IS NOT NULL AND x.ledger_date < x.feed_start
# MAGIC       THEN CONCAT('Tiered ', x.ledger_date, ', before the CareRadius feed started - SharePoint only')
# MAGIC     WHEN x.ledger_date IS NOT NULL
# MAGIC       THEN CONCAT('Processed ', x.ledger_date, ' but never reached CareRadius (file step, or member already sent that day)')
# MAGIC     WHEN x.created >= DATE_SUB(CURRENT_DATE(), 1)
# MAGIC       THEN 'Arrived after the last run - would go out on the next run'
# MAGIC     WHEN x.days_admit_to_auth > x.window_days
# MAGIC       THEN CONCAT('Entered ', x.days_admit_to_auth, ' days after admit - outside the ', x.window_days, '-day window')
# MAGIC     WHEN x.in_window_now
# MAGIC       THEN 'In the window now - should go out on the next run'
# MAGIC     ELSE 'Was in the window but never processed - late admit date / inpatient flag or a failed run (see landing check)'
# MAGIC   END AS why_missed
# MAGIC FROM x;
# MAGIC
# MAGIC SELECT program, why_missed, COUNT(*) AS auths
# MAGIC FROM auth_diag
# MAGIC GROUP BY 1, 2
# MAGIC ORDER BY 1, 3 DESC;

# COMMAND ----------

# Cell 7: preview + status workbook for CM (DBFS, and SharePoint if status_sp_folder is set)
mt = spark.table("auth_diag").toPandas()
send = mt[mt["action"] == "Send now"]

print(mt["action"].value_counts().to_string(), "\n")
if len(send):
    print(send.groupby(["program", "tier"]).size().unstack(fill_value=0).to_string(), "\n")
    print(send.groupby(["program", "tier_source"]).size().unstack(fill_value=0).to_string(), "\n")
print(f"Sent with a warning: {(send['warnings'] != '').sum()}")

# Final output: what is being sent this run, with its tier, reasons and why the model missed it
final_cols = ["program", "tau_reference_number", "TAU_UID", "DEERS_PATIENT_IDENTIFIER", "tier", "tier_reasons",
              "tier_source", "model_tier",
              "why_missed", "risk_category", "in_eligible_pop", "primary_dx", "primary_dx_desc", "cc_categories",
              "place_of_service", "admit_date", "discharge_date", "days_admit_to_auth", "priority", "warnings"]
final_output = send[final_cols].sort_values(["program", "tier", "tau_reference_number"])
print("FINAL OUTPUT - auths being sent this run")
if final_output.empty:
    print("(nothing to send - everything on the tracker is already sent or needs a fix)")
else:
    display(final_output)

status_cols = ["auth_as_listed", "tau_reference_number", "action", "why_missed", "id_check", "warnings", "tier",
               "tier_reasons", "tier_source", "already_sent_via", "cm_category", "program", "departments", "priority", "first_added",
               "place_of_service", "auth_status", "admit_date", "discharge_date", "cm_discharge",
               "primary_dx", "primary_dx_desc", "cc_categories", "notes"]
status = mt[status_cols].copy()
# Already sent: show the tier that actually went out. Everything else that isn't being sent: leave blank.
sent_mask = status["action"] == "Already sent - no action"
status.loc[sent_mask, "tier"] = mt.loc[sent_mask, "sent_tier"].fillna("(not recorded)")
status.loc[sent_mask, "tier_reasons"] = mt.loc[sent_mask, "sent_reasons"].fillna("")
status.loc[~sent_mask & (status["action"] != "Send now"), ["tier", "tier_reasons", "tier_source"]] = ""
status.loc[sent_mask, "tier_source"] = ""
order = {"Check auth number": 0, "Send now": 1, "No member bridge match - tier by hand": 2,
         "Cancelled auth - not sent": 3, "Already sent - no action": 4}
status = status.sort_values(["action", "program", "tier"], key=lambda s: s.map(order) if s.name == "action" else s)
display(status)

status_name = f"CM_manual_tier_status_{run_ts:%Y%m%d_%H%M}.xlsx"
with pd.ExcelWriter(f"/tmp/{status_name}", engine="openpyxl") as xw:
    status.to_excel(xw, sheet_name="Status", index=False)
    final_output.to_excel(xw, sheet_name="Sent this run", index=False)
    status[status["action"] == "Check auth number"].to_excel(xw, sheet_name="Fix these auth numbers", index=False)
    (mt.groupby(["program", "why_missed"]).size().reset_index(name="auths")
       .to_excel(xw, sheet_name="Why missed (summary)", index=False))
dbutils.fs.cp(f"file:/tmp/{status_name}", f"dbfs:/FileStore/cm_manual_tiering/{status_name}")
if STATUS_SP_FOLDER:
    write_single_file(STATUS_SP_FOLDER, "/tmp", status_name)
print(f"Status workbook: {status_name}")

# COMMAND ----------

# Cell 8: WRITE - CR files, send log, ledgers (only when write = true)
if WRITE and len(send) > MAX_SEND:
    raise RuntimeError(f"{len(send)} auths to send is over max_send={MAX_SEND}. Check the status workbook, "
                       f"then rerun with a higher max_send if it's expected.")

cc_cols = ["member_uid", "tau_reference_number", "tau_uid", "tier_timestamp", "tier", "tier_reasons", "reporting_flags"]
LEDGER = {"MH": "hhi_ds.bh_inhome_selection_ledger_auths", "Medical": "hhi_ds.med_inhome_selection_ledger_auths"}
written = []

for program, code in [("MH", "MH"), ("Medical", "MED")]:
    rows = send[send["program"] == program].copy()
    if rows.empty:
        continue
    rows["tau_uid"] = rows["TAU_UID"]
    rows["tier_timestamp"] = run_ts.strftime("%m/%d/%Y %H:%M:%S")
    out = rows[cc_cols].fillna("")
    file_name = f"P_CM_INHOME_{code}_{run_ts:%Y%m%d%H%M%S}.txt"
    print(f"{program}: {len(out):,} rows -> {file_name}")
    if not WRITE:
        continue

    lines = ["H|" + "|".join(cc_cols)] + \
            ["D|" + "|".join(str(v).replace("|", " ") for v in r) for r in out.itertuples(index=False)]
    with open(f"/tmp/{file_name}", "w", newline="") as fh:
        fh.write("\n".join(lines))
    dbutils.fs.cp(f"file:/tmp/{file_name}", f"{ARCHIVE_DIRS[program]}/{file_name}")
    write_to_fileshare("/tmp", file_name)

    log = rows.assign(program=program, file_name=file_name, run_ts=run_ts_str)[
        ["run_ts", "program", "file_name", "TAU_UID", "tau_reference_number", "DEERS_PATIENT_IDENTIFIER",
         "tier", "tier_reasons", "auth_as_listed", "first_added"]].astype(str)
    spark.createDataFrame(log).write.mode("append").saveAsTable("hhi_ds.cm_manual_tier_sent_log")

    # Results history: the full diagnosis for every auth sent (for trend reporting on why auths get missed)
    hist = final_output[final_output["program"] == program].assign(run_ts=run_ts_str, file_name=file_name).astype(str)
    spark.createDataFrame(hist).write.mode("append").option("mergeSchema", "true") \
         .saveAsTable("hhi_ds.cm_manual_tier_results")

    spark.createDataFrame(rows[["DEERS_PATIENT_IDENTIFIER", "TAU_UID", "tau_reference_number", "admit_date"]]
                          .astype(str)).createOrReplaceTempView("_manual_ledger")
    spark.sql(f"""
        INSERT INTO {LEDGER[program]}
          (DEERS_PATIENT_IDENTIFIER, TAU_UID, Tau_reference_number, auth_admit_date, known_at_selection_date, selection_run_ts)
        SELECT m.DEERS_PATIENT_IDENTIFIER, m.TAU_UID, m.tau_reference_number,
               TRY_CAST(NULLIF(m.admit_date, 'None') AS DATE), DATE('{run_ts:%Y-%m-%d}'), TIMESTAMP('{run_ts_str}')
        FROM _manual_ledger m
        LEFT ANTI JOIN {LEDGER[program]} l ON l.TAU_UID = m.TAU_UID
    """)
    written.append(file_name)

print("Written:", written if WRITE else "nothing (write = false)")

# COMMAND ----------

# Cell 9 (optional, landing_check = true): when did each unexplained auth, its admit date and discharge date land in EDP?
# Uses Delta time travel, so it's slow; it only runs for auths whose why_missed starts with "Was in the window".
if LANDING_CHECK:
    from pyspark.sql import functions as F
    uids = [u for u in mt.loc[mt["why_missed"].fillna("").str.startswith("Was in the window"), "TAU_UID"].dropna()]
    if not uids:
        print("Nothing to check")
    else:
        since = (pd.Timestamp(run_ts.date()) - pd.Timedelta(days=60)).strftime("%Y-%m-%d")
        uid_list = ",".join(uids)
        first = {}
        def _versions(tbl):
            return (spark.sql(f"DESCRIBE HISTORY {tbl}").filter(F.col("timestamp") >= since)
                    .orderBy("version").select("version", "timestamp").collect())
        for h in _versions("edp_silver.cr_tau_treatment_authorization"):
            try:
                for r in spark.sql(f"""SELECT DISTINCT TAU_UID FROM edp_silver.cr_tau_treatment_authorization
                                       VERSION AS OF {h.version} WHERE TAU_UID IN ({uid_list})""").collect():
                    first.setdefault((str(r.TAU_UID), "1_auth_landed"), h.timestamp)
            except Exception as e:
                print(f"TAU v{h.version} unavailable: {str(e)[:80]}")
        for h in _versions("edp_silver.cr_tcm_tau_component"):
            try:
                for r in spark.sql(f"""SELECT TCM_TAU_UID, MIN(TCM_DATE_ADMITTED) AS admit, MAX(TCM_DATE_DISCHARGED) AS disch
                                       FROM edp_silver.cr_tcm_tau_component VERSION AS OF {h.version}
                                       WHERE TCM_TAU_UID IN ({uid_list}) GROUP BY TCM_TAU_UID""").collect():
                    if r.admit is not None:
                        first.setdefault((str(r.TCM_TAU_UID), "2_admit_landed"), h.timestamp)
                    if r.disch is not None:
                        first.setdefault((str(r.TCM_TAU_UID), "3_disch_landed"), h.timestamp)
            except Exception as e:
                print(f"TCM v{h.version} unavailable: {str(e)[:80]}")
        land = pd.DataFrame([(k[0], k[1], v) for k, v in first.items()], columns=["TAU_UID", "event", "ts"])
        land["ts"] = pd.to_datetime(land["ts"]).dt.tz_localize("UTC").dt.tz_convert("America/Phoenix")
        land = land.pivot(index="TAU_UID", columns="event", values="ts").reset_index()
        display(land.merge(mt[["TAU_UID", "tau_reference_number", "admit_date", "created"]], on="TAU_UID", how="left"))
        print("Read it: if 2_admit_landed is more than recency_days after the admit date, the admit date arrived late. "
              "If everything landed inside the window, look for a failed or skipped run on those days.")