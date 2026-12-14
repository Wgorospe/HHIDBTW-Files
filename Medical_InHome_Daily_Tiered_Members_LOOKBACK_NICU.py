# Databricks notebook source
# MAGIC %md
# MAGIC # Medical In-home Daily Tiered Members - WITH TIER 1 OVERRIDES (11/10) + AUTH LOOKBACK + NICU (12/03)
# MAGIC Copy of the production notebook with these changes only (search `override` / `11/10` to find them):
# MAGIC 1. New cell builds the auth-level override table before the flagged table
# MAGIC 2. Flagged table: override auths are Tier 1; original tier kept as `model_tier`
# MAGIC 3. Tiered members: tier rolled up by rank, not MAX() of text; override auth is the representative auth
# MAGIC 4. Scope reads `hhi_ds.cc_medical_dx_codes_v2` (original list + 11/10 additions)
# MAGIC 5. Members outside the eligible risk population are kept when an override hits (default Tier 3 for
# MAGIC    everyone else is behind the `med_default_tier3` widget, default false - decision pending)
# MAGIC 6. Output files: tier reasons start with `Auto Tier 1: <diagnosis>` for override members
# MAGIC
# MAGIC **12/03 additions** (search `12/03`):
# MAGIC 7. NICU admissions (Lisa 12/02): new cell builds `hhi_ds.med_nicu_auths` from the signals in
# MAGIC    `hhi_ds.inhome_nicu_signals` (04 setup notebook). NICU auths enter scope without a CC diagnosis and
# MAGIC    are added to the override table as `Auto Tier 1: NICU admission`
# MAGIC 8. Lookback widgets (`lookback_rule` off/dedup/flag, `lookback_days`, `lookback_bump`) - default OFF
# MAGIC 9. New cell builds `hhi_ds.med_auth_lookback` (prior facility stays, merged and matched to claims)
# MAGIC 10. Flagged table: override > lookback escalation > model tier; adds `lookback_label` and `lb_*` columns
# MAGIC 11. Tiered members: the auth that set the tier is the representative auth
# MAGIC 12. Output files: tier reasons start with `Escalated: Recent inpatient stay (last N days)` when the lookback raised the tier
# MAGIC
# MAGIC **12/11 fix** (search `12/11`) - a 12/4 Tier 1 landed on a member's older November auth instead of the new December one:
# MAGIC 13. Tiered members: the auth sent is the member's newest admission (same admit date: the unprocessed auth).
# MAGIC     **12/14:** if that newest admission was already processed (a late-landing older auth triggered the run), the member is
# MAGIC     skipped (`skip - new auth is older than an admission already tiered`) - no second task on an admission CM already has.
# MAGIC     The member's tier still uses all auths in the 120-day scan window, so an override on an earlier admission carries forward.
# MAGIC 14. Output files: when an override or the lookback set the tier, only that reason is shown (no contradicting
# MAGIC     "Did not meet Tier 1 or Tier 2 criteria"). An override from another admission reads `Auto Tier 1: <dx> (from prior admission MM/dd/yyyy)`
# MAGIC 15. Safety check before the ledger commit: stops the run if any output row points at an auth that is not new this run

# COMMAND ----------

# %sql
# -- Seed auths older than 7 days. Adjust the 7 to control how much backlog
# -- surfaces on the first production run.
# INSERT INTO hhi_ds.med_inhome_selection_ledger_auths
# SELECT DISTINCT
#   CAST(DEERS_PATIENT_IDENTIFIER AS STRING),
#   CAST(TAU_UID AS STRING),
#   CAST(auth_admit_date AS DATE),
#   CURRENT_DATE(),
#   CURRENT_TIMESTAMP()
# FROM hhi_ds.medical_inpatient_auths
# WHERE CAST(auth_admit_date AS DATE) < DATE_SUB(CURRENT_DATE(), 7)

# COMMAND ----------

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

dbutils.widgets.text("run_date", "", "Run date (yyyy-MM-dd, blank = today)")
_run_date_raw = dbutils.widgets.get("run_date").strip()
run_ts = datetime.now(ZoneInfo("America/Phoenix"))
run_date = run_ts.date() if _run_date_raw == "" else datetime.strptime(_run_date_raw, "%Y-%m-%d").date()
run_ts_str = run_ts.strftime("%Y-%m-%d %H:%M:%S")
date_str = run_ts.strftime("%Y%m%d_%H%M")


# Exposed to SQL cells as ${hhi.run_date} etc.
spark.conf.set("hhi.run_date", run_date.isoformat())
spark.conf.set("hhi.run_ts", run_ts_str)

# 11/10: default Tier 3 for members outside the eligible risk population (decision pending - keep false)
dbutils.widgets.dropdown("med_default_tier3", "false", ["true", "false"], "Default Tier 3 for non-eligible members")
spark.conf.set("hhi.med_default_tier3", dbutils.widgets.get("med_default_tier3").strip().lower())

# 12/03: auth lookback window (Nasim 11/30). Escalates members who had a facility inpatient stay in
# CareRadius shortly before this admission. Default is OFF until the rule is signed off.
#   off   = no escalation
#   dedup = count only stays risk strat has not seen yet (no matching claims episode) - no double counting
#   flag  = count any facility stay in the window
dbutils.widgets.dropdown("lookback_rule", "off", ["off", "dedup", "flag"], "Lookback rule")
dbutils.widgets.text("lookback_days", "90", "Lookback window (days)")
dbutils.widgets.dropdown("lookback_bump", "one_tier", ["one_tier", "tier1"], "Lookback escalation")
spark.conf.set("hhi.lookback_rule", dbutils.widgets.get("lookback_rule").strip().lower())
spark.conf.set("hhi.lookback_days", str(int(dbutils.widgets.get("lookback_days").strip() or "90")))
spark.conf.set("hhi.lookback_bump", dbutils.widgets.get("lookback_bump").strip().lower())

print(f"run_date       : {run_date}")
print(f"run timestamp  : {run_ts_str}")
print(f"output table   : hhi_ds.tiered_members")
print(f"lookback       : rule={spark.conf.get('hhi.lookback_rule')}, days={spark.conf.get('hhi.lookback_days')}, bump={spark.conf.get('hhi.lookback_bump')}")

# COMMAND ----------

# MAGIC %run "../../../HHI-AzureDatabricks/utils/Create_secret_client"

# COMMAND ----------

from azure.storage.fileshare import ShareDirectoryClient

dbutils.widgets.text("fs_env", "prd")
fs_env = dbutils.widgets.get("fs_env")

FS_ACCOUNT = f"adledp{fs_env}t4usaz"
FS_SHARE = f"fileshare-edp-{fs_env}-t4-usaz"
FS_DIR = "case-management-care-radius-daily-fileshare"
FS_URL = f"https://{FS_ACCOUNT}.file.core.usgovcloudapi.net"

fs_cred = client.get_secret("edp-fileshare-sas").value

# COMMAND ----------

# MAGIC %md
# MAGIC #Reference lookups
# MAGIC
# MAGIC Small dimension rebuilds from edp_silver

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Map internal diagnosis UID to actual diagnosis code
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_dx_lookup AS
# MAGIC SELECT DISTINCT
# MAGIC   DXC_UID,
# MAGIC   DXC_CODE,
# MAGIC   DXC_TYPE,
# MAGIC   DXC_DESC_DISPLAY
# MAGIC FROM edp_silver.cr_dxc_diagnosis_code;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Maps internal procedure UID to actual procedure code and type
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_procedure_lookup AS
# MAGIC SELECT DISTINCT
# MAGIC   PXC_UID,
# MAGIC   PXC_CODE,
# MAGIC   PXC_TYPE,
# MAGIC   PXC_DESC_DISPLAY
# MAGIC FROM edp_silver.cr_pxc_procedure_code;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Classifies auths as behavioral health via profile category
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_auth_profile_lookup AS
# MAGIC SELECT DISTINCT
# MAGIC   aup.AUP_UID,
# MAGIC   aup.AUP_CODE,
# MAGIC   pc.PROFILE_CATEGORY,
# MAGIC   CASE WHEN pc.PROFILE_CATEGORY = 'BH' THEN 1 ELSE 0 END AS is_bh_auth,
# MAGIC   CASE WHEN pc.PROFILE_CATEGORY = 'BH' THEN 0 ELSE 1 END AS is_med_auth
# MAGIC FROM edp_silver.cr_aup_authorization_profile aup
# MAGIC LEFT JOIN edp_silver.cr_tw_profile_category pc
# MAGIC   ON aup.AUP_CODE = pc.AUP_CODE;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM HHI_DS.med_auth_profile_lookup

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   TAU_POS_SUMMARY,
# MAGIC   COUNT(DISTINCT TAU_UID)     AS auths,
# MAGIC   COUNT(DISTINCT TAU_MEM_UID) AS members
# MAGIC FROM edp_silver.cr_tau_treatment_authorization
# MAGIC GROUP BY TAU_POS_SUMMARY
# MAGIC ORDER BY auths DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- MEM_ID (DEERS_PATIENT_IDENTIFIER) <-> MEM_UID (on auths)
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_memeber_bridge AS
# MAGIC SELECT DISTINCT
# MAGIC   MEM_UID,
# MAGIC   MEM_ID
# MAGIC FROM edp_silver.cr_mem_member;

# COMMAND ----------

# MAGIC %md
# MAGIC #Scope daily auth
# MAGIC
# MAGIC Downstream is restricted to `TAU_UID`s, so `edp_silver` component / procedure / diagnosis tables are never scanned in full.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Care Coordination medical diagnosis codelist
# MAGIC
# MAGIC Read from `hhi_ds.cc_medical_dx_codes_v2`, built once by the **Setup: Care Coordination Medical
# MAGIC Diagnosis Codelist** notebook. Source is `Care_Coordination_Medical_Diagnostic_Codes_1_26_26_4.xlsx`,
# MAGIC sheet **CC List_Med Surg**.
# MAGIC
# MAGIC This drives which authorizations enter the pipeline at all. Per the 8/6 discussion with Nasim, the
# MAGIC problem was that we were flagging members whose *claims history* looked medical but whose
# MAGIC *authorization* was for something unrelated - so CareRadius had no case for them. Authorizations are
# MAGIC now subset to those carrying at least one of these diagnoses BEFORE any tiering happens.
# MAGIC
# MAGIC Codes are stored normalized (uppercase, decimal points stripped) and matched against normalized
# MAGIC `DXC_CODE`, since the two sources format ICD-10 differently.
# MAGIC
# MAGIC If the cell below fails or returns an unexpected count, run the setup notebook before continuing -
# MAGIC a missing or stale codelist silently changes who gets flagged.

# COMMAND ----------

if not spark.catalog.tableExists("hhi_ds.cc_medical_dx_codes_v2"):
    raise Exception(
        "hhi_ds.cc_medical_dx_codes_v2 does not exist. "
        "Run the 'Setup: Care Coordination Medical Diagnosis Codelist' notebook first."
    )

_cc = spark.sql("""
    SELECT COUNT(*) AS codes, COUNT(DISTINCT category) AS categories
    FROM hhi_ds.cc_medical_dx_codes_v2
""").collect()[0]

if _cc["codes"] == 0:
    raise Exception("hhi_ds.cc_medical_dx_codes_v2 is empty. Re-run the setup notebook.")

print(f"codelist: {_cc['codes']:,} codes across {_cc['categories']} categories")

# COMMAND ----------

# MAGIC %md
# MAGIC ## NICU admissions (12/03, Lisa 12/02)
# MAGIC Newborns score low because they have no claims history, but a NICU admission is itself a red flag. Auths that
# MAGIC match any **active** signal in `hhi_ds.inhome_nicu_signals` (built and checked in the
# MAGIC `04_Setup_NICU_Signals` notebook) enter scope without a CC diagnosis and are forced to Tier 1 through the
# MAGIC override table, with the reason `Auto Tier 1: NICU admission`.
# MAGIC
# MAGIC Signal types: `procedure` (CPT neonatal intensive care), `revenue` (nursery level II-IV), `profile` (AUP code),
# MAGIC `referral_text` (text in the reason for referral). Turn a signal on or off with its `active` flag - no code change.
# MAGIC
# MAGIC 12/04: only members **under 1 year old at admission** count, because a few NICU auths are opened on the mother's record.

# COMMAND ----------

if not spark.catalog.tableExists("hhi_ds.inhome_nicu_signals"):
    raise Exception("hhi_ds.inhome_nicu_signals does not exist. Run the 04_Setup_NICU_Signals notebook first.")
_n = spark.sql("SELECT COUNT(*) AS n FROM hhi_ds.inhome_nicu_signals WHERE active").collect()[0]["n"]

# 12/04 age guard: a few NICU auths sit on the mother's record (38 of 2,152 in the 12/04 check), so only
# members under 1 year old at admission count. Finds the birth date column on the member table.
_dob = next((c for c in spark.table("edp_silver.cr_mem_member").columns
             if any(k in c.upper() for k in ["DOB", "BIRTH"])), None)
if _dob is None:
    raise Exception("No birth date column on edp_silver.cr_mem_member - the NICU age guard cannot run.")
spark.conf.set("hhi.nicu_dob_col", _dob)
print(f"active NICU signals: {_n} | birth date column: {_dob} | infants only (under 365 days at admission)")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 12/03: Inpatient Hospital auths that look like a NICU admission (recent auths only - recency is applied later)
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_nicu_auths AS
# MAGIC WITH sig AS (
# MAGIC   SELECT signal_type, UPPER(TRIM(signal_value)) AS v, label
# MAGIC   FROM hhi_ds.inhome_nicu_signals
# MAGIC   WHERE active
# MAGIC ),
# MAGIC tau AS (
# MAGIC   SELECT TAU_UID, TAU_MEM_UID, TAU_AUP_UID, TAU_REASON_FOR_REFERRAL
# MAGIC   FROM (
# MAGIC     SELECT ta.TAU_UID, ta.TAU_MEM_UID, ta.TAU_AUP_UID, ta.TAU_REASON_FOR_REFERRAL, ta.TAU_POS_SUMMARY, ta.TAU_CREATE_DATE,
# MAGIC            ROW_NUMBER() OVER (PARTITION BY ta.TAU_UID ORDER BY ta.PROCESS_DATE_TIME DESC) AS rn
# MAGIC     FROM edp_silver.cr_tau_treatment_authorization ta
# MAGIC     WHERE CAST(ta.TAU_CREATE_DATE AS DATE) >= DATE_SUB(DATE('${hhi.run_date}'), 120)
# MAGIC   )
# MAGIC   WHERE rn = 1 AND TAU_POS_SUMMARY = 'Inpatient Hospital'
# MAGIC ),
# MAGIC tcp AS (
# MAGIC   SELECT tcm.TCM_TAU_UID AS TAU_UID, x.pxc_uid
# MAGIC   FROM edp_silver.cr_tcm_tau_component tcm
# MAGIC   INNER JOIN edp_silver.cr_tcp_tcm_procedure tcp ON tcp.TCP_TCM_UID = tcm.TCM_UID
# MAGIC   LATERAL VIEW EXPLODE(ARRAY(tcp.TCP_PXC_UID_LOW_AUTHD, tcp.TCP_PXC_UID_LOW_REQD,
# MAGIC                              tcp.TCP_PXC_UID_HIGH_AUTHD, tcp.TCP_PXC_UID_HIGH_REQD)) x AS pxc_uid
# MAGIC   WHERE tcm.TCM_TAU_UID IN (SELECT TAU_UID FROM tau)
# MAGIC ),
# MAGIC proc AS (   -- every procedure / revenue code on the auth, any code type (the scoped mapping keeps CPT/HCPCS/ICD only)
# MAGIC   SELECT DISTINCT tcp.TAU_UID, UPPER(TRIM(px.PXC_CODE)) AS code
# MAGIC   FROM tcp
# MAGIC   INNER JOIN hhi_ds.med_procedure_lookup px ON px.PXC_UID = tcp.pxc_uid
# MAGIC ),
# MAGIC hits AS (
# MAGIC   SELECT p.TAU_UID, s.label
# MAGIC   FROM proc p
# MAGIC   INNER JOIN sig s
# MAGIC     ON s.signal_type IN ('procedure', 'revenue')
# MAGIC    AND (p.code = s.v OR (p.code RLIKE '^[0-9]{3}$' AND LPAD(p.code, 4, '0') = s.v))   -- revenue codes stored as 174
# MAGIC   UNION ALL
# MAGIC   SELECT t.TAU_UID, s.label
# MAGIC   FROM tau t
# MAGIC   INNER JOIN hhi_ds.med_auth_profile_lookup apl ON apl.AUP_UID = t.TAU_AUP_UID
# MAGIC   INNER JOIN sig s ON s.signal_type = 'profile' AND UPPER(TRIM(apl.AUP_CODE)) = s.v
# MAGIC   UNION ALL
# MAGIC   SELECT t.TAU_UID, s.label
# MAGIC   FROM tau t
# MAGIC   INNER JOIN sig s
# MAGIC     ON s.signal_type = 'referral_text'
# MAGIC    AND UPPER(COALESCE(t.TAU_REASON_FOR_REFERRAL, '')) LIKE CONCAT('%', s.v, '%')
# MAGIC ),
# MAGIC adm AS (
# MAGIC   SELECT TCM_TAU_UID AS TAU_UID,
# MAGIC          CAST(MIN(CASE WHEN TCM_DATE_ADMITTED < '2099-01-01' THEN TCM_DATE_ADMITTED END) AS DATE) AS admit
# MAGIC   FROM edp_silver.cr_tcm_tau_component
# MAGIC   WHERE TCM_TAU_UID IN (SELECT TAU_UID FROM tau)
# MAGIC   GROUP BY TCM_TAU_UID
# MAGIC ),
# MAGIC dob AS (
# MAGIC   SELECT MEM_UID, MAX(CAST(${hhi.nicu_dob_col} AS DATE)) AS dob
# MAGIC   FROM edp_silver.cr_mem_member
# MAGIC   GROUP BY MEM_UID
# MAGIC )
# MAGIC SELECT h.TAU_UID, CONCAT_WS('; ', SORT_ARRAY(COLLECT_SET(h.label))) AS nicu_signals
# MAGIC FROM hits h
# MAGIC INNER JOIN tau t ON t.TAU_UID = h.TAU_UID
# MAGIC LEFT JOIN adm a ON a.TAU_UID = h.TAU_UID
# MAGIC LEFT JOIN dob d ON d.MEM_UID = t.TAU_MEM_UID
# MAGIC WHERE d.dob IS NULL OR a.admit IS NULL OR DATEDIFF(a.admit, d.dob) < 365   -- 12/04: infants only (not the mother's record)
# MAGIC GROUP BY h.TAU_UID;
# MAGIC
# MAGIC SELECT nicu_signals, COUNT(*) AS auths FROM hhi_ds.med_nicu_auths GROUP BY 1 ORDER BY 2 DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Subset authorizations to those carrying at least one Care Coordination medical diagnosis.
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_auth_scope AS
# MAGIC WITH auth_dx AS (
# MAGIC   SELECT DISTINCT
# MAGIC     tda.TDA_TAU_UID AS TAU_UID,
# MAGIC     UPPER(REPLACE(TRIM(dx.DXC_CODE), '.', '')) AS dxc_code_norm
# MAGIC   FROM edp_silver.cr_tda_tau_diagnosis tda
# MAGIC   INNER JOIN edp_silver.cr_dxc_diagnosis_code dx
# MAGIC     ON tda.TDA_DXC_UID = dx.DXC_UID
# MAGIC   WHERE dx.DXC_CODE IS NOT NULL
# MAGIC ),
# MAGIC qualifying_auths AS (
# MAGIC   SELECT
# MAGIC     ad.TAU_UID,
# MAGIC     COUNT(DISTINCT ad.dxc_code_norm)                       AS cc_medical_dx_count,
# MAGIC     CONCAT_WS(', ', SORT_ARRAY(COLLECT_SET(ad.dxc_code_norm)))  AS cc_medical_dx_codes,
# MAGIC     CONCAT_WS(', ', SORT_ARRAY(COLLECT_SET(cc.category)))       AS cc_medical_categories
# MAGIC   FROM auth_dx ad
# MAGIC   INNER JOIN hhi_ds.cc_medical_dx_codes_v2 cc
# MAGIC     ON ad.dxc_code_norm = cc.dxc_code
# MAGIC   GROUP BY ad.TAU_UID
# MAGIC ),
# MAGIC nicu AS (   -- 12/03: NICU admissions enter scope even without a CC diagnosis
# MAGIC   SELECT n.TAU_UID, 0 AS cc_medical_dx_count, CAST(NULL AS STRING) AS cc_medical_dx_codes,
# MAGIC          'NICU admission' AS cc_medical_categories
# MAGIC   FROM hhi_ds.med_nicu_auths n
# MAGIC   LEFT ANTI JOIN qualifying_auths q ON q.TAU_UID = n.TAU_UID
# MAGIC ),
# MAGIC in_scope AS (
# MAGIC   SELECT TAU_UID, cc_medical_dx_count, cc_medical_dx_codes, cc_medical_categories FROM qualifying_auths
# MAGIC   UNION ALL
# MAGIC   SELECT TAU_UID, cc_medical_dx_count, cc_medical_dx_codes, cc_medical_categories FROM nicu
# MAGIC )
# MAGIC SELECT DISTINCT
# MAGIC   ta.TAU_UID,
# MAGIC   ta.TAU_MEM_UID,
# MAGIC   q.cc_medical_dx_count,
# MAGIC   q.cc_medical_dx_codes,
# MAGIC   q.cc_medical_categories
# MAGIC FROM edp_silver.cr_tau_treatment_authorization ta
# MAGIC INNER JOIN in_scope q   -- 12/03: was qualifying_auths
# MAGIC   ON ta.TAU_UID = q.TAU_UID
# MAGIC INNER JOIN hhi_ds.med_auth_profile_lookup apl
# MAGIC   ON ta.TAU_AUP_UID = apl.AUP_UID
# MAGIC WHERE ta.TAU_POS_SUMMARY = 'Inpatient Hospital'
# MAGIC   AND apl.is_med_auth = 1

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 1 AS ord, 'All authorizations' AS stage,
# MAGIC        COUNT(DISTINCT TAU_UID) AS auths, COUNT(DISTINCT TAU_MEM_UID) AS members
# MAGIC   FROM edp_silver.cr_tau_treatment_authorization
# MAGIC UNION ALL
# MAGIC SELECT 2, 'Inpatient Hospital only',
# MAGIC        COUNT(DISTINCT TAU_UID), COUNT(DISTINCT TAU_MEM_UID)
# MAGIC   FROM edp_silver.cr_tau_treatment_authorization
# MAGIC   WHERE TAU_POS_SUMMARY = 'Inpatient Hospital'
# MAGIC UNION ALL
# MAGIC SELECT 3, 'Inpatient Hospital, non-BH profile',
# MAGIC        COUNT(DISTINCT ta.TAU_UID), COUNT(DISTINCT ta.TAU_MEM_UID)
# MAGIC   FROM edp_silver.cr_tau_treatment_authorization ta
# MAGIC   INNER JOIN hhi_ds.med_auth_profile_lookup apl ON ta.TAU_AUP_UID = apl.AUP_UID
# MAGIC   WHERE ta.TAU_POS_SUMMARY = 'Inpatient Hospital' AND apl.is_med_auth = 1
# MAGIC UNION ALL
# MAGIC SELECT 4, 'Inpatient Hospital, non-BH, + CC medical diagnosis',
# MAGIC        COUNT(DISTINCT TAU_UID), COUNT(DISTINCT TAU_MEM_UID)
# MAGIC   FROM hhi_ds.med_auth_scope
# MAGIC ORDER BY ord

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Which CC categories are bringing authorizations in
# MAGIC SELECT category, COUNT(DISTINCT s.TAU_UID) AS auths
# MAGIC FROM hhi_ds.med_auth_scope s
# MAGIC LATERAL VIEW EXPLODE(SPLIT(s.cc_medical_categories, ', ')) t AS category
# MAGIC GROUP BY category
# MAGIC ORDER BY auths DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(DISTINCT TAU_UID)     AS auths_in_scope,
# MAGIC   COUNT(DISTINCT TAU_MEM_UID) AS members_in_scope
# MAGIC FROM hhi_ds.med_auth_scope;

# COMMAND ----------

# MAGIC %md
# MAGIC #Service-line enrichment

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Service-line with inpatient flag derived from TCM status/flags
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_tcm_clean AS
# MAGIC SELECT
# MAGIC   tcm.TCM_TAU_UID,
# MAGIC   tcm.TCM_UID,
# MAGIC   tcm.TCM_AST_CODE,
# MAGIC   tcm.TCM_INPATIENT_AUTHD_YN,
# MAGIC   tcm.TCM_INPATIENT_REQD_YN,
# MAGIC   tcm.TCM_DATE_ADMITTED,
# MAGIC   tcm.TCM_DATE_DISCHARGED,
# MAGIC   tcm.TCM_DATE_BEGIN_AUTHD,
# MAGIC   tcm.TCM_DATE_END_AUTHD,
# MAGIC   tcm.TCM_DATE_BEGIN_REQD,
# MAGIC   tcm.TCM_DATE_END_REQD,
# MAGIC   tcm.TCM_DATE_AUTH_RECEIVED,
# MAGIC   tcm.TCM_DAYS_LOS,
# MAGIC   CASE
# MAGIC     WHEN tcm.TCM_AST_CODE IN ('A1','A6','A1AUTO','A6AUTO')
# MAGIC       OR (tcm.TCM_AST_CODE <> 'CXL'
# MAGIC           AND COALESCE(tcm.TCM_INPATIENT_AUTHD_YN, tcm.TCM_INPATIENT_REQD_YN) = 'Y')
# MAGIC     THEN 1 ELSE 0
# MAGIC   END AS inp_flag
# MAGIC FROM edp_silver.cr_tcm_tau_component tcm
# MAGIC INNER JOIN hhi_ds.med_auth_scope s
# MAGIC   ON tcm.TCM_TAU_UID = s.TAU_UID;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Roll service lines to one row per auth. Minimum admit date across TCM
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_tcm_summary AS
# MAGIC SELECT
# MAGIC   TCM_TAU_UID,
# MAGIC   MAX(inp_flag)                 AS inp_flag,
# MAGIC   MIN(TCM_DATE_ADMITTED)        AS auth_admit_date,
# MAGIC   MAX(TCM_DATE_DISCHARGED)      AS auth_discharge_date,
# MAGIC   MAX(TCM_DATE_BEGIN_AUTHD)     AS max_begin_authd_date,
# MAGIC   MAX(TCM_DATE_END_AUTHD)       AS max_end_authd_date,
# MAGIC   MAX(TCM_DATE_BEGIN_REQD)      AS max_begin_reqd_date,
# MAGIC   MAX(TCM_DATE_END_REQD)        AS max_end_reqd_date,
# MAGIC   MAX(TCM_DATE_AUTH_RECEIVED)   AS max_auth_received_date,
# MAGIC   MAX(TCM_DAYS_LOS)             AS max_days_los
# MAGIC FROM hhi_ds.med_tcm_clean
# MAGIC GROUP BY TCM_TAU_UID;

# COMMAND ----------

# MAGIC %md
# MAGIC #Procedure enrichment (scoped)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_tcp_proc_mapped AS
# MAGIC WITH base AS (
# MAGIC   SELECT
# MAGIC     tcm.TCM_TAU_UID,
# MAGIC     tcm.TCM_UID,
# MAGIC     tcp.TCP_UID,
# MAGIC     COALESCE(tcp.TCP_PXC_UID_HIGH_AUTHD, tcp.TCP_PXC_UID_HIGH_REQD) AS chosen_high_pxc_uid,
# MAGIC     COALESCE(tcp.TCP_PXC_UID_LOW_AUTHD,  tcp.TCP_PXC_UID_LOW_REQD)  AS chosen_low_pxc_uid
# MAGIC   FROM hhi_ds.med_tcm_clean tcm
# MAGIC   LEFT JOIN edp_silver.cr_tcp_tcm_procedure tcp
# MAGIC     ON tcm.TCM_UID = tcp.TCP_TCM_UID
# MAGIC )
# MAGIC SELECT
# MAGIC   b.TCM_TAU_UID,
# MAGIC   b.TCM_UID,
# MAGIC   b.TCP_UID,
# MAGIC   CASE WHEN UPPER(TRIM(low.PXC_TYPE))  IN ('CPT','HCPCS','ICD10','ICD9') THEN low.PXC_CODE  END AS low_proc_code_clean,
# MAGIC   CASE WHEN UPPER(TRIM(high.PXC_TYPE)) IN ('CPT','HCPCS','ICD10','ICD9') THEN high.PXC_CODE END AS high_proc_code_clean
# MAGIC FROM base b
# MAGIC LEFT JOIN hhi_ds.med_procedure_lookup low
# MAGIC   ON b.chosen_low_pxc_uid = low.PXC_UID
# MAGIC LEFT JOIN hhi_ds.med_procedure_lookup high
# MAGIC   ON b.chosen_high_pxc_uid = high.PXC_UID;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- One row per auth. Procedures are auth-level, not tied to a single admit date
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_tcp_proc_summary AS
# MAGIC SELECT
# MAGIC   TCM_TAU_UID,
# MAGIC   CONCAT_WS(',',
# MAGIC     SORT_ARRAY(ARRAY_DISTINCT(FLATTEN(ARRAY(
# MAGIC       COLLECT_SET(high_proc_code_clean),
# MAGIC       COLLECT_SET(low_proc_code_clean)
# MAGIC     ))))
# MAGIC   ) AS procedure_codes_all_auth
# MAGIC FROM hhi_ds.med_tcp_proc_mapped
# MAGIC GROUP BY TCM_TAU_UID;

# COMMAND ----------

# MAGIC %md
# MAGIC #Auth diagnosis from TDA (scoped)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Auth level diagnosis. Captures all dx on the auth and identifies primary via sequence when available
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_auth_dx_from_tda AS
# MAGIC SELECT
# MAGIC   tda.TDA_TAU_UID,
# MAGIC   CONCAT_WS(',', SORT_ARRAY(COLLECT_SET(dx.DXC_CODE)))         AS all_auth_dx_codes,
# MAGIC   CONCAT_WS(',', SORT_ARRAY(COLLECT_SET(dx.DXC_TYPE)))         AS all_auth_dx_types,
# MAGIC   CONCAT_WS(',', SORT_ARRAY(COLLECT_SET(dx.DXC_DESC_DISPLAY))) AS all_auth_dxc_descs,
# MAGIC   MAX(CASE WHEN tda.TDA_SEQUENCE = 1 THEN dx.DXC_CODE         END) AS primary_auth_dx_code,
# MAGIC   MAX(CASE WHEN tda.TDA_SEQUENCE = 1 THEN dx.DXC_TYPE         END) AS primary_auth_dx_type,
# MAGIC   MAX(CASE WHEN tda.TDA_SEQUENCE = 1 THEN dx.DXC_DESC_DISPLAY END) AS primary_auth_dx_desc,
# MAGIC   COUNT(DISTINCT tda.TDA_DXC_UID)                              AS auth_dx_count
# MAGIC FROM edp_silver.cr_tda_tau_diagnosis tda
# MAGIC INNER JOIN hhi_ds.med_auth_scope s
# MAGIC   ON tda.TDA_TAU_UID = s.TAU_UID
# MAGIC LEFT JOIN hhi_ds.med_dx_lookup dx
# MAGIC   ON tda.TDA_DXC_UID = dx.DXC_UID
# MAGIC GROUP BY tda.TDA_TAU_UID;

# COMMAND ----------

# MAGIC %md
# MAGIC #Assemble auth-enriched and filter to BH inpatient

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_auth_enriched AS
# MAGIC SELECT DISTINCT
# MAGIC   ta.TAU_UID,
# MAGIC   ta.TAU_REFERENCE_NUMBER,
# MAGIC   ta.TAU_MEM_UID,
# MAGIC   ta.TAU_DATE_INITIATED,
# MAGIC   ta.TAU_CREATE_DATE,
# MAGIC   ta.TAU_DATE_VALID_BEGIN,
# MAGIC   ta.TAU_DATE_VALID_END,
# MAGIC   ta.TAU_POS_SUMMARY,
# MAGIC   ta.TAU_STATUS_SUMMARY,
# MAGIC   ta.TAU_AUTH_CLOSED_YN,
# MAGIC   ta.TAU_ADS_CODE,
# MAGIC   ta.TAU_REASON_FOR_REFERRAL,
# MAGIC   ta.TAU_DXC_UID_PRIMARY,
# MAGIC   dx.primary_auth_dx_code,
# MAGIC   dx.primary_auth_dx_type,
# MAGIC   dx.primary_auth_dx_desc,
# MAGIC   dx.all_auth_dx_codes,
# MAGIC   dx.all_auth_dx_types,
# MAGIC   dx.all_auth_dxc_descs,
# MAGIC   dx.auth_dx_count,
# MAGIC   ta.TAU_AUP_UID,
# MAGIC   apl.AUP_CODE,
# MAGIC   apl.PROFILE_CATEGORY,
# MAGIC   apl.is_med_auth,
# MAGIC   s.cc_medical_dx_count,
# MAGIC   s.cc_medical_dx_codes,
# MAGIC   s.cc_medical_categories,
# MAGIC   tcm.inp_flag,
# MAGIC   tcm.auth_admit_date,
# MAGIC   tcm.auth_discharge_date,
# MAGIC   tcm.max_begin_authd_date,
# MAGIC   tcm.max_end_authd_date,
# MAGIC   tcm.max_begin_reqd_date,
# MAGIC   tcm.max_end_reqd_date,
# MAGIC   tcm.max_auth_received_date,
# MAGIC   tcm.max_days_los,
# MAGIC   tcp.procedure_codes_all_auth
# MAGIC FROM edp_silver.cr_tau_treatment_authorization ta
# MAGIC INNER JOIN hhi_ds.med_auth_scope s
# MAGIC   ON ta.TAU_UID = s.TAU_UID
# MAGIC LEFT JOIN hhi_ds.med_auth_dx_from_tda dx
# MAGIC   ON ta.TAU_UID = dx.TDA_TAU_UID
# MAGIC LEFT JOIN hhi_ds.med_auth_profile_lookup apl
# MAGIC   ON ta.TAU_AUP_UID = apl.AUP_UID
# MAGIC LEFT JOIN hhi_ds.med_tcm_summary tcm
# MAGIC   ON ta.TAU_UID = tcm.TCM_TAU_UID
# MAGIC LEFT JOIN hhi_ds.med_tcp_proc_summary tcp
# MAGIC   ON ta.TAU_UID = tcp.TCM_TAU_UID;

# COMMAND ----------

# %sql
# -- BH + inpatient + has admit date
# CREATE OR REPLACE TABLE hhi_ds.medical_inpatient_auths AS
# SELECT
#   CAST(mb.MEM_ID AS STRING) AS DEERS_PATIENT_IDENTIFIER,
#   ae.*
# FROM hhi_ds.med_auth_enriched ae
# INNER JOIN hhi_ds.med_memeber_bridge mb
#   ON ae.TAU_MEM_UID = mb.MEM_UID
# WHERE ae.TAU_POS_SUMMARY = 'Inpatient Hospital'
#   AND ae.inp_flag = 1
#   AND ae.auth_admit_date IS NOT NULL
#   AND CAST(ae.auth_admit_date AS DATE) <= DATE('${hhi.run_date}');

# COMMAND ----------

# MAGIC  %sql
# MAGIC  -- Medical + inpatient + has admit date + recency window
# MAGIC  CREATE OR REPLACE TABLE hhi_ds.medical_inpatient_auths AS
# MAGIC  SELECT
# MAGIC    CAST(mb.MEM_ID AS STRING) AS DEERS_PATIENT_IDENTIFIER,
# MAGIC    ae.*
# MAGIC  FROM hhi_ds.med_auth_enriched ae
# MAGIC  INNER JOIN hhi_ds.med_memeber_bridge mb
# MAGIC    ON ae.TAU_MEM_UID = mb.MEM_UID
# MAGIC  WHERE ae.TAU_POS_SUMMARY = 'Inpatient Hospital'
# MAGIC     AND ae.inp_flag = 1
# MAGIC     AND ae.auth_admit_date IS NOT NULL
# MAGIC     AND CAST(ae.auth_admit_date AS DATE) <= DATE('${hhi.run_date}')
# MAGIC    -- Exclude notification-only authorizations
# MAGIC     AND COALESCE(ae.AUP_CODE, '') <> 'IP Notify'
# MAGIC    -- Recency window:
# MAGIC    --   still admitted (no discharge date) -> admitted within the last 10 days
# MAGIC    --   discharged                         -> discharged within the last 1 day
# MAGIC   --  AND ((ae.auth_discharge_date IS NULL
# MAGIC     AND DATEDIFF(DATE('${hhi.run_date}'), CAST(ae.auth_admit_date AS DATE)) <= 30;
# MAGIC       -- OR (ae.auth_discharge_date IS NOT NULL
# MAGIC       --     AND CAST(ae.auth_discharge_date AS DATE) <= DATE('${hhi.run_date}')
# MAGIC       --     AND DATEDIFF(DATE('${hhi.run_date}'), CAST(ae.auth_discharge_date AS DATE)) <= 1)
# MAGIC   --  );

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*)                                    AS auth_rows,
# MAGIC   COUNT(DISTINCT TAU_UID)                     AS auths,
# MAGIC   COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER)    AS members,
# MAGIC   MIN(auth_admit_date)                        AS earliest_admit,
# MAGIC   MAX(auth_admit_date)                        AS latest_admit
# MAGIC FROM hhi_ds.medical_inpatient_auths;

# COMMAND ----------

# MAGIC %md
# MAGIC #Tiering attributes for daily member cohort
# MAGIC
# MAGIC Full population, GETDATE()-anchored 455-day lookbacks only run over the handful of members that surfaced today rather than the full risk strat population.
# MAGIC
# MAGIC The 455-day window anchors to `run_date` rather than `GETDATE()` so a backfill reproduces exactly.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_daily_members AS
# MAGIC SELECT DISTINCT DEERS_PATIENT_IDENTIFIER
# MAGIC FROM hhi_ds.medical_inpatient_auths;

# COMMAND ----------

# MAGIC %md
# MAGIC #Medical population and tiering

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.medical_extra_ip_counts AS
# MAGIC SELECT 
# MAGIC a.DEERS_PATIENT_IDENTIFIER,
# MAGIC COUNT(DISTINCT CASE WHEN b.EPISODE_START_DATE >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'F01%' OR TRIM(c.dx_code) LIKE 'F02%' OR TRIM(c.dx_code) LIKE 'F03%') THEN c.clm_enc_id END) AS Dementia_IP_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.EPISODE_START_DATE >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'N18%') THEN c.clm_enc_id END) AS CKD_IP_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.EPISODE_START_DATE >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'I21%' OR TRIM(c.dx_code) LIKE 'I22%') THEN c.clm_enc_id END) AS MI_IP_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.EPISODE_START_DATE >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'G20%') THEN c.clm_enc_id END) AS Parkinsons_IP_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.EPISODE_START_DATE >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'G1221%') THEN c.clm_enc_id END) AS ALS_IP_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.EPISODE_START_DATE >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'G80%') THEN c.clm_enc_id END) AS Cerebral_palsy_IP_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.EPISODE_START_DATE >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'G10') THEN c.clm_enc_id END) AS Huntingtons_IP_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.EPISODE_START_DATE >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'G71%') THEN c.clm_enc_id END) AS Muscular_dystrophy_IP_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.EPISODE_START_DATE >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'Z76') THEN c.clm_enc_id END) AS Transplant_IP_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.EPISODE_START_DATE >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'J45%') THEN c.clm_enc_id END) AS ATHSMA_IP_count
# MAGIC FROM hhi_ds.riskstratification_population_ind a
# MAGIC LEFT JOIN hhi_ds.riskstratification_ip_prgrm_dx b
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = b.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN hhi_silver.combined_longitudinal_admit_dx c  
# MAGIC ON b.IP_stay_id = c.Clm_Enc_Id
# MAGIC GROUP BY a.DEERS_PATIENT_IDENTIFIER;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.medical_extra_ed_counts AS
# MAGIC SELECT 
# MAGIC a.DEERS_PATIENT_IDENTIFIER,
# MAGIC COUNT(DISTINCT CASE WHEN b.ED_visit_date >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'F01%' OR TRIM(c.dx_code) LIKE 'F02%' OR TRIM(c.dx_code) LIKE 'F03%') THEN c.clm_enc_id END) AS Dementia_ED_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.ED_visit_date >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'N18%') THEN c.clm_enc_id END) AS CKD_ED_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.ED_visit_date >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'I21%' OR TRIM(c.dx_code) LIKE 'I22%') THEN c.clm_enc_id END) AS MI_ED_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.ED_visit_date >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'G20%') THEN c.clm_enc_id END) AS Parkinsons_ED_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.ED_visit_date >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'G1221%') THEN c.clm_enc_id END) AS ALS_ED_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.ED_visit_date >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'G80%') THEN c.clm_enc_id END) AS Cerebral_palsy_ED_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.ED_visit_date >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'G10') THEN c.clm_enc_id END) AS Huntingtons_ED_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.ED_visit_date >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'G71%') THEN c.clm_enc_id END) AS Muscular_dystrophy_ED_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.ED_visit_date >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'Z76') THEN c.clm_enc_id END) AS Transplant_ED_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.ED_visit_date >= (CAST(GETDATE() AS DATE) -455) AND (TRIM(c.dx_code) LIKE 'J45%') THEN c.clm_enc_id END) AS ATHSMA_ED_count
# MAGIC FROM hhi_ds.riskstratification_population_ind a
# MAGIC LEFT JOIN hhi_ds.riskstratification_ed_prgrm_dx b
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = b.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN hhi_silver.combined_longitudinal_admit_dx c  
# MAGIC ON b.Clm_Enc_Id = c.Clm_Enc_Id
# MAGIC GROUP BY a.DEERS_PATIENT_IDENTIFIER;

# COMMAND ----------

# MAGIC %sql
# MAGIC --creates LOS severity indicators from inpatient epsiodes within 455-day lookback window
# MAGIC
# MAGIC CREATE OR REPLACE TABLE hhi_ds.medical_extra_los_metrics AS
# MAGIC SELECT
# MAGIC a.DEERS_PATIENT_IDENTIFIER,
# MAGIC MAX(CASE
# MAGIC   WHEN b.EPISODE_START_DATE >=(CAST(GETDATE()AS DATE)-455)
# MAGIC   THEN b.EPISODE_LOS END) AS max_los,
# MAGIC AVG(CASE
# MAGIC   WHEN b.EPISODE_START_DATE >=(CAST(GETDATE()AS DATE)-455)
# MAGIC   THEN b.EPISODE_LOS END) AS avg_los,
# MAGIC CASE
# MAGIC   WHEN MAX(CASE
# MAGIC           WHEN b.EPISODE_START_DATE >=(CAST(GETDATE()AS DATE)-455)
# MAGIC           THEN b.EPISODE_LOS 
# MAGIC           END)>= 5
# MAGIC   THEN 1 ELSE 0 
# MAGIC END AS extended_los_flag,
# MAGIC CASE
# MAGIC   WHEN MAX(CASE
# MAGIC           WHEN b.EPISODE_START_DATE >=(CAST(GETDATE()AS DATE)-455)
# MAGIC           THEN b.EPISODE_LOS 
# MAGIC           END)<= 4 
# MAGIC   THEN 1 ELSE 0 
# MAGIC END AS short_los_flag
# MAGIC FROM hhi_ds.riskstratification_population_ind a
# MAGIC LEFT JOIN hhi_silver.inpatient_hospital_episodes b 
# MAGIC ON a.DEERS_PATIENT_IDENTIFIER = b.DEERS_PATIENT_IDENTIFIER
# MAGIC GROUP BY a.DEERS_PATIENT_IDENTIFIER;
# MAGIC
# MAGIC SELECT * FROM hhi_ds.medical_extra_los_metrics;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.medical_additional_dx AS
# MAGIC
# MAGIC SELECT
# MAGIC    a.DEERS_PATIENT_IDENTIFIER, 
# MAGIC
# MAGIC MAX(
# MAGIC   CASE 
# MAGIC     WHEN b.dx_proc_code LIKE 'F01%'
# MAGIC     OR b.dx_proc_code LIKE 'F02%'
# MAGIC     OR b.dx_proc_code LIKE 'F03%'
# MAGIC   THEN 1 ELSE 0 
# MAGIC   END
# MAGIC ) AS Dementia_ind,
# MAGIC
# MAGIC MAX(
# MAGIC   CASE 
# MAGIC     WHEN b.dx_proc_code LIKE 'N18%'
# MAGIC     THEN 1 ELSE 0 
# MAGIC   END
# MAGIC ) AS CKD_ind
# MAGIC
# MAGIC FROM hhi_ds.riskstratification_population_ind a
# MAGIC LEFT JOIN hhi_silver.combined_longitudinal_dx_proc b 
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = b.DEERS_PATIENT_IDENTIFIER
# MAGIC   AND b.dx_proc_date >= (CAST(GETDATE() AS DATE)-455)
# MAGIC
# MAGIC GROUP BY a.DEERS_PATIENT_IDENTIFIER
# MAGIC ;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.high_risk_pregnancy_dx AS 
# MAGIC
# MAGIC WITH highrisk_dx AS (
# MAGIC
# MAGIC SELECT 
# MAGIC   DEERS_PATIENT_IDENTIFIER, 
# MAGIC   MAX(dx_proc_date) AS last_pregnancy_dx_date
# MAGIC
# MAGIC FROM hhi_ds.riskstratification_dx_proc_cohort2
# MAGIC
# MAGIC WHERE dx_proc_date >= (CAST(GETDATE() AS DATE) - 320)
# MAGIC AND (
# MAGIC     dx_proc_code LIKE 'O244%' -- diabetes in pregnancy
# MAGIC     OR dx_proc_code LIKE 'O09%' -- supervision high risk pregnancy
# MAGIC     OR dx_proc_code LIKE 'O12%' -- edema in pregnancy
# MAGIC     OR dx_proc_code LIKE 'O13%' -- gestational diabetes
# MAGIC     OR dx_proc_code LIKE 'O14%' -- preeclampsia
# MAGIC     OR dx_proc_code LIKE 'O15%' -- eclampsia
# MAGIC     OR dx_proc_code LIKE 'O16%' -- maternal HTN
# MAGIC )
# MAGIC
# MAGIC GROUP BY DEERS_PATIENT_IDENTIFIER
# MAGIC ), 
# MAGIC
# MAGIC pregnancy_zcodes AS (
# MAGIC
# MAGIC   SELECT 
# MAGIC     DEERS_PATIENT_IDENTIFIER, 
# MAGIC     MAX(dx_date) AS last_z_pregnancy_date
# MAGIC
# MAGIC   FROM hhi_silver.combined_longitudinal_admit_dx
# MAGIC
# MAGIC   WHERE dx_date >= (cast(GETDATE() AS DATE) - 320)
# MAGIC   AND (
# MAGIC     dx_code LIKE 'Z33.1%' -- pregnant state
# MAGIC     OR dx_code LIKE 'Z34' -- supervision of pregnancy
# MAGIC     OR dx_code LIKE 'Z3A%' -- weeks of gestation
# MAGIC   )
# MAGIC
# MAGIC GROUP BY DEERS_PATIENT_IDENTIFIER
# MAGIC ), 
# MAGIC
# MAGIC delivery_events AS (
# MAGIC   SELECT 
# MAGIC     DEERS_PATIENT_IDENTIFIER, 
# MAGIC     MAX(dx_proc_date) AS last_delivery_date
# MAGIC
# MAGIC   FROM hhi_ds.riskstratification_dx_proc_cohort2
# MAGIC
# MAGIC   WHERE dx_proc_code LIKE 'O80%'-- extraction of products of conception, open approach
# MAGIC     OR dx_proc_code LIKE 'O81%' -- extraction of products of conception, via natural opening
# MAGIC     OR dx_proc_code LIKE 'O82%' -- extraction via natural opening endoscopic
# MAGIC     OR dx_proc_code LIKE 'O83%' -- extraction, percutaneous approach
# MAGIC     OR dx_proc_code LIKE 'O84%' -- extraction, percutaneous endoscopic
# MAGIC
# MAGIC   GROUP BY DEERS_PATIENT_IDENTIFIER
# MAGIC )
# MAGIC
# MAGIC SELECT 
# MAGIC   COALESCE(h.DEERS_PATIENT_IDENTIFIER, z.DEERS_PATIENT_IDENTIFIER) AS DEERS_PATIENT_IDENTIFIER, 
# MAGIC
# MAGIC   GREATEST(
# MAGIC     COALESCE(h.last_pregnancy_dx_date, DATE '1900-01-01'), 
# MAGIC     COALESCE(z.last_z_pregnancy_date, DATE '1900-01-01')
# MAGIC   ) AS last_pregnancy_dx_date,
# MAGIC
# MAGIC   CASE 
# MAGIC     WHEN d.last_delivery_date IS NULL 
# MAGIC       OR d.last_delivery_date < GREATEST (
# MAGIC         COALESCE(h.last_pregnancy_dx_date, DATE '1900-01-01'), 
# MAGIC         COALESCE(z.last_z_pregnancy_date, DATE '1900-01-01')
# MAGIC       )
# MAGIC     THEN 1 ELSE 0 
# MAGIC   END AS current_highrisk_pregnancy_ind
# MAGIC
# MAGIC FROM highrisk_dx h 
# MAGIC
# MAGIC FULL OUTER JOIN pregnancy_zcodes z 
# MAGIC ON h.DEERS_PATIENT_IDENTIFIER = z.DEERS_PATIENT_IDENTIFIER 
# MAGIC
# MAGIC LEFT JOIN delivery_events d 
# MAGIC ON COALESCE(h.DEERS_PATIENT_IDENTIFIER, z.DEERS_PATIENT_IDENTIFIER) = d.DEERS_PATIENT_IDENTIFIER;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.hcc_top_percentiles AS 
# MAGIC
# MAGIC WITH base AS (
# MAGIC   SELECT 
# MAGIC     DEERS_PATIENT_IDENTIFIER, 
# MAGIC     DMIS_ID_and_Facility, 
# MAGIC     CM_DM_Program, 
# MAGIC     Past_year_amount_paid
# MAGIC   FROM hhi_ds.riskstratification_population 
# MAGIC ), 
# MAGIC
# MAGIC percentiles AS (
# MAGIC   SELECT 
# MAGIC     *, 
# MAGIC     PERCENTILE_CONT(0.98) WITHIN GROUP (ORDER BY Past_year_amount_paid) OVER () AS p98, 
# MAGIC     PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY Past_year_amount_paid) OVER () AS p99
# MAGIC   FROM base 
# MAGIC )
# MAGIC
# MAGIC SELECT 
# MAGIC   DEERS_PATIENT_IDENTIFIER AS DEERS_PATIENT_IDENTIFIER, 
# MAGIC   DMIS_ID_and_Facility AS DMIS, 
# MAGIC   CM_DM_Program AS Program, 
# MAGIC   Past_year_amount_paid AS cost_in_past_year, 
# MAGIC
# MAGIC   CASE WHEN Past_year_amount_paid >= p98 THEN 1 ELSE 0 END AS top_2_pct_flag, 
# MAGIC   CASE WHEN Past_year_amount_paid >= p99 THEN 1 ELSE 0 END AS top_1_pct_flag
# MAGIC
# MAGIC FROM percentiles;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.riskstrat_urbanicity AS 
# MAGIC
# MAGIC WITH base AS (
# MAGIC   SELECT 
# MAGIC     DEERS_PATIENT_IDENTIFIER, 
# MAGIC     CM_DM_Program, 
# MAGIC     Urban_Rural_Code
# MAGIC   FROM hhi_ds.riskstratification_population 
# MAGIC ), 
# MAGIC
# MAGIC urbanicity AS (
# MAGIC   SELECT 
# MAGIC     *, 
# MAGIC     CASE 
# MAGIC       WHEN Urban_Rural_Code IN ('Large Central Metro', 'Large Fringe Metro') 
# MAGIC         THEN 'Urban'
# MAGIC       WHEN Urban_Rural_Code IN ('Medium and Small Metro')
# MAGIC         THEN 'Suburban'
# MAGIC       WHEN Urban_Rural_Code IN ('Non-Metropolitan') 
# MAGIC         THEN 'Rural'
# MAGIC       ELSE 'Unknown'
# MAGIC   END AS urbanicity_group
# MAGIC FROM base 
# MAGIC )
# MAGIC
# MAGIC SELECT 
# MAGIC   DEERS_PATIENT_IDENTIFIER AS DEERS_PATIENT_IDENTIFIER, 
# MAGIC   CM_DM_Program AS Program, 
# MAGIC   Urban_Rural_Code AS urban_rural_code, 
# MAGIC   urbanicity_group,
# MAGIC
# MAGIC   CASE 
# MAGIC     WHEN urbanicity_group = 'Urban' THEN 1 ELSE 0 END AS urban_flag, 
# MAGIC   CASE 
# MAGIC     WHEN urbanicity_group = 'Suburban' THEN 1 ELSE 0 END AS suburban_flag, 
# MAGIC   CASE 
# MAGIC     WHEN urbanicity_group = 'Rural' THEN 1 ELSE 0 END AS rural_flag 
# MAGIC
# MAGIC FROM urbanicity;
# MAGIC
# MAGIC select * from hhi_ds.riskstrat_urbanicity;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.medical_risk_approach AS 
# MAGIC SELECT 
# MAGIC   a.*, 
# MAGIC   COALESCE(b.extended_los_flag, 0) AS extended_los_flag, 
# MAGIC   COALESCE(b.short_los_flag, 0) AS short_los_flag,
# MAGIC
# MAGIC   COALESCE(c.CKD_ED_count, 0) AS CKD_ED_count,
# MAGIC   COALESCE(c.MI_ED_count, 0) AS MI_ED_count,
# MAGIC   COALESCE(c.Parkinsons_ED_count, 0) AS Parkinsons_ED_count,
# MAGIC   COALESCE(c.ALS_ED_count, 0) AS ALS_ED_count,
# MAGIC   COALESCE(c.Cerebral_palsy_ED_count, 0) AS Cerebral_palsy_ED_count,
# MAGIC   COALESCE(c.Huntingtons_ED_count, 0) AS Huntingtons_ED_count,
# MAGIC   COALESCE(c.Muscular_dystrophy_ED_count, 0) AS Muscular_dystrophy_ED_count,
# MAGIC   COALESCE(c.Transplant_ED_count, 0) AS Transplant_ED_count,
# MAGIC   COALESCE(c.ATHSMA_ED_count, 0) AS ATHSMA_ED_count,
# MAGIC
# MAGIC
# MAGIC   COALESCE(d.Dementia_IP_count, 0) AS Dementia_IP_count,
# MAGIC   COALESCE(d.CKD_IP_count, 0) AS CKD_IP_count,
# MAGIC   COALESCE(d.MI_IP_count, 0) AS MI_IP_count, 
# MAGIC   COALESCE(d.Parkinsons_IP_count, 0) AS Parkinsons_IP_count, 
# MAGIC   COALESCE(d.ALS_IP_count, 0) AS ALS_IP_count, 
# MAGIC   COALESCE(d.Cerebral_palsy_IP_count, 0) AS Cerebral_palsy_IP_count, 
# MAGIC   COALESCE(d.Huntingtons_IP_count, 0) AS Huntingtons_IP_count, 
# MAGIC   COALESCE(d.Muscular_dystrophy_IP_count, 0) AS Muscular_dystrophy_IP_count, 
# MAGIC   COALESCE(d.Transplant_IP_count, 0) AS Transplant_IP_count,
# MAGIC   COALESCE(d.ATHSMA_IP_count, 0) AS ATHSMA_IP_count,
# MAGIC
# MAGIC
# MAGIC   COALESCE(e.Dementia_ind, 0) AS Dementia_ind,
# MAGIC   COALESCE(e.CKD_ind, 0) AS CKD_ind,
# MAGIC   COALESCE(f.current_highrisk_pregnancy_ind, 0) AS current_highrisk_pregnancy_ind,
# MAGIC
# MAGIC   COALESCE(g.cost_in_past_year) AS cost_in_past_year, 
# MAGIC   COALESCE(g.top_1_pct_flag) AS top_1_pct_flag, 
# MAGIC   COALESCE(g.top_2_pct_flag) AS top_2_pct_flag,
# MAGIC
# MAGIC   COALESCE(h.urban_flag) AS urban_flag, 
# MAGIC   COALESCE(h.suburban_flag) AS suburban_flag, 
# MAGIC   COALESCE(h.rural_flag) AS rural_flag
# MAGIC
# MAGIC FROM hhi_ds.riskstratification_population a 
# MAGIC LEFT JOIN hhi_ds.medical_extra_los_metrics b 
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = b.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN hhi_ds.medical_extra_ed_counts c 
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = c.DEERS_PATIENT_IDENTIFIER 
# MAGIC LEFT JOIN hhi_ds.medical_extra_ip_counts d 
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = d.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN hhi_ds.medical_additional_dx e 
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = e.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN hhi_ds.high_risk_pregnancy_dx f
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = f.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN hhi_ds.hcc_top_percentiles g 
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = g.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN hhi_ds.riskstrat_urbanicity h
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = h.DEERS_PATIENT_IDENTIFIER;

# COMMAND ----------

# MAGIC %sql
# MAGIC --Counts the total eligibile benes(medical inpatient + high readmission risk)
# MAGIC
# MAGIC CREATE OR REPLACE TABLE hhi_ds.medical_ip_population AS
# MAGIC SELECT *
# MAGIC FROM hhi_ds.medical_risk_approach
# MAGIC WHERE (
# MAGIC  COALESCE(CAD_IP_count,0) >= 1
# MAGIC   OR COALESCE(CHF_IP_count,0) >= 1
# MAGIC   OR COALESCE(COPD_IP_count, 0) >= 1
# MAGIC   OR COALESCE(Diabetes_IP_count, 0) >= 1
# MAGIC   OR COALESCE(CKD_IP_count, 0) >= 1
# MAGIC   OR COALESCE(MI_IP_count, 0) >= 1
# MAGIC   OR COALESCE(Parkinsons_IP_count, 0) >= 1
# MAGIC   OR COALESCE(ALS_IP_count, 0) >= 1
# MAGIC   OR COALESCE(Cerebral_palsy_IP_count, 0) >= 1
# MAGIC   OR COALESCE(Huntingtons_IP_count, 0) >= 1
# MAGIC   OR COALESCE(Muscular_dystrophy_IP_count, 0) >= 1
# MAGIC   OR COALESCE(Transplant_IP_count, 0) >= 1
# MAGIC   OR COALESCE(ATHSMA_IP_count, 0) >= 1
# MAGIC   OR COALESCE(Anxiety_IP_count, 0) >= 1
# MAGIC
# MAGIC   OR COALESCE(CAD_ED_count, 0) >= 1
# MAGIC   OR COALESCE(CHF_ED_count, 0) >= 1
# MAGIC   OR COALESCE(COPD_ED_count, 0) >= 1
# MAGIC   OR COALESCE(Diabetes_ED_count, 0) >= 1
# MAGIC   OR COALESCE(CKD_ED_count, 0) >= 1
# MAGIC   OR COALESCE(MI_ED_count, 0) >= 1
# MAGIC   OR COALESCE(Parkinsons_ED_count, 0) >= 1
# MAGIC   OR COALESCE(ALS_ED_count, 0) >= 1
# MAGIC   OR COALESCE(Cerebral_palsy_ED_count, 0) >= 1
# MAGIC   OR COALESCE(Huntingtons_ED_count, 0) >= 1
# MAGIC   OR COALESCE(Muscular_dystrophy_ED_count, 0) >= 1
# MAGIC   OR COALESCE(Transplant_ED_count, 0) >= 1
# MAGIC   OR COALESCE(ATHSMA_ED_count, 0) >= 1
# MAGIC   OR COALESCE(Anxiety_ED_count, 0) >= 1
# MAGIC
# MAGIC   OR COALESCE(CAD_ind2, 0) >= 1
# MAGIC   OR COALESCE(CHF_ind2, 0) >= 1
# MAGIC   OR COALESCE(COPD_ind2, 0) >= 1
# MAGIC   OR COALESCE(Diabetes_Type1_ind2, 0) >= 1 OR COALESCE(Diabetes_Type2_ind2) >= 1
# MAGIC   OR COALESCE(CKD_ind, 0) >= 1
# MAGIC   OR COALESCE(MyocardialInfarction_ind2, 0) >= 1
# MAGIC   OR COALESCE(Parkinsons_ind2, 0) >= 1
# MAGIC   OR COALESCE(ALS_ind2, 0) >= 1
# MAGIC   OR COALESCE(CerebralPalsy_ind2, 0) >= 1
# MAGIC   OR COALESCE(Huntingtons_ind2, 0) >= 1
# MAGIC   OR COALESCE(MuscularDystrophy_ind2, 0) >= 1
# MAGIC   OR COALESCE(Transplant_ind, 0) >= 1
# MAGIC   OR COALESCE(current_highrisk_pregnancy_ind, 0) >= 1
# MAGIC   OR COALESCE(Cancer_ind2, 0) >= 1
# MAGIC   OR COALESCE(Anxiety_Disorders_ind2) >= 1 OR COALESCE(Anxiety_Disorders_ind) >= 1
# MAGIC
# MAGIC
# MAGIC )
# MAGIC AND Bene_risk_category IN ('High risk', 'Highly complex', "Moderate risk")
# MAGIC --AND COALESCE(Chronic_dx_count, 0) >= 3
# MAGIC ;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE hhi_ds.medical_risk_approach

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW tier1_medical AS 
# MAGIC SELECT *
# MAGIC FROM hhi_ds.medical_ip_population
# MAGIC WHERE Bene_risk_category IN ('Highly complex', 'High risk')
# MAGIC -- AND(
# MAGIC --   (top_1_pct_flag = 1)
# MAGIC --   OR
# MAGIC --   (rural_flag) =1)
# MAGIC AND(
# MAGIC   -- cognitive impairment
# MAGIC   Alzheimers_ind = 'Yes' 
# MAGIC   OR COALESCE(Alzheimers_ind2, 0) = 1 
# MAGIC   OR COALESCE(Dementia_ind, 0) = 1
# MAGIC
# MAGIC   -- high risk meds 
# MAGIC   OR COALESCE(Opioids_ind2, 0) = 1 
# MAGIC   -- OR COALESCE(SedativesHypnoticsAnxiolytics_ind2, 0) = 1
# MAGIC   OR COALESCE(Insulin_ind2, 0) = 1
# MAGIC   OR COALESCE(Anticoagulants_ind2, 0) = 1
# MAGIC
# MAGIC   -- >= 3 chronic dx (Not including MH)
# MAGIC   OR (COALESCE(Chronic_dx_count, 0) -
# MAGIC   COALESCE(Depression_OtherMoodDisorders_ind2, 0) -
# MAGIC   COALESCE(PTSD_ind2, 0) -
# MAGIC   COALESCE(Schizophrenia_ind2, 0) -
# MAGIC   COALESCE(Suicide_ind2, 0)
# MAGIC   ) >= 3 
# MAGIC
# MAGIC   -- extended prior LOS
# MAGIC   OR COALESCE(extended_los_flag, 0) = 1
# MAGIC
# MAGIC )
# MAGIC AND(
# MAGIC --     -- multiple hospitalizations OR recent ED visits (medical related ones)
# MAGIC   (
# MAGIC     COALESCE(CKD_ED_count, 0) + 
# MAGIC     COALESCE(MI_ED_count, 0) +
# MAGIC     COALESCE(Parkinsons_ED_count, 0) +
# MAGIC     COALESCE(ALS_ED_count, 0) +
# MAGIC     COALESCE(Cerebral_palsy_ED_count, 0) +
# MAGIC     COALESCE(Huntingtons_ED_count, 0) +
# MAGIC     COALESCE(Muscular_dystrophy_ED_count, 0) +
# MAGIC     COALESCE(Transplant_ED_count, 0) +
# MAGIC     COALESCE(CAD_ED_count, 0) +
# MAGIC     COALESCE(CHF_ED_count, 0) +
# MAGIC     COALESCE(COPD_ED_count, 0) +
# MAGIC     COALESCE(Diabetes_ED_count, 0) + 
# MAGIC     COALESCE(ATHSMA_ED_count, 0) + 
# MAGIC     COALESCE(CKD_IP_count, 0) + 
# MAGIC     COALESCE(MI_IP_count, 0) +
# MAGIC     COALESCE(Parkinsons_IP_count, 0) +
# MAGIC     COALESCE(ALS_IP_count, 0) +
# MAGIC     COALESCE(Cerebral_palsy_IP_count, 0) +
# MAGIC     COALESCE(Huntingtons_IP_count, 0) +
# MAGIC     COALESCE(Muscular_dystrophy_IP_count, 0) +
# MAGIC     COALESCE(Transplant_IP_count, 0) +
# MAGIC     COALESCE(CAD_IP_count, 0) +
# MAGIC     COALESCE(CHF_IP_count, 0) +
# MAGIC     COALESCE(COPD_IP_count, 0) +
# MAGIC     COALESCE(Diabetes_IP_count, 0) + 
# MAGIC     COALESCE(ATHSMA_IP_count, 0) +
# MAGIC     COALESCE(Anxiety_IP_count, 0) +
# MAGIC     COALESCE(Anxiety_ED_count, 0) 
# MAGIC     ) >= 2
# MAGIC
# MAGIC   OR COALESCE(Hospitalizations_count, 0) >= 2
# MAGIC   -- prior readmissions 
# MAGIC   OR COALESCE(Readmissions_count,0) >= 2
# MAGIC )
# MAGIC ;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW tier2_medical AS 
# MAGIC SELECT *
# MAGIC FROM hhi_ds.medical_ip_population  
# MAGIC WHERE Bene_risk_category IN ('Moderate risk')
# MAGIC -- AND(top_2_pct_flag) = 1
# MAGIC AND (
# MAGIC -- prior readmissions 
# MAGIC COALESCE(Readmissions_count,0) >= 1
# MAGIC
# MAGIC -- short prior LOS
# MAGIC OR COALESCE(short_los_flag, 0) = 1
# MAGIC
# MAGIC -- limited hospitalizations OR recent ED visits 
# MAGIC OR (
# MAGIC   COALESCE(CKD_ED_count, 0) + 
# MAGIC   COALESCE(MI_ED_count, 0) +
# MAGIC   COALESCE(Parkinsons_ED_count, 0) +
# MAGIC   COALESCE(ALS_ED_count, 0) +
# MAGIC   COALESCE(Cerebral_palsy_ED_count, 0) +
# MAGIC   COALESCE(Huntingtons_ED_count, 0) +
# MAGIC   COALESCE(Muscular_dystrophy_ED_count, 0) +
# MAGIC   COALESCE(Transplant_ED_count, 0) +
# MAGIC   COALESCE(CAD_ED_count, 0) +
# MAGIC   COALESCE(CHF_ED_count, 0) +
# MAGIC   COALESCE(COPD_ED_count, 0) +
# MAGIC   COALESCE(Diabetes_ED_count, 0)
# MAGIC ) BETWEEN 1 AND 3
# MAGIC OR COALESCE(Hospitalizations_count, 0) <= 2
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW tier3_medical AS 
# MAGIC SELECT *
# MAGIC FROM hhi_ds.medical_ip_population p
# MAGIC WHERE DEERS_PATIENT_IDENTIFIER NOT IN (SELECT DEERS_PATIENT_IDENTIFIER FROM tier1_medical)
# MAGIC   AND DEERS_PATIENT_IDENTIFIER NOT IN (SELECT DEERS_PATIENT_IDENTIFIER FROM tier2_medical)
# MAGIC --AND (
# MAGIC   --COALESCE(EDvisits_count, 0) <= 1
# MAGIC   --OR COALESCE(Hospitalizations_count, 0) <=1
# MAGIC --)
# MAGIC ;

# COMMAND ----------

# MAGIC %sql
# MAGIC --Creates the final tiered dataset by assigning each bene exactly one tier(Tier 1 wins,then Tier 2,else Tier3)
# MAGIC CREATE OR REPLACE TABLE hhi_ds.medical_ip_tiered AS
# MAGIC SELECT 
# MAGIC p.*,
# MAGIC CASE 
# MAGIC   WHEN t1.DEERS_PATIENT_IDENTIFIER IS NOT NULL THEN 'Tier 1'
# MAGIC   WHEN t2.DEERS_PATIENT_IDENTIFIER IS NOT NULL THEN 'Tier 2'
# MAGIC   WHEN t3.DEERS_PATIENT_IDENTIFIER IS NOT NULL THEN 'Tier 3'
# MAGIC   ELSE 'Other'
# MAGIC END AS medical_inhome_priority_tier
# MAGIC FROM hhi_ds.medical_ip_population p 
# MAGIC LEFT JOIN (SELECT DEERS_PATIENT_IDENTIFIER FROM tier1_medical) t1 
# MAGIC ON p.DEERS_PATIENT_IDENTIFIER=t1.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN (SELECT DEERS_PATIENT_IDENTIFIER FROM tier2_medical) t2 
# MAGIC ON p.DEERS_PATIENT_IDENTIFIER=t2.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN (SELECT DEERS_PATIENT_IDENTIFIER FROM tier3_medical) t3
# MAGIC ON p.DEERS_PATIENT_IDENTIFIER=t3.DEERS_PATIENT_IDENTIFIER
# MAGIC ;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tier reasons
# MAGIC
# MAGIC Derives which tiering criteria each member met. Every condition below mirrors a line in
# MAGIC `tier1_medical` / `tier2_medical` - if a tier criterion changes, the matching line here must change
# MAGIC too or the reasons will silently drift from the tier assignment.
# MAGIC
# MAGIC `tier_reasons` is an ARRAY; `tier_reasons_text` is the same list comma-joined for file export.
# MAGIC Labels are deliberately broad (criteria-level, not member-specific values).

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_tier_reasons AS
# MAGIC WITH calc AS (
# MAGIC   SELECT
# MAGIC     DEERS_PATIENT_IDENTIFIER,
# MAGIC     medical_inhome_priority_tier,
# MAGIC     Bene_risk_category,
# MAGIC     -- Tier 1 gate 4: 24 medical IP + ED condition counts (>= 2)
# MAGIC     ( COALESCE(CKD_ED_count,0) + COALESCE(MI_ED_count,0) + COALESCE(Parkinsons_ED_count,0)
# MAGIC     + COALESCE(ALS_ED_count,0) + COALESCE(Cerebral_palsy_ED_count,0) + COALESCE(Huntingtons_ED_count,0)
# MAGIC     + COALESCE(Muscular_dystrophy_ED_count,0) + COALESCE(Transplant_ED_count,0) + COALESCE(CAD_ED_count,0)
# MAGIC     + COALESCE(CHF_ED_count,0) + COALESCE(COPD_ED_count,0) + COALESCE(Diabetes_ED_count,0)
# MAGIC     + COALESCE(CKD_IP_count,0) + COALESCE(MI_IP_count,0) + COALESCE(Parkinsons_IP_count,0)
# MAGIC     + COALESCE(ALS_IP_count,0) + COALESCE(Cerebral_palsy_IP_count,0) + COALESCE(Huntingtons_IP_count,0)
# MAGIC     + COALESCE(Muscular_dystrophy_IP_count,0) + COALESCE(Transplant_IP_count,0) + COALESCE(CAD_IP_count,0)
# MAGIC     + COALESCE(CHF_IP_count,0) + COALESCE(COPD_IP_count,0) + COALESCE(Diabetes_IP_count,0)
# MAGIC     ) AS acuity_sum,
# MAGIC     -- Tier 2: 12 medical ED condition counts (BETWEEN 1 AND 3)
# MAGIC     ( COALESCE(CKD_ED_count,0) + COALESCE(MI_ED_count,0) + COALESCE(Parkinsons_ED_count,0)
# MAGIC     + COALESCE(ALS_ED_count,0) + COALESCE(Cerebral_palsy_ED_count,0) + COALESCE(Huntingtons_ED_count,0)
# MAGIC     + COALESCE(Muscular_dystrophy_ED_count,0) + COALESCE(Transplant_ED_count,0) + COALESCE(CAD_ED_count,0)
# MAGIC     + COALESCE(CHF_ED_count,0) + COALESCE(COPD_ED_count,0) + COALESCE(Diabetes_ED_count,0)
# MAGIC     ) AS ed_sum,
# MAGIC     Chronic_dx_count, Readmissions_count, Hospitalizations_count,
# MAGIC     extended_los_flag, short_los_flag,
# MAGIC     Alzheimers_ind, Alzheimers_ind2, Dementia_ind,
# MAGIC     Opioids_ind2, Insulin_ind2, Anticoagulants_ind2,
# MAGIC     top_1_pct_flag, top_2_pct_flag, rural_flag, suburban_flag, urban_flag
# MAGIC   FROM hhi_ds.medical_ip_tiered
# MAGIC ),
# MAGIC gates AS (
# MAGIC   SELECT c.*,
# MAGIC     CASE WHEN COALESCE(Chronic_dx_count,0) >= 3 THEN 1 ELSE 0 END AS has_chronic,
# MAGIC     CASE WHEN Alzheimers_ind = 'Yes' OR COALESCE(Alzheimers_ind2,0) = 1
# MAGIC            OR COALESCE(Dementia_ind,0) = 1 THEN 1 ELSE 0 END AS has_cognitive,
# MAGIC     CASE WHEN COALESCE(Opioids_ind2,0) = 1 OR COALESCE(Insulin_ind2,0) = 1
# MAGIC            OR COALESCE(Anticoagulants_ind2,0) = 1 THEN 1 ELSE 0 END AS has_polypharm,
# MAGIC     CASE WHEN COALESCE(extended_los_flag,0) = 1 THEN 1 ELSE 0 END AS has_ext_los,
# MAGIC     CASE WHEN acuity_sum >= 2 THEN 1 ELSE 0 END AS meets_acuity,
# MAGIC     CASE WHEN COALESCE(Readmissions_count,0) >= 2 THEN 1 ELSE 0 END AS meets_readmits,
# MAGIC     CASE WHEN COALESCE(top_1_pct_flag,0) = 1 THEN 1 ELSE 0 END AS meets_cost
# MAGIC   FROM calc c
# MAGIC )
# MAGIC SELECT
# MAGIC   DEERS_PATIENT_IDENTIFIER,
# MAGIC   medical_inhome_priority_tier,
# MAGIC   FILTER(
# MAGIC     CASE
# MAGIC       WHEN medical_inhome_priority_tier = 'Tier 1' THEN ARRAY(
# MAGIC         CASE WHEN Bene_risk_category IN ('Highly complex','High risk') THEN 'High risk or Highly complex' END,
# MAGIC         -- CASE WHEN meets_cost = 1     THEN 'Top 1% cost' END,
# MAGIC         CASE WHEN has_chronic = 1    THEN '3+ chronic diagnoses' END,
# MAGIC         CASE WHEN has_cognitive = 1  THEN 'Cognitive impairment' END,
# MAGIC         CASE WHEN has_polypharm = 1  THEN 'High risk medications' END,
# MAGIC         CASE WHEN has_ext_los = 1    THEN 'Extended prior length of stay' END,
# MAGIC         CASE WHEN meets_acuity = 1   THEN '2+ medical IP/ED events' END,
# MAGIC         CASE WHEN meets_readmits = 1 THEN '2+ prior readmissions' END
# MAGIC       )
# MAGIC       WHEN medical_inhome_priority_tier = 'Tier 2' THEN ARRAY(
# MAGIC         CASE WHEN Bene_risk_category IN ('Moderate risk') THEN 'Moderate risk' END,
# MAGIC         CASE WHEN COALESCE(Readmissions_count,0) >= 1 THEN '1+ prior readmissions' END,
# MAGIC         CASE WHEN COALESCE(short_los_flag,0) = 1      THEN 'Short prior length of stay' END,
# MAGIC         CASE WHEN ed_sum BETWEEN 1 AND 3              THEN '1-3 medical ED visits' END,
# MAGIC         CASE WHEN COALESCE(Hospitalizations_count,0) <= 2 THEN '2 or fewer hospitalizations' END
# MAGIC       )
# MAGIC       -- Tier 3: states the risk category, any criteria they DO meet, and the gate(s) they failed.
# MAGIC       WHEN medical_inhome_priority_tier = 'Tier 3' THEN ARRAY(
# MAGIC         CASE WHEN Bene_risk_category IN ('Highly complex','High risk') THEN 'High risk or Highly complex' END,
# MAGIC         CASE WHEN Bene_risk_category = 'Moderate risk' THEN 'Moderate risk' END,
# MAGIC         CASE WHEN has_chronic = 1    THEN '3+ chronic diagnoses' END,
# MAGIC         CASE WHEN has_cognitive = 1  THEN 'Cognitive impairment' END,
# MAGIC         CASE WHEN has_polypharm = 1  THEN 'High risk medications' END,
# MAGIC         CASE WHEN has_ext_los = 1    THEN 'Extended prior length of stay' END,
# MAGIC         CASE WHEN meets_acuity = 1   THEN '2+ medical IP/ED events' END,
# MAGIC         CASE WHEN meets_readmits = 1 THEN '2+ prior readmissions' END,
# MAGIC         -- failed gates
# MAGIC         -- CASE WHEN Bene_risk_category IN ('Highly complex','High risk') AND meets_cost = 0
# MAGIC         --      THEN 'Not top 1% cost' END,
# MAGIC         CASE WHEN has_chronic + has_cognitive + has_polypharm + has_ext_los = 0
# MAGIC              THEN 'Fewer than 3 chronic diagnoses, no cognitive impairment, no High risk medications, no extended LOS' END,
# MAGIC         CASE WHEN meets_acuity = 0 AND meets_readmits = 0
# MAGIC              THEN 'Fewer than 2 medical IP/ED events and fewer than 2 prior readmissions' END,
# MAGIC         CASE WHEN Bene_risk_category = 'Moderate risk'
# MAGIC              THEN 'Did not meet Tier 2 utilization criteria' END
# MAGIC       )
# MAGIC       -- 'Other': in tier1/tier2 base views (so tier3 excluded them) but failed the cost gate
# MAGIC       ELSE ARRAY(
# MAGIC         CASE WHEN Bene_risk_category IN ('Highly complex','High risk') THEN 'High risk or Highly complex' END,
# MAGIC         CASE WHEN Bene_risk_category = 'Moderate risk' THEN 'Moderate risk' END
# MAGIC         -- 'Untiered - met clinical criteria but not the cost gate'
# MAGIC       )
# MAGIC     END,
# MAGIC     x -> x IS NOT NULL
# MAGIC   ) AS tier_reasons,
# MAGIC   FILTER(ARRAY(
# MAGIC     CASE WHEN COALESCE(top_2_pct_flag,0) = 1 THEN 'Top 2% cost' END,
# MAGIC     CASE WHEN COALESCE(rural_flag,0) = 1     THEN 'Rural' END,
# MAGIC     CASE WHEN COALESCE(suburban_flag,0) = 1  THEN 'Suburban' END,
# MAGIC     CASE WHEN COALESCE(urban_flag,0) = 1     THEN 'Urban' END
# MAGIC   ), x -> x IS NOT NULL) AS reporting_flags
# MAGIC FROM gates

# COMMAND ----------

# MAGIC %sql
# MAGIC -- No tiered member should have an empty reasons list
# MAGIC SELECT
# MAGIC   medical_inhome_priority_tier,
# MAGIC   COUNT(*) AS members,
# MAGIC   SUM(CASE WHEN SIZE(tier_reasons) = 0 THEN 1 ELSE 0 END) AS empty_reasons,
# MAGIC   ROUND(AVG(SIZE(tier_reasons)), 2) AS avg_reasons
# MAGIC FROM hhi_ds.med_tier_reasons
# MAGIC GROUP BY medical_inhome_priority_tier
# MAGIC ORDER BY members DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Which Tier 1 criteria are driving volume
# MAGIC SELECT reason, COUNT(*) AS members
# MAGIC FROM hhi_ds.med_tier_reasons
# MAGIC LATERAL VIEW EXPLODE(tier_reasons) t AS reason
# MAGIC WHERE medical_inhome_priority_tier = 'Tier 1'
# MAGIC GROUP BY reason
# MAGIC ORDER BY members DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tier counts and percentages

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH totals AS (
# MAGIC   SELECT COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER) AS total_eligible
# MAGIC   FROM hhi_ds.medical_ip_population
# MAGIC )
# MAGIC SELECT
# MAGIC   medical_inhome_priority_tier,
# MAGIC   COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER) AS bene_count,
# MAGIC   ROUND(COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER) * 100.0 / (SELECT total_eligible FROM totals), 2) AS pct_of_eligible
# MAGIC FROM hhi_ds.medical_ip_tiered
# MAGIC GROUP BY medical_inhome_priority_tier
# MAGIC ORDER BY bene_count DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   medical_inhome_priority_tier,
# MAGIC   COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER) AS members,
# MAGIC   COUNT(DISTINCT CASE WHEN rural_flag = 1    THEN DEERS_PATIENT_IDENTIFIER END) AS rural,
# MAGIC   COUNT(DISTINCT CASE WHEN suburban_flag = 1 THEN DEERS_PATIENT_IDENTIFIER END) AS suburban,
# MAGIC   COUNT(DISTINCT CASE WHEN top_1_pct_flag = 1 THEN DEERS_PATIENT_IDENTIFIER END) AS top_1_pct,
# MAGIC   COUNT(DISTINCT CASE WHEN top_2_pct_flag = 1 THEN DEERS_PATIENT_IDENTIFIER END) AS top_2_pct
# MAGIC FROM hhi_ds.medical_ip_tiered
# MAGIC GROUP BY medical_inhome_priority_tier
# MAGIC ORDER BY members DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Medical diagnosis flagging on authorizations
# MAGIC
# MAGIC Flags each authorization's diagnoses against the medical conditions of interest. Codes are exploded
# MAGIC from the comma-delimited `all_auth_dx_codes` before matching, then re-aggregated to auth grain.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Prefix-based lookup for the medical conditions used in tiering
# MAGIC CREATE OR REPLACE TABLE hhi_ds.medical_dx_prefixes AS
# MAGIC SELECT * FROM VALUES
# MAGIC   ('N18',   'CKD'),
# MAGIC   ('I21',   'MI'),
# MAGIC   ('I22',   'MI'),
# MAGIC   ('I50',   'CHF'),
# MAGIC   ('J44',   'COPD'),
# MAGIC   ('J45',   'Asthma'),
# MAGIC   ('E10',   'Diabetes'),
# MAGIC   ('E11',   'Diabetes'),
# MAGIC   ('I25',   'CAD'),
# MAGIC   ('F01',   'Dementia'),
# MAGIC   ('F02',   'Dementia'),
# MAGIC   ('F03',   'Dementia'),
# MAGIC   ('G30',   'Alzheimers'),
# MAGIC   ('G20',   'Parkinsons'),
# MAGIC   ('G1221', 'ALS'),
# MAGIC   ('G80',   'Cerebral_palsy'),
# MAGIC   ('G10',   'Huntingtons'),
# MAGIC   ('G71',   'Muscular_dystrophy'),
# MAGIC   ('Z76',   'Transplant'),
# MAGIC   ('O09',   'HighRiskPregnancy'),
# MAGIC   ('O12',   'HighRiskPregnancy'),
# MAGIC   ('O13',   'HighRiskPregnancy'),
# MAGIC   ('O14',   'HighRiskPregnancy'),
# MAGIC   ('O15',   'HighRiskPregnancy'),
# MAGIC   ('O16',   'HighRiskPregnancy'),
# MAGIC   ('O244',  'HighRiskPregnancy')
# MAGIC AS t(dx_prefix, med_category);

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_auth_dx_flags AS
# MAGIC WITH exploded AS (
# MAGIC   SELECT
# MAGIC     a.TAU_UID,
# MAGIC     UPPER(REPLACE(TRIM(code), '.', '')) AS dx_code
# MAGIC   FROM hhi_ds.medical_inpatient_auths a
# MAGIC   LATERAL VIEW EXPLODE(SPLIT(a.all_auth_dx_codes, ',')) t AS code
# MAGIC   WHERE a.all_auth_dx_codes IS NOT NULL
# MAGIC     AND TRIM(code) <> ''
# MAGIC ),
# MAGIC matched AS (
# MAGIC   SELECT DISTINCT
# MAGIC     e.TAU_UID,
# MAGIC     e.dx_code,
# MAGIC     p.med_category
# MAGIC   FROM exploded e
# MAGIC   INNER JOIN hhi_ds.medical_dx_prefixes p
# MAGIC     ON e.dx_code LIKE CONCAT(p.dx_prefix, '%')
# MAGIC )
# MAGIC SELECT
# MAGIC   TAU_UID,
# MAGIC   1 AS med_icd,
# MAGIC   MAX(CASE WHEN med_category = 'CKD'                THEN 1 ELSE 0 END) AS ckd_med_icd,
# MAGIC   MAX(CASE WHEN med_category = 'MI'                 THEN 1 ELSE 0 END) AS mi_med_icd,
# MAGIC   MAX(CASE WHEN med_category = 'CHF'                THEN 1 ELSE 0 END) AS chf_med_icd,
# MAGIC   MAX(CASE WHEN med_category = 'COPD'               THEN 1 ELSE 0 END) AS copd_med_icd,
# MAGIC   MAX(CASE WHEN med_category = 'Asthma'             THEN 1 ELSE 0 END) AS asthma_med_icd,
# MAGIC   MAX(CASE WHEN med_category = 'Diabetes'           THEN 1 ELSE 0 END) AS diabetes_med_icd,
# MAGIC   MAX(CASE WHEN med_category = 'CAD'                THEN 1 ELSE 0 END) AS cad_med_icd,
# MAGIC   MAX(CASE WHEN med_category = 'Dementia'           THEN 1 ELSE 0 END) AS dementia_med_icd,
# MAGIC   MAX(CASE WHEN med_category = 'Alzheimers'         THEN 1 ELSE 0 END) AS alzheimers_med_icd,
# MAGIC   MAX(CASE WHEN med_category = 'Parkinsons'         THEN 1 ELSE 0 END) AS parkinsons_med_icd,
# MAGIC   MAX(CASE WHEN med_category = 'ALS'                THEN 1 ELSE 0 END) AS als_med_icd,
# MAGIC   MAX(CASE WHEN med_category = 'Cerebral_palsy'     THEN 1 ELSE 0 END) AS cerebral_palsy_med_icd,
# MAGIC   MAX(CASE WHEN med_category = 'Huntingtons'        THEN 1 ELSE 0 END) AS huntingtons_med_icd,
# MAGIC   MAX(CASE WHEN med_category = 'Muscular_dystrophy' THEN 1 ELSE 0 END) AS muscular_dystrophy_med_icd,
# MAGIC   MAX(CASE WHEN med_category = 'Transplant'         THEN 1 ELSE 0 END) AS transplant_med_icd,
# MAGIC   MAX(CASE WHEN med_category = 'HighRiskPregnancy'  THEN 1 ELSE 0 END) AS highrisk_pregnancy_med_icd,
# MAGIC   -- high-acuity cluster
# MAGIC   MAX(CASE WHEN med_category IN ('MI','CHF','CKD','Transplant','ALS','Huntingtons')
# MAGIC            THEN 1 ELSE 0 END) AS urgent_med_icd,
# MAGIC   MAX(1) AS med_condition_of_interest,
# MAGIC   CONCAT_WS(',', SORT_ARRAY(COLLECT_SET(dx_code))) AS matched_med_dx_codes
# MAGIC FROM matched
# MAGIC GROUP BY TAU_UID;

# COMMAND ----------

# MAGIC %md
# MAGIC #Staging output (member x auth)
# MAGIC
# MAGIC Grain: one row per member per authorization

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tier 1 overrides (11/10 CM review)
# MAGIC Auths carrying any diagnosis in `hhi_ds.inhome_tier1_override_codes` (program = 'Medical', active) are
# MAGIC forced to Tier 1, whatever the member's risk-strat tier. Matching is on the auth's PRIMARY diagnosis only (11/12).
# MAGIC To turn an override off, set `active = false` on its row - no code change needed.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_auth_tier1_override AS
# MAGIC WITH dx AS (
# MAGIC   -- 11/12 decision: primary diagnosis only (TDA_SEQUENCE = 1)
# MAGIC   SELECT a.TAU_UID, UPPER(REPLACE(TRIM(a.primary_auth_dx_code), '.', '')) AS dx_code
# MAGIC   FROM hhi_ds.medical_inpatient_auths a
# MAGIC   WHERE a.primary_auth_dx_code IS NOT NULL
# MAGIC )
# MAGIC ,
# MAGIC hits AS (
# MAGIC   SELECT dx.TAU_UID, o.label, dx.dx_code AS code
# MAGIC   FROM dx
# MAGIC   INNER JOIN hhi_ds.inhome_tier1_override_codes o
# MAGIC     ON o.program = 'Medical' AND o.active AND dx.dx_code LIKE CONCAT(o.dx_prefix, '%')
# MAGIC   UNION ALL
# MAGIC   -- 12/03: NICU admission (signals in hhi_ds.inhome_nicu_signals), whatever the diagnosis
# MAGIC   SELECT n.TAU_UID, 'NICU admission' AS label, n.nicu_signals AS code
# MAGIC   FROM hhi_ds.med_nicu_auths n
# MAGIC   WHERE n.TAU_UID IN (SELECT TAU_UID FROM hhi_ds.medical_inpatient_auths)
# MAGIC )
# MAGIC SELECT
# MAGIC   TAU_UID,
# MAGIC   CONCAT_WS('; ', SORT_ARRAY(COLLECT_SET(label))) AS override_label,
# MAGIC   CONCAT_WS(',',  SORT_ARRAY(COLLECT_SET(code)))  AS override_dx_codes
# MAGIC FROM hits
# MAGIC GROUP BY TAU_UID;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT override_label, COUNT(*) AS auths FROM hhi_ds.med_auth_tier1_override GROUP BY override_label ORDER BY auths DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Auth lookback window (12/03)
# MAGIC For every auth in today's population, looks back `lookback_days` in CareRadius for a **separate, earlier
# MAGIC facility stay** (Inpatient Hospital, Inpatient Psych, Residential SUD) and escalates the member one tier
# MAGIC (3 -> 2, 2 -> 1) or straight to Tier 1, depending on the `lookback_bump` widget.
# MAGIC
# MAGIC **No double counting with risk strat:**
# MAGIC 1. Only real facility stays count: approved inpatient components, admit date present, no 2099 placeholder dates.
# MAGIC 2. Auths that overlap or run back to back (duplicates, psych -> hospital -> residential transfers) are merged into
# MAGIC    one stay, the same way claims builds one episode. The stay that contains today's admission never counts.
# MAGIC 3. Each stay is matched to `hhi_silver.inpatient_hospital_episodes` (3 days of slack). Under the `dedup` rule a
# MAGIC    stay that already has a claims episode is **already in risk strat** and does not escalate again.
# MAGIC
# MAGIC Overrides still win: an override auth is Tier 1 whatever the lookback says. `model_tier` keeps the tier the
# MAGIC model gave, so every change is traceable. Sizing: `05_Analysis_Auth_Lookback_Sizing`.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 12/03 auth lookback window. One row per auth in today's population that has a prior stay in the window.
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_auth_lookback AS
# MAGIC WITH idx AS (
# MAGIC   SELECT DISTINCT CAST(DEERS_PATIENT_IDENTIFIER AS STRING) AS DEERS, TAU_UID,
# MAGIC          CAST(auth_admit_date AS DATE) AS admit
# MAGIC   FROM hhi_ds.medical_inpatient_auths
# MAGIC ),
# MAGIC mem AS (
# MAGIC   SELECT DISTINCT CAST(MEM_UID AS STRING) AS member_uid, CAST(MEM_ID AS STRING) AS DEERS
# MAGIC   FROM hhi_ds.med_memeber_bridge
# MAGIC   WHERE CAST(MEM_ID AS STRING) IN (SELECT DEERS FROM idx)
# MAGIC ),
# MAGIC tau AS (   -- latest snapshot of every facility auth for these members (silver keeps every snapshot)
# MAGIC   SELECT TAU_UID, DEERS, setting
# MAGIC   FROM (
# MAGIC     SELECT ta.TAU_UID, m.DEERS, ta.TAU_POS_SUMMARY AS setting,
# MAGIC            ROW_NUMBER() OVER (PARTITION BY ta.TAU_UID ORDER BY ta.PROCESS_DATE_TIME DESC) AS rn
# MAGIC     FROM edp_silver.cr_tau_treatment_authorization ta
# MAGIC     INNER JOIN mem m ON CAST(ta.TAU_MEM_UID AS STRING) = m.member_uid
# MAGIC   )
# MAGIC   WHERE rn = 1
# MAGIC     AND setting IN ('Inpatient Hospital', 'Inpatient Psychiatric Facility',
# MAGIC                     'Residential Substance Use Treatment Center',
# MAGIC                     'Residential Substance Abuse Treatment Facility')
# MAGIC ),
# MAGIC tcm AS (
# MAGIC   SELECT TCM_TAU_UID AS TAU_UID,
# MAGIC          CAST(MIN(CASE WHEN TCM_DATE_ADMITTED   < '2099-01-01' THEN TCM_DATE_ADMITTED   END) AS DATE) AS admit,
# MAGIC          CAST(MAX(CASE WHEN TCM_DATE_DISCHARGED < '2099-01-01' THEN TCM_DATE_DISCHARGED END) AS DATE) AS discharge,
# MAGIC          MAX(CASE WHEN TCM_AST_CODE IN ('A1','A6','A1AUTO','A6AUTO')
# MAGIC                     OR (TCM_AST_CODE <> 'CXL' AND COALESCE(TCM_INPATIENT_AUTHD_YN, TCM_INPATIENT_REQD_YN) = 'Y')
# MAGIC                   THEN 1 ELSE 0 END) AS inp_flag
# MAGIC   FROM edp_silver.cr_tcm_tau_component
# MAGIC   WHERE TCM_TAU_UID IN (SELECT TAU_UID FROM tau)
# MAGIC   GROUP BY TCM_TAU_UID
# MAGIC ),
# MAGIC auths AS (   -- open or undated discharge: treat as a one-day stay so it cannot swallow later stays
# MAGIC   SELECT t.DEERS, t.setting, k.admit, COALESCE(k.discharge, k.admit) AS stay_end_est
# MAGIC   FROM tau t
# MAGIC   INNER JOIN tcm k ON k.TAU_UID = t.TAU_UID
# MAGIC   WHERE k.inp_flag = 1 AND k.admit IS NOT NULL AND k.admit <= DATE('${hhi.run_date}')
# MAGIC ),
# MAGIC ordered AS (
# MAGIC   SELECT *, MAX(stay_end_est) OVER (PARTITION BY DEERS ORDER BY admit, stay_end_est
# MAGIC                                     ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prev_end
# MAGIC   FROM auths
# MAGIC ),
# MAGIC numbered AS (   -- a new stay starts when the admit is more than 1 day after everything before it
# MAGIC   SELECT *, SUM(CASE WHEN prev_end IS NULL OR admit > DATE_ADD(prev_end, 1) THEN 1 ELSE 0 END)
# MAGIC               OVER (PARTITION BY DEERS ORDER BY admit, stay_end_est ROWS UNBOUNDED PRECEDING) AS stay_seq
# MAGIC   FROM ordered
# MAGIC ),
# MAGIC stays AS (
# MAGIC   SELECT DEERS, stay_seq, MIN(admit) AS stay_start, MAX(stay_end_est) AS stay_end,
# MAGIC          CONCAT_WS(' / ', SORT_ARRAY(COLLECT_SET(setting))) AS settings
# MAGIC   FROM numbered
# MAGIC   GROUP BY DEERS, stay_seq
# MAGIC ),
# MAGIC eps AS (   -- claims episodes = what risk strat counts
# MAGIC   SELECT DISTINCT CAST(DEERS_PATIENT_IDENTIFIER AS STRING) AS DEERS,
# MAGIC          CAST(EPISODE_START_DATE AS DATE) AS ep_start, CAST(EPISODE_END_DATE AS DATE) AS ep_end
# MAGIC   FROM hhi_silver.inpatient_hospital_episodes
# MAGIC   WHERE CAST(DEERS_PATIENT_IDENTIFIER AS STRING) IN (SELECT DEERS FROM idx)
# MAGIC ),
# MAGIC stays_matched AS (
# MAGIC   SELECT s.DEERS, s.stay_seq, s.stay_start, s.stay_end, s.settings,
# MAGIC          MAX(CASE WHEN e.DEERS IS NOT NULL THEN 1 ELSE 0 END) AS in_claims
# MAGIC   FROM stays s
# MAGIC   LEFT JOIN eps e
# MAGIC     ON e.DEERS = s.DEERS
# MAGIC    AND s.stay_start <= DATE_ADD(e.ep_end, 3)
# MAGIC    AND s.stay_end   >= DATE_SUB(e.ep_start, 3)
# MAGIC   GROUP BY s.DEERS, s.stay_seq, s.stay_start, s.stay_end, s.settings
# MAGIC ),
# MAGIC prior AS (
# MAGIC   SELECT i.TAU_UID, s.settings, s.in_claims, DATEDIFF(i.admit, s.stay_end) AS days_before
# MAGIC   FROM idx i
# MAGIC   INNER JOIN stays_matched s
# MAGIC     ON s.DEERS = i.DEERS
# MAGIC    AND s.stay_start < i.admit
# MAGIC    AND s.stay_end  >= DATE_SUB(i.admit, ${hhi.lookback_days})
# MAGIC    AND NOT (i.admit BETWEEN s.stay_start AND DATE_ADD(s.stay_end, 1))   -- same stay as this auth
# MAGIC ),
# MAGIC agg AS (
# MAGIC   SELECT TAU_UID,
# MAGIC          COUNT(*)                                          AS lb_prior_stays,
# MAGIC          SUM(CASE WHEN in_claims = 0 THEN 1 ELSE 0 END)    AS lb_prior_stays_not_in_claims,
# MAGIC          MIN(days_before)                                  AS lb_days_since_last_discharge,
# MAGIC          MIN_BY(settings, days_before)                     AS lb_last_setting
# MAGIC   FROM prior
# MAGIC   GROUP BY TAU_UID
# MAGIC )
# MAGIC SELECT
# MAGIC   a.*,
# MAGIC   CASE WHEN a.lb_prior_stays > 0               THEN 1 ELSE 0 END AS lb_hit_flag_rule,
# MAGIC   CASE WHEN a.lb_prior_stays_not_in_claims > 0 THEN 1 ELSE 0 END AS lb_hit_dedup_rule,
# MAGIC   CASE '${hhi.lookback_rule}'
# MAGIC     WHEN 'flag'  THEN CASE WHEN a.lb_prior_stays > 0               THEN 1 ELSE 0 END
# MAGIC     WHEN 'dedup' THEN CASE WHEN a.lb_prior_stays_not_in_claims > 0 THEN 1 ELSE 0 END
# MAGIC     ELSE 0
# MAGIC   END AS lookback_hit,
# MAGIC   -- broad, criteria-level wording (same convention as the other tier reasons)
# MAGIC   CONCAT('Recent inpatient stay (last ', '${hhi.lookback_days}', ' days)') AS lookback_reason
# MAGIC FROM agg a;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Lookback coverage this run (both rules shown, whatever the widget says)
# MAGIC SELECT
# MAGIC   COUNT(DISTINCT i.TAU_UID)                                              AS auths_today,
# MAGIC   COUNT(DISTINCT CASE WHEN lb.lb_hit_flag_rule  = 1 THEN i.TAU_UID END)  AS auths_with_prior_stay,
# MAGIC   COUNT(DISTINCT CASE WHEN lb.lb_hit_dedup_rule = 1 THEN i.TAU_UID END)  AS auths_with_stay_not_in_claims,
# MAGIC   COUNT(DISTINCT CASE WHEN lb.lookback_hit      = 1 THEN i.TAU_UID END)  AS auths_escalating_under_current_rule,
# MAGIC   '${hhi.lookback_rule}'                                                AS current_rule
# MAGIC FROM hhi_ds.medical_inpatient_auths i
# MAGIC LEFT JOIN hhi_ds.med_auth_lookback lb ON lb.TAU_UID = i.TAU_UID;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.medical_inpatient_auths_flagged AS
# MAGIC SELECT
# MAGIC   DATE('${hhi.run_date}') AS run_date,
# MAGIC
# MAGIC   a.DEERS_PATIENT_IDENTIFIER,
# MAGIC   COALESCE(t.Bene_risk_score, rs.Bene_risk_score)       AS Bene_risk_score,
# MAGIC   COALESCE(t.Bene_risk_category, rs.Bene_risk_category) AS Bene_risk_category,
# MAGIC   t.Readmission_risk_score,
# MAGIC   COALESCE(t.medical_inhome_priority_tier, 'Tier 3') AS model_tier,
# MAGIC   CASE WHEN ov.TAU_UID IS NOT NULL THEN 'Tier 1'                                      -- 11/10 override
# MAGIC        WHEN COALESCE(lb.lookback_hit, 0) = 1
# MAGIC             AND ('${hhi.lookback_bump}' = 'tier1' OR COALESCE(t.medical_inhome_priority_tier, 'Tier 3') <> 'Tier 3')
# MAGIC          THEN 'Tier 1'                                                                  -- 12/03 lookback
# MAGIC        WHEN COALESCE(lb.lookback_hit, 0) = 1 THEN 'Tier 2'                              -- 12/03 lookback
# MAGIC        ELSE COALESCE(t.medical_inhome_priority_tier, 'Tier 3') END AS medical_inhome_priority_tier,
# MAGIC   ov.override_label,
# MAGIC   ov.override_dx_codes,
# MAGIC   -- 12/03: set only when the lookback actually raised the tier
# MAGIC   CASE WHEN ov.TAU_UID IS NULL AND COALESCE(lb.lookback_hit, 0) = 1
# MAGIC             AND COALESCE(t.medical_inhome_priority_tier, 'Tier 3') <> 'Tier 1'
# MAGIC        THEN lb.lookback_reason END AS lookback_label,
# MAGIC   COALESCE(lb.lb_prior_stays, 0)               AS lb_prior_stays,
# MAGIC   COALESCE(lb.lb_prior_stays_not_in_claims, 0) AS lb_prior_stays_not_in_claims,
# MAGIC   lb.lb_days_since_last_discharge,
# MAGIC   lb.lb_last_setting,
# MAGIC   CASE
# MAGIC     WHEN t.DEERS_PATIENT_IDENTIFIER IS NOT NULL THEN NULL
# MAGIC     WHEN rs.b IS NULL THEN 'Not in risk stratification population - default Tier 3'
# MAGIC     WHEN COALESCE(rs.Bene_risk_category, '') NOT IN ('Highly complex', 'High risk', 'Moderate risk')
# MAGIC       THEN CONCAT(COALESCE(rs.Bene_risk_category, 'No risk category'), ' - default Tier 3')
# MAGIC     ELSE 'No prior qualifying medical IP in claims - default Tier 3'
# MAGIC   END AS default_tier_reason,
# MAGIC
# MAGIC   -- auth + episode
# MAGIC   a.TAU_UID,
# MAGIC   a.TAU_REFERENCE_NUMBER,
# MAGIC   a.TAU_MEM_UID,
# MAGIC   a.auth_admit_date,
# MAGIC   a.auth_discharge_date,
# MAGIC   a.max_days_los,
# MAGIC   a.TAU_POS_SUMMARY,
# MAGIC   a.TAU_STATUS_SUMMARY,
# MAGIC   a.TAU_AUTH_CLOSED_YN,
# MAGIC   a.TAU_REASON_FOR_REFERRAL,
# MAGIC   a.AUP_CODE,
# MAGIC   a.PROFILE_CATEGORY,
# MAGIC
# MAGIC   -- auth dx
# MAGIC   a.primary_auth_dx_code,
# MAGIC   a.primary_auth_dx_desc,
# MAGIC   a.all_auth_dx_codes,
# MAGIC   a.auth_dx_count,
# MAGIC   a.cc_medical_dx_codes,
# MAGIC   a.cc_medical_categories,
# MAGIC   a.cc_medical_dx_count,
# MAGIC   a.procedure_codes_all_auth,
# MAGIC
# MAGIC   -- dx flags
# MAGIC   COALESCE(f.med_icd,                    0) AS med_icd,
# MAGIC   COALESCE(f.ckd_med_icd,                0) AS ckd_med_icd,
# MAGIC   COALESCE(f.mi_med_icd,                 0) AS mi_med_icd,
# MAGIC   COALESCE(f.chf_med_icd,                0) AS chf_med_icd,
# MAGIC   COALESCE(f.copd_med_icd,               0) AS copd_med_icd,
# MAGIC   COALESCE(f.asthma_med_icd,             0) AS asthma_med_icd,
# MAGIC   COALESCE(f.diabetes_med_icd,           0) AS diabetes_med_icd,
# MAGIC   COALESCE(f.cad_med_icd,                0) AS cad_med_icd,
# MAGIC   COALESCE(f.dementia_med_icd,           0) AS dementia_med_icd,
# MAGIC   COALESCE(f.alzheimers_med_icd,         0) AS alzheimers_med_icd,
# MAGIC   COALESCE(f.parkinsons_med_icd,         0) AS parkinsons_med_icd,
# MAGIC   COALESCE(f.als_med_icd,                0) AS als_med_icd,
# MAGIC   COALESCE(f.cerebral_palsy_med_icd,     0) AS cerebral_palsy_med_icd,
# MAGIC   COALESCE(f.huntingtons_med_icd,        0) AS huntingtons_med_icd,
# MAGIC   COALESCE(f.muscular_dystrophy_med_icd, 0) AS muscular_dystrophy_med_icd,
# MAGIC   COALESCE(f.transplant_med_icd,         0) AS transplant_med_icd,
# MAGIC   COALESCE(f.highrisk_pregnancy_med_icd, 0) AS highrisk_pregnancy_med_icd,
# MAGIC   COALESCE(f.urgent_med_icd,             0) AS urgent_med_icd,
# MAGIC   COALESCE(f.med_condition_of_interest,  0) AS med_condition_of_interest,
# MAGIC   f.matched_med_dx_codes,
# MAGIC
# MAGIC   -- claims
# MAGIC   t.Chronic_dx_count, t.Readmissions_count, t.Hospitalizations_count, t.EDvisits_count,
# MAGIC   t.CHF_IP_count, t.COPD_IP_count, t.Diabetes_IP_count, t.CAD_IP_count, t.Asthma_IP_count,
# MAGIC   t.CKD_IP_count, t.MI_IP_count, t.Dementia_IP_count, t.Parkinsons_IP_count, t.ALS_IP_count,
# MAGIC   t.Cerebral_palsy_IP_count, t.Huntingtons_IP_count, t.Muscular_dystrophy_IP_count,
# MAGIC   t.Transplant_IP_count,
# MAGIC   t.CKD_ED_count, t.MI_ED_count, t.CAD_ED_count, t.CHF_ED_count, t.COPD_ED_count,
# MAGIC   t.Diabetes_ED_count,
# MAGIC   t.extended_los_flag, t.short_los_flag,
# MAGIC   t.Dementia_ind, t.CKD_ind, t.Alzheimers_ind2, t.current_highrisk_pregnancy_ind,
# MAGIC
# MAGIC   -- other
# MAGIC   t.cost_in_past_year, t.top_1_pct_flag, t.top_2_pct_flag,
# MAGIC   t.urban_flag, t.suburban_flag, t.rural_flag
# MAGIC
# MAGIC FROM hhi_ds.medical_inpatient_auths a
# MAGIC LEFT JOIN hhi_ds.medical_ip_tiered t   -- was INNER JOIN (11/10)
# MAGIC   ON CAST(a.DEERS_PATIENT_IDENTIFIER AS STRING) = CAST(t.DEERS_PATIENT_IDENTIFIER AS STRING)
# MAGIC LEFT JOIN hhi_ds.med_auth_tier1_override ov
# MAGIC   ON a.TAU_UID = ov.TAU_UID
# MAGIC LEFT JOIN hhi_ds.med_auth_lookback lb   -- 12/03 lookback
# MAGIC   ON a.TAU_UID = lb.TAU_UID
# MAGIC LEFT JOIN (
# MAGIC   SELECT CAST(DEERS_PATIENT_IDENTIFIER AS STRING) AS b,
# MAGIC          MAX(Bene_risk_score) AS Bene_risk_score, MAX(Bene_risk_category) AS Bene_risk_category
# MAGIC   FROM hhi_ds.riskstratification_population
# MAGIC   GROUP BY CAST(DEERS_PATIENT_IDENTIFIER AS STRING)
# MAGIC ) rs
# MAGIC   ON rs.b = CAST(a.DEERS_PATIENT_IDENTIFIER AS STRING)
# MAGIC LEFT JOIN hhi_ds.med_auth_dx_flags f
# MAGIC   ON a.TAU_UID = f.TAU_UID
# MAGIC -- Same population as before (eligible members), plus override auths, plus everyone if default Tier 3 is on
# MAGIC WHERE t.DEERS_PATIENT_IDENTIFIER IS NOT NULL
# MAGIC    OR ov.TAU_UID IS NOT NULL
# MAGIC    OR '${hhi.med_default_tier3}' = 'true';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 12/03: where each final tier came from
# MAGIC SELECT
# MAGIC   model_tier,
# MAGIC   medical_inhome_priority_tier AS final_tier,
# MAGIC   CASE WHEN override_label IS NOT NULL THEN 'Override'
# MAGIC        WHEN lookback_label IS NOT NULL THEN 'Lookback'
# MAGIC        ELSE 'Model' END                  AS source,
# MAGIC   COUNT(*)                                AS auth_rows,
# MAGIC   COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER) AS members
# MAGIC FROM hhi_ds.medical_inpatient_auths_flagged
# MAGIC GROUP BY 1, 2, 3
# MAGIC ORDER BY 1, 2, 3;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   medical_inhome_priority_tier,
# MAGIC   COUNT(*)                                 AS auth_rows,
# MAGIC   COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER) AS members,
# MAGIC   SUM(med_condition_of_interest)           AS auths_with_med_dx,
# MAGIC   SUM(urgent_med_icd)                      AS auths_urgent_cluster
# MAGIC FROM hhi_ds.medical_inpatient_auths_flagged
# MAGIC GROUP BY medical_inhome_priority_tier
# MAGIC ORDER BY medical_inhome_priority_tier;

# COMMAND ----------

# MAGIC %md
# MAGIC #Final output - tiered members
# MAGIC
# MAGIC `bh_inpatient_auths_flagged` is at member x auth grain. This section collapses to **one row per member**
# MAGIC
# MAGIC Where a member has more than one qualifying admission in the window, the **most recent** admission is
# MAGIC kept, and the BH condition flags are OR'd across all of that member's auths so nothing relevant is lost 

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_tiered_members AS
# MAGIC WITH processed AS (   -- 12/11: auths already handled by a previous run
# MAGIC   SELECT DISTINCT CAST(DEERS_PATIENT_IDENTIFIER AS STRING) AS p_deers, CAST(TAU_UID AS STRING) AS p_tau_uid
# MAGIC   FROM hhi_ds.med_inhome_selection_ledger_auths
# MAGIC ),
# MAGIC member_rollup AS (
# MAGIC   SELECT
# MAGIC     DEERS_PATIENT_IDENTIFIER,
# MAGIC     MAX(run_date)                        AS run_date,
# MAGIC     MAX(Bene_risk_score)                 AS Bene_risk_score,
# MAGIC     MAX(Bene_risk_category)              AS Bene_risk_category,
# MAGIC     MAX(Readmission_risk_score)          AS Readmission_risk_score,
# MAGIC     CASE MIN(CASE medical_inhome_priority_tier WHEN 'Tier 1' THEN 1 WHEN 'Tier 2' THEN 2 WHEN 'Tier 3' THEN 3 ELSE 4 END)
# MAGIC     WHEN 1 THEN 'Tier 1' WHEN 2 THEN 'Tier 2' WHEN 3 THEN 'Tier 3' ELSE 'Other' END AS medical_inhome_priority_tier,  -- MAX() picked the lowest tier as text
# MAGIC     NULLIF(CONCAT_WS('; ', SORT_ARRAY(COLLECT_SET(override_label))), '') AS override_label,
# MAGIC     NULLIF(CONCAT_WS('; ', SORT_ARRAY(COLLECT_SET(lookback_label))), '') AS lookback_label,   -- 12/03
# MAGIC     MAX(CASE WHEN override_label IS NOT NULL THEN auth_admit_date END) AS override_admit_date,  -- 12/11
# MAGIC     MAX(default_tier_reason)             AS default_tier_reason,
# MAGIC
# MAGIC     COUNT(DISTINCT TAU_UID)              AS qualifying_auth_count,
# MAGIC     MIN(auth_admit_date)                 AS earliest_admit_date,
# MAGIC     MAX(auth_admit_date)                 AS latest_admit_date,
# MAGIC     MAX(auth_discharge_date)             AS latest_discharge_date,
# MAGIC     MAX(max_days_los)                    AS max_auth_los,
# MAGIC
# MAGIC     -- dx flags OR'd across all of the member's qualifying auths
# MAGIC     MAX(med_icd)                         AS med_icd,
# MAGIC     MAX(ckd_med_icd)                     AS ckd_med_icd,
# MAGIC     MAX(mi_med_icd)                      AS mi_med_icd,
# MAGIC     MAX(chf_med_icd)                     AS chf_med_icd,
# MAGIC     MAX(copd_med_icd)                    AS copd_med_icd,
# MAGIC     MAX(asthma_med_icd)                  AS asthma_med_icd,
# MAGIC     MAX(diabetes_med_icd)                AS diabetes_med_icd,
# MAGIC     MAX(cad_med_icd)                     AS cad_med_icd,
# MAGIC     MAX(dementia_med_icd)                AS dementia_med_icd,
# MAGIC     MAX(alzheimers_med_icd)              AS alzheimers_med_icd,
# MAGIC     MAX(parkinsons_med_icd)              AS parkinsons_med_icd,
# MAGIC     MAX(als_med_icd)                     AS als_med_icd,
# MAGIC     MAX(cerebral_palsy_med_icd)          AS cerebral_palsy_med_icd,
# MAGIC     MAX(huntingtons_med_icd)             AS huntingtons_med_icd,
# MAGIC     MAX(muscular_dystrophy_med_icd)      AS muscular_dystrophy_med_icd,
# MAGIC     MAX(transplant_med_icd)              AS transplant_med_icd,
# MAGIC     MAX(highrisk_pregnancy_med_icd)      AS highrisk_pregnancy_med_icd,
# MAGIC     MAX(urgent_med_icd)                  AS urgent_med_icd,
# MAGIC     MAX(med_condition_of_interest)       AS med_condition_of_interest,
# MAGIC
# MAGIC     -- claims-based utilization
# MAGIC     MAX(Chronic_dx_count)                AS Chronic_dx_count,
# MAGIC     MAX(Readmissions_count)              AS Readmissions_count,
# MAGIC     MAX(Hospitalizations_count)          AS Hospitalizations_count,
# MAGIC     MAX(EDvisits_count)                  AS EDvisits_count,
# MAGIC     MAX(CHF_IP_count)                    AS CHF_IP_count,
# MAGIC     MAX(COPD_IP_count)                   AS COPD_IP_count,
# MAGIC     MAX(Diabetes_IP_count)               AS Diabetes_IP_count,
# MAGIC     MAX(CAD_IP_count)                    AS CAD_IP_count,
# MAGIC     MAX(CKD_IP_count)                    AS CKD_IP_count,
# MAGIC     MAX(MI_IP_count)                     AS MI_IP_count,
# MAGIC     MAX(Transplant_IP_count)             AS Transplant_IP_count,
# MAGIC     MAX(extended_los_flag)               AS extended_los_flag,
# MAGIC     MAX(short_los_flag)                  AS short_los_flag,
# MAGIC     MAX(Dementia_ind)                    AS Dementia_ind,
# MAGIC     MAX(CKD_ind)                         AS CKD_ind,
# MAGIC     MAX(Alzheimers_ind2)                 AS Alzheimers_ind2,
# MAGIC     MAX(current_highrisk_pregnancy_ind)  AS current_highrisk_pregnancy_ind,
# MAGIC
# MAGIC     -- other
# MAGIC     MAX(cost_in_past_year)               AS cost_in_past_year,
# MAGIC     MAX(top_1_pct_flag)                  AS top_1_pct_flag,
# MAGIC     MAX(top_2_pct_flag)                  AS top_2_pct_flag,
# MAGIC     MAX(urban_flag)                      AS urban_flag,
# MAGIC     MAX(suburban_flag)                   AS suburban_flag,
# MAGIC     MAX(rural_flag)                      AS rural_flag
# MAGIC   FROM hhi_ds.medical_inpatient_auths_flagged
# MAGIC   GROUP BY DEERS_PATIENT_IDENTIFIER
# MAGIC ),
# MAGIC latest_auth AS (
# MAGIC   SELECT *
# MAGIC   FROM (
# MAGIC     SELECT
# MAGIC       DEERS_PATIENT_IDENTIFIER,
# MAGIC       TAU_UID,
# MAGIC       TAU_REFERENCE_NUMBER,
# MAGIC       override_label AS rep_override_label,  -- 12/11
# MAGIC       CASE WHEN p_tau_uid IS NULL THEN 0 ELSE 1 END AS rep_already_processed,  -- 12/14
# MAGIC       auth_admit_date,
# MAGIC       auth_discharge_date,
# MAGIC       TAU_POS_SUMMARY,
# MAGIC       TAU_STATUS_SUMMARY,
# MAGIC       TAU_AUTH_CLOSED_YN,
# MAGIC       TAU_REASON_FOR_REFERRAL,
# MAGIC       AUP_CODE,
# MAGIC       primary_auth_dx_code,
# MAGIC       primary_auth_dx_desc,
# MAGIC       all_auth_dx_codes,
# MAGIC       matched_med_dx_codes,
# MAGIC       cc_medical_dx_codes,
# MAGIC       cc_medical_categories,
# MAGIC       ROW_NUMBER() OVER (
# MAGIC         PARTITION BY DEERS_PATIENT_IDENTIFIER
# MAGIC         ORDER BY CAST(auth_admit_date AS DATE) DESC,             -- 12/14: newest admission is sent
# MAGIC                  CASE WHEN p_tau_uid IS NULL THEN 0 ELSE 1 END,  -- 12/14: same admit date -> the unprocessed auth
# MAGIC                  TAU_UID DESC
# MAGIC       ) AS rn
# MAGIC     FROM hhi_ds.medical_inpatient_auths_flagged
# MAGIC     LEFT JOIN processed
# MAGIC       ON p_deers = CAST(DEERS_PATIENT_IDENTIFIER AS STRING) AND p_tau_uid = CAST(TAU_UID AS STRING)
# MAGIC   )
# MAGIC   WHERE rn = 1
# MAGIC )
# MAGIC SELECT
# MAGIC   m.run_date,
# MAGIC   m.DEERS_PATIENT_IDENTIFIER,
# MAGIC   m.medical_inhome_priority_tier,
# MAGIC   m.override_label,
# MAGIC   m.lookback_label,
# MAGIC   m.override_admit_date,   -- 12/11
# MAGIC   l.rep_override_label,    -- 12/11
# MAGIC   l.rep_already_processed, -- 12/14
# MAGIC   m.default_tier_reason,
# MAGIC   m.Bene_risk_score,
# MAGIC   m.Bene_risk_category,
# MAGIC   m.Readmission_risk_score,
# MAGIC
# MAGIC   l.TAU_UID                 AS latest_TAU_UID,
# MAGIC   l.TAU_REFERENCE_NUMBER,
# MAGIC   l.auth_admit_date         AS latest_admit_date,
# MAGIC   l.auth_discharge_date     AS latest_discharge_date,
# MAGIC   DATEDIFF(DATE('${hhi.run_date}'), CAST(l.auth_admit_date AS DATE))     AS days_since_admit,
# MAGIC   DATEDIFF(DATE('${hhi.run_date}'), CAST(l.auth_discharge_date AS DATE)) AS days_since_discharge,
# MAGIC   l.TAU_STATUS_SUMMARY,
# MAGIC   l.TAU_AUTH_CLOSED_YN,
# MAGIC   l.TAU_REASON_FOR_REFERRAL,
# MAGIC   l.primary_auth_dx_code,
# MAGIC   l.primary_auth_dx_desc,
# MAGIC   l.all_auth_dx_codes,
# MAGIC   l.matched_med_dx_codes,
# MAGIC   l.cc_medical_dx_codes,
# MAGIC   l.cc_medical_categories,
# MAGIC
# MAGIC   m.qualifying_auth_count,
# MAGIC   m.earliest_admit_date,
# MAGIC   m.max_auth_los,
# MAGIC
# MAGIC   m.urgent_med_icd,
# MAGIC   m.med_condition_of_interest,
# MAGIC   m.ckd_med_icd, m.mi_med_icd, m.chf_med_icd, m.copd_med_icd, m.asthma_med_icd,
# MAGIC   m.diabetes_med_icd, m.cad_med_icd, m.dementia_med_icd, m.alzheimers_med_icd,
# MAGIC   m.parkinsons_med_icd, m.als_med_icd, m.cerebral_palsy_med_icd, m.huntingtons_med_icd,
# MAGIC   m.muscular_dystrophy_med_icd, m.transplant_med_icd, m.highrisk_pregnancy_med_icd,
# MAGIC
# MAGIC   m.Chronic_dx_count, m.Readmissions_count, m.Hospitalizations_count, m.EDvisits_count,
# MAGIC   m.CHF_IP_count, m.COPD_IP_count, m.Diabetes_IP_count, m.CAD_IP_count,
# MAGIC   m.CKD_IP_count, m.MI_IP_count, m.Transplant_IP_count,
# MAGIC   m.extended_los_flag, m.short_los_flag,
# MAGIC   m.Dementia_ind, m.CKD_ind, m.Alzheimers_ind2, m.current_highrisk_pregnancy_ind,
# MAGIC
# MAGIC   m.cost_in_past_year, m.top_1_pct_flag, m.top_2_pct_flag,
# MAGIC   m.urban_flag, m.suburban_flag, m.rural_flag
# MAGIC
# MAGIC FROM member_rollup m
# MAGIC INNER JOIN latest_auth l
# MAGIC   ON m.DEERS_PATIENT_IDENTIFIER = l.DEERS_PATIENT_IDENTIFIER;

# COMMAND ----------

# MAGIC %md
# MAGIC #Validation

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Tier distribution
# MAGIC SELECT
# MAGIC   medical_inhome_priority_tier,
# MAGIC   COUNT(*)                                        AS members,
# MAGIC   ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct_of_total,
# MAGIC   SUM(urgent_med_icd)                              AS urgent_dx_members,
# MAGIC   SUM(med_condition_of_interest)                   AS bh_dx_members,
# MAGIC   ROUND(AVG(days_since_admit), 1)                 AS avg_days_since_admit
# MAGIC FROM hhi_ds.med_tiered_members
# MAGIC GROUP BY medical_inhome_priority_tier
# MAGIC ORDER BY medical_inhome_priority_tier;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SELECT * FROM hhi_ds.med_tiered_members
# MAGIC -- WHERE latest_admit_date = '2026-08-09T07:00:00.000+00:00'
# MAGIC -- AND medical_inhome_priority_tier IN ('Tier 1')
# MAGIC
# MAGIC SELECT
# MAGIC     DEERS_PATIENT_IDENTIFIER,
# MAGIC     medical_inhome_priority_tier,
# MAGIC     latest_admit_date,
# MAGIC     latest_discharge_date,
# MAGIC     urgent_med_icd
# MAGIC FROM hhi_ds.med_tiered_members
# MAGIC WHERE latest_discharge_date IS NOT NULL
# MAGIC     AND CAST(latest_discharge_date AS DATE) IN ('2026-08-13', '2026-08-14')
# MAGIC     AND medical_inhome_priority_tier = 'Tier 1'

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SELECT * FROM hhi_ds.riskstratification_population WHERE DEERS_PATIENT_IDENTIFIER = '1047005732'
# MAGIC SELECT * FROM hhi_ds.med_tiered_members WHERE DEERS_PATIENT_IDENTIFIER = '1611644201'

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Daily counts
# MAGIC SELECT
# MAGIC     latest_admit_date,
# MAGIC     COUNT(*) as Members,
# MAGIC     SUM(CASE WHEN medical_inhome_priority_tier = 'Tier 1' THEN 1 ELSE 0 END) as tier1,
# MAGIC     SUM(CASE WHEN medical_inhome_priority_tier = 'Tier 2' THEN 1 ELSE 0 END) as tier2,
# MAGIC     SUM(CASE WHEN medical_inhome_priority_tier = 'Tier 3' THEN 1 ELSE 0 END) as tier3
# MAGIC FROM hhi_ds.med_tiered_members
# MAGIC GROUP BY latest_admit_date
# MAGIC ORDER BY latest_admit_date DESC
# MAGIC LIMIT 90

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     CAST(COALESCE(a.max_auth_received_date, a.auth_admit_date) AS DATE) as recieved_date,
# MAGIC     COUNT(DISTINCT CASE WHEN t.medical_inhome_priority_tier = 'Tier 1' THEN a.DEERS_PATIENT_IDENTIFIER END) AS tier1,
# MAGIC     COUNT(DISTINCT CASE WHEN t.medical_inhome_priority_tier = 'Tier 2' THEN a.DEERS_PATIENT_IDENTIFIER END) AS tier2,
# MAGIC     COUNT(DISTINCT CASE WHEN t.medical_inhome_priority_tier = 'Tier 3' THEN a.DEERS_PATIENT_IDENTIFIER END) AS tier3
# MAGIC FROM hhi_ds.medical_inpatient_auths a
# MAGIC LEFT JOIN hhi_ds.medical_ip_tiered t
# MAGIC     ON CAST(a.DEERS_PATIENT_IDENTIFIER AS STRING) = CAST(t.DEERS_PATIENT_IDENTIFIER AS STRING)
# MAGIC WHERE CAST(COALESCE(a.max_auth_received_date, a.auth_admit_date) AS DATE)
# MAGIC     BETWEEN DATE_SUB(DATE('${hhi.run_date}'), 90) AND DATE('${hhi.run_date}')
# MAGIC GROUP BY 1
# MAGIC ORDER BY recieved_date DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   DATE_FORMAT(CAST(la.auth_admit_date AS DATE),'yyyy-MM') AS admit_month,
# MAGIC   COUNT(DISTINCT la.TAU_UID) AS auths_processed,
# MAGIC   COUNT(DISTINCT CASE WHEN t.medical_inhome_priority_tier = 'Tier 1'
# MAGIC                       THEN la.DEERS_PATIENT_IDENTIFIER END) AS now_tier1,
# MAGIC   COUNT(DISTINCT CASE WHEN t.medical_inhome_priority_tier IN ('Tier 2','Tier 3')
# MAGIC                       THEN la.DEERS_PATIENT_IDENTIFIER END) AS now_tier2_or_3
# MAGIC FROM hhi_ds.med_inhome_selection_ledger_auths la
# MAGIC LEFT JOIN hhi_ds.medical_ip_tiered t
# MAGIC   ON CAST(la.DEERS_PATIENT_IDENTIFIER AS STRING) = CAST(t.DEERS_PATIENT_IDENTIFIER AS STRING)
# MAGIC GROUP BY 1 ORDER BY 1 DESC;

# COMMAND ----------

# MAGIC
# MAGIC %sql
# MAGIC -- Drop-off across pipeline
# MAGIC SELECT 1 AS ord, 'auths in scope (BH + admit window)' AS stage,
# MAGIC        COUNT(DISTINCT TAU_UID) AS auths, COUNT(DISTINCT TAU_MEM_UID) AS members
# MAGIC   FROM hhi_ds.med_auth_scope
# MAGIC UNION ALL
# MAGIC SELECT 2, 'after BH + inpatient + admit date + member bridge',
# MAGIC        COUNT(DISTINCT TAU_UID), COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER)
# MAGIC   FROM hhi_ds.medical_inpatient_auths
# MAGIC UNION ALL
# MAGIC SELECT 3, 'matched to risk stratification population',
# MAGIC        NULL, COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER)
# MAGIC   FROM hhi_ds.medical_risk_approach
# MAGIC UNION ALL
# MAGIC SELECT 4, 'eligible risk category',
# MAGIC        NULL, COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER)
# MAGIC   FROM hhi_ds.medical_ip_population
# MAGIC UNION ALL
# MAGIC SELECT 5, 'final tiered members',
# MAGIC        NULL, COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER)
# MAGIC   FROM hhi_ds.med_tiered_members
# MAGIC ORDER BY ord;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Members with a qualifying auth that never reached the final output, with reason
# MAGIC SELECT
# MAGIC   a.DEERS_PATIENT_IDENTIFIER,
# MAGIC   r.Bene_risk_category,
# MAGIC   CASE
# MAGIC     WHEN r.DEERS_PATIENT_IDENTIFIER IS NULL THEN '1. Not in risk stratification population'
# MAGIC     WHEN e.DEERS_PATIENT_IDENTIFIER IS NULL THEN '2. Risk category not eligible'
# MAGIC     ELSE '3. Other - investigate'
# MAGIC   END AS drop_reason
# MAGIC FROM (SELECT DISTINCT DEERS_PATIENT_IDENTIFIER FROM hhi_ds.medical_inpatient_auths) a
# MAGIC LEFT JOIN (SELECT DISTINCT DEERS_PATIENT_IDENTIFIER, Bene_risk_category FROM hhi_ds.medical_risk_approach) r
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = r.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN (SELECT DISTINCT DEERS_PATIENT_IDENTIFIER FROM hhi_ds.medical_ip_population) e
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = e.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN (SELECT DISTINCT DEERS_PATIENT_IDENTIFIER FROM hhi_ds.med_tiered_members) o
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = o.DEERS_PATIENT_IDENTIFIER
# MAGIC WHERE o.DEERS_PATIENT_IDENTIFIER IS NULL
# MAGIC ORDER BY drop_reason;

# COMMAND ----------

# %sql
# WITH pcurrent as (
#   select *,
#   row_number() over (partition by FAMILY_PATIENT_IDENTIFIER order by pnt_effective_date desc
#   )as tiebreaker
#   from hive_metastore.edp_bronze.membership_pnt_cmtq040
# )
# select * from pcurrent
# where tiebreaker = 1
# and (
#     case when EMC_ENROLLMENT_END_DATE = '00000000' then true
#     else to_date(cast(EMC_ENROLLMENT_END_DATE as string), 'yyyyMMdd') > current_date
#     end
# )

# COMMAND ----------

# MAGIC %md
# MAGIC #Continuous flagging - parameters and ledgers
# MAGIC
# MAGIC Everything above builds `hhi_ds.med_tiered_members`: everyone with a BH inpatient authorization admitted
# MAGIC inside the scan window, tiered. From here on, the notebook flags **members with authorizations we
# MAGIC have not processed before** and sends them out as they arrive.
# MAGIC
# MAGIC ## How this supports multiple runs per day
# MAGIC There is no daily quota, no monthly cap, no waterfall. Each run:
# MAGIC 1. Anti-joins every authorization in the current scan against the processed-auth ledger
# MAGIC 2. Flags every member who has at least one authorization not seen by any previous run
# MAGIC 3. On commit, records those authorizations as processed
# MAGIC
# MAGIC Run it five times a day and each run picks up only what arrived since the previous run. Run it after
# MAGIC a skipped day and it picks up everything from the gap. **Late-arriving authorizations are captured
# MAGIC automatically**: an auth entered today for an admission two weeks ago was never processed, so its
# MAGIC member is flagged today - no separate catch-up logic exists or is needed.
# MAGIC
# MAGIC ## Re-eligibility
# MAGIC A member who has been flagged before is flagged again **only** when a new authorization (a `TAU_UID`
# MAGIC not in the processed ledger) appears for them. There is no time-based re-eligibility and no cooldown
# MAGIC expiry. No new record, no re-flag.
# MAGIC
# MAGIC ## No scan window
# MAGIC There is deliberately no lookback window on the auth scan. Every run reads all BH authorizations and
# MAGIC the processed-auth ledger alone decides what is new. This matches the original notebook's
# MAGIC read-everything behavior and removes the only mechanism by which a member could be silently missed.
# MAGIC If full-table scan time ever becomes a problem, add a wide sanity bound (e.g. received in the last
# MAGIC year) - never a tight window.
# MAGIC
# MAGIC ## Ledgers (persist across runs - do not drop)
# MAGIC - `hhi_ds.med_inhome_selection_ledger` - one row per member per **flag event**, timestamped
# MAGIC - `hhi_ds.med_inhome_selection_ledger_auths` - every `TAU_UID` ever processed
# MAGIC
# MAGIC (Table names kept from the earlier selection design so existing tables keep working; read
# MAGIC "selection" as "flagging".)

# COMMAND ----------

dbutils.widgets.dropdown("selection_write_enabled", "false", ["true", "false"], "Commit flags to ledger")
selection_write_enabled = dbutils.widgets.get("selection_write_enabled").strip().lower() == "true"

print(f"write enabled  : {selection_write_enabled}")

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS hhi_ds.med_inhome_selection_ledger (
  DEERS_PATIENT_IDENTIFIER   STRING,
  selected_date             DATE,
  selection_month           STRING,
  tier_at_selection         STRING,
  Bene_risk_category        STRING,
  Bene_risk_score           DOUBLE,
  Tau_reference_number      STRING,
  latest_admit_date         DATE,
  latest_discharge_date     DATE,
  urgent_med_icd            INT,
  med_condition_of_interest INT,
  selection_run_ts          TIMESTAMP
) USING DELTA
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS hhi_ds.med_inhome_selection_ledger_auths (
  DEERS_PATIENT_IDENTIFIER  STRING,
  TAU_UID                  STRING,
  Tau_reference_number     STRING,
  auth_admit_date           DATE,
  known_at_selection_date  DATE,
  selection_run_ts         TIMESTAMP
) USING DELTA
""")

# Add the column to existing ledgers if it is missing.
# Historical rows remain NULL; this does not backfill them.
for ledger_table, preceding_column in [
    ("hhi_ds.med_inhome_selection_ledger", "Bene_risk_score"),
    ("hhi_ds.med_inhome_selection_ledger_auths", "TAU_UID"),
]:
    if "tau_reference_number" not in {
        c.lower() for c in spark.table(ledger_table).columns
    }:
        spark.sql(
            f"ALTER TABLE {ledger_table} ADD COLUMNS "
            f"(Tau_reference_number STRING AFTER {preceding_column})"
        )

n_flags = spark.table("hhi_ds.med_inhome_selection_ledger").count()
n_auths = spark.table("hhi_ds.med_inhome_selection_ledger_auths").count()

print(f"flag events on ledger      : {n_flags:,}")
print(f"processed auths on ledger  : {n_auths:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC #Identify new authorizations and the members to flag

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Every authorization in the current scan that no previous run has processed
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_new_auths_this_run AS
# MAGIC SELECT
# MAGIC   CAST(a.DEERS_PATIENT_IDENTIFIER AS STRING) AS DEERS_PATIENT_IDENTIFIER,
# MAGIC   CAST(a.TAU_UID AS STRING)                  AS TAU_UID,
# MAGIC   a.TAU_REFERENCE_NUMBER,
# MAGIC   CAST(a.auth_admit_date AS DATE)            AS auth_admit_date,
# MAGIC   a.auth_discharge_date,
# MAGIC   a.primary_auth_dx_code,
# MAGIC   a.primary_auth_dx_desc
# MAGIC FROM hhi_ds.medical_inpatient_auths_flagged a
# MAGIC LEFT ANTI JOIN hhi_ds.med_inhome_selection_ledger_auths la
# MAGIC   ON  CAST(a.DEERS_PATIENT_IDENTIFIER AS STRING) = la.DEERS_PATIENT_IDENTIFIER
# MAGIC   AND CAST(a.TAU_UID AS STRING)                  = la.TAU_UID;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*)                                 AS new_auths,
# MAGIC   COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER) AS members_with_new_auths,
# MAGIC   MIN(auth_admit_date)                     AS oldest_admit,
# MAGIC   MAX(auth_admit_date)                     AS newest_admit
# MAGIC FROM hhi_ds.med_new_auths_this_run;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Flag status for every member in the current scan
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_selection_candidates AS
# MAGIC WITH last_flag AS (
# MAGIC   SELECT
# MAGIC     DEERS_PATIENT_IDENTIFIER,
# MAGIC     MAX(selected_date)     AS last_flagged_date,
# MAGIC     MAX(selection_run_ts)  AS last_flagged_ts
# MAGIC   FROM hhi_ds.med_inhome_selection_ledger
# MAGIC   GROUP BY DEERS_PATIENT_IDENTIFIER
# MAGIC ),
# MAGIC new_by_member AS (
# MAGIC   SELECT
# MAGIC     DEERS_PATIENT_IDENTIFIER,
# MAGIC     COUNT(*)                AS new_auth_count,
# MAGIC     MAX(auth_admit_date)    AS newest_new_auth_admit_date
# MAGIC   FROM hhi_ds.med_new_auths_this_run
# MAGIC   GROUP BY DEERS_PATIENT_IDENTIFIER
# MAGIC ),
# MAGIC sent_today AS (
# MAGIC   SELECT
# MAGIC     DISTINCT DEERS_PATIENT_IDENTIFIER
# MAGIC   FROM hhi_ds.med_inhome_selection_ledger_auths
# MAGIC   WHERE known_at_selection_date = DATE('${hhi.run_date}')
# MAGIC )
# MAGIC SELECT
# MAGIC   p.*,
# MAGIC   f.last_flagged_date,
# MAGIC   f.last_flagged_ts,
# MAGIC   COALESCE(n.new_auth_count, 0) AS new_auth_count,
# MAGIC   n.newest_new_auth_admit_date,
# MAGIC   CASE
# MAGIC     WHEN n.DEERS_PATIENT_IDENTIFIER IS NOT NULL AND s.DEERS_PATIENT_IDENTIFIER IS NOT NULL
# MAGIC       THEN 'skip - already sent today'
# MAGIC     WHEN n.DEERS_PATIENT_IDENTIFIER IS NOT NULL AND p.rep_already_processed = 1   -- 12/14
# MAGIC       THEN 'skip - new auth is older than an admission already tiered'
# MAGIC     WHEN n.DEERS_PATIENT_IDENTIFIER IS NOT NULL AND f.DEERS_PATIENT_IDENTIFIER IS NULL
# MAGIC       THEN 'flag - first time'
# MAGIC     WHEN n.DEERS_PATIENT_IDENTIFIER IS NOT NULL
# MAGIC       THEN 'flag - new authorization on file'
# MAGIC     ELSE 'skip - no new authorization'
# MAGIC   END AS eligibility_status
# MAGIC FROM hhi_ds.med_tiered_members p
# MAGIC LEFT JOIN last_flag f
# MAGIC   ON CAST(p.DEERS_PATIENT_IDENTIFIER AS STRING) = CAST(f.DEERS_PATIENT_IDENTIFIER AS STRING)
# MAGIC LEFT JOIN new_by_member n
# MAGIC   ON CAST(p.DEERS_PATIENT_IDENTIFIER AS STRING) = CAST(n.DEERS_PATIENT_IDENTIFIER AS STRING)
# MAGIC LEFT JOIN sent_today s
# MAGIC   ON CAST(p.DEERS_PATIENT_IDENTIFIER AS STRING) = CAST(s.DEERS_PATIENT_IDENTIFIER AS STRING);

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   medical_inhome_priority_tier,
# MAGIC   eligibility_status,
# MAGIC   COUNT(*) AS members
# MAGIC FROM hhi_ds.med_selection_candidates
# MAGIC GROUP BY medical_inhome_priority_tier, eligibility_status
# MAGIC ORDER BY medical_inhome_priority_tier, eligibility_status;

# COMMAND ----------

# MAGIC %md
# MAGIC #Output tables

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Output 1: FLAGGED - Tier 1 members with a new authorization
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_inhome_flagged_members AS
# MAGIC SELECT
# MAGIC   c.DEERS_PATIENT_IDENTIFIER          AS bene_id,
# MAGIC   c.latest_TAU_UID                    AS auth_number,
# MAGIC   c.TAU_reference_number              AS reference_number,
# MAGIC   CAST(c.latest_admit_date AS TIMESTAMP)   AS auth_admit_date,
# MAGIC   TIMESTAMP('${hhi.run_ts}')          AS tier_timestamp,
# MAGIC   c.medical_inhome_priority_tier      AS tier,
# MAGIC   c.cc_medical_categories             AS auth_dx_categories,
# MAGIC   c.cc_medical_dx_codes               AS auth_dx_codes,
# MAGIC   FILTER(CASE WHEN c.override_label IS NOT NULL THEN ARRAY(CONCAT('Auto Tier 1: ', c.override_label, CASE WHEN c.rep_override_label IS NULL THEN CONCAT(CASE WHEN CAST(c.override_admit_date AS DATE) < CAST(c.latest_admit_date AS DATE) THEN ' (from prior admission ' ELSE ' (from admission ' END, DATE_FORMAT(c.override_admit_date, 'MM/dd/yyyy'), ')') ELSE '' END)) WHEN c.lookback_label IS NOT NULL THEN ARRAY(CONCAT('Escalated: ', c.lookback_label)) ELSE COALESCE(r.tier_reasons, ARRAY(c.default_tier_reason)) END, x -> x IS NOT NULL) AS tier_reasons,
# MAGIC   ARRAY_JOIN(FILTER(CASE WHEN c.override_label IS NOT NULL THEN ARRAY(CONCAT('Auto Tier 1: ', c.override_label, CASE WHEN c.rep_override_label IS NULL THEN CONCAT(CASE WHEN CAST(c.override_admit_date AS DATE) < CAST(c.latest_admit_date AS DATE) THEN ' (from prior admission ' ELSE ' (from admission ' END, DATE_FORMAT(c.override_admit_date, 'MM/dd/yyyy'), ')') ELSE '' END)) WHEN c.lookback_label IS NOT NULL THEN ARRAY(CONCAT('Escalated: ', c.lookback_label)) ELSE COALESCE(r.tier_reasons, ARRAY(c.default_tier_reason)) END, x -> x IS NOT NULL), '^') AS tier_reasons_text,
# MAGIC   r.reporting_flags,
# MAGIC   ARRAY_JOIN(r.reporting_flags, '^') AS reporting_flags_text
# MAGIC FROM hhi_ds.med_selection_candidates c
# MAGIC LEFT JOIN hhi_ds.med_tier_reasons r
# MAGIC   ON CAST(c.DEERS_PATIENT_IDENTIFIER AS STRING) = CAST(r.DEERS_PATIENT_IDENTIFIER AS STRING)
# MAGIC WHERE c.eligibility_status LIKE 'flag%'
# MAGIC   AND c.medical_inhome_priority_tier = 'Tier 1';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Flagged summary this run
# MAGIC SELECT
# MAGIC   tier,
# MAGIC   COUNT(*)       AS members,
# MAGIC   MIN(auth_admit_date) AS oldest_auth_admit_date,
# MAGIC   MAX(auth_admit_date) AS newest_auth_admit_date,
# MAGIC   ROUND(AVG(SIZE(tier_reasons)), 2) AS avg_reasons
# MAGIC FROM hhi_ds.med_inhome_flagged_members
# MAGIC GROUP BY tier
# MAGIC ORDER BY tier;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC *
# MAGIC FROM hhi_ds.med_inhome_flagged_members
# MAGIC ;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Which Tier 1 criteria the flagged members met
# MAGIC SELECT reason, COUNT(*) AS members
# MAGIC FROM hhi_ds.med_inhome_flagged_members
# MAGIC LATERAL VIEW EXPLODE(tier_reasons) t AS reason
# MAGIC GROUP BY reason
# MAGIC ORDER BY members DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Output 2: all tiered members for the day
# MAGIC
# MAGIC Every member with a new authorization this run, with their tier - Tier 1, 2 and 3. Output 1 is the
# MAGIC Tier 1 subset of this file, so the two overlap by design.
# MAGIC
# MAGIC `flag_status` distinguishes what would otherwise be ambiguous: a Tier 1 member here is being sent
# MAGIC for outreach, a Tier 2/3 member is informational, and a member with no new authorization is neither.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.med_inhome_all_tiered_members AS
# MAGIC SELECT
# MAGIC   c.DEERS_PATIENT_IDENTIFIER          AS bene_id,
# MAGIC   c.latest_TAU_UID                    AS auth_number,
# MAGIC   c.TAU_reference_number              AS reference_number,
# MAGIC   CAST(c.latest_admit_date AS TIMESTAMP)   AS auth_admit_date,
# MAGIC   TIMESTAMP('${hhi.run_ts}')          AS tier_timestamp,
# MAGIC   c.medical_inhome_priority_tier      AS tier,
# MAGIC   c.cc_medical_categories             AS auth_dx_categories,
# MAGIC   c.cc_medical_dx_codes               AS auth_dx_codes,
# MAGIC   FILTER(CASE WHEN c.override_label IS NOT NULL THEN ARRAY(CONCAT('Auto Tier 1: ', c.override_label, CASE WHEN c.rep_override_label IS NULL THEN CONCAT(CASE WHEN CAST(c.override_admit_date AS DATE) < CAST(c.latest_admit_date AS DATE) THEN ' (from prior admission ' ELSE ' (from admission ' END, DATE_FORMAT(c.override_admit_date, 'MM/dd/yyyy'), ')') ELSE '' END)) WHEN c.lookback_label IS NOT NULL THEN ARRAY(CONCAT('Escalated: ', c.lookback_label)) ELSE COALESCE(r.tier_reasons, ARRAY(c.default_tier_reason)) END, x -> x IS NOT NULL) AS tier_reasons,
# MAGIC   ARRAY_JOIN(FILTER(CASE WHEN c.override_label IS NOT NULL THEN ARRAY(CONCAT('Auto Tier 1: ', c.override_label, CASE WHEN c.rep_override_label IS NULL THEN CONCAT(CASE WHEN CAST(c.override_admit_date AS DATE) < CAST(c.latest_admit_date AS DATE) THEN ' (from prior admission ' ELSE ' (from admission ' END, DATE_FORMAT(c.override_admit_date, 'MM/dd/yyyy'), ')') ELSE '' END)) WHEN c.lookback_label IS NOT NULL THEN ARRAY(CONCAT('Escalated: ', c.lookback_label)) ELSE COALESCE(r.tier_reasons, ARRAY(c.default_tier_reason)) END, x -> x IS NOT NULL), '^') AS tier_reasons_text,
# MAGIC   r.reporting_flags,
# MAGIC   ARRAY_JOIN(r.reporting_flags, '^') AS reporting_flags_text,
# MAGIC   CASE
# MAGIC     WHEN c.medical_inhome_priority_tier = 'Tier 1' THEN 'Flagged for outreach'
# MAGIC     ELSE CONCAT(c.medical_inhome_priority_tier, ' - not flagged (only Tier 1 is flagged)')
# MAGIC   END AS flag_status
# MAGIC FROM hhi_ds.med_selection_candidates c
# MAGIC LEFT JOIN hhi_ds.med_tier_reasons r
# MAGIC   ON CAST(c.DEERS_PATIENT_IDENTIFIER AS STRING) = CAST(r.DEERS_PATIENT_IDENTIFIER AS STRING)
# MAGIC WHERE c.eligibility_status LIKE 'flag%';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Reconciliation: Tier 1 here must equal the row count of Output 1
# MAGIC SELECT
# MAGIC   tier,
# MAGIC   flag_status,
# MAGIC   COUNT(*) AS members
# MAGIC FROM hhi_ds.med_inhome_all_tiered_members
# MAGIC GROUP BY tier, flag_status
# MAGIC ORDER BY tier;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   (SELECT COUNT(*) FROM hhi_ds.med_inhome_flagged_members)                              AS file1_tier1_rows,
# MAGIC   (SELECT COUNT(*) FROM hhi_ds.med_inhome_all_tiered_members WHERE tier = 'Tier 1')     AS file2_tier1_rows,
# MAGIC   (SELECT COUNT(*) FROM hhi_ds.med_inhome_all_tiered_members)                           AS file2_total_rows;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM hhi_ds.med_inhome_all_tiered_members;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   tier,
# MAGIC   flag_status,
# MAGIC   COUNT(*) AS members
# MAGIC FROM hhi_ds.med_inhome_all_tiered_members
# MAGIC GROUP BY tier, flag_status
# MAGIC ORDER BY tier, members DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Safety check (12/11)
# MAGIC Every row in both output files must point at one of this run's **new** auths. If any row points at an auth an
# MAGIC earlier run already processed, the run stops here: nothing is committed to the ledger and no file is written.

# COMMAND ----------

_bad = spark.sql("""
  SELECT o.src, o.bene_id, o.auth_number, o.reference_number, o.tier
  FROM (SELECT 'Output 1 (flagged)' AS src, bene_id, auth_number, reference_number, tier FROM hhi_ds.med_inhome_flagged_members
        UNION ALL
        SELECT 'Output 2 (all tiers)', bene_id, auth_number, reference_number, tier FROM hhi_ds.med_inhome_all_tiered_members) o
  LEFT ANTI JOIN hhi_ds.med_new_auths_this_run n
    ON CAST(o.bene_id AS STRING) = n.DEERS_PATIENT_IDENTIFIER AND CAST(o.auth_number AS STRING) = n.TAU_UID
""")
_n_bad = _bad.count()
if _n_bad > 0:
    display(_bad)
    raise Exception(f"Safety check failed: {_n_bad} output row(s) point at an auth that is not new this run. "
                    "Nothing was committed or written.")
print("Safety check passed: every output row is on a new auth.")

# COMMAND ----------

# MAGIC %md
# MAGIC #Commit to ledgers
# MAGIC
# MAGIC Set `selection_write_enabled` to `true` to record this run's flags. Until then the notebook can be run
# MAGIC end-to-end repeatedly with no state change - the same members will simply keep appearing as flag
# MAGIC candidates.
# MAGIC
# MAGIC Safe to run multiple times per day. Idempotency is at the authorization level: the auth insert
# MAGIC anti-joins the ledger, so an already-processed `TAU_UID` is never recorded twice, and a member is
# MAGIC only re-flagged when a genuinely new authorization exists.

# COMMAND ----------

if not selection_write_enabled:
    print("selection_write_enabled = false. Ledgers NOT updated.")
    print("Review the output tables above, then set the widget to 'true' to commit.")
else:
    n_to_flag = spark.table("hhi_ds.med_inhome_flagged_members").count()

    if n_to_flag == 0:
        print("No members with new authorizations this run. Nothing to commit.")
    else:
        # 1. Member-grain flag events
        spark.sql(f"""
            INSERT INTO hhi_ds.med_inhome_selection_ledger (
              DEERS_PATIENT_IDENTIFIER,
              selected_date,
              selection_month,
              tier_at_selection,
              Bene_risk_category,
              Bene_risk_score,
              Tau_reference_number,
              latest_admit_date,
              latest_discharge_date,
              urgent_med_icd,
              med_condition_of_interest,
              selection_run_ts
            )
            SELECT
              CAST(bene_id AS STRING),
              DATE('{run_date.isoformat()}'),
              DATE_FORMAT(DATE('{run_date.isoformat()}'), 'yyyy-MM'),
              tier,
              CAST(NULL AS STRING),
              CAST(NULL AS DOUBLE),
              CAST(reference_number AS STRING),
              CAST(auth_admit_date AS DATE),
              CAST(NULL AS DATE),
              CAST(NULL AS INT),
              CAST(NULL AS INT),
              TIMESTAMP('{run_ts_str}')
            FROM hhi_ds.med_inhome_flagged_members
        """)

        # 2. Auth-grain processed records
        # The anti-join excludes authorizations already recorded.
    spark.sql(f"""
            INSERT INTO hhi_ds.med_inhome_selection_ledger_auths (
              DEERS_PATIENT_IDENTIFIER,
              TAU_UID,
              Tau_reference_number,
              auth_admit_date,
              known_at_selection_date,
              selection_run_ts
            )
            SELECT
              n.DEERS_PATIENT_IDENTIFIER,
              n.TAU_UID,
              n.Tau_reference_number,
              n.auth_admit_date,
              DATE('{run_date.isoformat()}'),
              TIMESTAMP('{run_ts_str}')
            FROM hhi_ds.med_new_auths_this_run n
            LEFT ANTI JOIN hhi_ds.med_inhome_selection_ledger_auths la
              ON  n.DEERS_PATIENT_IDENTIFIER = la.DEERS_PATIENT_IDENTIFIER
              AND n.TAU_UID = la.TAU_UID
        """)

    auths_recorded = spark.sql(f"""
            SELECT COUNT(*) AS n
            FROM hhi_ds.med_inhome_selection_ledger_auths
            WHERE selection_run_ts = TIMESTAMP('{run_ts_str}')
        """).collect()[0]["n"]

    print(f"Committed {n_to_flag} member flag events.")
    print(f"Recorded {auths_recorded} newly processed authorizations.")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Distinct members flagged per month, by tier
# MAGIC SELECT
# MAGIC   selection_month,
# MAGIC   COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER) AS members_flagged,
# MAGIC   COUNT(DISTINCT CASE WHEN tier_at_selection = 'Tier 1' THEN DEERS_PATIENT_IDENTIFIER END) AS tier1,
# MAGIC   COUNT(DISTINCT CASE WHEN tier_at_selection = 'Tier 2' THEN DEERS_PATIENT_IDENTIFIER END) AS tier2,
# MAGIC   COUNT(DISTINCT CASE WHEN tier_at_selection = 'Tier 3' THEN DEERS_PATIENT_IDENTIFIER END) AS tier3,
# MAGIC   COUNT(*) AS flag_events
# MAGIC FROM hhi_ds.med_inhome_selection_ledger
# MAGIC GROUP BY selection_month
# MAGIC ORDER BY selection_month DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Flag events per day and per run this month
# MAGIC SELECT
# MAGIC   selected_date,
# MAGIC   COUNT(DISTINCT selection_run_ts)          AS runs,
# MAGIC   COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER)  AS members_flagged,
# MAGIC   SUM(CASE WHEN tier_at_selection = 'Tier 1' THEN 1 ELSE 0 END) AS tier1,
# MAGIC   SUM(CASE WHEN tier_at_selection = 'Tier 2' THEN 1 ELSE 0 END) AS tier2,
# MAGIC   SUM(CASE WHEN tier_at_selection = 'Tier 3' THEN 1 ELSE 0 END) AS tier3
# MAGIC FROM hhi_ds.med_inhome_selection_ledger
# MAGIC WHERE selection_month = DATE_FORMAT(DATE('${hhi.run_date}'), 'yyyy-MM')
# MAGIC GROUP BY selected_date
# MAGIC ORDER BY selected_date;

# COMMAND ----------

# MAGIC %md
# MAGIC # Section: File write to fileshare storage

# COMMAND ----------

def write_to_fileshare(file_location, file_name, directory=FS_DIR):
    d = ShareDirectoryClient(
        account_url=FS_URL,
        share_name=FS_SHARE,
        directory_path=directory,
        credential=fs_cred,
    )
    with open(f"{file_location}/{file_name}","rb") as data:
        d.upload_file(file_name=file_name, data=data)
    print(f"Wrote {file_name} to {FS_SHARE}/{directory}")

# COMMAND ----------

# CareRadius pipe-delimited file -> EDP fileshare for MoveIt pickup
cc_cols = [
    "member_uid", "tau_reference_number", "tau_uid",
    "tier_timestamp", "tier", "tier_reasons", "reporting_flags",
]

cc_df = spark.sql("""
    SELECT
      CAST(f.TAU_MEM_UID AS STRING)                         AS member_uid,
      CAST(a.reference_number AS STRING)                    AS tau_reference_number,
      CAST(a.auth_number AS STRING)                         AS tau_uid,
      DATE_FORMAT(a.tier_timestamp, 'MM/dd/yyyy HH:mm:ss')  AS tier_timestamp,
      a.tier,
      a.tier_reasons_text                                   AS tier_reasons,
      a.reporting_flags_text                                AS reporting_flags
    FROM hhi_ds.med_inhome_all_tiered_members a
    LEFT JOIN (
      SELECT DISTINCT TAU_UID, TAU_MEM_UID
      FROM hhi_ds.medical_inpatient_auths_flagged
    ) f
      ON CAST(a.auth_number AS STRING) = CAST(f.TAU_UID AS STRING)
""").toPandas()[cc_cols].fillna("")

cc_file_name = f"P_CM_INHOME_MED_{run_ts.strftime('%Y%m%d%H%M%S')}.txt"
lines = ["H|" + "|".join(cc_cols)]
lines += [
  "D|" + "|".join(str(v).replace("|", " ") for v in row)
  for row in cc_df.itertuples(index=False)
]
with open(f"/tmp/{cc_file_name}", "w", newline="") as fh:
    fh.write("\n".join(lines))

print(f"{len(cc_df):,} rows written to {cc_file_name}")
write_to_fileshare("/tmp", cc_file_name)

# COMMAND ----------

# MAGIC %md
# MAGIC # Section: File export to ADLS + SharePoint
# MAGIC
# MAGIC **Entire section is commented out.** Uncomment once the target SharePoint folder is confirmed and
# MAGIC the outputs have been validated. Follows the same pattern as the M100 report outputs
# MAGIC (`Report Outputs/HCC Outputs.py`, `T&V Count.py`): build a pandas frame, write a formatted xlsx to
# MAGIC `/tmp`, copy to DBFS, then push to SharePoint via the shared MSAL utility.
# MAGIC
# MAGIC ## Two files
# MAGIC | File | Contents |
# MAGIC |---|---|
# MAGIC | `Medical_InHome_Tier1_Flagged_YYYYMMDD.xlsx` | Tier 1 members flagged that day - the outreach list |
# MAGIC | `Medical_InHome_All_Tiers_YYYYMMDD.xlsx` | All members with tiers that day, Tier 1 included |
# MAGIC
# MAGIC ## Before enabling
# MAGIC - Confirm the SharePoint folder path with Cassandra. The placeholder below is a guess.
# MAGIC - `write_single_file` has a **4 MB limit**. A daily file is well inside it; a first run after
# MAGIC   seeding is not, since it would contain the full backlog.
# MAGIC - The array columns (`tier_reasons`, `reporting_flags`) must be joined to strings before writing -
# MAGIC   xlsxwriter cannot serialize an array. That is handled below.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Export parameters

# COMMAND ----------

import pandas as pd

file_name_tier1 = f"Medical_InHome_Tier1_Flagged_{date_str}.xlsx"
file_name_all   = f"Medical_InHome_All_Tiers_{date_str}.xlsx"

# ADLS / DBFS archive location
adls_folder = "dbfs:/mnt/hhi-ds/InHome/Medical"

# SharePoint target - CONFIRM WITH CASSANDRA BEFORE ENABLING
sp_folder_path = "Department Specific/PHDM/PH - DM/In-Home Care Management/Medical"

print(f"tier 1 file : {file_name_tier1}")
print(f"all tiers   : {file_name_all}")
print(f"adls        : {adls_folder}")
print(f"sharepoint  : {sp_folder_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Build the frames
# MAGIC
# MAGIC Array columns are joined to comma-delimited strings here. Dates are formatted as strings so Excel
# MAGIC does not reinterpret them.

# COMMAND ----------

from pyspark.sql import functions as F

def _prep(table_name):
    df = (
        spark.table(table_name)
        .drop("tier_reasons", "reporting_flags")
        .withColumnRenamed("tier_reasons_text", "tier_reasons")
        .withColumnRenamed("reporting_flags_text", "reporting_flags")
        .withColumn(
            "auth_admit_date",
            F.date_format("auth_admit_date", "MM/dd/yyyy HH:mm:ss")
        )
        .withColumn(
            "tier_timestamp",
            F.date_format("tier_timestamp", "MM/dd/yyyy HH:mm:ss")
        )
    )
    return df.toPandas()

df_tier1 = _prep("hhi_ds.med_inhome_flagged_members")
df_all = _prep("hhi_ds.med_inhome_all_tiered_members")

print(f"tier 1 rows : {len(df_tier1):,}")
print(f"all rows    : {len(df_all):,}")

# Existing row-count guard for potentially oversized exports.
if len(df_all) > 50000:
    raise Exception(
        f"{len(df_all):,} rows is too large for the 4 MB SharePoint limit. "
        "This is likely a seeding run - do not export it."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write formatted xlsx to /tmp

# COMMAND ----------

def write_xlsx(df, local_path, sheet_name):
    with pd.ExcelWriter(local_path, engine="xlsxwriter") as writer:
        df.to_excel(writer, sheet_name=sheet_name, index=False)
        wb = writer.book
        ws = writer.sheets[sheet_name]

        header_fmt = wb.add_format({
            "bold": True, "bg_color": "#D9D9D9", "font_color": "black",
            "align": "left", "valign": "vcenter", "border": 1
        })
        wrap_fmt = wb.add_format({"text_wrap": True, "valign": "top"})

        for col_num, col_name in enumerate(df.columns):
            ws.write(0, col_num, col_name, header_fmt)

        # width by content, capped; wrap the long reason columns
        for i, col in enumerate(df.columns):
            longest = max(df[col].astype(str).map(len).max() if len(df) else 0, len(col))
            if col in ("tier_reasons", "auth_dx_categories", "auth_dx_codes", "flag_status"):
                ws.set_column(i, i, 45, wrap_fmt)
            else:
                ws.set_column(i, i, min(longest + 2, 30))

        ws.autofilter(0, 0, max(df.shape[0], 1), df.shape[1] - 1)
        ws.freeze_panes(1, 0)

write_xlsx(df_tier1, f"/tmp/{file_name_tier1}", "Tier 1 Flagged")
write_xlsx(df_all,   f"/tmp/{file_name_all}",   "All Tiers")

print("xlsx written to /tmp")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Copy to ADLS / DBFS

# COMMAND ----------

dbutils.fs.cp(f"file:/tmp/{file_name_tier1}", f"{adls_folder}/{file_name_tier1}")
dbutils.fs.cp(f"file:/tmp/{file_name_all}",   f"{adls_folder}/{file_name_all}")

display(dbutils.fs.ls(adls_folder))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Load the SharePoint utility
# MAGIC
# MAGIC `%run` must be its own cell and cannot be conditionally executed - uncomment the line below only.
# MAGIC Adjust the relative path to match where this notebook sits in the repo.

# COMMAND ----------

# MAGIC %run "../../../HHI-AzureDatabricks/utils/Write_to_sharepoint_folder"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Push to SharePoint

# COMMAND ----------

write_single_file(sp_folder_path, "/tmp", file_name_tier1)
write_single_file(sp_folder_path, "/tmp", file_name_all)

print("SharePoint upload complete")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Post-export verification

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   'Tier 1 flagged' AS file, COUNT(*) AS rows FROM hhi_ds.med_inhome_flagged_members
# MAGIC UNION ALL
# MAGIC SELECT 'All tiers', COUNT(*) FROM hhi_ds.med_inhome_all_tiered_members;
