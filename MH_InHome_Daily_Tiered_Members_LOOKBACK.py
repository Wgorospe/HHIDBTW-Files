# Databricks notebook source
# MAGIC %md
# MAGIC # MH In-home Daily Tiered Members - WITH TIER 1 OVERRIDES (11/10) + AUTH LOOKBACK (12/03)
# MAGIC Copy of the production notebook with these changes only (search `override` / `11/10` to find them):
# MAGIC 1. New cell builds the auth-level override table before the flagged table
# MAGIC 2. Flagged table: override auths are Tier 1; original tier kept as `model_tier`
# MAGIC 3. Tiered members: tier rolled up by rank, not MAX() of text; override auth is the representative auth
# MAGIC 4. Output files: tier reasons start with `Auto Tier 1: <diagnosis>` for override members
# MAGIC
# MAGIC **12/03 additions** (search `12/03`):
# MAGIC 5. Lookback widgets (`lookback_rule` off/dedup/flag, `lookback_days`, `lookback_bump`) - default OFF
# MAGIC 6. New cell builds `hhi_ds.bh_auth_lookback` (prior facility stays, merged and matched to claims)
# MAGIC 7. Flagged table: override > lookback escalation > model tier; adds `lookback_label` and `lb_*` columns
# MAGIC 8. Tiered members: the auth that set the tier is the representative auth
# MAGIC 9. Output files: tier reasons start with `Escalated: Recent inpatient stay (last N days)` when the lookback raised the tier
# MAGIC
# MAGIC **12/11 fix** (search `12/11`) - a 12/4 Tier 1 landed on a member's older November auth instead of the new December one:
# MAGIC 10. Tiered members: the auth sent is the member's newest admission (same admit date: the unprocessed auth).
# MAGIC     **12/14:** if that newest admission was already processed (a late-landing older auth triggered the run), the member is
# MAGIC     skipped (`skip - new auth is older than an admission already tiered`) - no second task on an admission CM already has.
# MAGIC     The member's tier still uses all auths in the 120-day scan window, so an override on an earlier admission carries forward.
# MAGIC 11. Output files: when an override or the lookback set the tier, only that reason is shown (no contradicting
# MAGIC     "Did not meet Tier 1 or Tier 2 criteria"). An override from another admission reads `Auto Tier 1: <dx> (from prior admission MM/dd/yyyy)`
# MAGIC 12. Safety check before the ledger commit: stops the run if any output row points at an auth that is not new this run

# COMMAND ----------

# %sql
# -- Seed auths older than 7 days. Adjust the 7 to control how much backlog
# -- surfaces on the first production run.
# INSERT INTO hhi_ds.bh_inhome_selection_ledger_auths
# SELECT DISTINCT
#   CAST(DEERS_PATIENT_IDENTIFIER AS STRING),
#   CAST(TAU_UID AS STRING),
#   CAST(auth_admit_date AS DATE),
#   CURRENT_DATE(),
#   CURRENT_TIMESTAMP()
# FROM hhi_ds.bh_inpatient_auths
# WHERE CAST(auth_admit_date AS DATE) < DATE_SUB(CURRENT_DATE(), 7)

# COMMAND ----------

# MAGIC %md
# MAGIC #Parameters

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
# MAGIC CREATE OR REPLACE TABLE hhi_ds.dx_lookup AS
# MAGIC SELECT DISTINCT
# MAGIC   DXC_UID,
# MAGIC   DXC_CODE,
# MAGIC   DXC_TYPE,
# MAGIC   DXC_DESC_DISPLAY
# MAGIC FROM edp_silver.cr_dxc_diagnosis_code;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Maps internal procedure UID to actual procedure code and type
# MAGIC CREATE OR REPLACE TABLE hhi_ds.procedure_lookup AS
# MAGIC SELECT DISTINCT
# MAGIC   PXC_UID,
# MAGIC   PXC_CODE,
# MAGIC   PXC_TYPE,
# MAGIC   PXC_DESC_DISPLAY
# MAGIC FROM edp_silver.cr_pxc_procedure_code;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Classifies auths as behavioral health via profile category
# MAGIC CREATE OR REPLACE TABLE hhi_ds.auth_profile_lookup AS
# MAGIC SELECT DISTINCT
# MAGIC   aup.AUP_UID,
# MAGIC   aup.AUP_CODE,
# MAGIC   pc.PROFILE_CATEGORY,
# MAGIC   CASE WHEN pc.PROFILE_CATEGORY = 'BH' THEN 1 ELSE 0 END AS is_bh_auth
# MAGIC FROM edp_silver.cr_aup_authorization_profile aup
# MAGIC LEFT JOIN edp_silver.cr_tw_profile_category pc
# MAGIC   ON aup.AUP_CODE = pc.AUP_CODE;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- MEM_ID (DEERS_PATIENT_IDENTIFIER) <-> MEM_UID (on auths)
# MAGIC CREATE OR REPLACE TABLE hhi_ds.memeber_bridge AS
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

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.auth_scope AS
# MAGIC SELECT DISTINCT
# MAGIC   ta.TAU_UID,
# MAGIC   ta.TAU_MEM_UID
# MAGIC FROM edp_silver.cr_tau_treatment_authorization ta
# MAGIC INNER JOIN hhi_ds.auth_profile_lookup apl
# MAGIC   ON ta.TAU_AUP_UID = apl.AUP_UID
# MAGIC WHERE apl.is_bh_auth = 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(DISTINCT TAU_UID)     AS auths_in_scope,
# MAGIC   COUNT(DISTINCT TAU_MEM_UID) AS members_in_scope
# MAGIC FROM hhi_ds.auth_scope;

# COMMAND ----------

# MAGIC %md
# MAGIC #Service-line enrichment

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Service-line with inpatient flag derived from TCM status/flags
# MAGIC CREATE OR REPLACE TABLE hhi_ds.tcm_clean AS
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
# MAGIC INNER JOIN hhi_ds.auth_scope s
# MAGIC   ON tcm.TCM_TAU_UID = s.TAU_UID;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Roll service lines up to one row per auth. Minimum admit date across TCMs
# MAGIC CREATE OR REPLACE TABLE hhi_ds.tcm_summary AS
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
# MAGIC FROM hhi_ds.tcm_clean
# MAGIC GROUP BY TCM_TAU_UID;

# COMMAND ----------

# MAGIC %md
# MAGIC #Procedure enrichment (scoped)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.tcp_proc_mapped AS
# MAGIC WITH base AS (
# MAGIC   SELECT
# MAGIC     tcm.TCM_TAU_UID,
# MAGIC     tcm.TCM_UID,
# MAGIC     tcp.TCP_UID,
# MAGIC     COALESCE(tcp.TCP_PXC_UID_HIGH_AUTHD, tcp.TCP_PXC_UID_HIGH_REQD) AS chosen_high_pxc_uid,
# MAGIC     COALESCE(tcp.TCP_PXC_UID_LOW_AUTHD,  tcp.TCP_PXC_UID_LOW_REQD)  AS chosen_low_pxc_uid
# MAGIC   FROM hhi_ds.tcm_clean tcm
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
# MAGIC LEFT JOIN hhi_ds.procedure_lookup low
# MAGIC   ON b.chosen_low_pxc_uid = low.PXC_UID
# MAGIC LEFT JOIN hhi_ds.procedure_lookup high
# MAGIC   ON b.chosen_high_pxc_uid = high.PXC_UID;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- One row per auth. Procedures are auth-level, not tied to a single admit date.
# MAGIC CREATE OR REPLACE TABLE hhi_ds.tcp_proc_summary AS
# MAGIC SELECT
# MAGIC   TCM_TAU_UID,
# MAGIC   CONCAT_WS(',',
# MAGIC     SORT_ARRAY(ARRAY_DISTINCT(FLATTEN(ARRAY(
# MAGIC       COLLECT_SET(high_proc_code_clean),
# MAGIC       COLLECT_SET(low_proc_code_clean)
# MAGIC     ))))
# MAGIC   ) AS procedure_codes_all_auth
# MAGIC FROM hhi_ds.tcp_proc_mapped
# MAGIC GROUP BY TCM_TAU_UID;

# COMMAND ----------

# MAGIC %md
# MAGIC #Auth diagnosis from TDA (scoped)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Auth-level diagnosis. Captures all dx on the auth and identifies primary via sequence when available.
# MAGIC CREATE OR REPLACE TABLE hhi_ds.auth_dx_from_tda AS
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
# MAGIC INNER JOIN hhi_ds.auth_scope s
# MAGIC   ON tda.TDA_TAU_UID = s.TAU_UID
# MAGIC LEFT JOIN hhi_ds.dx_lookup dx
# MAGIC   ON tda.TDA_DXC_UID = dx.DXC_UID
# MAGIC GROUP BY tda.TDA_TAU_UID;

# COMMAND ----------

# MAGIC %md
# MAGIC #Assemble auth-enriched and filter to BH inpatient

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.auth_enriched AS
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
# MAGIC   apl.is_bh_auth,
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
# MAGIC INNER JOIN hhi_ds.auth_scope s
# MAGIC   ON ta.TAU_UID = s.TAU_UID
# MAGIC LEFT JOIN hhi_ds.auth_dx_from_tda dx
# MAGIC   ON ta.TAU_UID = dx.TDA_TAU_UID
# MAGIC LEFT JOIN hhi_ds.auth_profile_lookup apl
# MAGIC   ON ta.TAU_AUP_UID = apl.AUP_UID
# MAGIC LEFT JOIN hhi_ds.tcm_summary tcm
# MAGIC   ON ta.TAU_UID = tcm.TCM_TAU_UID
# MAGIC LEFT JOIN hhi_ds.tcp_proc_summary tcp
# MAGIC   ON ta.TAU_UID = tcp.TCM_TAU_UID;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- BH + inpatient + has an admit date + recency window, resolved to DEERS_PATIENT_IDENTIFIER
# MAGIC --
# MAGIC -- These filters sit UPSTREAM of new_auths_this_run, so an excluded auth is never recorded in the
# MAGIC -- ledger. An auth outside the window is simply not sent, rather than being burned as "processed".
# MAGIC CREATE OR REPLACE TABLE hhi_ds.bh_inpatient_auths AS
# MAGIC SELECT
# MAGIC   CAST(mb.MEM_ID AS STRING) AS DEERS_PATIENT_IDENTIFIER,
# MAGIC   ae.*
# MAGIC FROM hhi_ds.auth_enriched ae
# MAGIC INNER JOIN hhi_ds.memeber_bridge mb
# MAGIC   ON ae.TAU_MEM_UID = mb.MEM_UID
# MAGIC WHERE ae.is_bh_auth = 1
# MAGIC   AND ae.inp_flag = 1
# MAGIC   AND ae.auth_admit_date IS NOT NULL
# MAGIC   -- Exclude future-dated (scheduled) admissions. This DEFERS rather than drops them: the auth is
# MAGIC   -- not recorded as processed, so the member flags automatically on the first run after the
# MAGIC   -- admission date arrives.
# MAGIC   AND CAST(ae.auth_admit_date AS DATE) <= DATE('${hhi.run_date}')
# MAGIC   -- Recency window:
# MAGIC   --   still admitted (no discharge date) -> admitted within the last 31 days
# MAGIC   --   discharged                         -> discharged within the last 1 day
# MAGIC   AND DATEDIFF(DATE('${hhi.run_date}'), CAST(ae.auth_admit_date AS DATE)) <= 31;
# MAGIC   -- AND (
# MAGIC   --       (ae.auth_discharge_date IS NULL
# MAGIC   --        AND DATEDIFF(DATE('${hhi.run_date}'), CAST(ae.auth_admit_date AS DATE)) <= 10)
# MAGIC   --    OR (ae.auth_discharge_date IS NOT NULL
# MAGIC   --        AND CAST(ae.auth_discharge_date AS DATE) <= DATE('${hhi.run_date}')
# MAGIC   --        AND DATEDIFF(DATE('${hhi.run_date}'), CAST(ae.auth_discharge_date AS DATE)) <= 1)
# MAGIC   -- );

# COMMAND ----------

# %sql
# SELECT *
# FROM hhi_ds.auth_enriched ae
# INNER JOIN hhi_ds.member_bridge mb 
#     ON ae.TAU_MEM_UID = mb.MEM_UID
# LEFT ANTI JOIN hhi_ds.bh_inhome_selection_ledger_auths la
#     ON ae.TAU_UID = la.TAU_UID
# WHERE ae.is_bh_auth = 1
#     AND ae.inp_flag = 1
#     AND ae.auth_admit_date IS NOT NULL
#     AND CAST(ae.auth_admit_date AS DATE) <= CURRENT_DATE()
#     AND DATEDIFF(CURRENT_DATE(), CAST(ae.auth_admit_date AS DATE)) <= 10
#     AND ae.auth_discharge_date IS NOT NULL
#     AND DATEDIFF(CURRENT_DATE(), CAST(ae.auth_discharge_date AS DATE)) > 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*)                                    AS auth_rows,
# MAGIC   COUNT(DISTINCT TAU_UID)                     AS auths,
# MAGIC   COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER)    AS members,
# MAGIC   MIN(auth_admit_date)                        AS earliest_admit,
# MAGIC   MAX(auth_admit_date)                        AS latest_admit
# MAGIC FROM hhi_ds.bh_inpatient_auths;

# COMMAND ----------

# MAGIC %md
# MAGIC #Tiering attributes for daily member cohort
# MAGIC
# MAGIC Population and tiering below are the REFERENCE notebook's cells, verbatim. Full population, GETDATE()-anchored 455-day lookbacks
# MAGIC only run over the handful of members that surfaced today rather than the full risk strat population.
# MAGIC
# MAGIC The 455-day window anchors to `run_date` rather than `GETDATE()` so a backfill reproduces exactly.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.daily_members AS
# MAGIC SELECT DISTINCT DEERS_PATIENT_IDENTIFIER
# MAGIC FROM hhi_ds.bh_inpatient_auths;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- this section builds admission-level schizophrenia and suicide inpatient utlization indicators using the same 455-day lookback logic as existing Mental health IP counts
# MAGIC CREATE OR REPLACE TABLE hhi_ds.bh_extra_ip_counts AS
# MAGIC SELECT 
# MAGIC a.DEERS_PATIENT_IDENTIFIER,
# MAGIC COUNT(DISTINCT CASE WHEN b.EPISODE_START_DATE >= (CAST(GETDATE() AS DATE)-455) AND TRIM(c.dx_code) IN (SELECT DISTINCT TRIM(code) FROM hhi_ds.riskstratification_dx_proc_codelist WHERE TRIM(category) IN ('Schizophrenia')) THEN a.DEERS_PATIENT_IDENTIFIER END)AS Schizophrenia_IP_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.EPISODE_START_DATE >= (CAST(GETDATE() AS DATE)-455) AND TRIM(c.dx_code) IN (SELECT DISTINCT TRIM(code) FROM hhi_ds.riskstratification_dx_proc_codelist WHERE TRIM(category) IN ('Suicide')) THEN a.DEERS_PATIENT_IDENTIFIER END)AS Suicide_IP_count, 
# MAGIC COUNT(DISTINCT CASE WHEN b.EPISODE_START_DATE >= (CAST(GETDATE() AS DATE)-455) AND UPPER(TRIM(c.dx_code)) LIKE 'F31%' THEN a.DEERS_PATIENT_IDENTIFIER END) AS Bipolar_IP_count,
# MAGIC --new additions
# MAGIC COUNT(DISTINCT CASE WHEN b.EPISODE_START_DATE >= (CAST(GETDATE() AS DATE)-455) AND TRIM(c.dx_code) IN (SELECT DISTINCT TRIM(code) FROM hhi_ds.riskstratification_dx_proc_codelist WHERE TRIM(category) IN ('Alcohol')) THEN a.DEERS_PATIENT_IDENTIFIER END)AS Alcohol_IP_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.EPISODE_START_DATE >= (CAST(GETDATE() AS DATE)-455) AND TRIM(c.dx_code) IN (SELECT DISTINCT TRIM(code) FROM hhi_ds.riskstratification_dx_proc_codelist WHERE TRIM(category) IN ('Cocaine','Hallucinogens','Opioids','Other Psychoactive Substances','Other Stimulants','Sedatives/Hypnotics/Anxiolytics')) THEN a.DEERS_PATIENT_IDENTIFIER END)AS Substance_IP_count
# MAGIC FROM hhi_ds.riskstratification_population_ind a
# MAGIC LEFT JOIN hhi_ds.riskstratification_ip_prgrm_dx b
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = b.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN hhi_silver.combined_longitudinal_admit_dx c  
# MAGIC ON b.IP_stay_id = c.Clm_Enc_Id
# MAGIC GROUP BY a.DEERS_PATIENT_IDENTIFIER;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create ED visit counts for Schizophrenia, Suicide, and Bipolar Disorder

# COMMAND ----------

# MAGIC %sql
# MAGIC -- this section builds and counts schizophrenia and suicide ED visits within the 455-day lookback window, using the same diagnosis mapping logic used elsewhere in the risk strat population table
# MAGIC CREATE OR REPLACE TABLE hhi_ds.bh_extra_ed_counts AS
# MAGIC SELECT 
# MAGIC a.DEERS_PATIENT_IDENTIFIER,
# MAGIC COUNT(DISTINCT CASE WHEN b.ED_visit_date >= (CAST(GETDATE() AS DATE)-455) AND TRIM(c.dx_code) IN (SELECT DISTINCT TRIM(code) FROM hhi_ds.riskstratification_dx_proc_codelist WHERE TRIM(category) IN ('Schizophrenia')) THEN a.DEERS_PATIENT_IDENTIFIER END)AS Schizophrenia_ED_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.ED_visit_date >= (CAST(GETDATE() AS DATE)-455) AND TRIM(c.dx_code) IN (SELECT DISTINCT TRIM(code) FROM hhi_ds.riskstratification_dx_proc_codelist WHERE TRIM(category) IN ('Suicide')) THEN a.DEERS_PATIENT_IDENTIFIER END)AS Suicide_ED_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.ED_visit_date >= (CAST(GETDATE() AS DATE)-455) AND UPPER(TRIM(c.dx_code)) LIKE 'F31%' THEN a.DEERS_PATIENT_IDENTIFIER END) AS Bipolar_ED_count,
# MAGIC --new additions
# MAGIC COUNT(DISTINCT CASE WHEN b.ED_visit_date >= (CAST(GETDATE() AS DATE)-455) AND TRIM(c.dx_code) IN (SELECT DISTINCT TRIM(code) FROM hhi_ds.riskstratification_dx_proc_codelist WHERE TRIM(category) IN ('Alcohol')) THEN a.DEERS_PATIENT_IDENTIFIER END)AS Alcohol_ED_count,
# MAGIC COUNT(DISTINCT CASE WHEN b.ED_visit_date >= (CAST(GETDATE() AS DATE)-455) AND TRIM(c.dx_code) IN (SELECT DISTINCT TRIM(code) FROM hhi_ds.riskstratification_dx_proc_codelist WHERE TRIM(category) IN ('Cocaine','Hallucinogens','Opioids','Other Psychoactive Substances','Other Stimulants','Sedatives/Hypnotics/Anxiolytics')) THEN a.DEERS_PATIENT_IDENTIFIER END)AS Substance_ED_count
# MAGIC FROM hhi_ds.riskstratification_population_ind a
# MAGIC LEFT JOIN hhi_ds.riskstratification_ed_prgrm_dx b
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = b.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN hhi_silver.combined_longitudinal_admit_dx c  
# MAGIC ON b.Clm_Enc_Id = c.Clm_Enc_Id
# MAGIC GROUP BY a.DEERS_PATIENT_IDENTIFIER;

# COMMAND ----------

# MAGIC %md
# MAGIC ##  Bringing in  LOS

# COMMAND ----------

# MAGIC %sql
# MAGIC --Creates LOS severity indicators from inpatient epsiodes within 455-day lookback window.max_los,avg_los,extended_los_flag(->los >= 7(used for tier 1)),short_los_flag(->los <= 2(used for tier 2))
# MAGIC CREATE OR REPLACE TABLE hhi_ds.bh_extra_los_metrics AS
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
# MAGIC WHERE B.IP_stay_DRG IN (
# MAGIC   '876',
# MAGIC   '880',
# MAGIC   '881',
# MAGIC   '882',
# MAGIC   '883',
# MAGIC   '884',
# MAGIC   '885',
# MAGIC   '886',
# MAGIC   '887',
# MAGIC   '894',
# MAGIC   '895',
# MAGIC   '896',
# MAGIC   '897',
# MAGIC   '898'
# MAGIC )
# MAGIC GROUP BY a.DEERS_PATIENT_IDENTIFIER;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Dementia Indicators

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.mental_additional_dx AS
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
# MAGIC ) AS Dementia_ind
# MAGIC
# MAGIC FROM hhi_ds.riskstratification_population_ind a
# MAGIC LEFT JOIN hhi_silver.combined_longitudinal_dx_proc b 
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = b.DEERS_PATIENT_IDENTIFIER
# MAGIC   AND b.dx_proc_date >= (CAST(GETDATE() AS DATE)-455)
# MAGIC
# MAGIC GROUP BY a.DEERS_PATIENT_IDENTIFIER
# MAGIC ;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create indicators for top 1% and top 2% for cost

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.hcc_top_percentiles AS 
# MAGIC
# MAGIC WITH base AS (
# MAGIC   SELECT 
# MAGIC     DEERS_PATIENT_IDENTIFIER, 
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
# MAGIC   CM_DM_Program AS Program, 
# MAGIC   Past_year_amount_paid AS cost_in_past_year, 
# MAGIC
# MAGIC   CASE WHEN Past_year_amount_paid >= p98 THEN 1 ELSE 0 END AS top_2_pct_flag, 
# MAGIC   CASE WHEN Past_year_amount_paid >= p99 THEN 1 ELSE 0 END AS top_1_pct_flag
# MAGIC
# MAGIC FROM percentiles;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create indicators for urban/rural city

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.urbanrural AS 
# MAGIC
# MAGIC WITH base AS (
# MAGIC   SELECT 
# MAGIC     DEERS_PATIENT_IDENTIFIER,  
# MAGIC     CM_DM_Program, 
# MAGIC     Urban_Rural_Code
# MAGIC   FROM hhi_ds.riskstratification_population 
# MAGIC ), 
# MAGIC
# MAGIC Urbancity AS (
# MAGIC   SELECT 
# MAGIC     *, 
# MAGIC     CASE 
# MAGIC       WHEN Urban_Rural_Code IN ('Large Central Metro','Large Fringe Metro')
# MAGIC         THEN 'Urban'
# MAGIC       WHEN Urban_Rural_Code IN ('Medium and Small Metro')
# MAGIC         THEN 'Suburban'
# MAGIC       WHEN Urban_Rural_Code IN ('Non-Metropolitan')
# MAGIC         THEN 'Rural'
# MAGIC       ELSE 'Unknown'
# MAGIC     END AS urbanrural_group
# MAGIC   FROM base
# MAGIC )
# MAGIC
# MAGIC SELECT 
# MAGIC   DEERS_PATIENT_IDENTIFIER AS DEERS_PATIENT_IDENTIFIER, 
# MAGIC   CM_DM_Program AS Program, 
# MAGIC   Urban_Rural_Code AS urban_rural_code, 
# MAGIC   urbanrural_group,
# MAGIC   CASE WHEN urbanrural_group = 'Urban' THEN 1 ELSE 0 END AS urban_flag, 
# MAGIC   CASE WHEN urbanrural_group = 'Suburban' THEN 1 ELSE 0 END AS suburban_flag,
# MAGIC   CASE WHEN urbanrural_group = 'Rural' THEN 1 ELSE 0 END AS rural_flag
# MAGIC
# MAGIC FROM Urbancity;
# MAGIC SELECT * FROM hhi_ds.urbanrural;

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE hhi_ds.risk_with_extra_ip;

# COMMAND ----------

# MAGIC %md
# MAGIC ##  Join to Risk Population Table

# COMMAND ----------

# MAGIC %sql
# MAGIC -- This section joins the newly dervied schizophrenia and suicide inpatient utilization indicators to the existing risk strat pop table,creating an extended analysis dataset without modifiying production logic.
# MAGIC CREATE OR REPLACE TABLE hhi_ds.risk_with_extra_ip AS
# MAGIC SELECT 
# MAGIC r.*,
# MAGIC COALESCE(i.Schizophrenia_IP_count,0) AS Schizophrenia_IP_count,
# MAGIC COALESCE(i.Suicide_IP_count,0) AS Suicide_IP_count,
# MAGIC COALESCE(i.Bipolar_IP_count,0) AS Bipolar_IP_count,
# MAGIC COALESCE(i.Alcohol_IP_count,0) AS Alcohol_IP_count,
# MAGIC COALESCE(i.Substance_IP_count,0) AS Substance_IP_count,
# MAGIC COALESCE(e.Schizophrenia_ED_count,0) AS Schizophrenia_ED_count,
# MAGIC COALESCE(e.Suicide_ED_count,0) AS Suicide_ED_count,
# MAGIC COALESCE(e.Bipolar_ED_count,0) AS Bipolar_ED_count,
# MAGIC COALESCE(e.Alcohol_ED_count,0) AS Alcohol_ED_count,
# MAGIC COALESCE(e.Substance_ED_count,0) AS Substance_ED_count,
# MAGIC COALESCE(l.max_los,0) AS max_los,
# MAGIC COALESCE(l.avg_los,0) AS avg_los,
# MAGIC COALESCE(l.extended_los_flag,0) AS extended_los_flag,
# MAGIC COALESCE(l.short_los_flag,0) AS short_los_flag,
# MAGIC COALESCE(d.Dementia_ind, 0) AS Dementia_ind,
# MAGIC COALESCE(g.cost_in_past_year,0) AS cost_in_past_year, 
# MAGIC COALESCE(g.top_1_pct_flag,0) AS top_1_pct_flag, 
# MAGIC COALESCE(g.top_2_pct_flag,0) AS top_2_pct_flag,
# MAGIC COALESCE(u.urban_rural_code,'0') AS urbanrural_code,
# MAGIC COALESCE(u.urban_flag,0) AS urban_flag,
# MAGIC COALESCE(u.suburban_flag,0) AS suburban_flag,
# MAGIC COALESCE(u.rural_flag,0) AS rural_flag
# MAGIC FROM  hhi_ds.riskstratification_population r
# MAGIC LEFT JOIN hhi_ds.bh_extra_ip_counts i
# MAGIC ON r.DEERS_PATIENT_IDENTIFIER=i.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN hhi_ds.bh_extra_ed_counts e
# MAGIC ON r.DEERS_PATIENT_IDENTIFIER=e.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN hhi_ds.bh_extra_los_metrics l
# MAGIC ON r.DEERS_PATIENT_IDENTIFIER=l.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN hhi_ds.mental_additional_dx d
# MAGIC ON r.DEERS_PATIENT_IDENTIFIER=d.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN hhi_ds.hcc_top_percentiles g 
# MAGIC ON r.DEERS_PATIENT_IDENTIFIER = g.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN hhi_ds.urbanrural u 
# MAGIC ON r.DEERS_PATIENT_IDENTIFIER = u.DEERS_PATIENT_IDENTIFIER;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 : Build the Mental Health Inpatient Denominator

# COMMAND ----------

# MAGIC %sql
# MAGIC --build mh denominator using IP counts or condition indicators
# MAGIC CREATE OR REPLACE TABLE hhi_ds.bh_population AS
# MAGIC SELECT *
# MAGIC FROM hhi_ds.risk_with_extra_ip
# MAGIC WHERE 
# MAGIC COALESCE(Depression_IP_count,0) >= 1
# MAGIC OR COALESCE(Anxiety_IP_count,0) >= 1
# MAGIC OR COALESCE(PTSD_IP_count,0) >= 1
# MAGIC OR COALESCE(Schizophrenia_IP_count,0) >= 1
# MAGIC OR COALESCE(Suicide_IP_count,0) >= 1
# MAGIC OR COALESCE(Bipolar_IP_count,0) >= 1
# MAGIC OR COALESCE(Alcohol_IP_count,0) >= 1
# MAGIC OR COALESCE(Substance_IP_count,0) >= 1
# MAGIC
# MAGIC --ED VISITS
# MAGIC OR COALESCE(Depression_ED_count,0)>=1
# MAGIC OR COALESCE(Anxiety_ED_count,0)>=1
# MAGIC OR COALESCE(PTSD_ED_count,0)>=1
# MAGIC OR COALESCE(Schizophrenia_ED_count,0) >= 1
# MAGIC OR COALESCE(Suicide_ED_count,0) >= 1
# MAGIC OR COALESCE(Bipolar_ED_count,0)>=1
# MAGIC OR COALESCE(Alcohol_ED_count,0) >= 1
# MAGIC OR COALESCE(Substance_ED_count,0) >= 1
# MAGIC
# MAGIC
# MAGIC --DX
# MAGIC OR COALESCE(Depression_OtherMoodDisorders_ind2,0)>=1
# MAGIC OR COALESCE(Anxiety_Disorders_ind2,0)>=1
# MAGIC OR COALESCE(PTSD_ind2,0)>=1
# MAGIC OR COALESCE(Schizophrenia_ind2,0) >= 1
# MAGIC OR COALESCE(Suicide_ind2,0) >= 1
# MAGIC -- OR COALESCE(Bipolar_ind2,0) >= 1
# MAGIC OR COALESCE(Alcohol_ind2,0) >= 1
# MAGIC OR COALESCE(Opioid_ind2,0) >= 1
# MAGIC ;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Define the eligible population

# COMMAND ----------

# MAGIC %sql
# MAGIC -- eligible population defined using the bene risk category instead of readmission risk score due to claims lag
# MAGIC CREATE OR REPLACE TABLE hhi_ds.bh_eligible_pop AS
# MAGIC SELECT *
# MAGIC FROM hhi_ds.bh_population
# MAGIC WHERE Bene_risk_category IN ('Highly complex','High risk','Moderate risk');

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from hhi_ds.bh_eligible_pop

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Tier 1(Highest Priority)

# COMMAND ----------

# MAGIC %sql
# MAGIC ---Among the Benes with Risk Category High Risk/Highly Complex, identify those with severe behavioral health indicators such as suicide risk,severe mental illness,substance use disorder,high utilization,cognitive impairment.
# MAGIC CREATE OR REPLACE TABLE hhi_ds.tier1_bh AS 
# MAGIC SELECT *
# MAGIC FROM hhi_ds.bh_eligible_pop
# MAGIC WHERE Bene_risk_category IN ('Highly complex','High risk')
# MAGIC -- AND (rural_flag = 1
# MAGIC -- OR top_1_pct_flag = 1)
# MAGIC
# MAGIC AND(
# MAGIC   --Severe Mental Illness
# MAGIC   COALESCE(Schizophrenia_IP_count,0) >= 1
# MAGIC   OR COALESCE(Schizophrenia_ind2,0) = 1
# MAGIC   OR COALESCE(Schizophrenia_ED_count,0) >= 1
# MAGIC
# MAGIC     --Suicide mental illness
# MAGIC   OR COALESCE(Suicide_IP_count,0) >= 1
# MAGIC   OR COALESCE(Suicide_ind2,0) = 1
# MAGIC   OR COALESCE(Suicide_ED_count,0) >= 1
# MAGIC
# MAGIC   --PTSD
# MAGIC   OR COALESCE(PTSD_IP_count,0)>=1
# MAGIC   OR COALESCE(PTSD_ind2,0)=1
# MAGIC   OR COALESCE(PTSD_ED_count,0)>=1
# MAGIC
# MAGIC   --Depression
# MAGIC   OR COALESCE(Depression_IP_count,0)>=1
# MAGIC   OR COALESCE(Depression_OtherMoodDisorders_ind2,0)=1
# MAGIC   OR COALESCE(Depression_ED_count,0)>=1
# MAGIC
# MAGIC   --Anxiety
# MAGIC   OR COALESCE(Anxiety_IP_count,0)>=1
# MAGIC   OR COALESCE(Anxiety_Disorders_ind2,0)=1
# MAGIC   OR COALESCE(Anxiety_ED_count,0)>=1
# MAGIC
# MAGIC   --Bipolar Disorder
# MAGIC   OR COALESCE(Bipolar_IP_count,0)>=1
# MAGIC   -- OR COALESCE(BIPOLAR_IND2,0)=1
# MAGIC   OR COALESCE(Bipolar_ED_count,0)>=1
# MAGIC
# MAGIC
# MAGIC   -- --Substance Use Disorder
# MAGIC   OR (
# MAGIC     COALESCE(Opioids_ind2,0)
# MAGIC     +COALESCE(Alcohol_ind2,0)
# MAGIC     +COALESCE(SedativesHypnoticsAnxiolytics_ind2,0)
# MAGIC     +COALESCE(Hallucinogens_ind2,0)
# MAGIC     -- +COALESCE(Cannabis_ind2,0)
# MAGIC     +COALESCE(Cocaine_ind2,0)
# MAGIC     +COALESCE(Hallucinogens_ind2,0)
# MAGIC     +COALESCE(Inhalants_ind2,0)
# MAGIC     +COALESCE(OtherPsychoactiveSubstances_ind2,0)
# MAGIC     +COALESCE(OtherStimulants_ind2,0)
# MAGIC     )>=2
# MAGIC
# MAGIC   --Cognitive Impairment
# MAGIC   OR COALESCE(Alzheimers_ind2,0) = 1
# MAGIC   OR COALESCE(Dementia_ind,0)=1
# MAGIC
# MAGIC   --Extended LOS
# MAGIC   OR COALESCE(extended_los_flag,0) = 1
# MAGIC )
# MAGIC  --Multiple mental health hospitalization
# MAGIC AND((
# MAGIC     COALESCE(Depression_IP_count,0)
# MAGIC     + COALESCE(Anxiety_IP_count,0)
# MAGIC     + COALESCE(Schizophrenia_IP_count,0)
# MAGIC     + COALESCE(Suicide_IP_count,0)
# MAGIC     + COALESCE(Depression_IP_count, 0)
# MAGIC     + COALESCE(Anxiety_IP_count, 0)
# MAGIC     + COALESCE(Bipolar_IP_count, 0)
# MAGIC     + COALESCE(PTSD_IP_count,0)
# MAGIC     + COALESCE(Alcohol_IP_count,0)
# MAGIC     + COALESCE(Substance_IP_count,0)
# MAGIC
# MAGIC     -- + COALESCE(Depression_ED_count,0)
# MAGIC     -- + COALESCE(Anxiety_ED_count,0)
# MAGIC     -- + COALESCE(Schizophrenia_ED_count,0)
# MAGIC     -- + COALESCE(Suicide_ED_count,0)
# MAGIC     -- + COALESCE(Depression_ED_count, 0)
# MAGIC     -- + COALESCE(Anxiety_ED_count, 0)
# MAGIC     -- + COALESCE(Bipolar_ED_count, 0)
# MAGIC     -- + COALESCE(PTSD_ED_count,0)
# MAGIC     -- + COALESCE(Alcohol_ED_count,0)
# MAGIC     -- + COALESCE(Substance_ED_count,0)
# MAGIC     ) >=3
# MAGIC
# MAGIC )
# MAGIC ;

# COMMAND ----------

# MAGIC %sql
# MAGIC select 
# MAGIC   count(distinct deers_patient_identifier) AS total_members, 
# MAGIC   count(distinct case when top_1_pct_flag = 1 then deers_patient_identifier end) as top_1_pct_count, 
# MAGIC   count(distinct case when top_2_pct_flag = 1 then deers_patient_identifier end) as top_2_pct_count,
# MAGIC   count(distinct case when rural_flag = 1 then deers_patient_identifier end) as rural_flag
# MAGIC from hhi_ds.tier1_bh;

# COMMAND ----------

# MAGIC %md
# MAGIC ##Step 4: Tier 2(Moderate priority)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- among Benes with a Risk Category of Moderate Risk, identify those with moderate behavioral health indicators or limited hospital utilization 
# MAGIC CREATE OR REPLACE TABLE hhi_ds.tier2_bh AS 
# MAGIC SELECT *
# MAGIC FROM hhi_ds.bh_eligible_pop
# MAGIC WHERE Bene_risk_category IN ('Moderate risk')
# MAGIC -- AND (suburban_flag = 1 )
# MAGIC    -- OR top_2_pct_flag = 1)
# MAGIC
# MAGIC AND(
# MAGIC    --moderate depression or anxiety
# MAGIC    COALESCE(Depression_OtherMoodDisorders_ind2,0) = 1
# MAGIC    OR COALESCE(Anxiety_Disorders_ind2,0) = 1 
# MAGIC
# MAGIC    --limited mental health hospitalization
# MAGIC    OR (
# MAGIC       COALESCE(Depression_IP_count, 0)
# MAGIC       + COALESCE(Anxiety_IP_count, 0)
# MAGIC    ) < 3
# MAGIC
# MAGIC    --limited mental health ed visit
# MAGIC    OR (
# MAGIC       COALESCE(Depression_ED_count, 0)
# MAGIC       + COALESCE(Anxiety_ED_count, 0)
# MAGIC    ) <= 2
# MAGIC
# MAGIC    --short los
# MAGIC    OR COALESCE(short_los_flag,0)=1
# MAGIC
# MAGIC    -- OR (suburban_flag = 1) 
# MAGIC    -- OR top_2_pct_flag = 1)
# MAGIC )
# MAGIC AND DEERS_PATIENT_IDENTIFIER NOT IN (SELECT DEERS_PATIENT_IDENTIFIER FROM hhi_ds.tier1_bh);

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Tier 3(Low Priority)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Remaining eligible beneficiaries that aren't on tier 1 or tier 2
# MAGIC CREATE OR REPLACE TABLE hhi_ds.tier3_bh AS
# MAGIC SELECT *
# MAGIC FROM hhi_ds.bh_eligible_pop
# MAGIC --WHERE Bene_risk_category IN ('Low risk')
# MAGIC WHERE DEERS_PATIENT_IDENTIFIER NOT IN (SELECT DEERS_PATIENT_IDENTIFIER FROM hhi_ds.tier1_bh)
# MAGIC AND DEERS_PATIENT_IDENTIFIER NOT IN (SELECT DEERS_PATIENT_IDENTIFIER FROM hhi_ds.tier2_bh);

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Assign Final Tier Label

# COMMAND ----------

# MAGIC %sql
# MAGIC --Creates the final tiered dataset by assigning each bene exactly one tier(Tier 1 wins,then Tier 2,else Tier3)
# MAGIC CREATE OR REPLACE TABLE hhi_ds.bh_ip_tiered1 AS
# MAGIC SELECT 
# MAGIC p.*,
# MAGIC CASE 
# MAGIC   WHEN t1.DEERS_PATIENT_IDENTIFIER IS NOT NULL THEN 'Tier 1'
# MAGIC   WHEN t2.DEERS_PATIENT_IDENTIFIER IS NOT NULL THEN 'Tier 2'
# MAGIC   ELSE 'Tier 3'
# MAGIC END AS bh_inhome_priority_tier
# MAGIC FROM hhi_ds.bh_eligible_pop p 
# MAGIC LEFT JOIN (SELECT DEERS_PATIENT_IDENTIFIER FROM hhi_ds.tier1_bh) t1 
# MAGIC ON p.DEERS_PATIENT_IDENTIFIER=t1.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN (SELECT DEERS_PATIENT_IDENTIFIER FROM hhi_ds.tier2_bh) t2 
# MAGIC ON p.DEERS_PATIENT_IDENTIFIER=t2.DEERS_PATIENT_IDENTIFIER;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tier reasons
# MAGIC
# MAGIC Derives which tiering criteria each member met. Every condition below mirrors a line in
# MAGIC `tier1_bh` / `tier2_bh` - if a tier criterion changes, the matching line here must change too or the
# MAGIC reasons will silently drift from the tier assignment.
# MAGIC
# MAGIC `tier_reasons` is an ARRAY; `tier_reasons_text` is the same list comma-joined for file export.
# MAGIC Labels are deliberately broad (criteria-level, not member-specific values).

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.bh_tier_reasons AS
# MAGIC WITH calc AS (
# MAGIC   SELECT
# MAGIC     DEERS_PATIENT_IDENTIFIER,
# MAGIC     bh_inhome_priority_tier,
# MAGIC     Bene_risk_category,
# MAGIC     -- Tier 1 substance use disorder breadth (>= 2). Hallucinogens is counted twice in tier1_bh,
# MAGIC     -- reproduced here so the reason matches the tier.
# MAGIC     ( COALESCE(Opioids_ind2,0) + COALESCE(Alcohol_ind2,0)
# MAGIC     + COALESCE(SedativesHypnoticsAnxiolytics_ind2,0) + COALESCE(Hallucinogens_ind2,0)
# MAGIC     + COALESCE(Cocaine_ind2,0) + COALESCE(Hallucinogens_ind2,0)
# MAGIC     + COALESCE(Inhalants_ind2,0) + COALESCE(OtherPsychoactiveSubstances_ind2,0)
# MAGIC     + COALESCE(OtherStimulants_ind2,0)
# MAGIC     ) AS sud_sum,
# MAGIC     -- Tier 1 multiple MH hospitalization sum (>= 3). Depression and Anxiety appear twice in
# MAGIC     -- tier1_bh, reproduced here so the reason matches the tier.
# MAGIC     ( COALESCE(Depression_IP_count,0) + COALESCE(Anxiety_IP_count,0)
# MAGIC     + COALESCE(Schizophrenia_IP_count,0) + COALESCE(Suicide_IP_count,0)
# MAGIC     + COALESCE(Depression_IP_count,0) + COALESCE(Anxiety_IP_count,0)
# MAGIC     + COALESCE(Bipolar_IP_count,0) + COALESCE(PTSD_IP_count,0)
# MAGIC     + COALESCE(Alcohol_IP_count,0) + COALESCE(Substance_IP_count,0)
# MAGIC     ) AS mh_hosp_sum,
# MAGIC     Schizophrenia_IP_count, Schizophrenia_ind2, Schizophrenia_ED_count,
# MAGIC     Suicide_IP_count, Suicide_ind2, Suicide_ED_count,
# MAGIC     PTSD_IP_count, PTSD_ind2, PTSD_ED_count,
# MAGIC     Depression_IP_count, Depression_OtherMoodDisorders_ind2, Depression_ED_count,
# MAGIC     Anxiety_IP_count, Anxiety_Disorders_ind2, Anxiety_ED_count,
# MAGIC     Bipolar_IP_count, Bipolar_ED_count,
# MAGIC     Alzheimers_ind2, Dementia_ind,
# MAGIC     extended_los_flag, short_los_flag,
# MAGIC     top_1_pct_flag, top_2_pct_flag, rural_flag, suburban_flag, urban_flag
# MAGIC   FROM hhi_ds.bh_ip_tiered1
# MAGIC )
# MAGIC SELECT
# MAGIC   DEERS_PATIENT_IDENTIFIER,
# MAGIC   bh_inhome_priority_tier,
# MAGIC   FILTER(
# MAGIC     CASE
# MAGIC       WHEN bh_inhome_priority_tier = 'Tier 1' THEN ARRAY(
# MAGIC         CASE WHEN Bene_risk_category IN ('Highly complex','High risk')
# MAGIC              THEN 'High risk or Highly complex' END,
# MAGIC         CASE WHEN COALESCE(Schizophrenia_IP_count,0) >= 1 OR COALESCE(Schizophrenia_ind2,0) = 1
# MAGIC                OR COALESCE(Schizophrenia_ED_count,0) >= 1 THEN 'Severe mental illness' END,
# MAGIC         CASE WHEN COALESCE(Suicide_IP_count,0) >= 1 OR COALESCE(Suicide_ind2,0) = 1
# MAGIC                OR COALESCE(Suicide_ED_count,0) >= 1       THEN 'Suicide risk' END,
# MAGIC         CASE WHEN COALESCE(PTSD_IP_count,0) >= 1 OR COALESCE(PTSD_ind2,0) = 1
# MAGIC                OR COALESCE(PTSD_ED_count,0) >= 1          THEN 'PTSD' END,
# MAGIC         CASE WHEN COALESCE(Depression_IP_count,0) >= 1
# MAGIC                OR COALESCE(Depression_OtherMoodDisorders_ind2,0) = 1
# MAGIC                OR COALESCE(Depression_ED_count,0) >= 1    THEN 'Depression' END,
# MAGIC         CASE WHEN COALESCE(Anxiety_IP_count,0) >= 1 OR COALESCE(Anxiety_Disorders_ind2,0) = 1
# MAGIC                OR COALESCE(Anxiety_ED_count,0) >= 1       THEN 'Anxiety' END,
# MAGIC         CASE WHEN COALESCE(Bipolar_IP_count,0) >= 1
# MAGIC                OR COALESCE(Bipolar_ED_count,0) >= 1       THEN 'Bipolar disorder' END,
# MAGIC         CASE WHEN sud_sum >= 2                            THEN 'Substance use disorder' END,
# MAGIC         CASE WHEN COALESCE(Alzheimers_ind2,0) = 1
# MAGIC                OR COALESCE(Dementia_ind,0) = 1            THEN 'Cognitive impairment' END,
# MAGIC         CASE WHEN COALESCE(extended_los_flag,0) = 1       THEN 'Extended prior length of stay' END,
# MAGIC         CASE WHEN mh_hosp_sum >= 3                        THEN '3+ mental health hospitalizations' END
# MAGIC       )
# MAGIC       WHEN bh_inhome_priority_tier = 'Tier 2' THEN ARRAY(
# MAGIC         CASE WHEN Bene_risk_category IN ('Moderate risk') THEN 'Moderate risk' END,
# MAGIC         CASE WHEN COALESCE(Depression_OtherMoodDisorders_ind2,0) = 1
# MAGIC                OR COALESCE(Anxiety_Disorders_ind2,0) = 1
# MAGIC              THEN 'Moderate depression or anxiety' END,
# MAGIC         CASE WHEN (COALESCE(Depression_IP_count,0) + COALESCE(Anxiety_IP_count,0)) < 3
# MAGIC              THEN 'Limited mental health hospitalizations' END,
# MAGIC         CASE WHEN (COALESCE(Depression_ED_count,0) + COALESCE(Anxiety_ED_count,0)) <= 2
# MAGIC              THEN 'Limited mental health ED visits' END,
# MAGIC         CASE WHEN COALESCE(short_los_flag,0) = 1          THEN 'Short prior length of stay' END
# MAGIC       )
# MAGIC       ELSE ARRAY('Did not meet Tier 1 or Tier 2 criteria')
# MAGIC     END,
# MAGIC     x -> x IS NOT NULL
# MAGIC   ) AS tier_reasons,
# MAGIC   -- cost / geography are NOT active tier criteria (commented out in tier1_bh / tier2_bh);
# MAGIC   -- carried separately so they are visible without implying they drove the tier
# MAGIC   FILTER(ARRAY(
# MAGIC     CASE WHEN COALESCE(top_1_pct_flag,0) = 1 THEN 'Top 1% cost' END,
# MAGIC     CASE WHEN COALESCE(top_2_pct_flag,0) = 1 THEN 'Top 2% cost' END,
# MAGIC     CASE WHEN COALESCE(rural_flag,0) = 1     THEN 'Rural' END,
# MAGIC     CASE WHEN COALESCE(suburban_flag,0) = 1  THEN 'Suburban' END,
# MAGIC     CASE WHEN COALESCE(urban_flag,0) = 1     THEN 'Urban' END
# MAGIC   ), x -> x IS NOT NULL) AS reporting_flags
# MAGIC FROM calc;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- No tiered member should have an empty reasons list
# MAGIC SELECT
# MAGIC   bh_inhome_priority_tier,
# MAGIC   COUNT(*) AS members,
# MAGIC   SUM(CASE WHEN SIZE(tier_reasons) = 0 THEN 1 ELSE 0 END) AS empty_reasons,
# MAGIC   ROUND(AVG(SIZE(tier_reasons)), 2) AS avg_reasons
# MAGIC FROM hhi_ds.bh_tier_reasons
# MAGIC GROUP BY bh_inhome_priority_tier
# MAGIC ORDER BY members DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Which Tier 1 criteria are driving volume
# MAGIC SELECT reason, COUNT(*) AS members
# MAGIC FROM hhi_ds.bh_tier_reasons
# MAGIC LATERAL VIEW EXPLODE(tier_reasons) t AS reason
# MAGIC WHERE bh_inhome_priority_tier = 'Tier 1'
# MAGIC GROUP BY reason
# MAGIC ORDER BY members DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## Step 7: Tier counts and percentages(Volume Output)

# COMMAND ----------

# MAGIC %sql
# MAGIC --Produces the bene counts per tier and %
# MAGIC
# MAGIC WITH totals AS (
# MAGIC   SELECT COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER) AS total_eligible
# MAGIC   FROM hhi_ds.bh_eligible_pop
# MAGIC )
# MAGIC SELECT
# MAGIC bh_inhome_priority_tier,
# MAGIC COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER) AS bene_count,
# MAGIC ROUND(COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER)* 100.0 /(SELECT total_eligible FROM totals ), 2) AS pct_of_eligible
# MAGIC FROM hhi_ds.bh_ip_tiered1
# MAGIC GROUP BY bh_inhome_priority_tier
# MAGIC ORDER BY bene_count DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC #Staging output (member x auth grain)
# MAGIC
# MAGIC Grain: one row per member per authorization.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tier 1 overrides (11/10 CM review)
# MAGIC Auths carrying any diagnosis in `hhi_ds.inhome_tier1_override_codes` (program = 'MH', active) are
# MAGIC forced to Tier 1, whatever the member's risk-strat tier. Matching is on the auth's PRIMARY diagnosis only (11/12).
# MAGIC To turn an override off, set `active = false` on its row - no code change needed.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.bh_auth_tier1_override AS
# MAGIC WITH dx AS (
# MAGIC   -- 11/12 decision: primary diagnosis only (TDA_SEQUENCE = 1)
# MAGIC   SELECT a.TAU_UID, UPPER(REPLACE(TRIM(a.primary_auth_dx_code), '.', '')) AS dx_code
# MAGIC   FROM hhi_ds.bh_inpatient_auths a
# MAGIC   WHERE a.primary_auth_dx_code IS NOT NULL
# MAGIC )
# MAGIC SELECT
# MAGIC   dx.TAU_UID,
# MAGIC   CONCAT_WS('; ', SORT_ARRAY(COLLECT_SET(o.label)))   AS override_label,
# MAGIC   CONCAT_WS(',',  SORT_ARRAY(COLLECT_SET(dx.dx_code))) AS override_dx_codes
# MAGIC FROM dx
# MAGIC INNER JOIN hhi_ds.inhome_tier1_override_codes o
# MAGIC   ON o.program = 'MH' AND o.active AND dx.dx_code LIKE CONCAT(o.dx_prefix, '%')
# MAGIC GROUP BY dx.TAU_UID;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT override_label, COUNT(*) AS auths FROM hhi_ds.bh_auth_tier1_override GROUP BY override_label ORDER BY auths DESC;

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
# MAGIC CREATE OR REPLACE TABLE hhi_ds.bh_auth_lookback AS
# MAGIC WITH idx AS (
# MAGIC   SELECT DISTINCT CAST(DEERS_PATIENT_IDENTIFIER AS STRING) AS DEERS, TAU_UID,
# MAGIC          CAST(auth_admit_date AS DATE) AS admit
# MAGIC   FROM hhi_ds.bh_inpatient_auths
# MAGIC ),
# MAGIC mem AS (
# MAGIC   SELECT DISTINCT CAST(MEM_UID AS STRING) AS member_uid, CAST(MEM_ID AS STRING) AS DEERS
# MAGIC   FROM hhi_ds.memeber_bridge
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
# MAGIC FROM hhi_ds.bh_inpatient_auths i
# MAGIC LEFT JOIN hhi_ds.bh_auth_lookback lb ON lb.TAU_UID = i.TAU_UID;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.bh_inpatient_auths_flagged AS
# MAGIC SELECT
# MAGIC   DATE('${hhi.run_date}') AS run_date,
# MAGIC
# MAGIC   -- member + tier
# MAGIC   a.DEERS_PATIENT_IDENTIFIER,
# MAGIC   r.Bene_risk_score,
# MAGIC   r.Bene_risk_category,
# MAGIC   COALESCE(t.bh_inhome_priority_tier, 'Tier 3') AS model_tier,
# MAGIC   CASE WHEN ov.TAU_UID IS NOT NULL THEN 'Tier 1'                                      -- 11/10 override
# MAGIC        WHEN COALESCE(lb.lookback_hit, 0) = 1
# MAGIC             AND ('${hhi.lookback_bump}' = 'tier1' OR COALESCE(t.bh_inhome_priority_tier, 'Tier 3') <> 'Tier 3')
# MAGIC          THEN 'Tier 1'                                                                  -- 12/03 lookback
# MAGIC        WHEN COALESCE(lb.lookback_hit, 0) = 1 THEN 'Tier 2'                              -- 12/03 lookback
# MAGIC        ELSE COALESCE(t.bh_inhome_priority_tier, 'Tier 3') END AS bh_inhome_priority_tier,
# MAGIC   ov.override_label,
# MAGIC   ov.override_dx_codes,
# MAGIC   -- 12/03: set only when the lookback actually raised the tier
# MAGIC   CASE WHEN ov.TAU_UID IS NULL AND COALESCE(lb.lookback_hit, 0) = 1
# MAGIC             AND COALESCE(t.bh_inhome_priority_tier, 'Tier 3') <> 'Tier 1'
# MAGIC        THEN lb.lookback_reason END AS lookback_label,
# MAGIC   COALESCE(lb.lb_prior_stays, 0)               AS lb_prior_stays,
# MAGIC   COALESCE(lb.lb_prior_stays_not_in_claims, 0) AS lb_prior_stays_not_in_claims,
# MAGIC   lb.lb_days_since_last_discharge,
# MAGIC   lb.lb_last_setting,
# MAGIC   CASE
# MAGIC     WHEN t.DEERS_PATIENT_IDENTIFIER IS NOT NULL THEN NULL
# MAGIC     WHEN r.DEERS_PATIENT_IDENTIFIER IS NULL
# MAGIC       THEN 'Not in risk stratification population'
# MAGIC     WHEN COALESCE(r.Bene_risk_category, '') NOT IN ('Highly complex', 'High risk', 'Moderate risk')
# MAGIC       THEN COALESCE(r.Bene_risk_category, 'No risk category')
# MAGIC     ELSE 'No prior MH utilization in claims'
# MAGIC   END AS default_tier_reason,
# MAGIC   
# MAGIC   -- auth identity + episode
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
# MAGIC   -- auth diagnosis
# MAGIC   a.primary_auth_dx_code,
# MAGIC   a.primary_auth_dx_desc,
# MAGIC   a.all_auth_dx_codes,
# MAGIC   a.auth_dx_count,
# MAGIC   a.procedure_codes_all_auth,
# MAGIC
# MAGIC   -- dx flags
# MAGIC   COALESCE(f.bh_icd,                0) AS bh_icd,
# MAGIC   COALESCE(f.bipolar_bh_icd,        0) AS bipolar_bh_icd,
# MAGIC   COALESCE(f.depression_bh_icd,     0) AS depression_bh_icd,
# MAGIC   COALESCE(f.anxiety_bh_icd,        0) AS anxiety_bh_icd,
# MAGIC   COALESCE(f.suicide_bh_icd,        0) AS suicide_bh_icd,
# MAGIC   COALESCE(f.schizophrenia_bh_icd,  0) AS schizophrenia_bh_icd,
# MAGIC   COALESCE(f.ptsd_bh_icd,           0) AS ptsd_bh_icd,
# MAGIC   COALESCE(f.alcohol_bh_icd,        0) AS alcohol_bh_icd,
# MAGIC   COALESCE(f.substance_bh_icd,      0) AS substance_bh_icd,
# MAGIC   COALESCE(f.schizophrenia_suicide_ptsd_bipolar_bh_icd, 0) AS schizophrenia_suicide_ptsd_bipolar_bh_icd,
# MAGIC   COALESCE(f.bh_condition_of_interest, 0) AS bh_condition_of_interest,
# MAGIC   f.matched_bh_dx_codes,
# MAGIC
# MAGIC   -- claims-based utilization context
# MAGIC   r.Depression_IP_count, r.Anxiety_IP_count, r.PTSD_IP_count,
# MAGIC   r.Schizophrenia_IP_count, r.Suicide_IP_count, r.Bipolar_IP_count,
# MAGIC   r.Alcohol_IP_count, r.Substance_IP_count,
# MAGIC   r.Depression_ED_count, r.Anxiety_ED_count,
# MAGIC   r.Schizophrenia_ED_count, r.Suicide_ED_count, r.Bipolar_ED_count,
# MAGIC   r.Alcohol_ED_count, r.Substance_ED_count,
# MAGIC   r.max_los, r.avg_los, r.extended_los_flag, r.short_los_flag,
# MAGIC   r.Dementia_ind, r.Alzheimers_ind2,
# MAGIC
# MAGIC   -- reporting attributes (NOT tier qualifiers)
# MAGIC   r.cost_in_past_year, r.top_1_pct_flag, r.top_2_pct_flag,
# MAGIC   r.urbanrural_code, r.urban_flag, r.suburban_flag, r.rural_flag,
# MAGIC
# MAGIC   DATE('${hhi.run_date}')  AS first_flagged_date,
# MAGIC   CURRENT_TIMESTAMP()      AS last_refreshed_ts
# MAGIC
# MAGIC FROM hhi_ds.bh_inpatient_auths a
# MAGIC LEFT JOIN hhi_ds.risk_with_extra_ip r
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = r.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN hhi_ds.bh_ip_tiered1 t
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = t.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN hhi_ds.bh_auth_tier1_override ov
# MAGIC   ON a.TAU_UID = ov.TAU_UID
# MAGIC LEFT JOIN hhi_ds.bh_auth_lookback lb   -- 12/03 lookback
# MAGIC   ON a.TAU_UID = lb.TAU_UID
# MAGIC LEFT JOIN hhi_ds.auth_dx_flags f
# MAGIC   ON a.TAU_UID = f.TAU_UID;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 12/03: where each final tier came from
# MAGIC SELECT
# MAGIC   model_tier,
# MAGIC   bh_inhome_priority_tier AS final_tier,
# MAGIC   CASE WHEN override_label IS NOT NULL THEN 'Override'
# MAGIC        WHEN lookback_label IS NOT NULL THEN 'Lookback'
# MAGIC        ELSE 'Model' END                  AS source,
# MAGIC   COUNT(*)                                AS auth_rows,
# MAGIC   COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER) AS members
# MAGIC FROM hhi_ds.bh_inpatient_auths_flagged
# MAGIC GROUP BY 1, 2, 3
# MAGIC ORDER BY 1, 2, 3;

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO hhi_ds.bh_tier_reasons
# MAGIC SELECT
# MAGIC     DEERS_PATIENT_IDENTIFIER,
# MAGIC     'Tier 3' AS bh_inhome_priority_tier,
# MAGIC     ARRAY(MAX(default_tier_reason)) as tier_reasons,
# MAGIC     FILTER(ARRAY(
# MAGIC         CASE WHEN MAX(COALESCE(top_1_pct_flag, 0)) = 1 THEN 'Top 1% cost' END,
# MAGIC         CASE WHEN MAX(COALESCE(top_2_pct_flag, 0)) = 1 THEN 'Top 2% cost' END,
# MAGIC         CASE WHEN MAX(COALESCE(rural_flag, 0)) = 1 THEN 'Rural' END,
# MAGIC         CASE WHEN MAX(COALESCE(suburban_flag, 0)) = 1 THEN 'Suburban' END,
# MAGIC         CASE WHEN MAX(COALESCE(urban_flag, 0)) = 1 THEN 'Urban' END
# MAGIC     ), x -> x IS NOT NULL) AS reporting_flags
# MAGIC FROM hhi_ds.bh_inpatient_auths_flagged
# MAGIC WHERE default_tier_reason IS NOT NULL
# MAGIC GROUP BY DEERS_PATIENT_IDENTIFIER

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   bh_inhome_priority_tier,
# MAGIC   COUNT(*)                                 AS auth_rows,
# MAGIC   COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER) AS members,
# MAGIC   SUM(bh_condition_of_interest)            AS auths_with_bh_dx,
# MAGIC   SUM(schizophrenia_suicide_ptsd_bipolar_bh_icd) AS auths_urgent_cluster
# MAGIC FROM hhi_ds.bh_inpatient_auths_flagged
# MAGIC GROUP BY bh_inhome_priority_tier
# MAGIC ORDER BY bh_inhome_priority_tier;

# COMMAND ----------

# MAGIC %md
# MAGIC #Final output - tiered members
# MAGIC
# MAGIC `bh_inpatient_auths_flagged` is at member x auth grain. This section collapses to **one row per member**
# MAGIC
# MAGIC Where a member has more than one qualifying admission in the window, the **most recent** admission is
# MAGIC kept as the representative episode, and the BH condition flags are OR'd across all of that member's
# MAGIC auths so nothing clinically relevant is lost by the collapse.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.tiered_members AS
# MAGIC WITH processed AS (   -- 12/11: auths already handled by a previous run
# MAGIC   SELECT DISTINCT CAST(DEERS_PATIENT_IDENTIFIER AS STRING) AS p_deers, CAST(TAU_UID AS STRING) AS p_tau_uid
# MAGIC   FROM hhi_ds.bh_inhome_selection_ledger_auths
# MAGIC ),
# MAGIC member_rollup AS (
# MAGIC   SELECT
# MAGIC     DEERS_PATIENT_IDENTIFIER,
# MAGIC
# MAGIC     -- member-level attributes (constant across a member's rows)
# MAGIC     MAX(run_date)                 AS run_date,
# MAGIC     MAX(Bene_risk_score)          AS Bene_risk_score,
# MAGIC     MAX(Bene_risk_category)       AS Bene_risk_category,
# MAGIC     CASE MIN(CASE bh_inhome_priority_tier WHEN 'Tier 1' THEN 1 WHEN 'Tier 2' THEN 2 WHEN 'Tier 3' THEN 3 ELSE 4 END)
# MAGIC     WHEN 1 THEN 'Tier 1' WHEN 2 THEN 'Tier 2' WHEN 3 THEN 'Tier 3' ELSE 'Other' END AS bh_inhome_priority_tier,  -- MAX() picked the lowest tier as text
# MAGIC     NULLIF(CONCAT_WS('; ', SORT_ARRAY(COLLECT_SET(override_label))), '') AS override_label,
# MAGIC     NULLIF(CONCAT_WS('; ', SORT_ARRAY(COLLECT_SET(lookback_label))), '') AS lookback_label,   -- 12/03
# MAGIC     MAX(CASE WHEN override_label IS NOT NULL THEN auth_admit_date END) AS override_admit_date,  -- 12/11
# MAGIC
# MAGIC     -- episode summary across the window
# MAGIC     COUNT(DISTINCT TAU_UID)       AS qualifying_auth_count,
# MAGIC     MIN(auth_admit_date)          AS earliest_admit_date,
# MAGIC     MAX(auth_admit_date)          AS latest_admit_date,
# MAGIC     MAX(auth_discharge_date)      AS latest_discharge_date,
# MAGIC     MAX(max_days_los)             AS max_auth_los,
# MAGIC
# MAGIC     -- dx flags OR'd across all of the member's qualifying auths
# MAGIC     MAX(bh_icd)                   AS bh_icd,
# MAGIC     MAX(bipolar_bh_icd)           AS bipolar_bh_icd,
# MAGIC     MAX(depression_bh_icd)        AS depression_bh_icd,
# MAGIC     MAX(anxiety_bh_icd)           AS anxiety_bh_icd,
# MAGIC     MAX(suicide_bh_icd)           AS suicide_bh_icd,
# MAGIC     MAX(schizophrenia_bh_icd)     AS schizophrenia_bh_icd,
# MAGIC     MAX(ptsd_bh_icd)              AS ptsd_bh_icd,
# MAGIC     MAX(alcohol_bh_icd)           AS alcohol_bh_icd,
# MAGIC     MAX(substance_bh_icd)         AS substance_bh_icd,
# MAGIC     MAX(schizophrenia_suicide_ptsd_bipolar_bh_icd) AS urgent_bh_icd,
# MAGIC     MAX(bh_condition_of_interest) AS bh_condition_of_interest,
# MAGIC
# MAGIC     -- claims-based utilization context
# MAGIC     MAX(Depression_IP_count)      AS Depression_IP_count,
# MAGIC     MAX(Anxiety_IP_count)         AS Anxiety_IP_count,
# MAGIC     MAX(PTSD_IP_count)            AS PTSD_IP_count,
# MAGIC     MAX(Schizophrenia_IP_count)   AS Schizophrenia_IP_count,
# MAGIC     MAX(Suicide_IP_count)         AS Suicide_IP_count,
# MAGIC     MAX(Bipolar_IP_count)         AS Bipolar_IP_count,
# MAGIC     MAX(Alcohol_IP_count)         AS Alcohol_IP_count,
# MAGIC     MAX(Substance_IP_count)       AS Substance_IP_count,
# MAGIC     MAX(max_los)                  AS max_los,
# MAGIC     MAX(extended_los_flag)        AS extended_los_flag,
# MAGIC     MAX(short_los_flag)           AS short_los_flag,
# MAGIC     MAX(Dementia_ind)             AS Dementia_ind,
# MAGIC     MAX(Alzheimers_ind2)          AS Alzheimers_ind2,
# MAGIC
# MAGIC     -- reporting attributes (NOT tier qualifiers)
# MAGIC     MAX(cost_in_past_year)        AS cost_in_past_year,
# MAGIC     MAX(top_1_pct_flag)           AS top_1_pct_flag,
# MAGIC     MAX(top_2_pct_flag)           AS top_2_pct_flag,
# MAGIC     MAX(urbanrural_code)          AS urbanrural_code,
# MAGIC     MAX(urban_flag)               AS urban_flag,
# MAGIC     MAX(suburban_flag)            AS suburban_flag,
# MAGIC     MAX(rural_flag)               AS rural_flag
# MAGIC   FROM hhi_ds.bh_inpatient_auths_flagged
# MAGIC   GROUP BY DEERS_PATIENT_IDENTIFIER
# MAGIC ),
# MAGIC -- most recent qualifying auth per member, as the representative episode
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
# MAGIC       matched_bh_dx_codes,
# MAGIC       ROW_NUMBER() OVER (
# MAGIC         PARTITION BY DEERS_PATIENT_IDENTIFIER
# MAGIC         ORDER BY CAST(auth_admit_date AS DATE) DESC,             -- 12/14: newest admission is sent
# MAGIC                  CASE WHEN p_tau_uid IS NULL THEN 0 ELSE 1 END,  -- 12/14: same admit date -> the unprocessed auth
# MAGIC                  TAU_UID DESC
# MAGIC       ) AS rn
# MAGIC     FROM hhi_ds.bh_inpatient_auths_flagged
# MAGIC     LEFT JOIN processed
# MAGIC       ON p_deers = CAST(DEERS_PATIENT_IDENTIFIER AS STRING) AND p_tau_uid = CAST(TAU_UID AS STRING)
# MAGIC   )
# MAGIC   WHERE rn = 1
# MAGIC )
# MAGIC SELECT
# MAGIC   m.run_date,
# MAGIC   m.DEERS_PATIENT_IDENTIFIER,
# MAGIC   m.bh_inhome_priority_tier,
# MAGIC   m.override_label,
# MAGIC   m.lookback_label,
# MAGIC   m.override_admit_date,   -- 12/11
# MAGIC   l.rep_override_label,    -- 12/11
# MAGIC   l.rep_already_processed, -- 12/14
# MAGIC   m.Bene_risk_score,
# MAGIC   m.Bene_risk_category,
# MAGIC
# MAGIC   -- representative (most recent) episode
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
# MAGIC   l.matched_bh_dx_codes,
# MAGIC
# MAGIC   -- window summary
# MAGIC   m.qualifying_auth_count,
# MAGIC   m.earliest_admit_date,
# MAGIC   m.max_auth_los,
# MAGIC
# MAGIC   -- condition flags across the window
# MAGIC   m.urgent_bh_icd,
# MAGIC   m.bh_condition_of_interest,
# MAGIC   m.schizophrenia_bh_icd,
# MAGIC   m.suicide_bh_icd,
# MAGIC   m.ptsd_bh_icd,
# MAGIC   m.bipolar_bh_icd,
# MAGIC   m.depression_bh_icd,
# MAGIC   m.anxiety_bh_icd,
# MAGIC   m.alcohol_bh_icd,
# MAGIC   m.substance_bh_icd,
# MAGIC
# MAGIC   -- claims-based utilization
# MAGIC   m.Depression_IP_count, m.Anxiety_IP_count, m.PTSD_IP_count,
# MAGIC   m.Schizophrenia_IP_count, m.Suicide_IP_count, m.Bipolar_IP_count,
# MAGIC   m.Alcohol_IP_count, m.Substance_IP_count,
# MAGIC   m.max_los, m.extended_los_flag, m.short_los_flag,
# MAGIC   m.Dementia_ind, m.Alzheimers_ind2,
# MAGIC
# MAGIC   -- reporting attributes
# MAGIC   m.cost_in_past_year, m.top_1_pct_flag, m.top_2_pct_flag,
# MAGIC   m.urbanrural_code, m.urban_flag, m.suburban_flag, m.rural_flag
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
# MAGIC   bh_inhome_priority_tier,
# MAGIC   COUNT(*)                                        AS members,
# MAGIC   ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct_of_total,
# MAGIC   SUM(urgent_bh_icd)                              AS urgent_dx_members,
# MAGIC   SUM(bh_condition_of_interest)                   AS bh_dx_members,
# MAGIC   ROUND(AVG(days_since_admit), 1)                 AS avg_days_since_admit
# MAGIC FROM hhi_ds.tiered_members
# MAGIC GROUP BY bh_inhome_priority_tier
# MAGIC ORDER BY bh_inhome_priority_tier;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Daily counts
# MAGIC SELECT
# MAGIC     latest_admit_date,
# MAGIC     COUNT(*) as Members,
# MAGIC     SUM(CASE WHEN bh_inhome_priority_tier = 'Tier 1' THEN 1 ELSE 0 END) as tier1,
# MAGIC     SUM(CASE WHEN bh_inhome_priority_tier = 'Tier 2' THEN 1 ELSE 0 END) as tier2,
# MAGIC     SUM(CASE WHEN bh_inhome_priority_tier = 'Tier 3' THEN 1 ELSE 0 END) as tier3
# MAGIC FROM hhi_ds.tiered_members
# MAGIC GROUP BY latest_admit_date
# MAGIC ORDER BY latest_admit_date DESC
# MAGIC LIMIT 90

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     CAST(COALESCE(a.max_auth_received_date, a.auth_admit_date) AS DATE) as recieved_date,
# MAGIC     COUNT(DISTINCT CASE WHEN t.bh_inhome_priority_tier = 'Tier 1' THEN a.DEERS_PATIENT_IDENTIFIER END) AS tier1,
# MAGIC     COUNT(DISTINCT CASE WHEN t.bh_inhome_priority_tier = 'Tier 2' THEN a.DEERS_PATIENT_IDENTIFIER END) AS tier2,
# MAGIC     COUNT(DISTINCT CASE WHEN t.bh_inhome_priority_tier = 'Tier 3' THEN a.DEERS_PATIENT_IDENTIFIER END) AS tier3
# MAGIC FROM hhi_ds.bh_inpatient_auths a
# MAGIC LEFT JOIN hhi_ds.bh_ip_tiered1 t
# MAGIC     ON CAST(a.DEERS_PATIENT_IDENTIFIER AS STRING) = CAST(t.DEERS_PATIENT_IDENTIFIER AS STRING)
# MAGIC WHERE CAST(COALESCE(a.max_auth_received_date, a.auth_admit_date) AS DATE)
# MAGIC     BETWEEN DATE_SUB('${hhi.run_date}', 120) AND '${hhi.run_date}'
# MAGIC GROUP BY 1
# MAGIC ORDER BY recieved_date DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SELECT
# MAGIC --     *
# MAGIC -- FROM hhi_ds.bh_inpatient_auths a
# MAGIC -- LEFT JOIN hhi_ds.bh_ip_tiered1 t
# MAGIC --     ON CAST(a.DEERS_PATIENT_IDENTIFIER AS STRING) = CAST(t.DEERS_PATIENT_IDENTIFIER AS STRING)
# MAGIC -- WHERE CAST(COALESCE(a.max_auth_received_date, a.auth_admit_date) AS DATE)
# MAGIC --     IN (DATE('2026-08-08'))
# MAGIC --     AND bh_inhome_priority_tier = 'Tier 1'
# MAGIC
# MAGIC SELECT
# MAGIC *
# MAGIC     -- DEERS_PATIENT_IDENTIFIER,
# MAGIC     -- bh_inhome_priority_tier,
# MAGIC     -- latest_admit_date,
# MAGIC     -- latest_discharge_date,
# MAGIC     -- urgent_bh_icd
# MAGIC FROM hhi_ds.bh_inpatient_auths
# MAGIC WHERE 
# MAGIC     DEERS_PATIENT_IDENTIFIER = '1642183083'
# MAGIC     -- latest_discharge_date IS NOT NULL
# MAGIC     -- AND CAST(latest_discharge_date AS DATE) IN ('2026-08-07', '2026-08-06')
# MAGIC     -- AND bh_inhome_priority_tier = 'Tier 1'

# COMMAND ----------

# MAGIC
# MAGIC %sql
# MAGIC -- Drop-off across the pipeline
# MAGIC SELECT 1 AS ord, 'auths in scope (BH + admit window)' AS stage,
# MAGIC        COUNT(DISTINCT TAU_UID) AS auths, COUNT(DISTINCT TAU_MEM_UID) AS members
# MAGIC   FROM hhi_ds.auth_scope
# MAGIC UNION ALL
# MAGIC SELECT 2, 'after BH + inpatient + admit date + member bridge',
# MAGIC        COUNT(DISTINCT TAU_UID), COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER)
# MAGIC   FROM hhi_ds.bh_inpatient_auths
# MAGIC UNION ALL
# MAGIC SELECT 3, 'matched to risk stratification population',
# MAGIC        NULL, COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER)
# MAGIC   FROM hhi_ds.risk_with_extra_ip
# MAGIC UNION ALL
# MAGIC SELECT 4, 'eligible risk category',
# MAGIC        NULL, COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER)
# MAGIC   FROM hhi_ds.bh_eligible_pop
# MAGIC UNION ALL
# MAGIC SELECT 5, 'final tiered members',
# MAGIC        NULL, COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER)
# MAGIC   FROM hhi_ds.tiered_members
# MAGIC ORDER BY ord;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH cand AS (
# MAGIC   SELECT DISTINCT
# MAGIC     CAST(a.DEERS_PATIENT_IDENTIFIER AS STRING) AS bene_id,
# MAGIC     CAST(a.TAU_UID AS STRING)                  AS auth_number,
# MAGIC     CAST(a.auth_admit_date AS DATE)            AS auth_admit_date
# MAGIC   FROM hhi_ds.medical_inpatient_auths a
# MAGIC   LEFT ANTI JOIN (
# MAGIC     SELECT DISTINCT CAST(DEERS_PATIENT_IDENTIFIER AS STRING) AS b
# MAGIC     FROM hhi_ds.riskstratification_population
# MAGIC   ) r ON CAST(a.DEERS_PATIENT_IDENTIFIER AS STRING) = r.b
# MAGIC ),
# MAGIC raw_sources AS (
# MAGIC   SELECT DISTINCT CAST(edi_pn AS STRING)            AS b, 'TED-I'             AS src FROM hhi_silver.ted_institutional
# MAGIC   UNION ALL SELECT DISTINCT CAST(edi_pn AS STRING),          'TED-NI'                 FROM hhi_silver.ted_noninstitutional
# MAGIC   UNION ALL SELECT DISTINCT CAST(upid AS STRING),            'Kennell PDTS'           FROM hhi_silver.kennell_pdts_rx
# MAGIC   UNION ALL SELECT DISTINCT CAST(edipn AS STRING),           'GENESIS Encounter'      FROM hhi_silver.kennell_genesis_encounter
# MAGIC   UNION ALL SELECT DISTINCT CAST(edipn AS STRING),           'GENESIS Admission'      FROM hhi_silver.kennell_genesis_admission
# MAGIC   UNION ALL SELECT DISTINCT CAST(UniquePatientId AS STRING), 'Kennell Address'        FROM hhi_silver.kennell_address
# MAGIC   UNION ALL SELECT DISTINCT CAST(DEERS_PATIENT_IDENTIFIER AS STRING), 'TIRF'          FROM hhi_silver.tirf_01
# MAGIC   UNION ALL SELECT DISTINCT CAST(DEERS_PATIENT_IDENTIFIER AS STRING), 'ESI'           FROM hhi_silver.esi_pharm
# MAGIC   UNION ALL SELECT DISTINCT CAST(dod_edi_pn_id AS STRING),   'DEERS Kennell'          FROM hhi_silver.kennell_deers
# MAGIC   UNION ALL SELECT DISTINCT CAST(MemberDodId AS STRING),     'DimEnrollment'          FROM edp_gold.DimEnrollment
# MAGIC   UNION ALL SELECT DISTINCT CAST(MemberDodId AS STRING),     'DimEnrollmentEDS'       FROM edp_gold.DimEnrollmentEDS
# MAGIC   UNION ALL SELECT DISTINCT CAST(MemberDodId AS STRING),     'DimEnrollmentPNT'       FROM edp_gold.DimEnrollmentPNT
# MAGIC )
# MAGIC SELECT
# MAGIC   c.bene_id,
# MAGIC   c.auth_number,
# MAGIC   c.auth_admit_date
# MAGIC FROM cand c
# MAGIC LEFT ANTI JOIN raw_sources s ON c.bene_id = s.b
# MAGIC ORDER BY c.auth_admit_date DESC;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH cand AS (
# MAGIC   SELECT DISTINCT
# MAGIC     CAST(a.DEERS_PATIENT_IDENTIFIER AS STRING) AS bene_id,
# MAGIC     CAST(a.TAU_UID AS STRING)                  AS auth_number,
# MAGIC     CAST(a.auth_admit_date AS DATE)            AS auth_admit_date
# MAGIC   FROM hhi_ds.bh_inpatient_auths a
# MAGIC   LEFT ANTI JOIN (
# MAGIC     SELECT DISTINCT CAST(DEERS_PATIENT_IDENTIFIER AS STRING) AS b
# MAGIC     FROM hhi_ds.riskstratification_population
# MAGIC   ) r ON CAST(a.DEERS_PATIENT_IDENTIFIER AS STRING) = r.b
# MAGIC ),
# MAGIC raw_sources AS (
# MAGIC   SELECT DISTINCT CAST(edi_pn AS STRING)            AS b, 'TED-I'             AS src FROM hhi_silver.ted_institutional
# MAGIC   UNION ALL SELECT DISTINCT CAST(edi_pn AS STRING),          'TED-NI'                 FROM hhi_silver.ted_noninstitutional
# MAGIC   UNION ALL SELECT DISTINCT CAST(upid AS STRING),            'Kennell PDTS'           FROM hhi_silver.kennell_pdts_rx
# MAGIC   UNION ALL SELECT DISTINCT CAST(edipn AS STRING),           'GENESIS Encounter'      FROM hhi_silver.kennell_genesis_encounter
# MAGIC   UNION ALL SELECT DISTINCT CAST(edipn AS STRING),           'GENESIS Admission'      FROM hhi_silver.kennell_genesis_admission
# MAGIC   UNION ALL SELECT DISTINCT CAST(UniquePatientId AS STRING), 'Kennell Address'        FROM hhi_silver.kennell_address
# MAGIC   UNION ALL SELECT DISTINCT CAST(DEERS_PATIENT_IDENTIFIER AS STRING), 'TIRF'          FROM hhi_silver.tirf_01
# MAGIC   UNION ALL SELECT DISTINCT CAST(DEERS_PATIENT_IDENTIFIER AS STRING), 'ESI'           FROM hhi_silver.esi_pharm
# MAGIC   UNION ALL SELECT DISTINCT CAST(dod_edi_pn_id AS STRING),   'DEERS Kennell'          FROM hhi_silver.kennell_deers
# MAGIC   UNION ALL SELECT DISTINCT CAST(MemberDodId AS STRING),     'DimEnrollment'          FROM edp_gold.DimEnrollment
# MAGIC   UNION ALL SELECT DISTINCT CAST(MemberDodId AS STRING),     'DimEnrollmentEDS'       FROM edp_gold.DimEnrollmentEDS
# MAGIC   UNION ALL SELECT DISTINCT CAST(MemberDodId AS STRING),     'DimEnrollmentPNT'       FROM edp_gold.DimEnrollmentPNT
# MAGIC )
# MAGIC SELECT
# MAGIC   c.bene_id,
# MAGIC   c.auth_number,
# MAGIC   c.auth_admit_date,
# MAGIC   CONCAT_WS(', ', SORT_ARRAY(COLLECT_SET(s.src))) AS raw_sources_present,
# MAGIC   COUNT(DISTINCT s.src)                            AS source_count,
# MAGIC   CASE WHEN MAX(CASE WHEN f.b IS NOT NULL THEN 1 ELSE 0 END) = 1
# MAGIC        THEN 'In full_bene_population'
# MAGIC        WHEN COUNT(DISTINCT s.src) > 0
# MAGIC        THEN 'In raw source but FILTERED OUT of full_bene_population'
# MAGIC        ELSE 'Not in ANY raw source' END AS status
# MAGIC FROM cand c
# MAGIC LEFT JOIN raw_sources s ON c.bene_id = s.b
# MAGIC LEFT JOIN (SELECT DISTINCT CAST(DEERS_PATIENT_IDENTIFIER AS STRING) AS b
# MAGIC            FROM hhi_silver.full_bene_population) f ON c.bene_id = f.b
# MAGIC GROUP BY c.bene_id, c.auth_number, c.auth_admit_date
# MAGIC ORDER BY source_count, c.auth_admit_date DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH auth_rows AS (
# MAGIC   SELECT
# MAGIC     CAST(DEERS_PATIENT_IDENTIFIER AS STRING) AS bene_id,
# MAGIC     CAST(TAU_UID AS STRING)                  AS auth_number,
# MAGIC     CAST(auth_admit_date AS DATE)            AS auth_admit_date,
# MAGIC     auth_discharge_date,
# MAGIC     primary_auth_dx_code,
# MAGIC     primary_auth_dx_desc
# MAGIC   FROM hhi_ds.bh_inpatient_auths
# MAGIC ),
# MAGIC missing AS (
# MAGIC   SELECT a.*
# MAGIC   FROM auth_rows a
# MAGIC   LEFT ANTI JOIN (
# MAGIC     SELECT DISTINCT CAST(DEERS_PATIENT_IDENTIFIER AS STRING) AS b
# MAGIC     FROM hhi_ds.riskstratification_population
# MAGIC   ) r ON a.bene_id = r.b
# MAGIC ),
# MAGIC src AS (
# MAGIC   SELECT
# MAGIC     CAST(DEERS_PATIENT_IDENTIFIER AS STRING) AS bene_id,
# MAGIC     CONCAT_WS(', ', SORT_ARRAY(COLLECT_SET(Bene_source))) AS bene_sources,
# MAGIC     COUNT(DISTINCT Bene_source)                           AS source_count
# MAGIC   FROM hhi_silver.full_bene_population
# MAGIC   GROUP BY CAST(DEERS_PATIENT_IDENTIFIER AS STRING)
# MAGIC )
# MAGIC SELECT
# MAGIC   m.bene_id,
# MAGIC   m.auth_number,
# MAGIC   m.auth_admit_date,
# MAGIC   m.auth_discharge_date,
# MAGIC   m.primary_auth_dx_code,
# MAGIC   m.primary_auth_dx_desc,
# MAGIC   COALESCE(s.bene_sources, '(none)')                       AS bene_sources,
# MAGIC   COALESCE(s.source_count, 0)                              AS source_count,
# MAGIC   CASE WHEN d.b IS NOT NULL THEN 1 ELSE 0 END              AS in_kennell_deers,
# MAGIC   CASE WHEN e.b IS NOT NULL THEN 1 ELSE 0 END              AS in_enrolled_bene_pop,
# MAGIC   CASE
# MAGIC     WHEN s.bene_id IS NULL AND d.b IS NULL AND e.b IS NULL
# MAGIC       THEN 'Not in ANY file - unknown to HHI'
# MAGIC     WHEN e.b IS NOT NULL
# MAGIC       THEN 'In enrolled_bene_population - dropped by risk strat filters'
# MAGIC     WHEN s.bene_id IS NOT NULL
# MAGIC       THEN 'In source files - dropped before enrolled_bene_population'
# MAGIC     ELSE 'In DEERS only'
# MAGIC   END AS status
# MAGIC FROM missing m
# MAGIC LEFT JOIN src s ON m.bene_id = s.bene_id
# MAGIC LEFT JOIN (SELECT DISTINCT CAST(DOD_EDI_PN_ID AS STRING) AS b FROM hhi_silver.kennell_deers) d
# MAGIC   ON m.bene_id = d.b
# MAGIC LEFT JOIN (SELECT DISTINCT CAST(DEERS_PATIENT_IDENTIFIER AS STRING) AS b FROM hhi_silver.enrolled_bene_population) e
# MAGIC   ON m.bene_id = e.b
# MAGIC ORDER BY status, m.auth_admit_date DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Members with a qualifying auth that never reached the final output, with reason
# MAGIC SELECT
# MAGIC   a.DEERS_PATIENT_IDENTIFIER,
# MAGIC   a.TAU_UID,
# MAGIC   a.TAU_MEM_UID,
# MAGIC   r.Bene_risk_category,
# MAGIC   CASE
# MAGIC     WHEN r.DEERS_PATIENT_IDENTIFIER IS NULL THEN '1. Not in risk stratification population'
# MAGIC     WHEN e.DEERS_PATIENT_IDENTIFIER IS NULL THEN '2. Risk category not eligible'
# MAGIC     ELSE '3. Other - investigate'
# MAGIC   END AS drop_reason
# MAGIC FROM (SELECT DISTINCT * FROM hhi_ds.bh_inpatient_auths) a
# MAGIC LEFT JOIN (SELECT DISTINCT DEERS_PATIENT_IDENTIFIER, Bene_risk_category FROM hhi_ds.risk_with_extra_ip) r
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = r.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN (SELECT DISTINCT DEERS_PATIENT_IDENTIFIER FROM hhi_ds.bh_eligible_pop) e
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = e.DEERS_PATIENT_IDENTIFIER
# MAGIC LEFT JOIN (SELECT DISTINCT DEERS_PATIENT_IDENTIFIER FROM hhi_ds.tiered_members) o
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = o.DEERS_PATIENT_IDENTIFIER
# MAGIC WHERE o.DEERS_PATIENT_IDENTIFIER IS NULL
# MAGIC ORDER BY drop_reason;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH pcurrent as (
# MAGIC   select *,
# MAGIC   row_number() over (partition by FAMILY_PATIENT_IDENTIFIER order by pnt_effective_date desc
# MAGIC   )as tiebreaker
# MAGIC   from hive_metastore.edp_bronze.membership_pnt_cmtq040
# MAGIC )
# MAGIC select * from pcurrent
# MAGIC where tiebreaker = 1
# MAGIC and (
# MAGIC     case when EMC_ENROLLMENT_END_DATE = '00000000' then true
# MAGIC     else to_date(cast(EMC_ENROLLMENT_END_DATE as string), 'yyyyMMdd') > current_date
# MAGIC     end
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM hhi_ds.tiered_members
# MAGIC ORDER BY bh_inhome_priority_tier, DEERS_PATIENT_IDENTIFIER;

# COMMAND ----------

# MAGIC %md
# MAGIC #Continuous flagging - parameters and ledgers
# MAGIC
# MAGIC Everything above builds `hhi_ds.tiered_members`: everyone with a BH inpatient authorization admitted
# MAGIC inside the scan window, tiered. From here on, the notebook flags **members with authorizations we
# MAGIC have not processed before** and sends them out as they arrive.
# MAGIC
# MAGIC Each run:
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
# MAGIC ## Ledgers (persist across runs - do not drop)
# MAGIC - `hhi_ds.bh_inhome_selection_ledger` - one row per member per **flag event**, timestamped
# MAGIC - `hhi_ds.bh_inhome_selection_ledger_auths` - every `TAU_UID` ever processed
# MAGIC
# MAGIC (Table names kept from the earlier selection design so existing tables keep working; read
# MAGIC "selection" as "flagging".)

# COMMAND ----------

dbutils.widgets.dropdown("selection_write_enabled", "false", ["true", "false"], "Commit flags to ledger")
selection_write_enabled = dbutils.widgets.get("selection_write_enabled").strip().lower() == "true"
print(f"write enabled  : {selection_write_enabled}")

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS hhi_ds.bh_inhome_selection_ledger (
  DEERS_PATIENT_IDENTIFIER  STRING,
  selected_date             DATE,
  selection_month           STRING,
  tier_at_selection         STRING,
  Bene_risk_category        STRING,
  Bene_risk_score           DOUBLE,
  TAU_REFERENCE_NUMBER      STRING,
  latest_admit_date         DATE,
  latest_discharge_date     DATE,
  urgent_bh_icd             INT,
  bh_condition_of_interest  INT,
  selection_run_ts          TIMESTAMP
) USING DELTA
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS hhi_ds.bh_inhome_selection_ledger_auths (
  DEERS_PATIENT_IDENTIFIER  STRING,
  TAU_UID                   STRING,
  TAU_REFERENCE_NUMBER      STRING,
  auth_admit_date           DATE,
  known_at_selection_date   DATE,
  selection_run_ts          TIMESTAMP
) USING DELTA
""")

for ledger_table, preceding_column in [
  ("hhi_ds.bh_inhome_selection_ledger", "Bene_risk_score"),
  ("hhi_ds.bh_inhome_selection_ledger_auths", "TAU_UID"),
]:
  if "tau_reference_number" not in {
    c.lower() for c in spark.table(ledger_table).columns
  }:
    spark.sql(
      f"ALTER TABLE {ledger_table} ADD COLUMNS"
      f"(TAU_REFERENCE_NUMBER STRING AFTER {preceding_column})"
    )

n_flags = spark.table("hhi_ds.bh_inhome_selection_ledger").count()
n_auths = spark.table("hhi_ds.bh_inhome_selection_ledger_auths").count()
print(f"flag events on ledger      : {n_flags:,}")
print(f"processed auths on ledger  : {n_auths:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC #Identify new authorizations and the members to flag

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Every authorization in the current scan that no previous run has processed
# MAGIC CREATE OR REPLACE TABLE hhi_ds.new_auths_this_run AS
# MAGIC SELECT
# MAGIC   CAST(a.DEERS_PATIENT_IDENTIFIER AS STRING) AS DEERS_PATIENT_IDENTIFIER,
# MAGIC   CAST(a.TAU_UID AS STRING)                  AS TAU_UID,
# MAGIC   a.TAU_REFERENCE_NUMBER,
# MAGIC   CAST(a.auth_admit_date AS DATE)            AS auth_admit_date,
# MAGIC   a.auth_discharge_date,
# MAGIC   a.primary_auth_dx_code,
# MAGIC   a.primary_auth_dx_desc
# MAGIC FROM hhi_ds.bh_inpatient_auths_flagged a
# MAGIC LEFT ANTI JOIN hhi_ds.bh_inhome_selection_ledger_auths la
# MAGIC   ON  CAST(a.DEERS_PATIENT_IDENTIFIER AS STRING) = la.DEERS_PATIENT_IDENTIFIER
# MAGIC   AND CAST(a.TAU_UID AS STRING)                  = la.TAU_UID;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*)                                 AS new_auths,
# MAGIC   COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER) AS members_with_new_auths,
# MAGIC   MIN(auth_admit_date)                     AS oldest_admit,
# MAGIC   MAX(auth_admit_date)                     AS newest_admit
# MAGIC FROM hhi_ds.new_auths_this_run;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Flag status for every member in the current scan
# MAGIC CREATE OR REPLACE TABLE hhi_ds.selection_candidates AS
# MAGIC WITH last_flag AS (
# MAGIC   SELECT
# MAGIC     DEERS_PATIENT_IDENTIFIER,
# MAGIC     MAX(selected_date)     AS last_flagged_date,
# MAGIC     MAX(selection_run_ts)  AS last_flagged_ts
# MAGIC   FROM hhi_ds.bh_inhome_selection_ledger
# MAGIC   GROUP BY DEERS_PATIENT_IDENTIFIER
# MAGIC ),
# MAGIC new_by_member AS (
# MAGIC   SELECT
# MAGIC     DEERS_PATIENT_IDENTIFIER,
# MAGIC     COUNT(*)                AS new_auth_count,
# MAGIC     MAX(auth_admit_date)    AS newest_new_auth_admit_date
# MAGIC   FROM hhi_ds.new_auths_this_run
# MAGIC   GROUP BY DEERS_PATIENT_IDENTIFIER
# MAGIC ),
# MAGIC sent_today AS (
# MAGIC   SELECT
# MAGIC     DISTINCT DEERS_PATIENT_IDENTIFIER
# MAGIC   FROM hhi_ds.bh_inhome_selection_ledger_auths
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
# MAGIC FROM hhi_ds.tiered_members p
# MAGIC LEFT JOIN last_flag f
# MAGIC   ON CAST(p.DEERS_PATIENT_IDENTIFIER AS STRING) = CAST(f.DEERS_PATIENT_IDENTIFIER AS STRING)
# MAGIC LEFT JOIN new_by_member n
# MAGIC   ON CAST(p.DEERS_PATIENT_IDENTIFIER AS STRING) = CAST(n.DEERS_PATIENT_IDENTIFIER AS STRING)
# MAGIC LEFT JOIN sent_today s
# MAGIC   ON CAST(p.DEERS_PATIENT_IDENTIFIER AS STRING) = CAST(s.DEERS_PATIENT_IDENTIFIER AS STRING);

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   bh_inhome_priority_tier,
# MAGIC   eligibility_status,
# MAGIC   COUNT(*) AS members
# MAGIC FROM hhi_ds.selection_candidates
# MAGIC GROUP BY bh_inhome_priority_tier, eligibility_status
# MAGIC ORDER BY bh_inhome_priority_tier, eligibility_status;

# COMMAND ----------

# MAGIC %md
# MAGIC #Output tables

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Output 1: FLAGGED - Tier 1 members with a new authorization
# MAGIC CREATE OR REPLACE TABLE hhi_ds.bh_inhome_flagged_members AS
# MAGIC SELECT
# MAGIC   c.DEERS_PATIENT_IDENTIFIER          AS bene_id,
# MAGIC   c.latest_TAU_UID                    AS auth_number,
# MAGIC   c.TAU_reference_number              AS reference_number,
# MAGIC   CAST(c.latest_admit_date AS TIMESTAMP)   AS auth_admit_date,
# MAGIC   TIMESTAMP('${hhi.run_ts}')          AS tier_timestamp,
# MAGIC   c.bh_inhome_priority_tier           AS tier,
# MAGIC   CASE WHEN c.override_label IS NOT NULL THEN ARRAY(CONCAT('Auto Tier 1: ', c.override_label, CASE WHEN c.rep_override_label IS NULL THEN CONCAT(CASE WHEN CAST(c.override_admit_date AS DATE) < CAST(c.latest_admit_date AS DATE) THEN ' (from prior admission ' ELSE ' (from admission ' END, DATE_FORMAT(c.override_admit_date, 'MM/dd/yyyy'), ')') ELSE '' END)) WHEN c.lookback_label IS NOT NULL THEN ARRAY(CONCAT('Escalated: ', c.lookback_label)) ELSE r.tier_reasons END AS tier_reasons,
# MAGIC   ARRAY_JOIN(CASE WHEN c.override_label IS NOT NULL THEN ARRAY(CONCAT('Auto Tier 1: ', c.override_label, CASE WHEN c.rep_override_label IS NULL THEN CONCAT(CASE WHEN CAST(c.override_admit_date AS DATE) < CAST(c.latest_admit_date AS DATE) THEN ' (from prior admission ' ELSE ' (from admission ' END, DATE_FORMAT(c.override_admit_date, 'MM/dd/yyyy'), ')') ELSE '' END)) WHEN c.lookback_label IS NOT NULL THEN ARRAY(CONCAT('Escalated: ', c.lookback_label)) ELSE r.tier_reasons END, '^') AS tier_reasons_text,
# MAGIC   r.reporting_flags,
# MAGIC   ARRAY_JOIN(r.reporting_flags, '^') AS reporting_flags_text
# MAGIC FROM hhi_ds.selection_candidates c
# MAGIC LEFT JOIN hhi_ds.bh_tier_reasons r
# MAGIC   ON CAST(c.DEERS_PATIENT_IDENTIFIER AS STRING) = CAST(r.DEERS_PATIENT_IDENTIFIER AS STRING)
# MAGIC WHERE c.eligibility_status LIKE 'flag%'
# MAGIC   AND c.bh_inhome_priority_tier = 'Tier 1';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Flagged summary this run
# MAGIC SELECT
# MAGIC   *
# MAGIC FROM hhi_ds.bh_inhome_flagged_members;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Which Tier 1 criteria the flagged members met
# MAGIC SELECT reason, COUNT(*) AS members
# MAGIC FROM hhi_ds.bh_inhome_flagged_members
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
# MAGIC `flag_status` distinguishes what the file alone cannot: a Tier 1 member here is being sent for
# MAGIC outreach, a Tier 2/3 member is informational.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.bh_inhome_all_tiered_members AS
# MAGIC SELECT
# MAGIC   c.DEERS_PATIENT_IDENTIFIER          AS bene_id,
# MAGIC   c.latest_TAU_UID                    AS auth_number,
# MAGIC   c.TAU_reference_number              AS reference_number,
# MAGIC   CAST(c.latest_admit_date AS TIMESTAMP)   AS auth_admit_date,
# MAGIC   TIMESTAMP('${hhi.run_ts}')          AS tier_timestamp,
# MAGIC   c.bh_inhome_priority_tier           AS tier,
# MAGIC   CASE WHEN c.override_label IS NOT NULL THEN ARRAY(CONCAT('Auto Tier 1: ', c.override_label, CASE WHEN c.rep_override_label IS NULL THEN CONCAT(CASE WHEN CAST(c.override_admit_date AS DATE) < CAST(c.latest_admit_date AS DATE) THEN ' (from prior admission ' ELSE ' (from admission ' END, DATE_FORMAT(c.override_admit_date, 'MM/dd/yyyy'), ')') ELSE '' END)) WHEN c.lookback_label IS NOT NULL THEN ARRAY(CONCAT('Escalated: ', c.lookback_label)) ELSE r.tier_reasons END AS tier_reasons,
# MAGIC   ARRAY_JOIN(CASE WHEN c.override_label IS NOT NULL THEN ARRAY(CONCAT('Auto Tier 1: ', c.override_label, CASE WHEN c.rep_override_label IS NULL THEN CONCAT(CASE WHEN CAST(c.override_admit_date AS DATE) < CAST(c.latest_admit_date AS DATE) THEN ' (from prior admission ' ELSE ' (from admission ' END, DATE_FORMAT(c.override_admit_date, 'MM/dd/yyyy'), ')') ELSE '' END)) WHEN c.lookback_label IS NOT NULL THEN ARRAY(CONCAT('Escalated: ', c.lookback_label)) ELSE r.tier_reasons END, '^') AS tier_reasons_text,
# MAGIC   r.reporting_flags,
# MAGIC   ARRAY_JOIN(r.reporting_flags, '^') AS reporting_flags_text,
# MAGIC   CASE
# MAGIC     WHEN c.bh_inhome_priority_tier = 'Tier 1' THEN 'Flagged for outreach'
# MAGIC     ELSE CONCAT(c.bh_inhome_priority_tier, ' - not flagged (only Tier 1 is flagged)')
# MAGIC   END AS flag_status
# MAGIC FROM hhi_ds.selection_candidates c
# MAGIC LEFT JOIN hhi_ds.bh_tier_reasons r
# MAGIC   ON CAST(c.DEERS_PATIENT_IDENTIFIER AS STRING) = CAST(r.DEERS_PATIENT_IDENTIFIER AS STRING)
# MAGIC WHERE c.eligibility_status LIKE 'flag%';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Reconciliation: Tier 1 here must equal the row count of Output 1
# MAGIC SELECT tier, flag_status, COUNT(*) AS members
# MAGIC FROM hhi_ds.bh_inhome_all_tiered_members
# MAGIC GROUP BY tier, flag_status
# MAGIC ORDER BY tier;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   (SELECT COUNT(*) FROM hhi_ds.bh_inhome_flagged_members)                          AS file1_tier1_rows,
# MAGIC   (SELECT COUNT(*) FROM hhi_ds.bh_inhome_all_tiered_members WHERE tier = 'Tier 1') AS file2_tier1_rows,
# MAGIC   (SELECT COUNT(*) FROM hhi_ds.bh_inhome_all_tiered_members)                       AS file2_total_rows;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   tier,
# MAGIC   flag_status,
# MAGIC   COUNT(*) AS members
# MAGIC FROM hhi_ds.bh_inhome_all_tiered_members
# MAGIC GROUP BY tier, flag_status
# MAGIC ORDER BY tier, members DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC #Validation: theoretical daily volumes (last 90 days)
# MAGIC
# MAGIC Run this BEFORE committing to the ledger. It shows, for each of the last 90 days by auth received
# MAGIC date, how many BH inpatient members arrived and how many would land in the flagged table
# MAGIC (`would_flag_tier1`) under the current tiering - the theoretical daily pace toward the ~250/month
# MAGIC target, independent of the ledger. If the pace is off, adjust the tiering logic before enabling
# MAGIC the ledger write.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Daily volumes, past 90 days by auth RECEIVED date, independent of the scan window:
# MAGIC -- BH inpatient auth members per day, split by what tier they hold under the current tiering.
# MAGIC -- would_flag_tier1 is the number that would land in the flagged table - your daily pace toward 250/mo.
# MAGIC WITH received AS (
# MAGIC   SELECT
# MAGIC     tcm.TCM_TAU_UID AS TAU_UID,
# MAGIC     CAST(COALESCE(tcm.TCM_DATE_AUTH_RECEIVED, tcm.TCM_DATE_ADMITTED) AS DATE) AS received_date,
# MAGIC     MAX(CASE
# MAGIC       WHEN tcm.TCM_AST_CODE IN ('A1','A6','A1AUTO','A6AUTO')
# MAGIC         OR (tcm.TCM_AST_CODE <> 'CXL'
# MAGIC             AND COALESCE(tcm.TCM_INPATIENT_AUTHD_YN, tcm.TCM_INPATIENT_REQD_YN) = 'Y')
# MAGIC       THEN 1 ELSE 0 END) AS inp_flag
# MAGIC   FROM edp_silver.cr_tcm_tau_component tcm
# MAGIC   WHERE CAST(COALESCE(tcm.TCM_DATE_AUTH_RECEIVED, tcm.TCM_DATE_ADMITTED) AS DATE)
# MAGIC         BETWEEN DATE_SUB(DATE('${hhi.run_date}'), 90) AND DATE('${hhi.run_date}')
# MAGIC   GROUP BY tcm.TCM_TAU_UID, CAST(COALESCE(tcm.TCM_DATE_AUTH_RECEIVED, tcm.TCM_DATE_ADMITTED) AS DATE)
# MAGIC ),
# MAGIC bh_inp AS (
# MAGIC   SELECT DISTINCT
# MAGIC     r.received_date,
# MAGIC     CAST(mb.MEM_ID AS STRING) AS DEERS_PATIENT_IDENTIFIER
# MAGIC   FROM received r
# MAGIC   INNER JOIN edp_silver.cr_tau_treatment_authorization ta ON r.TAU_UID = ta.TAU_UID
# MAGIC   INNER JOIN hhi_ds.auth_profile_lookup apl ON ta.TAU_AUP_UID = apl.AUP_UID
# MAGIC   INNER JOIN hhi_ds.memeber_bridge mb       ON ta.TAU_MEM_UID = mb.MEM_UID
# MAGIC   WHERE apl.is_bh_auth = 1 AND r.inp_flag = 1
# MAGIC )
# MAGIC SELECT
# MAGIC   b.received_date,
# MAGIC   COUNT(DISTINCT b.DEERS_PATIENT_IDENTIFIER) AS bh_inpatient_members,
# MAGIC   COUNT(DISTINCT CASE WHEN t.bh_inhome_priority_tier = 'Tier 1' THEN b.DEERS_PATIENT_IDENTIFIER END) AS would_flag_tier1,
# MAGIC   COUNT(DISTINCT CASE WHEN t.bh_inhome_priority_tier = 'Tier 2' THEN b.DEERS_PATIENT_IDENTIFIER END) AS tier2,
# MAGIC   COUNT(DISTINCT CASE WHEN t.bh_inhome_priority_tier = 'Tier 3' THEN b.DEERS_PATIENT_IDENTIFIER END) AS tier3,
# MAGIC   COUNT(DISTINCT CASE WHEN t.DEERS_PATIENT_IDENTIFIER IS NULL THEN b.DEERS_PATIENT_IDENTIFIER END)   AS not_in_eligible_pop
# MAGIC FROM bh_inp b
# MAGIC LEFT JOIN hhi_ds.bh_ip_tiered1 t
# MAGIC   ON CAST(b.DEERS_PATIENT_IDENTIFIER AS STRING) = CAST(t.DEERS_PATIENT_IDENTIFIER AS STRING)
# MAGIC GROUP BY b.received_date
# MAGIC ORDER BY b.received_date DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Same 90 days rolled up by month: theoretical flagged members vs the ~250 target
# MAGIC WITH received AS (
# MAGIC   SELECT
# MAGIC     tcm.TCM_TAU_UID AS TAU_UID,
# MAGIC     CAST(COALESCE(tcm.TCM_DATE_AUTH_RECEIVED, tcm.TCM_DATE_ADMITTED) AS DATE) AS received_date,
# MAGIC     MAX(CASE
# MAGIC       WHEN tcm.TCM_AST_CODE IN ('A1','A6','A1AUTO','A6AUTO')
# MAGIC         OR (tcm.TCM_AST_CODE <> 'CXL'
# MAGIC             AND COALESCE(tcm.TCM_INPATIENT_AUTHD_YN, tcm.TCM_INPATIENT_REQD_YN) = 'Y')
# MAGIC       THEN 1 ELSE 0 END) AS inp_flag
# MAGIC   FROM edp_silver.cr_tcm_tau_component tcm
# MAGIC   WHERE CAST(COALESCE(tcm.TCM_DATE_AUTH_RECEIVED, tcm.TCM_DATE_ADMITTED) AS DATE)
# MAGIC         BETWEEN DATE_SUB(DATE('${hhi.run_date}'), 90) AND DATE('${hhi.run_date}')
# MAGIC   GROUP BY tcm.TCM_TAU_UID, CAST(COALESCE(tcm.TCM_DATE_AUTH_RECEIVED, tcm.TCM_DATE_ADMITTED) AS DATE)
# MAGIC ),
# MAGIC bh_inp AS (
# MAGIC   SELECT DISTINCT
# MAGIC     DATE_FORMAT(r.received_date, 'yyyy-MM') AS received_month,
# MAGIC     CAST(mb.MEM_ID AS STRING) AS DEERS_PATIENT_IDENTIFIER
# MAGIC   FROM received r
# MAGIC   INNER JOIN edp_silver.cr_tau_treatment_authorization ta ON r.TAU_UID = ta.TAU_UID
# MAGIC   INNER JOIN hhi_ds.auth_profile_lookup apl ON ta.TAU_AUP_UID = apl.AUP_UID
# MAGIC   INNER JOIN hhi_ds.memeber_bridge mb       ON ta.TAU_MEM_UID = mb.MEM_UID
# MAGIC   WHERE apl.is_bh_auth = 1 AND r.inp_flag = 1
# MAGIC )
# MAGIC SELECT
# MAGIC   b.received_month,
# MAGIC   COUNT(DISTINCT b.DEERS_PATIENT_IDENTIFIER) AS bh_inpatient_members,
# MAGIC   COUNT(DISTINCT CASE WHEN t.bh_inhome_priority_tier = 'Tier 1' THEN b.DEERS_PATIENT_IDENTIFIER END) AS would_flag_tier1,
# MAGIC   250 AS monthly_target,
# MAGIC   COUNT(DISTINCT CASE WHEN t.bh_inhome_priority_tier = 'Tier 1' THEN b.DEERS_PATIENT_IDENTIFIER END) - 250 AS vs_target
# MAGIC FROM bh_inp b
# MAGIC LEFT JOIN hhi_ds.bh_ip_tiered1 t
# MAGIC   ON CAST(b.DEERS_PATIENT_IDENTIFIER AS STRING) = CAST(t.DEERS_PATIENT_IDENTIFIER AS STRING)
# MAGIC GROUP BY b.received_month
# MAGIC ORDER BY b.received_month DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Safety check (12/11)
# MAGIC Every row in both output files must point at one of this run's **new** auths. If any row points at an auth an
# MAGIC earlier run already processed, the run stops here: nothing is committed to the ledger and no file is written.

# COMMAND ----------

_bad = spark.sql("""
  SELECT o.src, o.bene_id, o.auth_number, o.reference_number, o.tier
  FROM (SELECT 'Output 1 (flagged)' AS src, bene_id, auth_number, reference_number, tier FROM hhi_ds.bh_inhome_flagged_members
        UNION ALL
        SELECT 'Output 2 (all tiers)', bene_id, auth_number, reference_number, tier FROM hhi_ds.bh_inhome_all_tiered_members) o
  LEFT ANTI JOIN hhi_ds.new_auths_this_run n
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
    n_to_flag = spark.table("hhi_ds.bh_inhome_flagged_members").count()
    if n_to_flag == 0:
        print("No members with new authorizations this run. Nothing to commit.")
    else:
        spark.sql(f"""
            INSERT INTO hhi_ds.bh_inhome_selection_ledger (
              DEERS_PATIENT_IDENTIFIER,
              selected_date,
              selection_month,
              tier_at_selection,
              Bene_risk_category,
              Bene_risk_score,
              Tau_reference_number,
              latest_admit_date,
              latest_discharge_date,
              urgent_bh_icd,
              bh_condition_of_interest,
              selection_run_ts
            )
            SELECT
              CAST(bene_id AS STRING),
              DATE('{run_date.isoformat()}'),
              DATE_FORMAT(DATE('{run_date.isoformat()}'), 'yyyy-MM'),
              tier,
              CAST(NULL AS STRING),
              CAST(NULL AS DOUBLE),
              reference_number,
              CAST(auth_admit_date AS DATE),
              CAST(NULL AS DATE),
              CAST(NULL AS INT),
              CAST(NULL AS INT),
              TIMESTAMP('{run_ts_str}')
            FROM hhi_ds.bh_inhome_flagged_members
        """)
    spark.sql(f"""
        INSERT INTO hhi_ds.bh_inhome_selection_ledger_auths (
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
        FROM hhi_ds.new_auths_this_run n
        LEFT ANTI JOIN hhi_ds.bh_inhome_selection_ledger_auths la
          ON  n.DEERS_PATIENT_IDENTIFIER = la.DEERS_PATIENT_IDENTIFIER
          AND n.TAU_UID = la.TAU_UID
    """)

    auths_recorded = spark.sql(f"""
        SELECT COUNT(*) AS n
        FROM hhi_ds.bh_inhome_selection_ledger_auths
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
# MAGIC FROM hhi_ds.bh_inhome_selection_ledger
# MAGIC GROUP BY selection_month
# MAGIC ORDER BY selection_month DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Flag events per day and per run this month
# MAGIC SELECT
# MAGIC   *
# MAGIC FROM hhi_ds.bh_inhome_selection_ledger
# MAGIC WHERE selection_month = DATE_FORMAT(DATE('${hhi.run_date}'), 'yyyy-MM')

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
    FROM hhi_ds.bh_inhome_all_tiered_members a
    LEFT JOIN (
      SELECT DISTINCT TAU_UID, TAU_MEM_UID
      FROM hhi_ds.bh_inpatient_auths_flagged
    ) f
      ON CAST(a.auth_number AS STRING) = CAST(f.TAU_UID AS STRING)
""").toPandas()[cc_cols].fillna("")

cc_file_name = f"P_CM_INHOME_MH_{run_ts.strftime('%Y%m%d%H%M%S')}.txt"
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
# MAGIC ### Export parameters

# COMMAND ----------

import pandas as pd


file_name_tier1 = f"MH_InHome_Tier1_Flagged_{date_str}.xlsx"
file_name_all   = f"MH_InHome_All_Tiers_{date_str}.xlsx"

# ADLS / DBFS archive location
adls_folder = "dbfs:/mnt/hhi-ds/InHome/MH"

# SharePoint target - CONFIRM WITH CASSANDRA BEFORE ENABLING
sp_folder_path = "Department Specific/PHDM/PH - DM/In-Home Care Management/MH"

print(f"tier 1 file : {file_name_tier1}")
print(f"all tiers   : {file_name_all}")
print(f"adls        : {adls_folder}")
print(f"sharepoint  : {sp_folder_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Build the frames
# MAGIC
# MAGIC Array columns are dropped in favour of their comma-joined `_text` variants. Dates are formatted as
# MAGIC strings so Excel does not reinterpret them.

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

df_tier1 = _prep("hhi_ds.bh_inhome_flagged_members")
df_all = _prep("hhi_ds.bh_inhome_all_tiered_members")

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

        for i, col in enumerate(df.columns):
            longest = max(df[col].astype(str).map(len).max() if len(df) else 0, len(col))
            if col in ("tier_reasons", "flag_status"):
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
# MAGIC To enable: delete the leading `# ` on the %run line below so the cell becomes a bare `%run`.
# MAGIC `%run` must be the only statement in its cell. Adjust the relative path to match where this
# MAGIC notebook sits in the repo.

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
# MAGIC
# MAGIC Confirm the row counts match what went out, then return to the commit cell and set
# MAGIC `selection_write_enabled` to `true`.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'Tier 1 flagged' AS file, COUNT(*) AS rows FROM hhi_ds.bh_inhome_flagged_members
# MAGIC UNION ALL
# MAGIC SELECT 'All tiers', COUNT(*) FROM hhi_ds.bh_inhome_all_tiered_members;

# COMMAND ----------


