# Databricks notebook source
# MAGIC %md
# MAGIC # Setup: NICU signals for Auto Tier 1 (Lisa, 12/02)
# MAGIC
# MAGIC > "Is there a way to default a bene to Tier 1 based on a NICU admission rather than the dx? We have low
# MAGIC > scoring for these kiddos due to lack of history, when in reality the fact that they are admitted to NICU
# MAGIC > is a red flag."
# MAGIC
# MAGIC The Medical notebook (`..._LOOKBACK_NICU`) reads `hhi_ds.inhome_nicu_signals` and forces any auth that matches
# MAGIC an **active** signal to Tier 1, with or without a CC diagnosis. This notebook:
# MAGIC 1. **Discovery (read-only):** shows how NICU stays actually show up in CareRadius, so we switch on the right signals
# MAGIC 2. **Creates the signals table** (the only write in this notebook)
# MAGIC 3. **Preview:** what the active signals would catch, and what happens to those auths today
# MAGIC
# MAGIC Nothing here changes a production table. Turning a signal on or off later is an `UPDATE ... SET active`, no code change.
# MAGIC
# MAGIC **12/04 discovery results:** NICU stays use the `IP_NICU` profile, which carries CPT 99468 / 99469 / 99477.
# MAGIC Revenue codes are not stored in CareRadius. About 2% of NICU auths sit on the mother's record, so the Medical
# MAGIC notebook only counts members under 1 year old at admission. Volume is high (about 2,150 NICU auths in 120 days),
# MAGIC so confirm with Lisa / Nasim that CM can take that many extra Tier 1s before go-live.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Discovery (read-only)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 1a. Auth profiles on Inpatient Hospital auths in the last 12 months. Look for a NICU / newborn profile.
# MAGIC WITH tau AS (
# MAGIC   SELECT TAU_UID, TAU_AUP_UID, TAU_POS_SUMMARY, TAU_CREATE_DATE
# MAGIC   FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY TAU_UID ORDER BY PROCESS_DATE_TIME DESC) AS rn
# MAGIC         FROM edp_silver.cr_tau_treatment_authorization)
# MAGIC   WHERE rn = 1 AND TAU_POS_SUMMARY = 'Inpatient Hospital'
# MAGIC     AND CAST(TAU_CREATE_DATE AS DATE) >= ADD_MONTHS(CURRENT_DATE(), -12)
# MAGIC )
# MAGIC SELECT aup.AUP_CODE, pc.PROFILE_CATEGORY,
# MAGIC        UPPER(aup.AUP_CODE) RLIKE 'NICU|NEO|NURS|NEWB|INFANT|BABY|PED' AS looks_newborn,
# MAGIC        COUNT(DISTINCT t.TAU_UID) AS auths
# MAGIC FROM tau t
# MAGIC JOIN edp_silver.cr_aup_authorization_profile aup ON aup.AUP_UID = t.TAU_AUP_UID
# MAGIC LEFT JOIN edp_silver.cr_tw_profile_category pc ON pc.AUP_CODE = aup.AUP_CODE
# MAGIC GROUP BY 1, 2, 3
# MAGIC ORDER BY looks_newborn DESC, auths DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 1b. Procedure / revenue codes that point to NICU care, on any auth in the last 12 months (all code types)
# MAGIC WITH px AS (
# MAGIC   SELECT PXC_UID, UPPER(TRIM(PXC_CODE)) AS code, PXC_TYPE, PXC_DESC_DISPLAY
# MAGIC   FROM edp_silver.cr_pxc_procedure_code
# MAGIC   WHERE UPPER(TRIM(PXC_CODE)) IN ('99468','99469','99477','99478','99479','99480',
# MAGIC                                   '0170','0171','0172','0173','0174','0179','170','171','172','173','174','179')
# MAGIC      OR UPPER(COALESCE(PXC_DESC_DISPLAY, '')) RLIKE 'NEONAT|NICU|NURSERY|NEWBORN|LOW BIRTH'
# MAGIC ),
# MAGIC tcp AS (
# MAGIC   SELECT tcm.TCM_TAU_UID AS TAU_UID, x.pxc_uid
# MAGIC   FROM edp_silver.cr_tcm_tau_component tcm
# MAGIC   JOIN edp_silver.cr_tcp_tcm_procedure tcp ON tcp.TCP_TCM_UID = tcm.TCM_UID
# MAGIC   LATERAL VIEW EXPLODE(ARRAY(tcp.TCP_PXC_UID_LOW_AUTHD, tcp.TCP_PXC_UID_LOW_REQD,
# MAGIC                              tcp.TCP_PXC_UID_HIGH_AUTHD, tcp.TCP_PXC_UID_HIGH_REQD)) x AS pxc_uid
# MAGIC   WHERE tcm.TCM_DATE_ADMITTED >= ADD_MONTHS(CURRENT_DATE(), -12)
# MAGIC )
# MAGIC SELECT px.code, px.PXC_TYPE, px.PXC_DESC_DISPLAY, COUNT(DISTINCT tcp.TAU_UID) AS auths
# MAGIC FROM tcp JOIN px ON px.PXC_UID = tcp.pxc_uid
# MAGIC GROUP BY 1, 2, 3
# MAGIC ORDER BY auths DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 1c. "NICU" in the reason-for-referral text (counts only; free text can contain PHI)
# MAGIC SELECT COUNT(DISTINCT TAU_UID) AS auths_mentioning_nicu
# MAGIC FROM edp_silver.cr_tau_treatment_authorization
# MAGIC WHERE UPPER(COALESCE(TAU_REASON_FOR_REFERRAL, '')) LIKE '%NICU%'
# MAGIC   AND CAST(TAU_CREATE_DATE AS DATE) >= ADD_MONTHS(CURRENT_DATE(), -12);

# COMMAND ----------

# 1d. Infant inpatient auths (member under 28 days old at admission), if the member table has a birth date.
#     This is the most direct way to see what a NICU stay looks like in CareRadius: which profile it uses,
#     which codes it carries and which diagnoses.
mem_cols = spark.table("edp_silver.cr_mem_member").columns
dob_col = next((c for c in mem_cols if any(k in c.upper() for k in ["DOB", "BIRTH"])), None)
print(f"birth date column on cr_mem_member: {dob_col}")
spark.conf.set("hhi.dob_col", dob_col or "")

if dob_col:
    display(spark.sql(f"""
        WITH tau AS (
          SELECT TAU_UID, TAU_MEM_UID, TAU_AUP_UID
          FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY TAU_UID ORDER BY PROCESS_DATE_TIME DESC) AS rn
                FROM edp_silver.cr_tau_treatment_authorization)
          WHERE rn = 1 AND TAU_POS_SUMMARY = 'Inpatient Hospital'
        ),
        adm AS (
          SELECT TCM_TAU_UID AS TAU_UID, CAST(MIN(TCM_DATE_ADMITTED) AS DATE) AS admit
          FROM edp_silver.cr_tcm_tau_component
          WHERE TCM_DATE_ADMITTED >= ADD_MONTHS(CURRENT_DATE(), -12) AND TCM_DATE_ADMITTED < '2099-01-01'
          GROUP BY 1
        ),
        mem AS (
          SELECT MEM_UID, MAX(CAST({dob_col} AS DATE)) AS dob FROM edp_silver.cr_mem_member GROUP BY 1
        ),
        dx AS (
          SELECT d.TDA_TAU_UID AS TAU_UID, MIN_BY(c.DXC_CODE, d.TDA_SEQUENCE) AS primary_dx
          FROM edp_silver.cr_tda_tau_diagnosis d JOIN edp_silver.cr_dxc_diagnosis_code c ON c.DXC_UID = d.TDA_DXC_UID
          GROUP BY 1
        )
        SELECT aup.AUP_CODE, LEFT(REPLACE(dx.primary_dx, '.', ''), 3) AS primary_dx_3,
               COUNT(DISTINCT t.TAU_UID) AS infant_auths
        FROM tau t
        JOIN adm a ON a.TAU_UID = t.TAU_UID
        JOIN mem m ON m.MEM_UID = t.TAU_MEM_UID
        LEFT JOIN edp_silver.cr_aup_authorization_profile aup ON aup.AUP_UID = t.TAU_AUP_UID
        LEFT JOIN dx ON dx.TAU_UID = t.TAU_UID
        WHERE DATEDIFF(a.admit, m.dob) BETWEEN 0 AND 28
        GROUP BY 1, 2
        ORDER BY infant_auths DESC
    """))
else:
    print("No birth date column found - skip the age checks (1d, 3b).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Signals table
# MAGIC Defaults below are the standard NICU markers. Profile and referral-text signals start **off**: switch them on
# MAGIC (or add a profile row) once discovery shows what CareRadius uses. Codes are matched exactly after trimming and
# MAGIC upper-casing; 3-digit revenue codes (`174`) also match their 4-digit form (`0174`).

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE hhi_ds.inhome_nicu_signals AS
# MAGIC SELECT signal_type, signal_value, label, CAST(active AS BOOLEAN) AS active,
# MAGIC        DATE('2026-12-04') AS added_date, notes
# MAGIC FROM VALUES
# MAGIC   -- CPT: neonatal critical / intensive care (NICU-level physician services)
# MAGIC   ('procedure',     '99468', 'NICU admission', true,  'Neonatal critical care, initial day'),
# MAGIC   ('procedure',     '99469', 'NICU admission', true,  'Neonatal critical care, subsequent day'),
# MAGIC   ('procedure',     '99477', 'NICU admission', true,  'Initial intensive care, neonate 28 days or younger'),
# MAGIC   ('procedure',     '99478', 'NICU admission', true,  'Subsequent intensive care, very low birth weight'),
# MAGIC   ('procedure',     '99479', 'NICU admission', true,  'Subsequent intensive care, low birth weight'),
# MAGIC   ('procedure',     '99480', 'NICU admission', true,  'Subsequent intensive care, 2501-5000 g'),
# MAGIC   -- Profile: CareRadius NICU auth profile (12/04 discovery: 7,168 auths in 12 months)
# MAGIC   ('profile',       'IP_NICU', 'NICU admission', true, 'CareRadius NICU auth profile'),
# MAGIC   -- Revenue codes: off - CareRadius does not store them (0 hits in the 12/04 discovery)
# MAGIC   ('revenue',       '0172',  'NICU admission', false, 'Nursery level II - not stored in CareRadius'),
# MAGIC   ('revenue',       '0173',  'NICU admission', false, 'Nursery level III - not stored in CareRadius'),
# MAGIC   ('revenue',       '0174',  'NICU admission', false, 'Nursery level IV - not stored in CareRadius'),
# MAGIC   -- Free text: off - adds nothing over the profile and CPT codes
# MAGIC   ('referral_text', 'NICU',  'NICU admission', false, 'reason-for-referral text mentions NICU')
# MAGIC AS t(signal_type, signal_value, label, active, notes);
# MAGIC
# MAGIC SELECT * FROM hhi_ds.inhome_nicu_signals ORDER BY signal_type, signal_value;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Preview: what the active signals catch (read-only)
# MAGIC Same matching as the Medical notebook, over the last 120 days.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW nicu_preview AS
# MAGIC WITH sig AS (
# MAGIC   SELECT signal_type, UPPER(TRIM(signal_value)) AS v, label, notes FROM hhi_ds.inhome_nicu_signals WHERE active
# MAGIC ),
# MAGIC tau AS (
# MAGIC   SELECT TAU_UID, TAU_MEM_UID, TAU_AUP_UID, TAU_REASON_FOR_REFERRAL
# MAGIC   FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY TAU_UID ORDER BY PROCESS_DATE_TIME DESC) AS rn
# MAGIC         FROM edp_silver.cr_tau_treatment_authorization
# MAGIC         WHERE CAST(TAU_CREATE_DATE AS DATE) >= DATE_SUB(CURRENT_DATE(), 120))
# MAGIC   WHERE rn = 1 AND TAU_POS_SUMMARY = 'Inpatient Hospital'
# MAGIC ),
# MAGIC tcp AS (
# MAGIC   SELECT tcm.TCM_TAU_UID AS TAU_UID, x.pxc_uid
# MAGIC   FROM edp_silver.cr_tcm_tau_component tcm
# MAGIC   JOIN edp_silver.cr_tcp_tcm_procedure tcp ON tcp.TCP_TCM_UID = tcm.TCM_UID
# MAGIC   LATERAL VIEW EXPLODE(ARRAY(tcp.TCP_PXC_UID_LOW_AUTHD, tcp.TCP_PXC_UID_LOW_REQD,
# MAGIC                              tcp.TCP_PXC_UID_HIGH_AUTHD, tcp.TCP_PXC_UID_HIGH_REQD)) x AS pxc_uid
# MAGIC   WHERE tcm.TCM_TAU_UID IN (SELECT TAU_UID FROM tau)
# MAGIC ),
# MAGIC proc AS (
# MAGIC   SELECT DISTINCT tcp.TAU_UID, UPPER(TRIM(px.PXC_CODE)) AS code
# MAGIC   FROM tcp JOIN edp_silver.cr_pxc_procedure_code px ON px.PXC_UID = tcp.pxc_uid
# MAGIC ),
# MAGIC hits AS (
# MAGIC   SELECT p.TAU_UID, s.signal_type, s.v, s.notes FROM proc p
# MAGIC   JOIN sig s ON s.signal_type IN ('procedure', 'revenue')
# MAGIC             AND (p.code = s.v OR (p.code RLIKE '^[0-9]{3}$' AND LPAD(p.code, 4, '0') = s.v))
# MAGIC   UNION ALL
# MAGIC   SELECT t.TAU_UID, s.signal_type, s.v, s.notes FROM tau t
# MAGIC   JOIN edp_silver.cr_aup_authorization_profile aup ON aup.AUP_UID = t.TAU_AUP_UID
# MAGIC   JOIN sig s ON s.signal_type = 'profile' AND UPPER(TRIM(aup.AUP_CODE)) = s.v
# MAGIC   UNION ALL
# MAGIC   SELECT t.TAU_UID, s.signal_type, s.v, s.notes FROM tau t
# MAGIC   JOIN sig s ON s.signal_type = 'referral_text' AND UPPER(COALESCE(t.TAU_REASON_FOR_REFERRAL, '')) LIKE CONCAT('%', s.v, '%')
# MAGIC )
# MAGIC SELECT h.*, t.TAU_MEM_UID
# MAGIC FROM hits h JOIN tau t ON t.TAU_UID = h.TAU_UID;
# MAGIC
# MAGIC -- 3a. Hits by signal
# MAGIC SELECT signal_type, v AS signal_value, notes, COUNT(DISTINCT TAU_UID) AS auths, COUNT(DISTINCT TAU_MEM_UID) AS members
# MAGIC FROM nicu_preview GROUP BY 1, 2, 3 ORDER BY auths DESC;

# COMMAND ----------

# 3b. Whose record is the NICU auth on? Age of the member at admission (needs the birth date column from 1d).
#     If many hits are adults, CareRadius is opening NICU stays on the mother's record - stop and check with Lisa.
if spark.conf.get("hhi.dob_col"):
    dob = spark.conf.get("hhi.dob_col")
    display(spark.sql(f"""
        WITH mem AS (SELECT MEM_UID, MAX(CAST({dob} AS DATE)) AS dob FROM edp_silver.cr_mem_member GROUP BY 1),
        adm AS (SELECT TCM_TAU_UID AS TAU_UID, CAST(MIN(TCM_DATE_ADMITTED) AS DATE) AS admit
                FROM edp_silver.cr_tcm_tau_component GROUP BY 1)
        SELECT CASE WHEN m.dob IS NULL THEN 'unknown'
                    WHEN DATEDIFF(a.admit, m.dob) <= 28  THEN '0-28 days'
                    WHEN DATEDIFF(a.admit, m.dob) <= 365 THEN '29 days - 1 year'
                    WHEN DATEDIFF(a.admit, m.dob) < 365 * 18 THEN '1-17 years'
                    ELSE '18+ (likely the mother)' END AS age_at_admit,
               COUNT(DISTINCT p.TAU_UID) AS auths
        FROM (SELECT DISTINCT TAU_UID, TAU_MEM_UID FROM nicu_preview) p
        LEFT JOIN mem m ON m.MEM_UID = p.TAU_MEM_UID
        LEFT JOIN adm a ON a.TAU_UID = p.TAU_UID
        GROUP BY 1 ORDER BY 1
    """))
else:
    print("No birth date column - check a few hits by hand in CareRadius instead.")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 3c. What happens to these auths today (before the change): in Medical scope? tiered? sent?
# MAGIC WITH p AS (SELECT DISTINCT TAU_UID FROM nicu_preview),
# MAGIC sent AS (SELECT DISTINCT CAST(TAU_UID AS STRING) AS TAU_UID FROM hhi_ds.med_inhome_selection_ledger_auths)
# MAGIC SELECT
# MAGIC   COUNT(*)                                                                 AS nicu_auths_120d,
# MAGIC   SUM(CASE WHEN s.TAU_UID IS NOT NULL THEN 1 ELSE 0 END)                   AS in_medical_scope_today,
# MAGIC   SUM(CASE WHEN l.TAU_UID IS NOT NULL THEN 1 ELSE 0 END)                   AS on_medical_ledger,
# MAGIC   SUM(CASE WHEN s.TAU_UID IS NULL THEN 1 ELSE 0 END)                       AS outside_scope_no_cc_dx
# MAGIC FROM p
# MAGIC LEFT JOIN (SELECT DISTINCT TAU_UID FROM hhi_ds.med_auth_scope) s ON s.TAU_UID = p.TAU_UID
# MAGIC LEFT JOIN sent l ON l.TAU_UID = CAST(p.TAU_UID AS STRING);

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT DATE_TRUNC('MONTH', a.admit) AS admit_month,
# MAGIC        COUNT(DISTINCT p.TAU_UID)     AS nicu_auths,
# MAGIC        COUNT(DISTINCT p.TAU_MEM_UID) AS infants
# MAGIC FROM nicu_preview p
# MAGIC JOIN (SELECT TCM_TAU_UID,
# MAGIC              CAST(MIN(CASE WHEN TCM_DATE_ADMITTED < '2099-01-01' THEN TCM_DATE_ADMITTED END) AS DATE) AS admit
# MAGIC       FROM edp_silver.cr_tcm_tau_component GROUP BY TCM_TAU_UID) a
# MAGIC   ON a.TCM_TAU_UID = p.TAU_UID
# MAGIC LEFT JOIN (SELECT MEM_UID, MAX(CAST(${hhi.dob_col} AS DATE)) AS dob
# MAGIC            FROM edp_silver.cr_mem_member GROUP BY MEM_UID) d
# MAGIC   ON d.MEM_UID = p.TAU_MEM_UID
# MAGIC WHERE d.dob IS NULL OR DATEDIFF(a.admit, d.dob) < 365
# MAGIC GROUP BY 1
# MAGIC ORDER BY 1;