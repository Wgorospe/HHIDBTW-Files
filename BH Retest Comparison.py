# Databricks notebook source
# MAGIC %md
# MAGIC # BH Hospitalization Model — Retest Comparison
# MAGIC
# MAGIC Compares the three stratified BH models (slide 26) across up to three versions of the data:
# MAGIC
# MAGIC | Variant | Tables | Diagnosis window | Hospitalization window |
# MAGIC |---|---|---|---|
# MAGIC | `current` | existing `hhi_ds.mental_health_*` tables (built Jan 29, 2026) — reproduces the December refresh | 2021–2023 | 2024–2025 |
# MAGIC | `a` | `hhi_ds.rt_a_*` from **BH Retest A** — same windows, rebuilt with complete claims | 2021–2023 | 2024–2025 |
# MAGIC | `b` | `hhi_ds.rt_b_*` from **BH Retest B** — more recent data, 12-month outcome | 2022–2024 | 2025 |
# MAGIC
# MAGIC Model logic is identical to the `Stratified Model … - Mental Health Hospitalizations` notebooks (same codes, preprocessing,
# MAGIC `randomSplit([0.7, 0.15, 0.15], seed=42)`, default GBTClassifier, test-split metrics at the 0.5 threshold), so results compare
# MAGIC directly with the deck.
# MAGIC
# MAGIC **Read-only.** Writes no tables. Results go to `/dbfs/FileStore/hhi_bh_retest/<run date>/` as a CSV and a PNG.
# MAGIC
# MAGIC **Order:** run `BH Retest A` and/or `BH Retest B` first (Run all), then this notebook. Variants whose tables don't exist yet are skipped.

# COMMAND ----------

dbutils.widgets.text("variants", "current,a,b", "Variants to compare (current, a, b)")
dbutils.widgets.dropdown("include_all_bh", "no", ["no", "yes"], "Also fit the all-BH reference model")

# COMMAND ----------

import datetime, os
import pandas as pd
import matplotlib.pyplot as plt
from functools import reduce
from pyspark import StorageLevel
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator

try:
    import mlflow
    mlflow.autolog(disable=True)   # keep this comparison from logging MLflow runs
except Exception:
    pass

RUN_DATE = datetime.date.today()
OUT_DIR = f"/dbfs/FileStore/hhi_bh_retest/{RUN_DATE.isoformat()}"
os.makedirs(OUT_DIR, exist_ok=True)
print(f"Outputs -> {OUT_DIR}")

VARIANTS = {
    "current": dict(label="Current (Jan 2026 build)", prefix="", obs=("2021-01-01", "2023-12-31"), outcome="2024–2025"),
    "a":       dict(label="A: same windows, rebuilt", prefix="rt_a_", obs=("2021-01-01", "2023-12-31"), outcome="2024–2025"),
    "b":       dict(label="B: recent data (2025 outcome)", prefix="rt_b_", obs=("2022-01-01", "2024-12-31"), outcome="2025"),
}
for v in VARIANTS.values():
    v["claims"] = f"hhi_ds.{v['prefix']}combined_dx_proc_labels_enrolled"
    v["features"] = f"hhi_ds.{v['prefix']}mental_health_pm_all_features_with_rx"

BH_GROUPS = {
    "Eating Disorders":    (["F50"], ["6702"]),
    "Schizophrenia":       (["F20", "F21", "F22", "F23", "F24", "F25", "F28", "F29"], ["659"]),
    "Suicide / Self-Harm": (["T1491", "X71", "X72", "X73", "X74", "X75", "X76", "X77", "X78", "X79", "X80", "X81", "X82", "X83"], ["662"]),
}
DECK = {  # values on last year's slide 26, for reference
    "Eating Disorders":    dict(N=17116, hosp=1751, auc=0.84, prauc=0.55, prec=0.87, rec=0.24),
    "Schizophrenia":       dict(N=13297, hosp=1772, auc=0.86, prauc=0.60, prec=0.84, rec=0.25),
    "Suicide / Self-Harm": dict(N=8637,  hosp=1112, auc=0.87, prauc=0.59, prec=0.85, rec=0.31),
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 — Which variants are ready?
# MAGIC Shows when each variant's tables were last written. Variants with missing tables are skipped below.

# COMMAND ----------

def last_written(table):
    try:
        return spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").select("timestamp").first()[0]
    except Exception:
        try:   # not a Delta table: fall back to whether it exists at all
            return "exists (no history)" if spark.catalog.tableExists(table) else None
        except Exception:
            return None

requested = [x.strip().lower() for x in dbutils.widgets.get("variants").split(",") if x.strip()]
ready, rows = [], []
for key in requested:
    v = VARIANTS[key]
    ts_c, ts_f = last_written(v["claims"]), last_written(v["features"])
    ok = ts_c is not None and ts_f is not None
    rows.append((key, v["label"], v["features"], str(ts_f)[:19] if ts_f else "missing", "ready" if ok else "SKIPPED: run its notebook first"))
    if ok:
        ready.append(key)
display(pd.DataFrame(rows, columns=["variant", "description", "feature table", "last written", "status"]))
print("Comparing:", ready)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 — How complete are recent claims?
# MAGIC Monthly inpatient episodes and ED visits for all beneficiaries. Months that fall well below the typical level are still
# MAGIC filling in (claims lag). This shows whether the 2025 outcome year was complete when a variant's tables were built.

# COMMAND ----------

ip = (spark.table("hhi_silver.inpatient_hospital_episodes")
      .filter(F.col("EPISODE_START_DATE") >= F.lit("2024-01-01"))
      .groupBy(F.date_trunc("month", "EPISODE_START_DATE").alias("month")).agg(F.countDistinct("EPISODE").alias("inpatient_episodes")))
ed = (spark.table("hhi_silver.emergency_department_visits")
      .filter(F.col("ED_visit_date") >= F.lit("2024-01-01"))
      .groupBy(F.date_trunc("month", "ED_visit_date").alias("month"))
      .agg(F.countDistinct("DEERS_PATIENT_IDENTIFIER", "ED_visit_date").alias("ed_visits")))
vol = ip.join(ed, "month", "outer").orderBy("month").toPandas()
vol["month"] = pd.to_datetime(vol["month"]).dt.to_period("M").dt.to_timestamp()
for c in ["inpatient_episodes", "ed_visits"]:
    typical = vol[c].rolling(12, min_periods=6).median().shift(3)   # typical level from older, settled months
    vol[f"{c}_pct_of_typical"] = (vol[c] / typical).round(2)
display(vol)

BLUE, ORANGE, INK2, GRID = "#257de0", "#f47230", "#666666", "#e6e6e6"
fig, ax = plt.subplots(figsize=(10, 4))
ax.plot(vol["month"], vol["inpatient_episodes"] / vol["inpatient_episodes"].max(), color=BLUE, lw=2, label="Inpatient episodes")
ax.plot(vol["month"], vol["ed_visits"] / vol["ed_visits"].max(), color=ORANGE, lw=2, label="ED visits")
for d, lab in [("2025-01-01", "2025 outcome year starts"), ("2026-01-29", "Current BH tables built")]:
    ax.axvline(pd.Timestamp(d), color=INK2, lw=0.8, ls=":")
    ax.text(pd.Timestamp(d), 1.02, lab, fontsize=8, color=INK2, ha="center")
ax.set_ylim(0, 1.1); ax.set_ylabel("Share of peak month")
ax.set_title("Monthly claim volume (drop-off at the right = claims still arriving)", loc="left", fontsize=12, fontweight="bold")
ax.spines[["top", "right"]].set_visible(False); ax.grid(axis="y", color=GRID); ax.legend(frameon=False, loc="lower left")
fig.savefig(f"{OUT_DIR}/claims_completeness.png", dpi=200, bbox_inches="tight", facecolor="white")
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 — Fit the stratified models on each variant

# COMMAND ----------

def bh_base(claims_table, obs, icd_prefixes, ccs_codes):
    c = spark.table(claims_table).filter((F.col("dx_proc_date") >= F.lit(obs[0])) & (F.col("dx_proc_date") <= F.lit(obs[1])))
    icd = c.filter(F.col("Code_Source").like("ICD%")).filter(
        reduce(lambda a, b: a | b, [F.col("dx_proc_code").startswith(p) for p in icd_prefixes]))
    ccs = c.filter(F.col("Code_Source").like("CCS%")).filter(F.col("dx_proc_code").isin(ccs_codes))
    return icd.select("DEERS_PATIENT_IDENTIFIER").union(ccs.select("DEERS_PATIENT_IDENTIFIER")).distinct()

def bh_model_metrics(df):
    numeric_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, NumericType)]
    df = df.fillna(0, subset=numeric_cols)
    df = df.drop(*[c for c in ["SEX_MALE", "AGE_PEDIATRICS", "vuln_low"] if c in df.columns])
    df = df.dropDuplicates(["DEERS_PATIENT_IDENTIFIER"]).fillna(0)
    feats = [c for c in df.columns if c not in ["DEERS_PATIENT_IDENTIFIER", "ip_hosp", "ed_hosp", "any_hosp"]]
    data = (VectorAssembler(inputCols=feats, outputCol="all_features").transform(df)
            .select("all_features", "any_hosp", "DEERS_PATIENT_IDENTIFIER").persist(StorageLevel.MEMORY_AND_DISK))
    n = data.count(); hosp = data.filter("any_hosp = 1").count()
    train, validate, test = data.randomSplit([0.7, 0.15, 0.15], seed=42)
    model = GBTClassifier(labelCol="any_hosp", featuresCol="all_features").fit(train)
    t = model.transform(test).persist(StorageLevel.MEMORY_AND_DISK)
    ev = lambda m: BinaryClassificationEvaluator(labelCol="any_hosp", rawPredictionCol="rawPrediction", metricName=m).evaluate(t)
    auc, prauc = ev("areaUnderROC"), ev("areaUnderPR")
    cm = {(int(r.any_hosp), int(r.prediction)): r["count"] for r in t.groupBy("any_hosp", "prediction").count().collect()}
    tp, tn, fp, fn = cm.get((1, 1), 0), cm.get((0, 0), 0), cm.get((0, 1), 0), cm.get((1, 0), 0)
    t.unpersist(); data.unpersist()
    return dict(N=n, hosp=hosp, rate=hosp / max(n, 1), auc=auc, prauc=prauc,
                prec=tp / (tp + fp) if tp + fp else 0.0, rec=tp / (tp + fn) if tp + fn else 0.0,
                test_n=tp + tn + fp + fn, flagged_in_test=tp + fp)

results = []
for key in ready:
    v = VARIANTS[key]
    feats_df = spark.table(v["features"])
    groups = dict(BH_GROUPS)
    if dbutils.widgets.get("include_all_bh") == "yes":
        groups["All BH (reference)"] = None
    for name, codes in groups.items():
        print(f"[{key}] {name} ...")
        df = feats_df if codes is None else feats_df.join(bh_base(v["claims"], v["obs"], *codes), "DEERS_PATIENT_IDENTIFIER", "inner")
        m = bh_model_metrics(df)
        results.append({"variant": key, "variant_label": v["label"], "outcome_window": v["outcome"], "subpopulation": name, **m})
        print(f"    N={m['N']:,} hosp={m['hosp']:,} AUC={m['auc']:.3f} PR-AUC={m['prauc']:.3f} "
              f"precision={m['prec']:.2f} recall={m['rec']:.2f} (flagged {m['flagged_in_test']} of {m['test_n']} in test)")

res = pd.DataFrame(results)
res.to_csv(f"{OUT_DIR}/bh_retest_results.csv", index=False)
print(f"saved {OUT_DIR}/bh_retest_results.csv")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 — Side-by-side comparison
# MAGIC `rate` is the share hospitalized: the precision you'd get by guessing at random. Precision rests on `flagged_in_test`
# MAGIC people, so when that count is small (under ~100), treat precision as rough. AUC is the steadiest number to compare.

# COMMAND ----------

if len(res):
    cols = ["N", "hosp", "rate", "auc", "prauc", "prec", "rec", "flagged_in_test"]
    wide = res.pivot_table(index="subpopulation", columns="variant", values=cols, aggfunc="first")
    wide = wide.reindex(columns=[c for c in cols], level=0)
    display(wide.round(3).reset_index())
    print("Last year's slide values:")
    display(pd.DataFrame(DECK).T.reset_index().rename(columns={"index": "subpopulation"}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 — Slide-ready text for the variant you choose

# COMMAND ----------

CHOSEN = "b" if "b" in ready else (ready[-1] if ready else None)   # change to "a" or "current" if you prefer
if CHOSEN:
    v = VARIANTS[CHOSEN]
    print(f"Cohort: Benes with a behavioral health diagnosis {v['obs'][0][:4]}-{v['obs'][1][:4]}")
    print(f"Outcome: hospitalization (ED or IP) {v['outcome']}\n")
    for _, r in res[res.variant == CHOSEN].iterrows():
        print(f"{r.subpopulation}")
        print(f"  Total N: {r.N:,} | Hospitalized: {r.hosp:,} | Not Hospitalized: {r.N - r.hosp:,}")
        print(f"  AUC: {r.auc:.2f} | Precision: {r.prec:.2f} | Recall: {r.rec:.2f}\n")
    lo, hi = res[res.variant == CHOSEN].auc.min(), res[res.variant == CHOSEN].auc.max()
    print(f"Results line: Three stratified subpopulation models showed moderate performance (AUC {lo:.2f}–{hi:.2f}).")
