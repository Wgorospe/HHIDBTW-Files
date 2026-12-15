# Databricks notebook source
# MAGIC %md
# MAGIC # BH Hospitalization Model — Retest A
# MAGIC **Variant A: same windows as the deck (diagnoses 2021–2023, hospitalization 2024–2025), clean rebuild with complete claims**
# MAGIC
# MAGIC Generated copy of `Behavioral Health Hospitalizations Predictive Model` for the January 2027 deck retest. Differences from the original:
# MAGIC - Every table it creates is prefixed **`rt_a_`** (e.g. `hhi_ds.rt_a_mental_health_pm_all_features_with_rx`), so the existing BH tables are not touched.
# MAGIC - Observation window **2021-01-01 to 2023-12-31**; outcome window **2024-01-01 to 2025-12-31**; anchor date **2024-01-01**.
# MAGIC - The cell that listed table names as bare text (it stopped "Run all") is commented out, so this notebook runs top to bottom.
# MAGIC
# MAGIC **Run it with Run all.** Then run `BH Retest Comparison` for the results table.

# COMMAND ----------

print("Retest variant A: every table this notebook creates is prefixed rt_a_")

# COMMAND ----------

# MAGIC %md
# MAGIC #Behavioral Health Hospitalization Predictive Model

# COMMAND ----------

# MAGIC %md
# MAGIC ##Overview: This notebook creates the cohort for the behavioral health population and builds a baseline model to determine if prior health history can predict likelihood of hospitalization in the future. The base population is anyone with a mental health diagnosis (anxiety, depression, eating disorders, schizophrenia, PTSD, ADHD) during the observation window.

# COMMAND ----------

# MAGIC %md
# MAGIC ###Pull ICD and CCS codes for feature engineering 

# COMMAND ----------

# MAGIC %md
# MAGIC This approach uses a hierarchy method for labeling ICD codes, first searching the ICD codelist then the CCS codes list. It labels each claim with ICD label found in code_description (not the higher level ICD_Category). Finally, drop any rows that are null (these are likly encounter claims and will be captured lated in feature engineering).

# COMMAND ----------

# MAGIC %md
# MAGIC This update modifies feature engineering and uses the best performing model (noted below)

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS hive_metastore.hhi_ds.rt_a_combined_dx_proc_labels_all;
# MAGIC CREATE TABLE hive_metastore.hhi_ds.rt_a_combined_dx_proc_labels_all AS
# MAGIC SELECT
# MAGIC   a.*,
# MAGIC   COALESCE(b.code_description, c.CCS_CATEGORY_DESCRIPTION, d.code_description) AS Code_Label, --if it can't find an ICD code in the ICD codelist, check the CCS procedure then diagnosis list and use ICD category label
# MAGIC   CASE
# MAGIC     WHEN b.code_description IS NOT NULL THEN 'ICD'
# MAGIC     WHEN c.CCS_CATEGORY_DESCRIPTION IS NOT NULL THEN 'CCS'
# MAGIC     WHEN d.code_description IS NOT NULL THEN 'CCS'
# MAGIC     ELSE 'UNKNOWN'
# MAGIC   END AS Code_Source
# MAGIC FROM hhi_silver.combined_longitudinal_dx_proc a
# MAGIC LEFT JOIN hhi_ds.icd10cm_codelist b 
# MAGIC   ON a.dx_proc_code = b.code
# MAGIC LEFT JOIN hhi_ds.ccs_proc_codelist c 
# MAGIC   ON a.dx_proc_code = c.code
# MAGIC LEFT JOIN hhi_ds.ccs_dx_codelist d 
# MAGIC   ON a.dx_proc_code = d.code
# MAGIC WHERE COALESCE(b.code_description, c.CCS_CATEGORY_DESCRIPTION, d.code_description) IS NOT NULL;

# COMMAND ----------

# MAGIC %md
# MAGIC ####Keep only eligible benes

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS hive_metastore.hhi_ds.rt_a_combined_dx_proc_labels_enrolled;
# MAGIC CREATE TABLE hive_metastore.hhi_ds.rt_a_combined_dx_proc_labels_enrolled AS
# MAGIC SELECT a.*
# MAGIC FROM hhi_ds.rt_a_combined_dx_proc_labels_all a 
# MAGIC LEFT JOIN hhi_ds.enrolled_bene_population b 
# MAGIC   ON a.DEERS_PATIENT_IDENTIFIER = b.DEERS_PATIENT_IDENTIFIER

# COMMAND ----------

# MAGIC %md
# MAGIC Get base population - benes with mental health claim in observation window (2021-2023)

# COMMAND ----------

from pyspark.sql import functions as F

claims = spark.table("hhi_ds.rt_a_combined_dx_proc_labels_enrolled")

# COMMAND ----------

from functools import reduce

#PARAMETERS
OBS_START = "2021-01-01"
OBS_END = "2023-12-31"

#ICD and CCS code sets
icd_prefixes = [
  "F32", "F33", "F341", #Depression
  "F40", "F41", #Anxiety
  "F431", #PTSD
  "F50", #Eating disorders
  "F20", "F21", "F22", "F23", "F24", "F25", "F28", "F29", #Schizophrenia
  "F90" #ADHD
]

ccs_codes = ["651", "657", "659", "6702", "652"]

#Filter to observation window
claims = claims.filter(
  (F.col("dx_proc_date") >= F.lit(OBS_START)) &
  (F.col("dx_proc_date") <= F.lit(OBS_END))
)

#Separate ICD and CCS
icd = claims.filter(F.col("Code_Source").like("ICD%"))
ccs = claims.filter(F.col("Code_Source").like("CCS%"))

#ICD: prefix match
icd_mh = icd.filter(
  reduce(lambda a, b: a | b, [F.col("dx_proc_code").startswith(p) for p in icd_prefixes])
).select("DEERS_PATIENT_IDENTIFIER").distinct()

#CCS: direct match
ccs_mh = ccs.filter(F.col("dx_proc_code").isin(ccs_codes)).select("DEERS_PATIENT_IDENTIFIER").distinct()

#Combine
mh_benes = icd_mh.union(ccs_mh).distinct()

#Save table
mh_benes.write.mode("overwrite").saveAsTable("hhi_ds.rt_a_mental_health_new_base")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT (*) AS row_count
# MAGIC FROM hhi_ds.rt_a_mental_health_new_base

# COMMAND ----------

# MAGIC %md
# MAGIC ###Step 2: Pull full medical hisotry for benes during the observation window
# MAGIC Observation window = 2021 - 2023

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS hive_metastore.hhi_ds.rt_a_mental_health_pm_history_new;
# MAGIC CREATE TABLE hive_metastore.hhi_ds.rt_a_mental_health_pm_history_new AS
# MAGIC SELECT a.*
# MAGIC FROM hhi_silver.combined_longitudinal_dx_proc a 
# MAGIC INNER JOIN hhi_ds.rt_a_mental_health_new_base b 
# MAGIC ON a.DEERS_PATIENT_IDENTIFIER = b.DEERS_PATIENT_IDENTIFIER
# MAGIC WHERE a.dx_proc_date BETWEEN DATE('2021-01-01') AND DATE('2023-12-31')

# COMMAND ----------

# MAGIC %md
# MAGIC ###Step 3: Define outcome - any hospitalization (IP or ED) in the prediction window

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS hive_metastore.hhi_ds.rt_a_mental_health_pm_outcome_new;
# MAGIC CREATE TABLE hive_metastore.hhi_ds.rt_a_mental_health_pm_outcome_new AS
# MAGIC WITH ip_hits AS (
# MAGIC   SELECT DEERS_PATIENT_IDENTIFIER, COUNT(DISTINCT IP_stay_id) AS ip_hits
# MAGIC   FROM hhi_silver.inpatient_hospital_episodes
# MAGIC   WHERE EPISODE_START_DATE BETWEEN DATE('2024-01-01') AND DATE('2025-12-31')
# MAGIC GROUP BY DEERS_PATIENT_IDENTIFIER
# MAGIC ),
# MAGIC ed_hits AS (
# MAGIC   SELECT DEERS_PATIENT_IDENTIFIER, COUNT(DISTINCT Clm_Enc_Id) AS ed_hits
# MAGIC   FROM hhi_silver.emergency_department_visits
# MAGIC   WHERE ED_visit_date BETWEEN DATE('2024-01-01') AND DATE('2025-12-31')
# MAGIC GROUP BY DEERS_PATIENT_IDENTIFIER
# MAGIC )
# MAGIC SELECT a.DEERS_PATIENT_IDENTIFIER,
# MAGIC CASE WHEN coalesce(b.ip_hits,0) > 0 THEN 1 ELSE 0 END AS ip_hosp,
# MAGIC CASE WHEN coalesce(c.ed_hits,0) > 0 THEN 1 ELSE 0 END AS ed_hosp,
# MAGIC CASE WHEN  coalesce(b.ip_hits,0) > 0 OR coalesce(c.ed_hits,0) > 0 THEN 1 ELSE 0 END AS any_hosp
# MAGIC FROM hhi_ds.rt_a_mental_health_new_base a 
# MAGIC LEFT JOIN ip_hits b ON a.DEERS_PATIENT_IDENTIFIER = b.deers_patient_identifier
# MAGIC LEFT JOIN ed_hits c ON b.deers_patient_identifier = c.deers_patient_identifier;
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM hhi_ds.rt_a_mental_health_pm_outcome_new WHERE ip_hosp = 1

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(DISTINCT DEERS_PATIENT_IDENTIFIER) as n_hosp
# MAGIC FROM hhi_ds.rt_a_mental_health_pm_outcome_new
# MAGIC WHERE any_hosp = 1

# COMMAND ----------

# MAGIC %md
# MAGIC ###Step 4: Create features for observation window

# COMMAND ----------

# MAGIC %md
# MAGIC This version adds drug based features

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create a feature label for each Dx/Proc code
# MAGIC DROP TABLE IF EXISTS hive_metastore.hhi_ds.rt_a_mental_health_features_labels_new;
# MAGIC CREATE TABLE hive_metastore.hhi_ds.rt_a_mental_health_features_labels_new AS
# MAGIC SELECT DISTINCT
# MAGIC    a.*
# MAGIC   ,b.ICD_category
# MAGIC   ,c.CCS_category_num
# MAGIC   ,c.CCS_category_name
# MAGIC   ,d.CCS_Proc_category_num
# MAGIC   ,d.CCS_Proc_category_name
# MAGIC FROM hive_metastore.hhi_ds.rt_a_mental_health_pm_history_new  a
# MAGIC LEFT JOIN hive_metastore.hhi_ds.icd10cm_codelist b
# MAGIC   ON TRIM(a.dx_proc_code) = b.code
# MAGIC LEFT JOIN hive_metastore.hhi_ds.ccs_dx_codelist c
# MAGIC   ON TRIM(a.dx_proc_code) = c.code
# MAGIC LEFT JOIN hive_metastore.hhi_ds.ccs_proc_codelist d
# MAGIC   ON TRIM(a.dx_proc_code) = d.code
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM hhi_ds.rt_a_mental_health_features_labels_new
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %md
# MAGIC #####ICD

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create table on ICD Category level to create features, add anchor date of start of 2024
# MAGIC DROP TABLE IF EXISTS hive_metastore.hhi_ds.rt_a_mental_health_pm_ICD_new;
# MAGIC CREATE TABLE hive_metastore.hhi_ds.rt_a_mental_health_pm_ICD_new AS
# MAGIC SELECT DISTINCT
# MAGIC    DEERS_PATIENT_IDENTIFIER
# MAGIC   ,dx_proc_date AS feature_date
# MAGIC   ,ICD_category AS feature_category
# MAGIC   ,'2024-01-01' AS bene_anchor_date
# MAGIC FROM hive_metastore.hhi_ds.rt_a_mental_health_features_labels_new
# MAGIC ;

# COMMAND ----------

#ICD Category indicator columns creation

#spark code
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import time


spark= SparkSession.builder.appName("Indicator Creation").getOrCreate()

df = spark.read.table("hive_metastore.hhi_ds.rt_a_mental_health_pm_ICD_new") #Note - change input table

#Step 2: Convert date columns to datetime format to perform date comparisons and calculations.
df= df.withColumn("feature_date", F.to_date("feature_date"))
df= df.withColumn("bene_anchor_date", F.to_date("bene_anchor_date"))


### Step3: define the list of unique values (from the dictionaries) for conditions
model = 'rt_a_Mental_Health'
feature_var = 'ICD'
feature_list = ['suppurative_and_necrotic_conditions_of_the_lower_respiratory_tract','supplementary_factors_related_causes_morbidity','medical_devices_adverse_incidents_diagnostic_therapeutic_use','mental_and_behavioral_disorders_due_to_psychoactive_substance_use','other_diseases_of_the_pleura','other_viral_diseases','visual_disturbances_and_blindness','malignant_neoplasms_of_thyroid_and_other_endocrine_glands','disorders_of_other_endocrine_glands','malignant_neoplasms_of_lip_oral_cavity_and_pharynx','disorders_of_sclera_cornea_iris_and_ciliary_body','chromosomal_abnormalities_not_elsewhere_classified','dermatitis_and_eczema','other_osteopathies','disorders_of_ocular_muscles_binocular_movement_accommodation_and_refraction','systemic_connective_tissue_disorders','exposure_to_animate_mechanical_forces','legal_intervention_operations_war_terrorism','edema_proteinuria_and_hypertensive_disorders_in_pregnancy_childbirth_and_the_puerperium','abnormal_findings_on_diagnostic_imaging_and_in_function_studies_without_diagnosis','acute_upper_respiratory_infections','other_disorders_of_the_musculoskeletal_system_and_connective_tissue','symptoms_and_signs_involving_the_nervous_and_musculoskeletal_systems','diseases_of_myoneural_junction_and_muscle','other_land_transport_accidents','urticaria_and_erythema','complications_of_surgical_and_medical_care_not_elsewhere_classified','demyelinating_diseases_of_the_central_nervous_system','intellectual_disabilities','neoplasms_of_unspecified_behavior','other_problems_with_newborn','infections_of_the_skin_and_subcutaneous_tissue','other_and_unspecified_effects_of_external_causes','abnormal_findings_on_examination_of_blood_without_diagnosis','intraoperative_and_postprocedural_complications_and_disorders_of_ear_and_mastoid_process','other_nutritional_deficiencies','arthropod_borne_viral_fevers_and_viral_hemorrhagic_fevers','null','other_forms_of_heart_disease','intestinal_infectious_diseases','cleft_lip_and_cleft_palate','hemorrhagic_and_hematological_disorders_of_newborn','malignant_neoplasms_of_female_genital_organs','occupant_of_pickup_truck_or_van_injured','symptoms_and_signs_involving_the_circulatory_and_respiratory_systems','aplastic_and_other_anemias_and_other_bone_marrow_failure_syndromes','accidental_exposure_to_other_specified_factors','motorcycle_rider_injured','congenital_malformations_of_eye_ear_face_and_neck','diseases_of_esophagus_stomach_and_duodenum','diabetes_mellitus','inflammatory_polyarthropathies','disorders_of_adult_personality_and_behavior','acute_kidney_failure_and_chronic_kidney_disease','coagulation_defects_purpura_and_other_hemorrhagic_conditions','symptoms_and_signs_involving_cognition_perception_emotional_state_and_behavior','pulmonary_heart_disease_and_diseases_of_pulmonary_circulation','injuries_to_the_abdomen_lower_back_lumbar_spine_pelvis_and_external_genitals','malignant_neoplasms_of_eye_brain_and_other_parts_of_central_nervous_system','disorders_of_skin_appendages','other_joint_disorders','mood_affective_disorders','diseases_of_appendix','other_obstetric_conditions_not_elsewhere_classified','malignant_neoplasms_of_bone_and_articular_cartilage','other_diseases_of_intestines','inflammatory_diseases_of_the_central_nervous_system','hemolytic_anemias','event_of_undetermined_intent','digestive_system_disorders_of_newborn','intraoperative_and_postprocedural_complications_and_disorders_of_eye_and_adnexa','diseases_of_liver','disorders_of_vitreous_body_and_globe','intentional_self_harm','malignant_neoplasms_of_respiratory_and_intrathoracic_organs','burns_and_corrosions_of_external_body_surface_specified_by_site','rickettsioses','post_COVID_19_condition','congenital_malformations_of_the_nervous_system','disorders_of_optic_nerve_and_visual_pathways','complications_of_labor_and_delivery','birth_trauma','symptoms_and_signs_involving_the_genitourinary_system','viral_hepatitis','intraoperative_and_postprocedural_complications_and_disorders_of_musculoskeletal_system_not_elsewhere_classified','intraoperative_and_postprocedural_complications_and_disorders_of_respiratory_system_not_elsewhere_classified','malignant_neoplasms_of_urinary_tract','human_immunodeficiency_virus_HIV_disease','injuries_to_the_hip_and_thigh','ischemic_heart_diseases','papulosquamous_disorders','burns_and_corrosions_confined_to_eye_and_internal_organs','mycoses','other_respiratory_diseases_principally_affecting_the_interstitium','other_soft_tissue_disorders','other_disorders_originating_in_the_perinatal_period','congenital_malformations_of_genital_organs','no_category','malignant_neoplasms_of_male_genital_organs','other_congenital_malformations_of_the_digestive_system','infections_specific_to_the_perinatal_period','other_bacterial_diseases','infectious_arthropathies','injuries_to_the_elbow_and_forearm','congenital_malformations_of_the_urinary_system','overweight_obesity_and_other_hyperalimentation','mental_disorders_due_to_known_physiological_conditions','diseases_of_external_ear','helminthiases','other_disorders_of_ear','glaucoma','inflammatory_diseases_of_female_pelvic_organs','other_diseases_caused_by_chlamydiae','pedal_cycle_rider_injured','transitory_endocrine_and_metabolic_disorders_specific_to_newborn','osteoarthritis','disorders_of_choroid_and_retina','benign_neoplasms_except_benign_neuroendocrine_tumors','dentofacial_anomalies_and_other_disorders_of_jaw','other_diseases_of_the_digestive_system','injuries_to_the_ankle_and_foot','disorders_of_conjunctiva','certain_zoonotic_bacterial_diseases','autoinflammatory_syndromes','occupant_of_three_wheeled_vehicle_injured','misadventures_to_patients_surgical_medical_care','chondropathies','other_disorders_of_kidney_and_ureter','extrapyramidal_and_movement_disorders','renal_tubulo_interstitial_diseases','pregnancy_with_abortive_outcome','exposure_to_inanimate_mechanical_forces','exposure_to_forces_of_nature','biomechanical_lesions_not_elsewhere_classified','deforming_dorsopathies','injuries_to_the_head','chronic_rheumatic_heart_diseases','congenital_malformations_of_the_respiratory_system','infections_with_a_predominantly_sexual_mode_of_transmission','malignant_neuroendocrine_tumors','abnormal_findings_on_examination_of_urine_without_diagnosis','injuries_to_the_knee_and_lower_leg','nerve_nerve_root_and_plexus_disorders','abnormal_tumor_markers','benign_neuroendocrine_tumors','disorders_of_muscles','spondylopathies','symptoms_and_signs_involving_speech_and_voice','pedestrian_injured','encounter_for_delivery','disorders_of_newborn_related_to_length_of_gestation_and_fetal_growth','maternal_care_related_to_the_fetus_and_amniotic_cavity_and_possible_delivery_problems','disorders_of_eyelid_lacrimal_system_and_orbit','urolithiasis','diseases_of_oral_cavity_and_salivary_glands','malignant_neoplasms_of_breast','other_human_herpesviruses','injuries_involving_multiple_body_regions','viral_and_prion_infections_of_the_central_nervous_system','symptoms_and_signs_involving_the_skin_and_subcutaneous_tissue','injuries_to_the_neck','other_spirochetal_diseases','nutritional_anemias','other_acute_lower_respiratory_infections','diseases_of_male_genital_organs','diseases_of_peritoneum_and_retroperitoneum','noninfective_enteritis_and_colitis','influenza_and_pneumonia','protozoal_diseases','abnormal_findings_on_neonatal_screening','exposure_to_electric_current_radiation_extreme_ambient_temperature_pressure','disorders_of_gallbladder_biliary_tract_and_pancreas','other_congenital_malformations','viral_infections_characterized_by_skin_and_mucous_membrane_lesions','bullous_disorders','bacterial_and_viral_infectious_agents','sequelae_of_infectious_and_parasitic_diseases','episodic_and_paroxysmal_disorders','disorders_of_thyroid_gland','diseases_of_veins_lymphatic_vessels_and_lymph_nodes_not_elsewhere_classified','schizophrenia_schizotypal_delusional_and_other_non_mood_psychotic_disorders','certain_early_complications_of_trauma','ill_defined_and_unknown_cause_of_mortality','hypertensive_diseases','other_disorders_of_eye_and_adnexa','disorders_of_lens','intraoperative_and_postprocedural_complications_of_the_spleen','poisoning_by_adverse_effect_of_and_underdosing_of_drugs_medicaments_and_biological_substances','other_disorders_of_the_skin_and_subcutaneous_tissue','injuries_to_the_wrist_hand_and_fingers','tuberculosis','congenital_malformations_and_deformations_of_the_musculoskeletal_system','water_transport_accidents','systemic_atrophies_primarily_affecting_the_central_nervous_system','exposure_to_smoke_fire_flames','occupant_of_heavy_transport_vehicle_injured','noninflammatory_disorders_of_female_genital_tract','intraoperative_and_postprocedural_complications_of_skin_and_subcutaneous_tissue','diseases_of_arteries_arterioles_and_capillaries','disorders_of_breast','chronic_lower_respiratory_diseases','air_and_space_transport_accidents','other_disorders_of_blood_and_blood_forming_organs','congenital_malformations_of_the_circulatory_system','respiratory_and_cardiovascular_disorders_specific_to_the_perinatal_period','complications_predominantly_related_to_the_puerperium','diseases_of_inner_ear','other_and_unspecified_transport_accidents','radiation_related_disorders_of_the_skin_and_subcutaneous_tissue','injuries_to_the_thorax','polyneuropathies_and_other_disorders_of_the_peripheral_nervous_system','postprocedural_endocrine_and_metabolic_complications_and_disorders','other_dorsopathies','other_infectious_diseases','cerebral_palsy_and_other_paralytic_syndromes','disorders_of_synovium_and_tendon','behavioral_and_emotional_disorders_with_onset_usually_occurring_in_childhood_and_adolescence','symptoms_and_signs_involving_the_digestive_system_and_abdomen','supervision_of_high_risk_pregnancy','pervasive_and_specific_developmental_disorders','injuries_to_the_shoulder_and_upper_arm','melanoma_and_other_malignant_neoplasms_of_skin','cerebrovascular_diseases','conditions_involving_the_integument_and_temperature_regulation_of_newborn','lung_diseases_due_to_external_agents','acute_rheumatic_fever','assault','emergency_use_of_U07','in_situ_neoplasms','other_diseases_of_upper_respiratory_tract','malignant_neoplasms_of_ill_defined_other_secondary_and_unspecified_sites','malnutrition','surgical_medical_procedures_cause_abnormal_reaction_complication','frostbite','glomerular_diseases','general_symptoms_and_signs','overexertion_strenuous_repetitive_movements','accidental_non_transport_drowning_submersion','malignant_neoplasms_of_lymphoid_hematopoietic_and_related_tissue','other_disorders_of_glucose_regulation_and_pancreatic_internal_secretion','toxic_effects_of_substances_chiefly_nonmedicinal_as_to_source','metabolic_disorders','pediculosis_acariasis_and_other_infestations','behavioral_syndromes_associated_with_physiological_disturbances_and_physical_factors','abnormal_findings_on_examination_of_other_body_fluids_substances_and_tissues_without_diagnosis','diseases_of_middle_ear_and_mastoid','other_degenerative_diseases_of_the_nervous_system','periprosthetic_fracture_around_internal_prosthetic_joint','hernia','neoplasms_of_uncertain_behavior_polycythemia_vera_and_myelodysplastic_syndromes','other_diseases_of_the_urinary_system','intraoperative_and_postprocedural_complications_and_disorders_of_genitourinary_system_not_elsewhere_classified','anxiety_dissociative_stress_related_somatoform_and_other_nonpsychotic_mental_disorders','contact_with_heat_hot_substances','certain_disorders_involving_the_immune_mechanism','newborn_affected_by_maternal_factors_and_by_complications_of_pregnancy_labor_and_delivery','bus_occupant_injured','slipping_tripping_falls','malignant_neoplasms_of_digestive_organs','malignant_neoplasms_of_mesothelial_and_soft_tissue','disorders_of_bone_density_and_structure','other_maternal_disorders_predominantly_related_to_pregnancy','car_occupant_injured','intraoperative_complications_of_endocrine_system']

#Step 3: Define time periods in months. These time periods represent the number of months witihn which we want to check if a condition occurred before the episode. For instance,'1' means checking witihn 1 month, '3' means checking witihn 3 months and so on.
#periods=[1,3,6,12,24,36]
periods=[1,3,6,12]


df= df.withColumn("time_diff_dx", F.months_between("bene_anchor_date", "feature_date"))

cnt = 0
for period in periods:
    cnt = cnt + 1
    x = time.time()
    

    for condition in feature_list:
            #Generate a user friendly column names
            col_name = f"{condition}_{feature_var}_indicator_within_{period}_month_period"
            #print(col_name)
            df= df.withColumn(
                    col_name,
                    F.when((df['feature_category'] == condition)  & (df['time_diff_dx'] >=0) &(df['time_diff_dx'] <=period),1).otherwise(0)
            )
    y = time.time()
    print(cnt,") time: ",y-x)

table_output_name = f"hive_metastore.hhi_ds.{model}_{feature_var}_new"

df.write.mode("overwrite").option("overwriteSchema", "True").saveAsTable(table_output_name)

# COMMAND ----------

#ICD Category counts & flags creation

#spark code
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import time

#initialize spark session
spark= SparkSession.builder.appName("update count and flag Creation").getOrCreate()

#Step 1: Define the list of unique values (from the dictionaries) for icd categories
model = 'rt_a_Mental_Health'
feature_var = 'ICD'
feature_list = ['suppurative_and_necrotic_conditions_of_the_lower_respiratory_tract','supplementary_factors_related_causes_morbidity','medical_devices_adverse_incidents_diagnostic_therapeutic_use','mental_and_behavioral_disorders_due_to_psychoactive_substance_use','other_diseases_of_the_pleura','other_viral_diseases','visual_disturbances_and_blindness','malignant_neoplasms_of_thyroid_and_other_endocrine_glands','disorders_of_other_endocrine_glands','malignant_neoplasms_of_lip_oral_cavity_and_pharynx','disorders_of_sclera_cornea_iris_and_ciliary_body','chromosomal_abnormalities_not_elsewhere_classified','dermatitis_and_eczema','other_osteopathies','disorders_of_ocular_muscles_binocular_movement_accommodation_and_refraction','systemic_connective_tissue_disorders','exposure_to_animate_mechanical_forces','legal_intervention_operations_war_terrorism','edema_proteinuria_and_hypertensive_disorders_in_pregnancy_childbirth_and_the_puerperium','abnormal_findings_on_diagnostic_imaging_and_in_function_studies_without_diagnosis','acute_upper_respiratory_infections','other_disorders_of_the_musculoskeletal_system_and_connective_tissue','symptoms_and_signs_involving_the_nervous_and_musculoskeletal_systems','diseases_of_myoneural_junction_and_muscle','other_land_transport_accidents','urticaria_and_erythema','complications_of_surgical_and_medical_care_not_elsewhere_classified','demyelinating_diseases_of_the_central_nervous_system','intellectual_disabilities','neoplasms_of_unspecified_behavior','other_problems_with_newborn','infections_of_the_skin_and_subcutaneous_tissue','other_and_unspecified_effects_of_external_causes','abnormal_findings_on_examination_of_blood_without_diagnosis','intraoperative_and_postprocedural_complications_and_disorders_of_ear_and_mastoid_process','other_nutritional_deficiencies','arthropod_borne_viral_fevers_and_viral_hemorrhagic_fevers','null','other_forms_of_heart_disease','intestinal_infectious_diseases','cleft_lip_and_cleft_palate','hemorrhagic_and_hematological_disorders_of_newborn','malignant_neoplasms_of_female_genital_organs','occupant_of_pickup_truck_or_van_injured','symptoms_and_signs_involving_the_circulatory_and_respiratory_systems','aplastic_and_other_anemias_and_other_bone_marrow_failure_syndromes','accidental_exposure_to_other_specified_factors','motorcycle_rider_injured','congenital_malformations_of_eye_ear_face_and_neck','diseases_of_esophagus_stomach_and_duodenum','diabetes_mellitus','inflammatory_polyarthropathies','disorders_of_adult_personality_and_behavior','acute_kidney_failure_and_chronic_kidney_disease','coagulation_defects_purpura_and_other_hemorrhagic_conditions','symptoms_and_signs_involving_cognition_perception_emotional_state_and_behavior','pulmonary_heart_disease_and_diseases_of_pulmonary_circulation','injuries_to_the_abdomen_lower_back_lumbar_spine_pelvis_and_external_genitals','malignant_neoplasms_of_eye_brain_and_other_parts_of_central_nervous_system','disorders_of_skin_appendages','other_joint_disorders','mood_affective_disorders','diseases_of_appendix','other_obstetric_conditions_not_elsewhere_classified','malignant_neoplasms_of_bone_and_articular_cartilage','other_diseases_of_intestines','inflammatory_diseases_of_the_central_nervous_system','hemolytic_anemias','event_of_undetermined_intent','digestive_system_disorders_of_newborn','intraoperative_and_postprocedural_complications_and_disorders_of_eye_and_adnexa','diseases_of_liver','disorders_of_vitreous_body_and_globe','intentional_self_harm','malignant_neoplasms_of_respiratory_and_intrathoracic_organs','burns_and_corrosions_of_external_body_surface_specified_by_site','rickettsioses','post_COVID_19_condition','congenital_malformations_of_the_nervous_system','disorders_of_optic_nerve_and_visual_pathways','complications_of_labor_and_delivery','birth_trauma','symptoms_and_signs_involving_the_genitourinary_system','viral_hepatitis','intraoperative_and_postprocedural_complications_and_disorders_of_musculoskeletal_system_not_elsewhere_classified','intraoperative_and_postprocedural_complications_and_disorders_of_respiratory_system_not_elsewhere_classified','malignant_neoplasms_of_urinary_tract','human_immunodeficiency_virus_HIV_disease','injuries_to_the_hip_and_thigh','ischemic_heart_diseases','papulosquamous_disorders','burns_and_corrosions_confined_to_eye_and_internal_organs','mycoses','other_respiratory_diseases_principally_affecting_the_interstitium','other_soft_tissue_disorders','other_disorders_originating_in_the_perinatal_period','congenital_malformations_of_genital_organs','no_category','malignant_neoplasms_of_male_genital_organs','other_congenital_malformations_of_the_digestive_system','infections_specific_to_the_perinatal_period','other_bacterial_diseases','infectious_arthropathies','injuries_to_the_elbow_and_forearm','congenital_malformations_of_the_urinary_system','overweight_obesity_and_other_hyperalimentation','mental_disorders_due_to_known_physiological_conditions','diseases_of_external_ear','helminthiases','other_disorders_of_ear','glaucoma','inflammatory_diseases_of_female_pelvic_organs','other_diseases_caused_by_chlamydiae','pedal_cycle_rider_injured','transitory_endocrine_and_metabolic_disorders_specific_to_newborn','osteoarthritis','disorders_of_choroid_and_retina','benign_neoplasms_except_benign_neuroendocrine_tumors','dentofacial_anomalies_and_other_disorders_of_jaw','other_diseases_of_the_digestive_system','injuries_to_the_ankle_and_foot','disorders_of_conjunctiva','certain_zoonotic_bacterial_diseases','autoinflammatory_syndromes','occupant_of_three_wheeled_vehicle_injured','misadventures_to_patients_surgical_medical_care','chondropathies','other_disorders_of_kidney_and_ureter','extrapyramidal_and_movement_disorders','renal_tubulo_interstitial_diseases','pregnancy_with_abortive_outcome','exposure_to_inanimate_mechanical_forces','exposure_to_forces_of_nature','biomechanical_lesions_not_elsewhere_classified','deforming_dorsopathies','injuries_to_the_head','chronic_rheumatic_heart_diseases','congenital_malformations_of_the_respiratory_system','infections_with_a_predominantly_sexual_mode_of_transmission','malignant_neuroendocrine_tumors','abnormal_findings_on_examination_of_urine_without_diagnosis','injuries_to_the_knee_and_lower_leg','nerve_nerve_root_and_plexus_disorders','abnormal_tumor_markers','benign_neuroendocrine_tumors','disorders_of_muscles','spondylopathies','symptoms_and_signs_involving_speech_and_voice','pedestrian_injured','encounter_for_delivery','disorders_of_newborn_related_to_length_of_gestation_and_fetal_growth','maternal_care_related_to_the_fetus_and_amniotic_cavity_and_possible_delivery_problems','disorders_of_eyelid_lacrimal_system_and_orbit','urolithiasis','diseases_of_oral_cavity_and_salivary_glands','malignant_neoplasms_of_breast','other_human_herpesviruses','injuries_involving_multiple_body_regions','viral_and_prion_infections_of_the_central_nervous_system','symptoms_and_signs_involving_the_skin_and_subcutaneous_tissue','injuries_to_the_neck','other_spirochetal_diseases','nutritional_anemias','other_acute_lower_respiratory_infections','diseases_of_male_genital_organs','diseases_of_peritoneum_and_retroperitoneum','noninfective_enteritis_and_colitis','influenza_and_pneumonia','protozoal_diseases','abnormal_findings_on_neonatal_screening','exposure_to_electric_current_radiation_extreme_ambient_temperature_pressure','disorders_of_gallbladder_biliary_tract_and_pancreas','other_congenital_malformations','viral_infections_characterized_by_skin_and_mucous_membrane_lesions','bullous_disorders','bacterial_and_viral_infectious_agents','sequelae_of_infectious_and_parasitic_diseases','episodic_and_paroxysmal_disorders','disorders_of_thyroid_gland','diseases_of_veins_lymphatic_vessels_and_lymph_nodes_not_elsewhere_classified','schizophrenia_schizotypal_delusional_and_other_non_mood_psychotic_disorders','certain_early_complications_of_trauma','ill_defined_and_unknown_cause_of_mortality','hypertensive_diseases','other_disorders_of_eye_and_adnexa','disorders_of_lens','intraoperative_and_postprocedural_complications_of_the_spleen','poisoning_by_adverse_effect_of_and_underdosing_of_drugs_medicaments_and_biological_substances','other_disorders_of_the_skin_and_subcutaneous_tissue','injuries_to_the_wrist_hand_and_fingers','tuberculosis','congenital_malformations_and_deformations_of_the_musculoskeletal_system','water_transport_accidents','systemic_atrophies_primarily_affecting_the_central_nervous_system','exposure_to_smoke_fire_flames','occupant_of_heavy_transport_vehicle_injured','noninflammatory_disorders_of_female_genital_tract','intraoperative_and_postprocedural_complications_of_skin_and_subcutaneous_tissue','diseases_of_arteries_arterioles_and_capillaries','disorders_of_breast','chronic_lower_respiratory_diseases','air_and_space_transport_accidents','other_disorders_of_blood_and_blood_forming_organs','congenital_malformations_of_the_circulatory_system','respiratory_and_cardiovascular_disorders_specific_to_the_perinatal_period','complications_predominantly_related_to_the_puerperium','diseases_of_inner_ear','other_and_unspecified_transport_accidents','radiation_related_disorders_of_the_skin_and_subcutaneous_tissue','injuries_to_the_thorax','polyneuropathies_and_other_disorders_of_the_peripheral_nervous_system','postprocedural_endocrine_and_metabolic_complications_and_disorders','other_dorsopathies','other_infectious_diseases','cerebral_palsy_and_other_paralytic_syndromes','disorders_of_synovium_and_tendon','behavioral_and_emotional_disorders_with_onset_usually_occurring_in_childhood_and_adolescence','symptoms_and_signs_involving_the_digestive_system_and_abdomen','supervision_of_high_risk_pregnancy','pervasive_and_specific_developmental_disorders','injuries_to_the_shoulder_and_upper_arm','melanoma_and_other_malignant_neoplasms_of_skin','cerebrovascular_diseases','conditions_involving_the_integument_and_temperature_regulation_of_newborn','lung_diseases_due_to_external_agents','acute_rheumatic_fever','assault','emergency_use_of_U07','in_situ_neoplasms','other_diseases_of_upper_respiratory_tract','malignant_neoplasms_of_ill_defined_other_secondary_and_unspecified_sites','malnutrition','surgical_medical_procedures_cause_abnormal_reaction_complication','frostbite','glomerular_diseases','general_symptoms_and_signs','overexertion_strenuous_repetitive_movements','accidental_non_transport_drowning_submersion','malignant_neoplasms_of_lymphoid_hematopoietic_and_related_tissue','other_disorders_of_glucose_regulation_and_pancreatic_internal_secretion','toxic_effects_of_substances_chiefly_nonmedicinal_as_to_source','metabolic_disorders','pediculosis_acariasis_and_other_infestations','behavioral_syndromes_associated_with_physiological_disturbances_and_physical_factors','abnormal_findings_on_examination_of_other_body_fluids_substances_and_tissues_without_diagnosis','diseases_of_middle_ear_and_mastoid','other_degenerative_diseases_of_the_nervous_system','periprosthetic_fracture_around_internal_prosthetic_joint','hernia','neoplasms_of_uncertain_behavior_polycythemia_vera_and_myelodysplastic_syndromes','other_diseases_of_the_urinary_system','intraoperative_and_postprocedural_complications_and_disorders_of_genitourinary_system_not_elsewhere_classified','anxiety_dissociative_stress_related_somatoform_and_other_nonpsychotic_mental_disorders','contact_with_heat_hot_substances','certain_disorders_involving_the_immune_mechanism','newborn_affected_by_maternal_factors_and_by_complications_of_pregnancy_labor_and_delivery','bus_occupant_injured','slipping_tripping_falls','malignant_neoplasms_of_digestive_organs','malignant_neoplasms_of_mesothelial_and_soft_tissue','disorders_of_bone_density_and_structure','other_maternal_disorders_predominantly_related_to_pregnancy','car_occupant_injured','intraoperative_complications_of_endocrine_system']

#Step 2: load the feature indicator table
df = spark.read.table(f"hive_metastore.hhi_ds.{model}_{feature_var}_new")
#df = df

#Step 3: Define time periods in months. These time periods represent the number of months witihn which we want to check if a condition occurred before the episode. For instance,'1' means checking witihn 1 month, '3' means checking witihn 3 months and so on.
#periods=[1,3,6,12,24,36]
periods=[1,3,6,12]


#start the timer for the count calculation
count_start_time = time.time()


#Step 4: Group by 'DEERS_PATIENT_IDENTIFIER' to calculate indicator counts
df_DEERS_PATIENT_IDENTIFIER_level = df.groupBy('DEERS_PATIENT_IDENTIFIER','bene_anchor_date').agg(
    #ICD indicators- create counts for each condition and time period
    *[
         F.sum(F.col(f"{condition}_{feature_var}_indicator_within_{period}_month_period")).alias(f"{condition}_{feature_var}_count_within_{period}_month_period")
         for condition in feature_list for period in periods
    ]
)

#print time taken to create count columns
count_total_time= time.time() - count_start_time
print(f"Total time for creating count columns:{count_total_time -count_start_time:.2f} seconds")

#start the timer for the flag calculation
flag_start_time=time.time()

#step 5: create flag columns for each count column based on the condtion
for period in periods:
        x = time.time() #start time
        for condition in feature_list:
                count_col_name= f"{condition}_{feature_var}_count_within_{period}_month_period"
                flag_col_name= f"{condition}_{feature_var}_flag_within_{period}_month_period"

                #add flag column, setting it to 1 if the count is >=1, else 0
                df_DEERS_PATIENT_IDENTIFIER_level= df_DEERS_PATIENT_IDENTIFIER_level.withColumn(
                   flag_col_name,
                   F.when(F.col(count_col_name) >=1, 1).otherwise(0)     
                )
#print time taken to create flag and ratio  columns
flag_total_time=time.time() - flag_start_time
print(f"Total time for creatine flag columns:{flag_total_time:.2f} seconds")

table_output_name = f"hive_metastore.hhi_ds.{model}_{feature_var}_count_flag_new"
df_DEERS_PATIENT_IDENTIFIER_level.write.mode("overwrite").option("overwriteSchema", "True").saveAsTable(table_output_name)

# COMMAND ----------

#ICD Category ratio columns creation

#spark code
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import time

#initialize spark session
spark= SparkSession.builder.appName("ratio Creation").getOrCreate()

#step 1: Define periods for ratio calculation
#ratios_to_calculate=[(1,6),(1,12),(1,24),(1,36),(3,6),(3,12),(3,24),(3,36)]
ratios_to_calculate=[(1,6),(1,12),(3,6),(3,12)]

#Step 2: Define the list of unique values (from the dictionaries) for icd categories
model = 'rt_a_Mental_Health'
feature_var = 'ICD'
feature_list = ['suppurative_and_necrotic_conditions_of_the_lower_respiratory_tract','supplementary_factors_related_causes_morbidity','medical_devices_adverse_incidents_diagnostic_therapeutic_use','mental_and_behavioral_disorders_due_to_psychoactive_substance_use','other_diseases_of_the_pleura','other_viral_diseases','visual_disturbances_and_blindness','malignant_neoplasms_of_thyroid_and_other_endocrine_glands','disorders_of_other_endocrine_glands','malignant_neoplasms_of_lip_oral_cavity_and_pharynx','disorders_of_sclera_cornea_iris_and_ciliary_body','chromosomal_abnormalities_not_elsewhere_classified','dermatitis_and_eczema','other_osteopathies','disorders_of_ocular_muscles_binocular_movement_accommodation_and_refraction','systemic_connective_tissue_disorders','exposure_to_animate_mechanical_forces','legal_intervention_operations_war_terrorism','edema_proteinuria_and_hypertensive_disorders_in_pregnancy_childbirth_and_the_puerperium','abnormal_findings_on_diagnostic_imaging_and_in_function_studies_without_diagnosis','acute_upper_respiratory_infections','other_disorders_of_the_musculoskeletal_system_and_connective_tissue','symptoms_and_signs_involving_the_nervous_and_musculoskeletal_systems','diseases_of_myoneural_junction_and_muscle','other_land_transport_accidents','urticaria_and_erythema','complications_of_surgical_and_medical_care_not_elsewhere_classified','demyelinating_diseases_of_the_central_nervous_system','intellectual_disabilities','neoplasms_of_unspecified_behavior','other_problems_with_newborn','infections_of_the_skin_and_subcutaneous_tissue','other_and_unspecified_effects_of_external_causes','abnormal_findings_on_examination_of_blood_without_diagnosis','intraoperative_and_postprocedural_complications_and_disorders_of_ear_and_mastoid_process','other_nutritional_deficiencies','arthropod_borne_viral_fevers_and_viral_hemorrhagic_fevers','null','other_forms_of_heart_disease','intestinal_infectious_diseases','cleft_lip_and_cleft_palate','hemorrhagic_and_hematological_disorders_of_newborn','malignant_neoplasms_of_female_genital_organs','occupant_of_pickup_truck_or_van_injured','symptoms_and_signs_involving_the_circulatory_and_respiratory_systems','aplastic_and_other_anemias_and_other_bone_marrow_failure_syndromes','accidental_exposure_to_other_specified_factors','motorcycle_rider_injured','congenital_malformations_of_eye_ear_face_and_neck','diseases_of_esophagus_stomach_and_duodenum','diabetes_mellitus','inflammatory_polyarthropathies','disorders_of_adult_personality_and_behavior','acute_kidney_failure_and_chronic_kidney_disease','coagulation_defects_purpura_and_other_hemorrhagic_conditions','symptoms_and_signs_involving_cognition_perception_emotional_state_and_behavior','pulmonary_heart_disease_and_diseases_of_pulmonary_circulation','injuries_to_the_abdomen_lower_back_lumbar_spine_pelvis_and_external_genitals','malignant_neoplasms_of_eye_brain_and_other_parts_of_central_nervous_system','disorders_of_skin_appendages','other_joint_disorders','mood_affective_disorders','diseases_of_appendix','other_obstetric_conditions_not_elsewhere_classified','malignant_neoplasms_of_bone_and_articular_cartilage','other_diseases_of_intestines','inflammatory_diseases_of_the_central_nervous_system','hemolytic_anemias','event_of_undetermined_intent','digestive_system_disorders_of_newborn','intraoperative_and_postprocedural_complications_and_disorders_of_eye_and_adnexa','diseases_of_liver','disorders_of_vitreous_body_and_globe','intentional_self_harm','malignant_neoplasms_of_respiratory_and_intrathoracic_organs','burns_and_corrosions_of_external_body_surface_specified_by_site','rickettsioses','post_COVID_19_condition','congenital_malformations_of_the_nervous_system','disorders_of_optic_nerve_and_visual_pathways','complications_of_labor_and_delivery','birth_trauma','symptoms_and_signs_involving_the_genitourinary_system','viral_hepatitis','intraoperative_and_postprocedural_complications_and_disorders_of_musculoskeletal_system_not_elsewhere_classified','intraoperative_and_postprocedural_complications_and_disorders_of_respiratory_system_not_elsewhere_classified','malignant_neoplasms_of_urinary_tract','human_immunodeficiency_virus_HIV_disease','injuries_to_the_hip_and_thigh','ischemic_heart_diseases','papulosquamous_disorders','burns_and_corrosions_confined_to_eye_and_internal_organs','mycoses','other_respiratory_diseases_principally_affecting_the_interstitium','other_soft_tissue_disorders','other_disorders_originating_in_the_perinatal_period','congenital_malformations_of_genital_organs','no_category','malignant_neoplasms_of_male_genital_organs','other_congenital_malformations_of_the_digestive_system','infections_specific_to_the_perinatal_period','other_bacterial_diseases','infectious_arthropathies','injuries_to_the_elbow_and_forearm','congenital_malformations_of_the_urinary_system','overweight_obesity_and_other_hyperalimentation','mental_disorders_due_to_known_physiological_conditions','diseases_of_external_ear','helminthiases','other_disorders_of_ear','glaucoma','inflammatory_diseases_of_female_pelvic_organs','other_diseases_caused_by_chlamydiae','pedal_cycle_rider_injured','transitory_endocrine_and_metabolic_disorders_specific_to_newborn','osteoarthritis','disorders_of_choroid_and_retina','benign_neoplasms_except_benign_neuroendocrine_tumors','dentofacial_anomalies_and_other_disorders_of_jaw','other_diseases_of_the_digestive_system','injuries_to_the_ankle_and_foot','disorders_of_conjunctiva','certain_zoonotic_bacterial_diseases','autoinflammatory_syndromes','occupant_of_three_wheeled_vehicle_injured','misadventures_to_patients_surgical_medical_care','chondropathies','other_disorders_of_kidney_and_ureter','extrapyramidal_and_movement_disorders','renal_tubulo_interstitial_diseases','pregnancy_with_abortive_outcome','exposure_to_inanimate_mechanical_forces','exposure_to_forces_of_nature','biomechanical_lesions_not_elsewhere_classified','deforming_dorsopathies','injuries_to_the_head','chronic_rheumatic_heart_diseases','congenital_malformations_of_the_respiratory_system','infections_with_a_predominantly_sexual_mode_of_transmission','malignant_neuroendocrine_tumors','abnormal_findings_on_examination_of_urine_without_diagnosis','injuries_to_the_knee_and_lower_leg','nerve_nerve_root_and_plexus_disorders','abnormal_tumor_markers','benign_neuroendocrine_tumors','disorders_of_muscles','spondylopathies','symptoms_and_signs_involving_speech_and_voice','pedestrian_injured','encounter_for_delivery','disorders_of_newborn_related_to_length_of_gestation_and_fetal_growth','maternal_care_related_to_the_fetus_and_amniotic_cavity_and_possible_delivery_problems','disorders_of_eyelid_lacrimal_system_and_orbit','urolithiasis','diseases_of_oral_cavity_and_salivary_glands','malignant_neoplasms_of_breast','other_human_herpesviruses','injuries_involving_multiple_body_regions','viral_and_prion_infections_of_the_central_nervous_system','symptoms_and_signs_involving_the_skin_and_subcutaneous_tissue','injuries_to_the_neck','other_spirochetal_diseases','nutritional_anemias','other_acute_lower_respiratory_infections','diseases_of_male_genital_organs','diseases_of_peritoneum_and_retroperitoneum','noninfective_enteritis_and_colitis','influenza_and_pneumonia','protozoal_diseases','abnormal_findings_on_neonatal_screening','exposure_to_electric_current_radiation_extreme_ambient_temperature_pressure','disorders_of_gallbladder_biliary_tract_and_pancreas','other_congenital_malformations','viral_infections_characterized_by_skin_and_mucous_membrane_lesions','bullous_disorders','bacterial_and_viral_infectious_agents','sequelae_of_infectious_and_parasitic_diseases','episodic_and_paroxysmal_disorders','disorders_of_thyroid_gland','diseases_of_veins_lymphatic_vessels_and_lymph_nodes_not_elsewhere_classified','schizophrenia_schizotypal_delusional_and_other_non_mood_psychotic_disorders','certain_early_complications_of_trauma','ill_defined_and_unknown_cause_of_mortality','hypertensive_diseases','other_disorders_of_eye_and_adnexa','disorders_of_lens','intraoperative_and_postprocedural_complications_of_the_spleen','poisoning_by_adverse_effect_of_and_underdosing_of_drugs_medicaments_and_biological_substances','other_disorders_of_the_skin_and_subcutaneous_tissue','injuries_to_the_wrist_hand_and_fingers','tuberculosis','congenital_malformations_and_deformations_of_the_musculoskeletal_system','water_transport_accidents','systemic_atrophies_primarily_affecting_the_central_nervous_system','exposure_to_smoke_fire_flames','occupant_of_heavy_transport_vehicle_injured','noninflammatory_disorders_of_female_genital_tract','intraoperative_and_postprocedural_complications_of_skin_and_subcutaneous_tissue','diseases_of_arteries_arterioles_and_capillaries','disorders_of_breast','chronic_lower_respiratory_diseases','air_and_space_transport_accidents','other_disorders_of_blood_and_blood_forming_organs','congenital_malformations_of_the_circulatory_system','respiratory_and_cardiovascular_disorders_specific_to_the_perinatal_period','complications_predominantly_related_to_the_puerperium','diseases_of_inner_ear','other_and_unspecified_transport_accidents','radiation_related_disorders_of_the_skin_and_subcutaneous_tissue','injuries_to_the_thorax','polyneuropathies_and_other_disorders_of_the_peripheral_nervous_system','postprocedural_endocrine_and_metabolic_complications_and_disorders','other_dorsopathies','other_infectious_diseases','cerebral_palsy_and_other_paralytic_syndromes','disorders_of_synovium_and_tendon','behavioral_and_emotional_disorders_with_onset_usually_occurring_in_childhood_and_adolescence','symptoms_and_signs_involving_the_digestive_system_and_abdomen','supervision_of_high_risk_pregnancy','pervasive_and_specific_developmental_disorders','injuries_to_the_shoulder_and_upper_arm','melanoma_and_other_malignant_neoplasms_of_skin','cerebrovascular_diseases','conditions_involving_the_integument_and_temperature_regulation_of_newborn','lung_diseases_due_to_external_agents','acute_rheumatic_fever','assault','emergency_use_of_U07','in_situ_neoplasms','other_diseases_of_upper_respiratory_tract','malignant_neoplasms_of_ill_defined_other_secondary_and_unspecified_sites','malnutrition','surgical_medical_procedures_cause_abnormal_reaction_complication','frostbite','glomerular_diseases','general_symptoms_and_signs','overexertion_strenuous_repetitive_movements','accidental_non_transport_drowning_submersion','malignant_neoplasms_of_lymphoid_hematopoietic_and_related_tissue','other_disorders_of_glucose_regulation_and_pancreatic_internal_secretion','toxic_effects_of_substances_chiefly_nonmedicinal_as_to_source','metabolic_disorders','pediculosis_acariasis_and_other_infestations','behavioral_syndromes_associated_with_physiological_disturbances_and_physical_factors','abnormal_findings_on_examination_of_other_body_fluids_substances_and_tissues_without_diagnosis','diseases_of_middle_ear_and_mastoid','other_degenerative_diseases_of_the_nervous_system','periprosthetic_fracture_around_internal_prosthetic_joint','hernia','neoplasms_of_uncertain_behavior_polycythemia_vera_and_myelodysplastic_syndromes','other_diseases_of_the_urinary_system','intraoperative_and_postprocedural_complications_and_disorders_of_genitourinary_system_not_elsewhere_classified','anxiety_dissociative_stress_related_somatoform_and_other_nonpsychotic_mental_disorders','contact_with_heat_hot_substances','certain_disorders_involving_the_immune_mechanism','newborn_affected_by_maternal_factors_and_by_complications_of_pregnancy_labor_and_delivery','bus_occupant_injured','slipping_tripping_falls','malignant_neoplasms_of_digestive_organs','malignant_neoplasms_of_mesothelial_and_soft_tissue','disorders_of_bone_density_and_structure','other_maternal_disorders_predominantly_related_to_pregnancy','car_occupant_injured','intraoperative_complications_of_endocrine_system']

#Step 3: load the feature indicator table
df_DEERS_PATIENT_IDENTIFIER_level = spark.read.table(f"hive_metastore.hhi_ds.{model}_{feature_var}_count_flag_new")

# Start the timer for ratio calculation
ratio_start_time= time.time()

#Loop through each condition and calculate ratios for each period pair
for condition in feature_list:
    for  num_period, denom_period in ratios_to_calculate:
        #construct flag column names
        numerator_col = f"{condition}_{feature_var}_count_within_{num_period}_month_period"
        denominator_col = f"{condition}_{feature_var}_count_within_{denom_period}_month_period"
        ratio_col_name = f"{condition}_{feature_var}_ratio_from_{num_period}_to_{denom_period}_month"

        #Check if the numerator and denominator columns exist before calculating ratio
        if numerator_col in df_DEERS_PATIENT_IDENTIFIER_level.columns and denominator_col in df_DEERS_PATIENT_IDENTIFIER_level.columns:
            #create the ratio columns,ensuring the denominator is non-zero
            df_DEERS_PATIENT_IDENTIFIER_level= df_DEERS_PATIENT_IDENTIFIER_level.withColumn(
                ratio_col_name,
                F.when(
                    (F.col(denominator_col) != 0) & (F.col(denominator_col).isNotNull()), #non-zero and non-null
                    (F.col(numerator_col).cast("double") / F.col(denominator_col).cast("double"))
                ).otherwise(None) #set to null if denominator is zero or null
            )
        else:
            print(f"warning:columns {numerator_col} or {denominator_col} not found in the data.")

df_DEERS_PATIENT_IDENTIFIER_level.createOrReplaceTempView("HCC_ICD_ratios")

df_DEERS_PATIENT_IDENTIFIER_level.createOrReplaceTempView(f"{model}_{feature_var}_ratios_new") ## NA - test if this works instead of above

table_output_name = f"hive_metastore.hhi_ds.{model}_{feature_var}_ratios_new"
df_DEERS_PATIENT_IDENTIFIER_level.write.mode("overwrite").option("overwriteSchema", "True").saveAsTable(table_output_name)
# print the time taken for the ratio calculation
# ratio_total_time= time.time()- ratio_start_time
# print(f"Total time for creating ratio columns:{ratio_total_time:.2f}seconds")

# COMMAND ----------

# MAGIC %md
# MAGIC ####CCS Dx

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create table on CCS Dx Category level to create features, add anchor date of start of 2024
# MAGIC DROP TABLE IF EXISTS hive_metastore.hhi_ds.rt_a_mental_health_pm_CCS_dx_new;
# MAGIC CREATE TABLE hive_metastore.hhi_ds.rt_a_mental_health_pm_CCS_dx_new AS
# MAGIC SELECT DISTINCT
# MAGIC    DEERS_PATIENT_IDENTIFIER
# MAGIC   ,dx_proc_date AS feature_date
# MAGIC   ,CCS_category_num AS feature_category
# MAGIC   ,'2024-01-01' AS bene_anchor_date
# MAGIC FROM hive_metastore.hhi_ds.rt_a_mental_health_features_labels_new
# MAGIC ;

# COMMAND ----------

#CCS Dx Category indicator columns creation

#spark code
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import time


spark= SparkSession.builder.appName("Indicator Creation").getOrCreate()

df = spark.read.table("hive_metastore.hhi_ds.rt_a_mental_health_pm_CCS_dx_new") #Note - change input table

#Step 2: Convert date columns to datetime format to perform date comparisons and calculations.
df= df.withColumn("bene_anchor_date", F.to_date("bene_anchor_date"))
df= df.withColumn("feature_date", F.to_date("feature_date"))



#Step 3: define the list of unique values (from the dictionaries) for conditions
model = 'rt_a_Mental_Health'
feature_var = 'CCS_Dx'
feature_list = ['125','7','51','124','169','205','54','232','234','15','2605','155','154','132','200','101','11','138','29','42','112','87','64','3','113','30','652','34','133','670','59','162','250','139','146','8','160','258','203','22','184','28','199','663','2610','85','16','251','52','35','171','183','187','98','2604','188','47','99','195','223','110','107','null','214','656','179','96','202','248','2601','221','43','5','163','31','100','2603','18','206','174','168','2612','224','658','27','61','218','659','166','219','126','17','131','140','2616','26','227','120','46','130','164','207','147','2611','208','78','89','77','228','198','136','118','257','6','653','185','256','230','201','177','60','246','244','104','657','229','90','2621','194','19','128','23','41','102','55','238','111','197','220','167','95','93','103','38','40','25','189','233','44','156','135','190','144','176','82','115','241','193','2619','650','53','245','92','231','122','660','117','247','108','86','58','2609','2608','204','81','2614','114','242','33','213','170','654','178','2606','153','259','48','217','141','173','148','240','243','180','159','209','239','97','158','106','84','236','2617','143','79','24','9','212','116','32','152','186','134','88','149','1','237','105','20','142','56','127','211','36','10','37','165','49','255','2607','253','222','172','63','181','225','235','121','4','252','39','210','2602','62','12','83','215','109','123','13','249','157','191','21','182','14','651','662','175','91','94','137','161','151','661','129','2620','76','2','196','254','655','192','226','80','50','145','57','45','216','2618','119']

#Step 3: Define time periods in months. These time periods represent the number of months witihn which we want to check if a condition occurred before the episode. For instance,'1' means checking witihn 1 month, '3' means checking witihn 3 months and so on.
#periods=[1,3,6,12,24,36]
periods=[1,3,6,12]


df = df.withColumn("time_diff_dx", F.months_between("bene_anchor_date", "feature_date"))

cnt = 0
for period in periods:
    cnt = cnt + 1
    x = time.time()
    

    for condition in feature_list:
            #Generate a user friendly column names
            col_name = f"{condition}_{feature_var}_indicator_within_{period}_month_period"
            #print(col_name)
            df= df.withColumn(
                    col_name,
                    F.when((df['feature_category'] == condition)  & (df['time_diff_dx'] >=0) &(df['time_diff_dx'] <=period),1).otherwise(0)
            )
    y = time.time()
    print(cnt,") time: ",y-x)


table_output_name = f"hive_metastore.hhi_ds.{model}_{feature_var}_new"

df.write.mode("overwrite").option("overwriteSchema", "True").saveAsTable(table_output_name)

# COMMAND ----------

#CCS Dx Category Counts and flags creation

#spark code
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import time

#initialize spark session
spark= SparkSession.builder.appName("update count and flag Creation").getOrCreate()

#Step 1: Define the list of unique values (from the dictionaries) for CCS categories
model = 'rt_a_Mental_Health'
feature_var = 'CCS_Dx'
feature_list = ['125','7','51','124','169','205','54','232','234','15','2605','155','154','132','200','101','11','138','29','42','112','87','64','3','113','30','652','34','133','670','59','162','250','139','146','8','160','258','203','22','184','28','199','663','2610','85','16','251','52','35','171','183','187','98','2604','188','47','99','195','223','110','107','null','214','656','179','96','202','248','2601','221','43','5','163','31','100','2603','18','206','174','168','2612','224','658','27','61','218','659','166','219','126','17','131','140','2616','26','227','120','46','130','164','207','147','2611','208','78','89','77','228','198','136','118','257','6','653','185','256','230','201','177','60','246','244','104','657','229','90','2621','194','19','128','23','41','102','55','238','111','197','220','167','95','93','103','38','40','25','189','233','44','156','135','190','144','176','82','115','241','193','2619','650','53','245','92','231','122','660','117','247','108','86','58','2609','2608','204','81','2614','114','242','33','213','170','654','178','2606','153','259','48','217','141','173','148','240','243','180','159','209','239','97','158','106','84','236','2617','143','79','24','9','212','116','32','152','186','134','88','149','1','237','105','20','142','56','127','211','36','10','37','165','49','255','2607','253','222','172','63','181','225','235','121','4','252','39','210','2602','62','12','83','215','109','123','13','249','157','191','21','182','14','651','662','175','91','94','137','161','151','661','129','2620','76','2','196','254','655','192','226','80','50','145','57','45','216','2618','119']

#Step 2: load the feature indicator table
df = spark.read.table(f"hive_metastore.hhi_ds.{model}_{feature_var}_new")

#Step 3: Define time periods in months. These time periods represent the number of months witihn which we want to check if a condition occurred before the episode. For instance,'1' means checking witihn 1 month, '3' means checking witihn 3 months and so on.
#periods=[1,3,6,12,24,36]
periods=[1,3,6,12]


#start the timer for the count calculation
count_start_time = time.time()


#Step 4: Group by 'DEERS_PATIENT_IDENTIFIER' to calculate indicator counts
df_DEERS_PATIENT_IDENTIFIER_level = df.groupBy('DEERS_PATIENT_IDENTIFIER','bene_anchor_date').agg(
    #ICD indicators- create counts for each condition and time period
    *[
         F.sum(F.col(f"{condition}_{feature_var}_indicator_within_{period}_month_period")).alias(f"{condition}_{feature_var}_count_within_{period}_month_period")
         for condition in feature_list for period in periods
    ]
)

#print time taken to create count columns
count_total_time= time.time() - count_start_time
print(f"Total time for creating count columns:{count_total_time -count_start_time:.2f} seconds")

#start the timer for the flag calculation
flag_start_time=time.time()

#step 5: create flag columns for each count column based on the condtion
for period in periods:
        x = time.time() #start time
        for condition in feature_list:
                count_col_name= f"{condition}_{feature_var}_count_within_{period}_month_period"
                flag_col_name= f"{condition}_{feature_var}_flag_within_{period}_month_period"

                #add flag column, setting it to 1 if the count is >=1, else 0
                df_DEERS_PATIENT_IDENTIFIER_level= df_DEERS_PATIENT_IDENTIFIER_level.withColumn(
                   flag_col_name,
                   F.when(F.col(count_col_name) >=1, 1).otherwise(0)     
                )
#print time taken to create flag and ratio  columns
flag_total_time=time.time() - flag_start_time
#print(f"Total time for creatine flag columns:{flag_total_time:.2f} seconds")

df_DEERS_PATIENT_IDENTIFIER_level.write.mode("overwrite").option("overwriteSchema", "True").saveAsTable(f"hive_metastore.hhi_ds.{model}_{feature_var}_count_flag_new")

# COMMAND ----------

#CCS Dx Category ratio columns creation

#spark code
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import time

#initialize spark session
spark= SparkSession.builder.appName("ratio Creation").getOrCreate()

#step 1: Define periods for ratio calculation
#ratios_to_calculate=[(1,6),(1,12),(1,24),(1,36),(3,6),(3,12),(3,24),(3,36)]
ratios_to_calculate=[(1,6),(1,12),(3,6),(3,12)]

#Step 2: Define the list of unique values (from the dictionaries) for CCS categories
model = 'rt_a_Mental_Health'
feature_var = 'CCS_Dx'
feature_list = ['125','7','51','124','169','205','54','232','234','15','2605','155','154','132','200','101','11','138','29','42','112','87','64','3','113','30','652','34','133','670','59','162','250','139','146','8','160','258','203','22','184','28','199','663','2610','85','16','251','52','35','171','183','187','98','2604','188','47','99','195','223','110','107','null','214','656','179','96','202','248','2601','221','43','5','163','31','100','2603','18','206','174','168','2612','224','658','27','61','218','659','166','219','126','17','131','140','2616','26','227','120','46','130','164','207','147','2611','208','78','89','77','228','198','136','118','257','6','653','185','256','230','201','177','60','246','244','104','657','229','90','2621','194','19','128','23','41','102','55','238','111','197','220','167','95','93','103','38','40','25','189','233','44','156','135','190','144','176','82','115','241','193','2619','650','53','245','92','231','122','660','117','247','108','86','58','2609','2608','204','81','2614','114','242','33','213','170','654','178','2606','153','259','48','217','141','173','148','240','243','180','159','209','239','97','158','106','84','236','2617','143','79','24','9','212','116','32','152','186','134','88','149','1','237','105','20','142','56','127','211','36','10','37','165','49','255','2607','253','222','172','63','181','225','235','121','4','252','39','210','2602','62','12','83','215','109','123','13','249','157','191','21','182','14','651','662','175','91','94','137','161','151','661','129','2620','76','2','196','254','655','192','226','80','50','145','57','45','216','2618','119']

#Step 3: load the feature indicator table
df_DEERS_PATIENT_IDENTIFIER_level = spark.read.table(f"hive_metastore.hhi_ds.{model}_{feature_var}_count_flag_new")

# Start the timer for ratio calculation
ratio_start_time= time.time()

#Loop through each condition and calculate ratios for each period pair
for condition in feature_list:
    for  num_period, denom_period in ratios_to_calculate:
        #construct flag column names
        numerator_col = f"{condition}_{feature_var}_count_within_{num_period}_month_period"
        denominator_col = f"{condition}_{feature_var}_count_within_{denom_period}_month_period"
        ratio_col_name = f"{condition}_{feature_var}_ratio_from_{num_period}_to_{denom_period}_month"

        #Check if the numerator and denominator columns exist before calculating ratio
        if numerator_col in df_DEERS_PATIENT_IDENTIFIER_level.columns and denominator_col in df_DEERS_PATIENT_IDENTIFIER_level.columns:
            #create the ratio columns,ensuring the denominator is non-zero
            df_DEERS_PATIENT_IDENTIFIER_level= df_DEERS_PATIENT_IDENTIFIER_level.withColumn(
                ratio_col_name,
                F.when(
                    (F.col(denominator_col) != 0) & (F.col(denominator_col).isNotNull()), #non-zero and non-null
                    (F.col(numerator_col).cast("double") / F.col(denominator_col).cast("double"))
                ).otherwise(None) #set to null if denominator is zero or null
            )
        else:
            print(f"warning:columns {numerator_col} or {denominator_col} not found in the data.")

df_DEERS_PATIENT_IDENTIFIER_level.createOrReplaceTempView("HCC_CCS_Dx_ratios")

df_DEERS_PATIENT_IDENTIFIER_level.write.mode("overwrite").option("overwriteSchema", "True").saveAsTable(f"hive_metastore.hhi_ds.{model}_{feature_var}_ratios_new")
# #print the time taken for the ratio calculation
# ratio_total_time= time.time()- ratio_start_time
# print(f"Total time for creating ratio columns:{ratio_total_time:.2f}seconds")

# COMMAND ----------

# MAGIC %md
# MAGIC ####CCS Proc

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create table on CCS proc Category level to create features, add anchor date of start of 2024
# MAGIC DROP TABLE IF EXISTS hive_metastore.hhi_ds.rt_a_mental_health_pm_CCS_proc_new;
# MAGIC CREATE TABLE hive_metastore.hhi_ds.rt_a_mental_health_pm_CCS_proc_new AS
# MAGIC SELECT DISTINCT
# MAGIC    DEERS_PATIENT_IDENTIFIER
# MAGIC   ,dx_proc_date AS feature_date
# MAGIC   ,CCS_Proc_category_num AS feature_category
# MAGIC   ,'2024-01-01' AS bene_anchor_date
# MAGIC FROM hive_metastore.hhi_ds.rt_a_mental_health_features_labels_new
# MAGIC ;

# COMMAND ----------

#CCS Proc Category indicator columns creation

#spark code
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import time


spark= SparkSession.builder.appName("Indicator Creation").getOrCreate()

df = spark.read.table("hive_metastore.hhi_ds.rt_a_mental_health_pm_CCS_proc_new") #Note - change input table

#Step 2: Convert date columns to datetime format to perform date comparisons and calculations.
df= df.withColumn("bene_anchor_date", F.to_date("bene_anchor_date"))
df= df.withColumn("feature_date", F.to_date("feature_date"))



#Step 3: define the list of unique values (from the dictionaries) for conditions
model = 'rt_a_Mental_Health'
feature_var = 'CCS_Proc'
feature_list = ['99','98','97','96','95','94','93','92','91','90','9','89','88','87','86','85','84','83','82','81','80','8','79','78','77','76','75','74','73','72','71','70','7','69','67','66','65','64','63','62','61','60','6','59','58','56','55','54','53','52','51','50','5','49','48','47','46','45','44','43','42','41','40','4','39','38','37','36','35','34','33','32','31','30','3','29','28','27','26','25','24','231','230','23','229','228','227','226','225','224','223','222','221','220','22','219','218','217','216','215','214','213','212','211','210','21','209','208','207','205','204','203','202','201','200','20','2','199','198','197','196','195','194','193','192','191','190','19','189','188','187','186','185','184','183','182','181','180','18','179','178','177','176','175','174','173','172','171','170','17','168','167','166','165','164','163','162','161','160','16','159','158','157','156','155','154','153','152','150','15','149','148','147','146','145','144','142','141','14','139','138','137','136','135','134','133','132','131','130','13','129','128','127','126','125','124','123','122','121','120','12','119','118','117','116','115','114','113','112','111','110','11','109','108','107','106','105','104','103','102','101','100','10','1','null']

#Step 3: Define time periods in months. These time periods represent the number of months witihn which we want to check if a condition occurred before the episode. For instance,'1' means checking witihn 1 month, '3' means checking witihn 3 months and so on.
#periods=[1,3,6,12,24,36]
periods=[1,3,6,12]


df= df.withColumn("time_diff_dx", F.months_between("bene_anchor_date", "feature_date"))

cnt = 0
for period in periods:
    cnt = cnt + 1
    x = time.time()
    

    for condition in feature_list:
            #Generate a user friendly column names
            col_name = f"{condition}_{feature_var}_indicator_within_{period}_month_period"
            #print(col_name)
            df= df.withColumn(
                    col_name,
                    F.when((df['feature_category'] == condition)  & (df['time_diff_dx'] >=0) &(df['time_diff_dx'] <=period),1).otherwise(0)
            )
    y = time.time()
    print(cnt,") time: ",y-x)


table_output_name = f"hive_metastore.hhi_ds.{model}_{feature_var}_new"

df.write.mode("overwrite").option("overwriteSchema", "True").saveAsTable(table_output_name)

# COMMAND ----------

#CCS Proc Category Counts and flags creation

#spark code
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import time

#initialize spark session
spark= SparkSession.builder.appName("update count and flag Creation").getOrCreate()

#Step 1: Define the list of unique values (from the dictionaries) for CCS categories
model = 'rt_a_Mental_Health'
feature_var = 'CCS_Proc'
feature_list = ['99','98','97','96','95','94','93','92','91','90','9','89','88','87','86','85','84','83','82','81','80','8','79','78','77','76','75','74','73','72','71','70','7','69','67','66','65','64','63','62','61','60','6','59','58','56','55','54','53','52','51','50','5','49','48','47','46','45','44','43','42','41','40','4','39','38','37','36','35','34','33','32','31','30','3','29','28','27','26','25','24','231','230','23','229','228','227','226','225','224','223','222','221','220','22','219','218','217','216','215','214','213','212','211','210','21','209','208','207','205','204','203','202','201','200','20','2','199','198','197','196','195','194','193','192','191','190','19','189','188','187','186','185','184','183','182','181','180','18','179','178','177','176','175','174','173','172','171','170','17','168','167','166','165','164','163','162','161','160','16','159','158','157','156','155','154','153','152','150','15','149','148','147','146','145','144','142','141','14','139','138','137','136','135','134','133','132','131','130','13','129','128','127','126','125','124','123','122','121','120','12','119','118','117','116','115','114','113','112','111','110','11','109','108','107','106','105','104','103','102','101','100','10','1','null']

#Step 2: load the feature indicator table
df = spark.read.table(f"hive_metastore.hhi_ds.{model}_{feature_var}_new")

#Step 3: Define time periods in months. These time periods represent the number of months witihn which we want to check if a condition occurred before the episode. For instance,'1' means checking witihn 1 month, '3' means checking witihn 3 months and so on.
#periods=[1,3,6,12,24,36]
periods=[1,3,6,12]

#start the timer for the count calculation
count_start_time = time.time()


#Step 4: Group by 'DEERS_PATIENT_IDENTIFIER' to calculate indicator counts
df_DEERS_PATIENT_IDENTIFIER_level = df.groupBy('DEERS_PATIENT_IDENTIFIER','bene_anchor_date').agg(
    #ICD indicators- create counts for each condition and time period
    *[
         F.sum(F.col(f"{condition}_{feature_var}_indicator_within_{period}_month_period")).alias(f"{condition}_{feature_var}_count_within_{period}_month_period")
         for condition in feature_list for period in periods
    ]
)

#print time taken to create count columns
count_total_time= time.time() - count_start_time
print(f"Total time for creating count columns:{count_total_time -count_start_time:.2f} seconds")

#start the timer for the flag calculation
flag_start_time=time.time()

#step 5: create flag columns for each count column based on the condtion
for period in periods:
        x = time.time() #start time
        for condition in feature_list:
                count_col_name= f"{condition}_{feature_var}_count_within_{period}_month_period"
                flag_col_name= f"{condition}_{feature_var}_flag_within_{period}_month_period"

                #add flag column, setting it to 1 if the count is >=1, else 0
                df_DEERS_PATIENT_IDENTIFIER_level= df_DEERS_PATIENT_IDENTIFIER_level.withColumn(
                   flag_col_name,
                   F.when(F.col(count_col_name) >=1, 1).otherwise(0)     
                )
#print time taken to create flag and ratio  columns
flag_total_time=time.time() - flag_start_time
print(f"Total time for creatine flag columns:{flag_total_time:.2f} seconds")

df_DEERS_PATIENT_IDENTIFIER_level.write.mode("overwrite").option("overwriteSchema", "True").saveAsTable(f"hive_metastore.hhi_ds.{model}_{feature_var}_count_flag_new")

# COMMAND ----------

#CCS Proc Category ratio columns creation

#spark code
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import time

#initialize spark session
spark= SparkSession.builder.appName("ratio Creation").getOrCreate()

#step 1: Define periods for ratio calculation
#ratios_to_calculate=[(1,6),(1,12),(1,24),(1,36),(3,6),(3,12),(3,24),(3,36)]
ratios_to_calculate=[(1,6),(1,12),(3,6),(3,12)]

#Step 2: Define the list of unique values (from the dictionaries) for CCS Proc categories
model = 'rt_a_Mental_Health'
feature_var = 'CCS_Proc'
feature_list = ['99','98','97','96','95','94','93','92','91','90','9','89','88','87','86','85','84','83','82','81','80','8','79','78','77','76','75','74','73','72','71','70','7','69','67','66','65','64','63','62','61','60','6','59','58','56','55','54','53','52','51','50','5','49','48','47','46','45','44','43','42','41','40','4','39','38','37','36','35','34','33','32','31','30','3','29','28','27','26','25','24','231','230','23','229','228','227','226','225','224','223','222','221','220','22','219','218','217','216','215','214','213','212','211','210','21','209','208','207','205','204','203','202','201','200','20','2','199','198','197','196','195','194','193','192','191','190','19','189','188','187','186','185','184','183','182','181','180','18','179','178','177','176','175','174','173','172','171','170','17','168','167','166','165','164','163','162','161','160','16','159','158','157','156','155','154','153','152','150','15','149','148','147','146','145','144','142','141','14','139','138','137','136','135','134','133','132','131','130','13','129','128','127','126','125','124','123','122','121','120','12','119','118','117','116','115','114','113','112','111','110','11','109','108','107','106','105','104','103','102','101','100','10','1','null']

#Step 3: load the feature indicator table
df_DEERS_PATIENT_IDENTIFIER_level = spark.read.table(f"hive_metastore.hhi_ds.{model}_{feature_var}_count_flag_new")

# Start the timer for ratio calculation
ratio_start_time= time.time()

#Loop through each condition and calculate ratios for each period pair
for condition in feature_list:
    for  num_period, denom_period in ratios_to_calculate:
        #construct flag column names
        numerator_col = f"{condition}_{feature_var}_count_within_{num_period}_month_period"
        denominator_col = f"{condition}_{feature_var}_count_within_{denom_period}_month_period"
        ratio_col_name = f"{condition}_{feature_var}_ratio_from_{num_period}_to_{denom_period}_month"

        #Check if the numerator and denominator columns exist before calculating ratio
        if numerator_col in df_DEERS_PATIENT_IDENTIFIER_level.columns and denominator_col in df_DEERS_PATIENT_IDENTIFIER_level.columns:
            #create the ratio columns,ensuring the denominator is non-zero
            df_DEERS_PATIENT_IDENTIFIER_level= df_DEERS_PATIENT_IDENTIFIER_level.withColumn(
                ratio_col_name,
                F.when(
                    (F.col(denominator_col) != 0) & (F.col(denominator_col).isNotNull()), #non-zero and non-null
                    (F.col(numerator_col).cast("double") / F.col(denominator_col).cast("double"))
                ).otherwise(None) #set to null if denominator is zero or null
            )
        else:
            print(f"warning:columns {numerator_col} or {denominator_col} not found in the data.")

df_DEERS_PATIENT_IDENTIFIER_level.createOrReplaceTempView("HCC_CCS_Proc_ratios")

df_DEERS_PATIENT_IDENTIFIER_level.write.mode("overwrite").option("overwriteSchema", "True").saveAsTable(f"hive_metastore.hhi_ds.{model}_{feature_var}_ratios_new")
# #print the time taken for the ratio calculation
# ratio_total_time= time.time()- ratio_start_time
# print(f"Total time for creating ratio columns:{ratio_total_time:.2f}seconds")

# COMMAND ----------

# MAGIC %md
# MAGIC ####Encounters

# COMMAND ----------

# MAGIC %sql
# MAGIC --combine the (Outpatient, ED, and telehealth) encounter tables into a single table with encounter dates and type labels. This creates a unified longitudnal encounter history per patient.
# MAGIC DROP TABLE IF EXISTS hive_metastore.hhi_ds.rt_a_mental_health_pm_encounters_new;
# MAGIC CREATE TABLE hive_metastore.hhi_ds.rt_a_mental_health_pm_encounters_new AS
# MAGIC SELECT DEERS_PATIENT_IDENTIFIER,ED_visit_date AS encounter_date,'ED' AS feature_category from hive_metastore.hhi_silver.emergency_department_visits
# MAGIC UNION 
# MAGIC SELECT DEERS_PATIENT_IDENTIFIER,OP_visit_date AS encounter_date,'Outpatient' AS feature_category from hive_metastore.hhi_silver.outpatient_office_visits
# MAGIC UNION 
# MAGIC SELECT DEERS_PATIENT_IDENTIFIER,telehealth_visit_date AS encounter_date,'Professional' AS feature_category from hive_metastore.hhi_silver.telehealth_visits;

# COMMAND ----------

# MAGIC %sql
# MAGIC --Join encounters to base table
# MAGIC DROP TABLE IF EXISTS hhi_ds.rt_a_mental_health_pm_encounters_base_population_new;
# MAGIC CREATE TABLE hhi_ds.rt_a_mental_health_pm_encounters_base_population_new AS
# MAGIC SELECT DISTINCT 
# MAGIC a.*
# MAGIC FROM hive_metastore.hhi_ds.rt_a_mental_health_pm_encounters_new a
# MAGIC INNER JOIN hive_metastore.hhi_ds.rt_a_mental_health_new_base b
# MAGIC ON a.DEERS_PATIENT_IDENTIFIER = b.DEERS_PATIENT_IDENTIFIER
# MAGIC WHERE a.encounter_date BETWEEN DATE('2021-01-01') AND DATE('2023-12-31')

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create table on the Encounter Type level to create features
# MAGIC DROP TABLE IF EXISTS hhi_ds.rt_a_mental_health_pm_encounters_features_new;
# MAGIC CREATE TABLE hhi_ds.rt_a_mental_health_pm_encounters_features_new AS
# MAGIC SELECT DISTINCT
# MAGIC DEERS_PATIENT_IDENTIFIER
# MAGIC   ,encounter_date AS feature_date
# MAGIC   ,feature_category AS feature_category
# MAGIC   ,'2024-01-01' AS bene_anchor_date
# MAGIC FROM hhi_ds.rt_a_mental_health_pm_encounters_base_population_new
# MAGIC ;

# COMMAND ----------

#Encounter Type indicator columns creation

#spark code
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import time


spark= SparkSession.builder.appName("Indicator Creation").getOrCreate()

df = spark.read.table("hive_metastore.hhi_ds.rt_a_mental_health_pm_encounters_features_new") #Note - change input table

#Step 2: Convert date columns to datetime format to perform date comparisons and calculations.
df= df.withColumn("bene_anchor_date", F.to_date("bene_anchor_date"))
df= df.withColumn("feature_date", F.to_date("feature_date"))



#Step 3: define the list of unique values (from the dictionaries) for conditions
model = 'rt_a_Mental_Health'
feature_var = 'encounter_type'
feature_list = ['ED','Professional','Outpatient']

#Step 3: Define time periods in months. These time periods represent the number of months witihn which we want to check if a condition occurred before the episode. For instance,'1' means checking witihn 1 month, '3' means checking witihn 3 months and so on.
#periods=[1,3,6,12,24,36]
periods=[1,3,6,12]


df= df.withColumn("time_diff_dx", F.months_between("bene_anchor_date", "feature_date"))

cnt = 0
for period in periods:
    cnt = cnt + 1
    x = time.time()
    

    for condition in feature_list:
            #Generate a user friendly column names
            col_name = f"{condition}_{feature_var}_indicator_within_{period}_month_period"
            #print(col_name)
            df= df.withColumn(
                    col_name,
                    F.when((df['feature_category'] == condition)  & (df['time_diff_dx'] >=0) &(df['time_diff_dx'] <=period),1).otherwise(0)
            )
    y = time.time()
    print(cnt,") time: ",y-x)


table_output_name = f"hive_metastore.hhi_ds.{model}_{feature_var}_new"

df.write.mode("overwrite").option("overwriteSchema", "True").saveAsTable(table_output_name)

# COMMAND ----------

#Encounter Type Counts and flags creation

#spark code
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import time

#initialize spark session
spark= SparkSession.builder.appName("update count and flag Creation").getOrCreate()

#Step 1: Define the list of unique values (from the dictionaries) for CCS categories
model = 'rt_a_Mental_Health'
feature_var = 'Encounter_type'
feature_list = ['ED','Professional','Outpatient']

#Step 2: load the feature indicator table
df = spark.read.table(f"hhi_ds.{model}_{feature_var}_new")

#Step 3: Define time periods in months. These time periods represent the number of months witihn which we want to check if a condition occurred before the episode. For instance,'1' means checking witihn 1 month, '3' means checking witihn 3 months and so on.
#periods=[1,3,6,12,24,36]
periods=[1,3,6,12]


#start the timer for the count calculation
count_start_time = time.time()


#Step 4: Group by 'DEERS_PATIENT_IDENTIFIER' to calculate indicator counts
df_DEERS_PATIENT_IDENTIFIER_level = df.groupBy('DEERS_PATIENT_IDENTIFIER','bene_anchor_date').agg(
    #ICD indicators- create counts for each condition and time period
    *[
         F.sum(F.col(f"{condition}_{feature_var}_indicator_within_{period}_month_period")).alias(f"{condition}_{feature_var}_count_within_{period}_month_period")
         for condition in feature_list for period in periods
    ]
)

#print time taken to create count columns
count_total_time= time.time() - count_start_time
print(f"Total time for creating count columns:{count_total_time -count_start_time:.2f} seconds")

#start the timer for the flag calculation
flag_start_time=time.time()

#step 5: create flag columns for each count column based on the condtion
for period in periods:
        x = time.time() #start time
        for condition in feature_list:
                count_col_name= f"{condition}_{feature_var}_count_within_{period}_month_period"
                flag_col_name= f"{condition}_{feature_var}_flag_within_{period}_month_period"

                #add flag column, setting it to 1 if the count is >=1, else 0
                df_DEERS_PATIENT_IDENTIFIER_level= df_DEERS_PATIENT_IDENTIFIER_level.withColumn(
                   flag_col_name,
                   F.when(F.col(count_col_name) >=1, 1).otherwise(0)     
                )
#print time taken to create flag and ratio  columns
flag_total_time=time.time() - flag_start_time
print(f"Total time for creatine flag columns:{flag_total_time:.2f} seconds")

df_DEERS_PATIENT_IDENTIFIER_level.write.mode("overwrite").option("overwriteSchema", "True").saveAsTable(f"hive_metastore.hhi_ds.{model}_{feature_var}_count_flag_new")

# COMMAND ----------

#Encounter Type ratio columns creation

#spark code
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import time

#initialize spark session
spark= SparkSession.builder.appName("ratio Creation").getOrCreate()

#step 1: Define periods for ratio calculation
#ratios_to_calculate=[(1,6),(1,12),(1,24),(1,36),(3,6),(3,12),(3,24),(3,36)]
ratios_to_calculate=[(1,6),(1,12),(3,6),(3,12)]

#Step 2: Define the list of unique values 
model = 'rt_a_Mental_Health'
feature_var = 'Encounter_type'
feature_list = ['ED','Professional','Outpatient']

#Step 3: load the feature indicator table
df_DEERS_PATIENT_IDENTIFIER_level = spark.read.table(f"hive_metastore.hhi_ds.{model}_{feature_var}_count_flag_new")

# Start the timer for ratio calculation
ratio_start_time= time.time()

#Loop through each condition and calculate ratios for each period pair
for condition in feature_list:
    for  num_period, denom_period in ratios_to_calculate:
        #construct flag column names
        numerator_col = f"{condition}_{feature_var}_count_within_{num_period}_month_period"
        denominator_col = f"{condition}_{feature_var}_count_within_{denom_period}_month_period"
        ratio_col_name = f"{condition}_{feature_var}_ratio_from_{num_period}_to_{denom_period}_month"

        #Check if the numerator and denominator columns exist before calculating ratio
        if numerator_col in df_DEERS_PATIENT_IDENTIFIER_level.columns and denominator_col in df_DEERS_PATIENT_IDENTIFIER_level.columns:
            #create the ratio columns,ensuring the denominator is non-zero
            df_DEERS_PATIENT_IDENTIFIER_level= df_DEERS_PATIENT_IDENTIFIER_level.withColumn(
                ratio_col_name,
                F.when(
                    (F.col(denominator_col) != 0) & (F.col(denominator_col).isNotNull()), #non-zero and non-null
                    (F.col(numerator_col).cast("double") / F.col(denominator_col).cast("double"))
                ).otherwise(None) #set to null if denominator is zero or null
            )
        else:
            print(f"warning:columns {numerator_col} or {denominator_col} not found in the data.")

df_DEERS_PATIENT_IDENTIFIER_level.createOrReplaceTempView("Mental_Health_Encounter_type_ratios_new")

df_DEERS_PATIENT_IDENTIFIER_level.write.mode("overwrite").option("overwriteSchema", "True").saveAsTable(f"hive_metastore.hhi_ds.{model}_{feature_var}_ratios_new")
# #print the time taken for the ratio calculation
# ratio_total_time= time.time()- ratio_start_time
# print(f"Total time for creating ratio columns:{ratio_total_time:.2f}seconds")

# COMMAND ----------

# MAGIC %md
# MAGIC ####Average IP LOS

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Calculate each beneficiary's average IP LOS per year
# MAGIC DROP TABLE IF EXISTS hive_metastore.hhi_ds.rt_a_mental_health_pm_IP_LOS_new;
# MAGIC CREATE TABLE hive_metastore.hhi_ds.rt_a_mental_health_pm_IP_LOS_new AS
# MAGIC SELECT 
# MAGIC   b.DEERS_PATIENT_IDENTIFIER
# MAGIC   ,AVG(a.EPISODE_LOS) AS IP_ALOS
# MAGIC FROM hhi_ds.rt_a_mental_health_new_base b 
# MAGIC LEFT JOIN hhi_silver.inpatient_hospital_episodes a 
# MAGIC ON a.DEERS_PATIENT_IDENTIFIER = b.DEERS_PATIENT_IDENTIFIER
# MAGIC AND a.EPISODE_START_DATE >= DATE '2021-01-01'
# MAGIC AND a.EPISODE_START_DATE < DATE '2024-01-01'
# MAGIC GROUP BY b.DEERS_PATIENT_IDENTIFIER
# MAGIC ;

# COMMAND ----------

# MAGIC %md
# MAGIC ####CCI

# COMMAND ----------

#load required tables and select columns
#cci mapping files
cci_df = spark.read.table("hive_metastore.hhi_ds.cci_codelist").select("code", "CCI_score")

#claims for enrolled benes
claims_df = spark.read.table("hhi_ds.rt_a_mental_health_pm_history_new").select("DEERS_PATIENT_IDENTIFIER", "dx_proc_date", "dx_proc_code")


# COMMAND ----------

#Step 1: Join claims data with CCI mapping file, keeping only codes that are in the CCI list
claims_with_cci = claims_df.join( 
    cci_df, claims_df.dx_proc_code == cci_df.code, "inner"
)

# COMMAND ----------

from pyspark.sql import functions as F

#Step 2: filter claims to the observation window
cci_joined = (
    claims_with_cci
    .filter(
        (F.col("dx_proc_date") >= F.lit("2021-01-01")) &
        (F.col("dx_proc_date") <= F.lit("2023-12-31"))
    )
)



# COMMAND ----------

#Step 3: Aggregate to the patient level
cci_features = (
    cci_joined
    .groupBy("DEERS_PATIENT_IDENTIFIER")
    .agg(
        F.sum("cci_score").alias("cci_sum"),
        F.lit(1).alias("cci_flag")
    )
    .dropDuplicates(["DEERS_PATIENT_IDENTIFIER"])
)

# COMMAND ----------

#Step 4: save to table
cci_features.write.mode("overwrite").saveAsTable("hhi_ds.rt_a_mental_health_pm_cci_features_new")

# COMMAND ----------

# MAGIC %md
# MAGIC ####Drug based features

# COMMAND ----------

from pyspark.sql import functions as F

#Read in required tables
#rx claims 
rx_df = spark.read.table("hive_metastore.hhi_silver.combined_drug_prescriptions").select("DEERS_PATIENT_IDENTIFIER", "drug_ndc", "drug_date")

#rx mapping file
map_df = spark.read.table("hive_metastore.hhi_ds.rx_codelist_mapped").select(
    F.col("STANDARDIZED_PACKAGE_NDC11").alias("drug_ndc"),
    F.col("clinical_drug_class")
)

# COMMAND ----------

#Step 1: Map NDC to drug class in claims data
rx_mapped = rx_df.join(map_df, on = "drug_ndc", how="inner")

# COMMAND ----------

#Step 2: filter claims to the observation window
rx_filtered = (
    rx_mapped
    .filter(
        (F.col("drug_date") >= F.lit("2021-01-01")) &
        (F.col("drug_date") <= F.lit("2023-12-31"))
    )
)

# COMMAND ----------

#Step 3: Sanitize column names before pivot
rx_filtered_cleaned = (
    rx_filtered
    .withColumn("drug_class_clean",
        F.regexp_replace(
            F.regexp_replace(
                F.regexp_replace(
                    F.regexp_replace(F.col("clinical_drug_class"), r"[ /&\-]+", "_"),
                    r"__+", "_"
                ),
                r"^_|_$", ""
            ),
            r"[^A-Za-z0-9_]", ""
        
        ))
)

# COMMAND ----------

#Step 4: Count prescriptions per patient/drug class
rx_counts = (
    rx_filtered_cleaned
    .groupBy("DEERS_PATIENT_IDENTIFIER", "drug_class_clean")
    .agg(F.count("*").alias("rx_count"))
)

# COMMAND ----------

#Step 5A: Pivot to binary flags per drug class
rx_flags = (
    rx_counts
    .withColumn("flag", F.lit(1))
    .groupBy("DEERS_PATIENT_IDENTIFIER")
    .pivot("drug_class_clean")
    .agg(F.max("flag"))
)

# COMMAND ----------

#Step 5B: Pivot to counts per drug class
rx_counts_feats = (
    rx_counts
    .groupBy("DEERS_PATIENT_IDENTIFIER")
    .pivot("drug_class_clean")
    .agg(F.sum("rx_count"))
)

# COMMAND ----------

#Step 6: One shot rename to add prefixes 
def add_prefix(df, prefix):
    cols = df.columns
    new_cols = [
        c if c in ["DEERS_PATIENT_IDENTIFIER"] else f"{prefix}{c}"
        for c in cols
    ]
    return df.toDF(*new_cols)

# COMMAND ----------

rx_flags = add_prefix(rx_flags, "flag_")

# COMMAND ----------

rx_counts_feats = add_prefix(rx_counts_feats, "count_")

# COMMAND ----------

rx_flags.write.mode("overwrite").saveAsTable("hhi_ds.rt_a_mental_health_pm_drugs_flags")

rx_counts_feats.write.mode("overwrite").saveAsTable("hhi_ds.rt_a_mental_health_pm_drugs_counts")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Patient Demographics and SDOH

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS hhi_ds.rt_a_mental_health_pm_base_population_with_demos_new;
# MAGIC CREATE OR REPLACE TABLE hhi_ds.rt_a_mental_health_pm_base_population_with_demos_new AS
# MAGIC SELECT
# MAGIC a.*,
# MAGIC
# MAGIC --One hot encode patient sex
# MAGIC CASE WHEN LOWER(b.PATIENT_SEX) = 'male' THEN 1 ELSE 0 END AS SEX_MALE,
# MAGIC CASE WHEN LOWER(b.PATIENT_SEX) = 'female' THEN 1 ELSE 0 END AS SEX_FEMALE,
# MAGIC
# MAGIC --One hot encode patient age
# MAGIC CASE WHEN LOWER(b.PATIENT_AGE_CATEGORY) = 'pediatrics (0-17)' THEN 1 ELSE 0 END AS AGE_PEDIATRICS,
# MAGIC CASE WHEN LOWER(b.PATIENT_AGE_CATEGORY) = 'young adults (18-24)' THEN 1 ELSE 0 END AS AGE_YOUNG_ADULT_18_24,
# MAGIC CASE WHEN LOWER(b.PATIENT_AGE_CATEGORY) = 'adults (25-44)' THEN 1 ELSE 0 END AS AGE_ADULT_25_44,
# MAGIC CASE WHEN LOWER(b.PATIENT_AGE_CATEGORY) = 'middle-aged adults (45-64)' THEN 1 ELSE 0 END AS AGE_MIDDLE_AGE_45_64,
# MAGIC CASE WHEN LOWER(b.PATIENT_AGE_CATEGORY) = 'elderly (65+)' THEN 1 ELSE 0 END AS AGE_ELDERLY_OVER_65,
# MAGIC CASE WHEN LOWER(b.PATIENT_AGE_CATEGORY) = 'unknown' THEN 1 ELSE 0 END AS AGE_UNKNOWN,
# MAGIC
# MAGIC --One hot encode level of vulnerability
# MAGIC CASE WHEN COALESCE(LOWER(b.level_of_vulnerability), 'unknown') = 'low' THEN 1 ELSE 0 END AS vuln_low,
# MAGIC CASE WHEN COALESCE(LOWER(b.level_of_vulnerability), 'unknown') = 'low-medium' THEN 1 ELSE 0 END AS vuln_low_med,
# MAGIC CASE WHEN COALESCE(LOWER(b.level_of_vulnerability), 'unknown') = 'medium-high' THEN 1 ELSE 0 END AS vuln_med_high,
# MAGIC CASE WHEN COALESCE(LOWER(b.level_of_vulnerability), 'unknown') = 'high' THEN 1 ELSE 0 END AS vuln_high,
# MAGIC CASE WHEN COALESCE(LOWER(b.level_of_vulnerability), 'unknown') = 'unknown' THEN 1 ELSE 0 END AS vuln_unknown
# MAGIC
# MAGIC FROM hhi_ds.rt_a_mental_health_new_base a 
# MAGIC LEFT JOIN hhi_silver.enrolled_bene_population b 
# MAGIC ON a.DEERS_PATIENT_IDENTIFIER = b.DEERS_PATIENT_IDENTIFIER

# COMMAND ----------

# MAGIC %md
# MAGIC ###Join all tables together

# COMMAND ----------

# mental_health_pm_base_population_with_demos a
# mental_health_icd_count_flag b
# mental_health_icd_ratios c
# mental_health_ccs_dx_count_flag d
# mental_health_ccs_dx_ratios e
# mental_health_ccs_proc_count_flag f
# mental_health_ccs_proc_ratios g 
# mental_health_encounter_type_count_flag h 
# mental_health_encounter_type_ratios i 
# mental_health_pm_IP_LOS j
# mental_health_pm_cci_features k
# mental_health_pm_outcome l 
# mental_health_pm_drugs_flags m
# mental_health_pm_drugs_counts n



# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS hhi_ds.rt_a_mental_health_pm_all_features_with_rx;
# MAGIC CREATE OR REPLACE TABLE hhi_ds.rt_a_mental_health_pm_all_features_with_rx AS
# MAGIC SELECT
# MAGIC a.*,
# MAGIC c.* EXCEPT (DEERS_PATIENT_IDENTIFIER, bene_anchor_date),
# MAGIC e.* EXCEPT (DEERS_PATIENT_IDENTIFIER, bene_anchor_date),
# MAGIC g.* EXCEPT (DEERS_PATIENT_IDENTIFIER, bene_anchor_date),
# MAGIC i.* EXCEPT (DEERS_PATIENT_IDENTIFIER, bene_anchor_date),
# MAGIC j.* EXCEPT (DEERS_PATIENT_IDENTIFIER),
# MAGIC k.* EXCEPT (DEERS_PATIENT_IDENTIFIER),
# MAGIC l.* EXCEPT (DEERS_PATIENT_IDENTIFIER),
# MAGIC m.* EXCEPT (DEERS_PATIENT_IDENTIFIER),
# MAGIC n.* EXCEPT (DEERS_PATIENT_IDENTIFIER)
# MAGIC FROM hhi_ds.rt_a_mental_health_pm_base_population_with_demos_new a 
# MAGIC LEFT JOIN hhi_ds.rt_a_mental_health_icd_ratios_new c
# MAGIC USING (DEERS_PATIENT_IDENTIFIER)
# MAGIC LEFT JOIN hhi_ds.rt_a_mental_health_ccs_dx_ratios_new e
# MAGIC USING (DEERS_PATIENT_IDENTIFIER)
# MAGIC LEFT JOIN hhi_ds.rt_a_mental_health_ccs_proc_ratios_new g 
# MAGIC USING (DEERS_PATIENT_IDENTIFIER)
# MAGIC LEFT JOIN hhi_ds.rt_a_mental_health_encounter_type_ratios_new i 
# MAGIC USING (DEERS_PATIENT_IDENTIFIER)
# MAGIC LEFT JOIN hhi_ds.rt_a_mental_health_pm_IP_LOS_new j
# MAGIC USING (DEERS_PATIENT_IDENTIFIER)
# MAGIC LEFT JOIN hhi_ds.rt_a_mental_health_pm_cci_features_new k
# MAGIC USING (DEERS_PATIENT_IDENTIFIER)
# MAGIC LEFT JOIN hhi_ds.rt_a_mental_health_pm_outcome_new l 
# MAGIC USING (DEERS_PATIENT_IDENTIFIER)
# MAGIC LEFT JOIN hhi_ds.rt_a_mental_health_pm_drugs_flags m 
# MAGIC USING (DEERS_PATIENT_IDENTIFIER)
# MAGIC LEFT JOIN hhi_ds.rt_a_mental_health_pm_drugs_counts n 
# MAGIC USING (DEERS_PATIENT_IDENTIFIER)
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ##MODELING

# COMMAND ----------


from pyspark.sql import SparkSession
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql.functions import col
from pyspark.mllib.evaluation import BinaryClassificationMetrics
from pyspark.sql import functions as F

#start spark session
spark=SparkSession.builder.appName("GBTClassifierallFeatures").getOrCreate()

df = spark.read.table("hive_metastore.hhi_ds.rt_a_mental_health_pm_all_features_with_rx")

# COMMAND ----------

#count number of rows (total population)
row_count= spark.sql("SELECT COUNT(*) AS row_count FROM hive_metastore.hhi_ds.rt_a_mental_health_pm_all_features_with_rx").collect()[0]["row_count"]
#count number of columns
column_count= spark.sql("DESCRIBE hive_metastore.hhi_ds.rt_a_mental_health_pm_all_features_with_rx").count()
print(f"column count:{column_count}")
print(f"row count:{row_count}")

# COMMAND ----------

target_counts= df.groupBy("any_hosp").count()
target_counts.show()
#count of 1's is target population

# COMMAND ----------

# MAGIC %md
# MAGIC ###GBT model on all features

# COMMAND ----------

#fill all nulls in numeric columns with zeros
from pyspark.sql.types import NumericType

numeric_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, NumericType)]
df_filled = df.fillna(0, subset=numeric_cols)

# COMMAND ----------

df = df_filled

#Drop one column from each one hot encoded set
dummy_drops = ["SEX_MALE", "AGE_PEDIATRICS", "vuln_low"]
df = df.drop(*[c for c in dummy_drops if c in df.columns])

# COMMAND ----------

#basic pre-processing - drop duplicates, fill nulls
key_cols = ["DEERS_PATIENT_IDENTIFIER"]
df = df.dropDuplicates(key_cols)
df = df.fillna(0)

# COMMAND ----------

from pyspark.sql.functions import col, when, count
from pyspark.ml.feature import VectorAssembler

#define columns to exclude
columns_to_exclude = ["DEERS_PATIENT_IDENTIFIER","ip_hosp", "ed_hosp", "any_hosp"] 

#create a list of column to include in the vector assembler
all_features =[ col for col in df.columns if col not in columns_to_exclude] 

#assemble features using VectorAssembler
vector_assembler = VectorAssembler(
    inputCols=all_features,
    outputCol = "all_features"
)
df = vector_assembler.transform(df)
assembled_data=df.select("all_features", "any_hosp","DEERS_PATIENT_IDENTIFIER")


# COMMAND ----------

#split the sample
train, validate, test = assembled_data.randomSplit([0.7,0.15,0.15], seed=42)
train.show()

# COMMAND ----------

#train the model
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
#intialize the GBT Classifier
gradient_boost_class = GBTClassifier(labelCol="any_hosp", featuresCol="all_features")
model = gradient_boost_class.fit(train)

# COMMAND ----------

#make predictions
val_predictions= model.transform(validate)
test_predictions= model.transform(test)
#preview the predictions
val_predictions.select("any_hosp","prediction").show(10,truncate=False)
test_predictions.select("any_hosp", "prediction").show(10,truncate=False)

# COMMAND ----------

label_col = "any_hosp"

#evaluate performance
auc_roc = BinaryClassificationEvaluator(
    labelCol=label_col, rawPredictionCol="rawPrediction", metricName="areaUnderROC"
).evaluate(test_predictions)

auc_pr = BinaryClassificationEvaluator(
    labelCol=label_col, rawPredictionCol="rawPrediction", metricName="areaUnderPR"
).evaluate(test_predictions)

print(f"AUC ROC: {auc_roc:.4f}")
print(f"AUC PR: {auc_pr:.4f}")

# COMMAND ----------

from pyspark.sql.functions import col,lit,when
confusion_matrix =(test_predictions.groupBy("any_hosp", "prediction").count())


#add a column for TP,TN,FP and ,FN
confusion_matrix = confusion_matrix.withColumn(
  "type",
  when((col("any_hosp") == 1)& (col("prediction") == 1),lit("TP"))
  .when((col("any_hosp") == 0)& (col("prediction") == 0),lit("TN"))
  .when((col("any_hosp") == 0)& (col("prediction") == 1),lit("FP"))
  .when((col("any_hosp") == 1)& (col("prediction") == 0),lit("FN"))
  )
#dispaly the result in a structured table
confusion_matrix.show()

# COMMAND ----------

from pyspark.ml.evaluation import BinaryClassificationEvaluator
pr_evaluator = BinaryClassificationEvaluator(labelCol="any_hosp", rawPredictionCol="rawPrediction", metricName="areaUnderPR")
pr_auc_val= pr_evaluator.evaluate(val_predictions)
print(f"Validate PR AUC:{pr_auc_val}")

pr_evaluator = BinaryClassificationEvaluator(labelCol="any_hosp", rawPredictionCol="rawPrediction", metricName="areaUnderPR")
pr_auc_test= pr_evaluator.evaluate(test_predictions)
print(f"Test PR AUC:{pr_auc_test}")