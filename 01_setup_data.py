# Databricks notebook source
# 01_setup_data - schema, the three sources, the planted fault and the 15 questions
import datetime as dt
from trey_config import CATALOG, FQ, SCHEMA, UNIQUE, URI_PREFIX
assert "<" not in CATALOG + UNIQUE, "Edit trey_config.py first: set UNIQUE and CATALOG"

# Use the existing workspace catalog - this lab never creates a catalog.
assert spark.sql(f"SHOW CATALOGS LIKE '{CATALOG}'").count() == 1, \
    f"Catalog {CATALOG} not found: set CATALOG to your workspace catalog in trey_config.py"
if SCHEMA != "default":   # the default schema already exists in every workspace catalog
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {FQ} COMMENT 'Trey Research assistant - lab B9'")
print(f"Using {CATALOG}.{SCHEMA}")
D = dt.date

def save(rows, schema, table):
    (spark.createDataFrame(rows, schema).write.mode("overwrite")
     .option("overwriteSchema", "true").saveAsTable(f"{FQ}.{table}"))

# Source 1: protocol documents (the retrieval index). PRT-014-v1 was withdrawn in March 2026.
protocols = [
 ("PRT-014", 1, "HEK293 cell passaging protocol", "withdrawn", D(2024, 6, 1), D(2026, 3, 15),
  "Protocol PRT-014 version 1. HEK293 cell passaging protocol. Passage HEK293 cells at 80-90% "
  "confluence. Wash once with PBS, add trypsin-EDTA and incubate 5 minutes at 37 C. Neutralise "
  "with complete medium and centrifuge at 1,200 rpm for 5 minutes. Resuspend and split cells "
  "1:10 into fresh flasks. This centrifuge setting and split ratio apply to all HEK293 "
  "passaging. Test for mycoplasma monthly."),
 ("PRT-014", 2, "HEK293 cell passaging protocol", "active", D(2026, 3, 15), None,
  "Protocol PRT-014 version 2. HEK293 cell passaging. Passage HEK293 cells at 70-80% "
  "confluence. Wash once with PBS, add TrypLE (a trypsin replacement) and incubate 3 minutes "
  "at 37 C. Neutralise with complete medium and centrifuge at 300 x g for 4 minutes. "
  "Resuspend and split cells 1:6. Do not passage beyond passage 25. Test for mycoplasma "
  "every two weeks."),
 ("PRT-021", 3, "Sample storage and freezer management", "active", D(2025, 1, 10), None,
  "Store biological samples at -80 C in labelled cryoboxes. A stored sample may go through at "
  "most 3 freeze-thaw cycles; discard it after the third thaw. Record every freezer movement "
  "in the LIMS within 24 hours. Freezer alarms must be acknowledged within 15 minutes."),
 ("PRT-033", 2, "ELISA cytokine assay", "active", D(2025, 5, 2), None,
  "Coat ELISA plates overnight at 4 C. Run standards, controls and samples in triplicate. Read "
  "absorbance at 450 nm. A run is valid only if the standard curve R-squared is at least 0.98 "
  "and the coefficient of variation between triplicates is 15% or less. Report IL-6 and "
  "TNF-alpha in pg/mL."),
 ("PRT-052", 1, "qPCR pathogen screening", "active", D(2025, 8, 20), None,
  "Include a no-template control (NTC) on every qPCR plate. A sample with Ct greater than 35 "
  "is reported as negative. A run fails QC if any NTC amplifies before Ct 38 or if the "
  "positive control is outside Ct 20-24. Report Ct values to one decimal place."),
 ("PRT-060", 1, "Lab notebook and data integrity", "active", D(2024, 11, 1), None,
  "Record every experiment in the electronic lab notebook on the day it is performed. Raw "
  "instrument files are stored read-only. Corrections are made by a new entry that "
  "references the original; entries are never deleted."),
]
rows = [(f"{d}-v{v}#c1", d, f"{d}-v{v}", v, t, s, e, w, f"{URI_PREFIX}.protocol_index/{d}-v{v}", c)
        for d, v, t, s, e, w, c in protocols]
save(rows, "chunk_id string, doc_id string, source_id string, version int, title string, "
           "status string, effective_from date, withdrawn_on date, doc_uri string, content string",
     "protocol_index")

# Source 2: project registry table
registry = [
 ("PRJ-101", "Helix - recombinant protein expression", "Dr. Anika Rao", "active",
  D(2025, 9, 1), "PRT-014;PRT-021"),
 ("PRJ-104", "Northwind - cytokine response panel", "Dr. Tomas Ortega", "active",
  D(2025, 11, 15), "PRT-033;PRT-021"),
 ("PRJ-108", "Coral - qPCR pathogen screening", "Dr. Mei Lin", "on hold",
  D(2026, 1, 10), "PRT-052;PRT-060"),
 ("PRJ-112", "Atlas - formulation stability study", "Dr. Samuel Okafor", "closed",
  D(2024, 2, 1), "PRT-021"),
]
save(registry, "project_id string, project_name string, lead_scientist string, status string, "
               "start_date date, protocol_ids string", "project_registry")

# Source 3: lab results, served only through a Unity Catalog function
R2, ET = "standard curve R-squared", "Expression titer"
results = [
 ("R-0101", "PRJ-101", ET, "rhGH titer", "S-101-07", 412.0, "mg/L", "pass", D(2026, 11, 28)),
 ("R-0102", "PRJ-101", "Cell viability", "viability", "S-101-07", 94.5, "%", "pass", D(2026, 11, 28)),
 ("R-0103", "PRJ-101", ET, "rhGH titer", "S-101-06", 388.0, "mg/L", "pass", D(2026, 11, 21)),
 ("R-0401", "PRJ-104", "ELISA", "IL-6", "S-104-22", 148.2, "pg/mL", "pass", D(2026, 12, 1)),
 ("R-0402", "PRJ-104", "ELISA", "TNF-alpha", "S-104-22", 36.9, "pg/mL", "pass", D(2026, 12, 1)),
 ("R-0403", "PRJ-104", "ELISA", R2, "STD-104-12", 0.991, "", "pass", D(2026, 12, 1)),
 ("R-0404", "PRJ-104", "ELISA", "IL-6", "S-104-18", 131.7, "pg/mL", "pass", D(2026, 11, 24)),
 ("R-0405", "PRJ-104", "ELISA", R2, "STD-104-11", 0.972, "", "fail", D(2026, 11, 24)),
 ("R-0801", "PRJ-108", "qPCR", "target Ct", "S-108-03", 36.4, "Ct", "pass", D(2026, 10, 30)),
 ("R-0802", "PRJ-108", "qPCR", "target Ct", "S-108-04", 28.1, "Ct", "pass", D(2026, 10, 30)),
 ("R-0803", "PRJ-108", "qPCR", "target Ct", "S-108-05", 37.2, "Ct", "pass", D(2026, 10, 30)),
 ("R-0804", "PRJ-108", "qPCR", "NTC Ct", "NTC-108-01", 36.8, "Ct", "fail", D(2026, 10, 23)),
]
save(results, "result_id string, project_id string, assay string, analyte string, sample_id string, "
              "value double, unit string, qc_status string, run_date date", "lab_results")

spark.sql(f"""
CREATE OR REPLACE FUNCTION {FQ}.get_lab_results(p_project_id STRING)
RETURNS TABLE (result_id STRING, project_id STRING, assay STRING, analyte STRING,
               sample_id STRING, value DOUBLE, unit STRING, qc_status STRING, run_date DATE)
COMMENT 'Lab-results function used by the Trey assistant (TOOL span)'
RETURN SELECT result_id, project_id, assay, analyte, sample_id, value, unit, qc_status, run_date
       FROM {FQ}.lab_results WHERE project_id = p_project_id
       ORDER BY run_date DESC LIMIT 10""")

# COMMAND ----------

# The 15 supplied questions, with the source types each answer is expected to use
S = {"P": "protocol_doc", "R": "project_registry", "L": "lab_results"}
A, T, M = "anika.rao", "tomas.ortega", "mei.lin"
questions = [
 ("Q01", "What centrifuge setting does the HEK293 passaging protocol specify?", "P", A, "s-anika-1"),
 ("Q02", "How long should HEK293 cells be exposed to trypsin during passaging?", "P", A, "s-anika-1"),
 ("Q03", "What split ratio should I use when passaging HEK293 cells?", "P", A, "s-anika-1"),
 ("Q04", "How many freeze-thaw cycles are allowed for stored samples?", "P", T, "s-tomas-1"),
 ("Q05", "What is the acceptance criterion for the ELISA standard curve?", "P", T, "s-tomas-1"),
 ("Q06", "Who leads project PRJ-104 and what is its status?", "R", T, "s-tomas-1"),
 ("Q07", "Which protocols does project PRJ-101 follow?", "R", A, "s-anika-2"),
 ("Q08", "Is project PRJ-108 currently active?", "R", M, "s-mei-1"),
 ("Q09", "What were the latest IL-6 results for project PRJ-104?", "L", T, "s-tomas-2"),
 ("Q10", "Did any qPCR runs for PRJ-108 fail QC?", "L", M, "s-mei-1"),
 ("Q11", "For PRJ-101, which passaging protocol applies and what split ratio should the "
         "team use?", "RP", A, "s-anika-2"),
 ("Q12", "Are the latest PRJ-104 ELISA results within the protocol's standard curve "
         "acceptance criterion?", "PL", T, "s-tomas-2"),
 ("Q13", "Summarise PRJ-108: lead scientist, status, latest results and the protocol they "
         "run.", "RLP", M, "s-mei-2"),
 ("Q14", "Which Ct value counts as negative in the qPCR protocol, and how many PRJ-108 "
         "samples were negative?", "PL", M, "s-mei-2"),
 ("Q15", "Give me a full briefing on PRJ-101: owner, protocols and most recent lab results.",
  "RPL", A, "s-anika-3"),
]
rows = [(q, text, ",".join(sorted(S[c] for c in codes)), f"{u}@treyresearch.example", s)
        for q, text, codes, u, s in questions]
(spark.createDataFrame(rows, "qid string, question string, expected_sources string, "
                             "user_id string, session_id string")
 .write.mode("overwrite").saveAsTable(f"{FQ}.questions"))

display(spark.sql(f"SELECT source_id, title, status, withdrawn_on FROM {FQ}.protocol_index "
                  "ORDER BY source_id"))
display(spark.sql(f"SELECT * FROM {FQ}.get_lab_results('PRJ-104')"))
