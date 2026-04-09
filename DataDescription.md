# Data Description — Consensus Data for Prompt Convergence Detection

## Overview

This document describes the schema, structure, and semantics of the consensus dataset used as input for the Prompt Convergence Detection pipeline. The data captures the comparison between LLM-generated (automated) answers and human-annotated (manual) answers for parameters evaluated across TGPT workflows. Each record represents a single parameter evaluation on a specific case, enabling measurement of prompt accuracy at the parameter-label level.

## Source

- **File:** `new_consensus_sample_data.tsv` (TSV format, tab-delimited)
- **Total Records:** 224,079
- **Total Columns:** 33
- **ETL Run Date:** 2026-04-08
- **Data Date Range:** 2026-03-22 to 2026-03-28
- **Source Systems:** Photon, TGPT, Audit Central

## Data Structure

The dataset is a flat, denormalized table where each row represents one parameter evaluation for one case element. A single case can have multiple rows (one per parameter evaluated). The data is sorted by `approximatecreationdatetime`.

### Grain

One row = one LLM parameter evaluation for one case element (UOW).

### Key Relationships

```
case (caseid)
  └── case_element (caseelementid) — a unit of work within a case
        └── workplan_instance (workplaninstanceid) — the workflow definition applied
              └── parameter evaluation (llm_paramtername) — one per parameter
                    ├── LLM answer (llm_answer)
                    ├── Manual answer (login_input)
                    └── Consensus flag (consensus: 1=match, 0=mismatch)
```

---

## Column Reference

### Time Dimensions

| # | Column | Type | Nulls | Description |
|---|--------|------|-------|-------------|
| 1 | `year` | INT | 0% | Calendar year of the record (e.g., 2026) |
| 2 | `qtr` | STRING | 0% | Calendar quarter (e.g., "2026 Q1") |
| 3 | `mth` | STRING | 0% | Calendar month (e.g., "2026 / 03") |
| 4 | `week` | STRING | 0% | Calendar week (e.g., "2026 Week 13") |

### Queue & Organizational Dimensions

| # | Column | Type | Nulls | Description |
|---|--------|------|-------|-------------|
| 5 | `queue_marketplace` | STRING | 0% | Amazon marketplace code. 23 values: AE, AU, BE, BR, CA, COM, DE, EG, ES, FR, IE, IN, IT, JP, MX, NL, PL, SA, SE, SG, TR, UK, ZA |
| 6 | `queue_group` | STRING | 0% | Operational queue group identifier (48 unique). Represents the team/workflow queue processing the case (e.g., "trms-pi-claims-otc-diff-freshclaims") |
| 7 | `function_name` | STRING | 0% | Business function. 4 values: OTC (Order-to-Cash), RA (Rights Assurance), Auth-Gating, RC_CFM (Regulatory Compliance / CFM) |
| 8 | `category` | STRING | 0% | Business category. 9 values: Internal, Claims, NoticeofInfringement, NPG, Food Safety, POE Gating, Product Safety, NonInfringement, Non POE Gating |
| 9 | `sub_category` | STRING | 0% | Sub-category within the business category. 15 values (e.g., CS Transfers, Photon, Infringement Complaints, Gating Approval, CFM) |
| 10 | `case_queue` | STRING | 0% | Full queue email address (312 unique). Combines queue_group with marketplace domain (e.g., "trms-pi-claims-otc-diff-freshclaims@amazon.de") |

### Case & Work Plan Identifiers

| # | Column | Type | Nulls | Description |
|---|--------|------|-------|-------------|
| 11 | `caseid` | INT | 0% | Unique case identifier (18,022 unique). Represents a single customer/seller case being evaluated |
| 12 | `caseelementid` | STRING | 0% | Unique case element identifier (25,448 unique). Format: `{caseid}:UOW/{hash}`. Represents a unit of work (UOW) within a case |
| 13 | `workplaninstanceid` | STRING | 0% | UUID of the workplan instance (18,253 unique). Links to the specific workflow definition applied to this case |
| 14 | `fuzzy_wp_id` | STRING | 0% | Versioned workplan ID (18,723 unique). Format: `{workplaninstanceid}_{version}`. Used for fuzzy matching across workplan versions |
| 15 | `definition_name` | STRING | 0% | Name of the workflow definition (25 unique). Identifies which evaluation template was used (e.g., "argus_uow_trms_pi_uw_otc_muckout_related_claim_check") |

### Parameter Identification

| # | Column | Type | Nulls | Description |
|---|--------|------|-------|-------------|
| 16 | `parameter_group` | STRING | 0% | Parameter group name (124 unique). The base parameter name without the `_llm_answer` suffix (e.g., "muckout_related_claim_check_bool") |
| 17 | `llm_paramtername` | STRING | 0% | Full LLM parameter name (124 unique). The parameter being evaluated, with `_llm_answer` suffix (e.g., "muckout_related_claim_check_bool_llm_answer"). **This is the primary parameter identifier used in convergence detection** |
| 18 | `llm_parametertype` | STRING | 0% | Data type of the parameter. 2 values: STRING (80.4%), BOOLEAN (19.6%) |

### LLM (Automated) Answer Fields

| # | Column | Type | Nulls | Description |
|---|--------|------|-------|-------------|
| 19 | `llm_stringvalue` | STRING | 19.6% | The raw string value returned by the LLM. Null when the parameter type is BOOLEAN. May contain special values: "STRING_VALUE_MISSING", "llm_value_missing" |
| 20 | `llm_boolvalue` | STRING | 80.4% | The boolean value returned by the LLM. Null when the parameter type is STRING. Values: True, False |
| 21 | `llm_numbervalue` | FLOAT | 100% | Numeric value returned by the LLM. Currently always null in this dataset — reserved for future numeric parameter types |
| 22 | `llm_answer` | STRING | 0% | **Consolidated LLM answer** (185 unique values). The unified answer field combining string/bool/number values into a single comparable value. **This is the "label" used in convergence detection** — convergence is tracked per (parameter, label) pair |
| 23 | `llm_reason` | STRING | 9.1% | The LLM's reasoning/explanation for its answer. Free-text field containing the model's chain-of-thought justification. Can be lengthy (multiple sentences). Null when the LLM did not provide reasoning |

### Manual (Human) Answer Fields

| # | Column | Type | Nulls | Description |
|---|--------|------|-------|-------------|
| 24 | `login_parametername` | STRING | 0% | The parameter name as seen by the human annotator (124 unique). Matches `parameter_group` — the base name without `_llm_answer` suffix |
| 25 | `login_input` | STRING | 0% | **The human-annotated (manual) answer** (181 unique values). This is the ground truth value provided by the human reviewer. Compared against `llm_answer` to determine consensus |
| 26 | `manual_caseelementid` | STRING | 0% | Case element ID of the manual annotation (25,195 unique). Format: `{caseid}:UOW/{hash}`. May differ from `caseelementid` when the manual annotation was performed on a different UOW for the same case |

### Comparison & Quality Flags

| # | Column | Type | Nulls | Description |
|---|--------|------|-------|-------------|
| 27 | `llm_null` | INT | 0% | Flag indicating the LLM answer is null/missing. Values: 0 (answer present), 1 (answer missing). In this dataset, always 0 |
| 28 | `input_null` | INT | 0% | Flag indicating the manual input is null/missing. Values: 0 (input present), 1 (input missing). In this dataset, always 0 |
| 29 | `consensus` | INT | 0% | **The primary outcome variable.** 1 = LLM answer matches manual answer (match), 0 = LLM answer does not match manual answer (mismatch). Distribution: 71.3% match, 28.7% mismatch. **This is the field used to compute mismatch rate in convergence detection** |
| 30 | `is_guardrail_hit` | FLOAT | 100% | Flag indicating whether a guardrail was triggered. Currently always null in this dataset — reserved for future guardrail tracking |

### ETL & Timestamp Fields

| # | Column | Type | Nulls | Description |
|---|--------|------|-------|-------------|
| 31 | `etl_run_date` | STRING | 0% | Date the ETL pipeline ran to produce this data (e.g., "2026-04-08"). Single value in this dataset |
| 32 | `uow_completed_at` | STRING | 0% | Timestamp when the unit of work was completed (25,447 unique). Format: `YYYY-MM-DD HH:MM:SS.SSS`. Represents when the human annotation was finalized |
| 33 | `approximatecreationdatetime` | STRING | 0% | Timestamp of record creation (25,447 unique). Format: `YYYY-MM-DD HH:MM:SS.SSSSSS`. **This is the timestamp used for chronological ordering in convergence detection** — records are sorted by this field before being assigned to volume intervals |

---

## Key Columns for Convergence Detection

The convergence detection algorithm uses a subset of columns. The mapping to algorithm concepts:

| Algorithm Concept | Column | Usage |
|---|---|---|
| Parameter | `llm_paramtername` | Group-by key — identifies which prompt parameter is being evaluated |
| Label | `llm_answer` | Group-by key — the specific answer value (convergence is tracked per label) |
| Consensus | `consensus` | Outcome variable — 1=match, 0=mismatch. Mismatch rate = `avg(1 - consensus)` |
| Chronological Order | `approximatecreationdatetime` | Sort key — records are ordered by this timestamp before interval assignment |
| Volume Interval | Derived | Computed as `ceil(row_number / 30)` within each (parameter, label) group |

### Columns Excluded from Convergence Detection

The following columns provide context but are not used in the convergence algorithm:

- `llm_reason` — LLM reasoning text (useful for audit/debugging, not for convergence math)
- `login_input` — Manual answer (already captured in `consensus` comparison)
- `llm_stringvalue`, `llm_boolvalue`, `llm_numbervalue` — Raw typed values (consolidated in `llm_answer`)
- `is_guardrail_hit` — Currently null; reserved for future use
- `llm_null`, `input_null` — Quality flags (all 0 in current data)

---

## Data Quality Notes

| Aspect | Observation |
|---|---|
| Completeness | All 33 columns present. Two columns are entirely null: `llm_numbervalue`, `is_guardrail_hit` |
| Special Values | `llm_answer` may contain "STRING_VALUE_MISSING" or "llm_value_missing" — these are filtered out before convergence analysis as they represent LLM failures, not valid labels |
| Duplicates | `caseelementid` has 25,448 unique values across 224,079 rows — a single case element can have multiple parameter evaluations |
| Date Coverage | 7 days (2026-03-22 to 2026-03-28). Single ETL run date (2026-04-08) |
| Consensus Balance | 71.3% match / 28.7% mismatch overall. Varies significantly by parameter and label |
| Parameter Type Split | 80.4% STRING parameters, 19.6% BOOLEAN parameters |
| Marketplace Coverage | 23 marketplaces. COM (US) and DE are the highest volume |

---

## Sample Record

```
year:                          2026
qtr:                           2026 Q1
mth:                           2026 / 03
week:                          2026 Week 13
queue_marketplace:             IT
queue_group:                   trms-pi-claims-cs-escalation-claims
function_name:                 OTC
category:                      Internal
sub_category:                  CS Transfers
case_queue:                    trms-pi-claims-cs-escalation-claims@amazon.it
caseid:                        12252485742
caseelementid:                 12252485742:UOW/zfitiuxTNb2_NrPzO8UQJw
workplaninstanceid:            8ae0168b-ff37-4554-85fe-1cab9d7cd503
fuzzy_wp_id:                   8ae0168b-ff37-4554-85fe-1cab9d7cd503_1
definition_name:               argus_uow_trms_pi_uw_otc_muckout_related_claim_check
parameter_group:               muckout_related_claim_check_bool
llm_paramtername:              muckout_related_claim_check_bool_llm_answer
llm_parametertype:             STRING
llm_stringvalue:               false
llm_boolvalue:                 (null)
llm_numbervalue:               (null)
llm_answer:                    false
llm_reason:                    "after systematically scanning through all events..."
login_parametername:           muckout_related_claim_check_bool
login_input:                   false
manual_caseelementid:          12252485742:UOW/McUqDK4_ORW_XQ9Oi61DdA
llm_null:                      0
input_null:                    0
consensus:                     1
is_guardrail_hit:              (null)
etl_run_date:                  2026-04-08
uow_completed_at:              2026-03-22 08:50:21.396
approximatecreationdatetime:   2026-03-22 08:50:21.426344
```

---

## Usage in PySpark (Cradle)

```python
# Load
df = spark.read.csv("s3://bucket/path/consensus_data.tsv", sep="\t", header=True, inferSchema=True)

# Filter valid records for convergence analysis
df = df.filter(
    (F.col("llm_paramtername").isNotNull()) &
    (F.col("llm_answer").isNotNull()) &
    (~F.col("llm_answer").isin("STRING_VALUE_MISSING", "llm_value_missing"))
)

# Key columns for convergence
# - Group by: llm_paramtername, llm_answer
# - Sort by: approximatecreationdatetime
# - Measure: consensus (1=match, 0=mismatch)
```
