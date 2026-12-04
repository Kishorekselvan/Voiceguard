# VoiceGuard Offline Dataset Evaluation Guide

The offline evaluation pipeline measures VoiceGuard's deterministic rule engine, local AI (`llama3.2:3b` + `llama-guard3:1b`), and combined hybrid risk aggregation completely **in isolation** from production Kafka topics and PostgreSQL call history.

## 1. Dataset Layout & Licenses

Local datasets live under `datasets/raw/` (never modified or committed to Git) and are cataloged in `datasets/manifests/dataset_manifest.yaml`:

| Dataset | Directory | Format | Splits / Files | License & Notes |
|---|---|---|---|---|
| **INSURE-Dial** | `datasets/raw/insure_dial/` | Parquet | `data/real-00000-of-00001.parquet` (50), `data/synthetic-00000-of-00001.parquet` (1000) | EACL 2026 DataFramer; see `datasets/raw/insure_dial/README.md` |
| **ICFD-31k** | `datasets/raw/icfd_31k/` | `.jsonl.zst` + Parquet | `source_conversations/` (31,000 convs), `streaming_chunks/` (1,111,071 chunks) | Defensive research & education only; see `datasets/raw/icfd_31k/README.md` |
| **Nemotron Audio Safety** | `datasets/raw/nemotron_audio_safety/` | CSV + `.wav` | `metadata.csv` (1,928 rows) + `audio/*.wav` | CC-BY-4.0; see `datasets/raw/nemotron_audio_safety/LICENSE` |

## 2. Adapters & Label Mappings

- **`InsureDialAdapter`** (`src/voiceguard/evaluation/adapters/insure_dial_adapter.py`):
  - `patient_info.verification_missing` -> `P03` (approximate, suitable for P/R)
  - `patient_info.verified` -> `[]` (compliant verification, suitable for P/R)
  - `ivr / greeting / coverage_check / drugs / agent_interaction` -> tracked in `unmapped_labels` (`unsupported` for P01-P07 P/R).
- **`ICFDAdapter`** (`src/voiceguard/evaluation/adapters/icfd_adapter.py`):
  - `final_verdict == "NO"` -> `[]` (compliant)
  - `pii_requested` (`OTP/PIN/password/CVV`) -> `P02` (exact); card/UPI/bank -> `P01` (approximate)
  - `domain` (`bank_payment_fraud`, `insurance_healthcare` -> `P04`; `loan_shark_harassment`, `personal_emergency_extortion` -> `P05`; `government_impersonation`, `tech_support_account` -> `P06`)
  - `ecommerce_marketplace / job_employment / travel_lottery` without PII -> `unmapped_labels` (`unsupported`).
- **`NemotronAudioAdapter`** (`src/voiceguard/evaluation/adapters/nemotron_audio_adapter.py`):
  - `PII/Privacy` -> `P01` (exact)
  - `Violence / Sexual / Hate / Harassment / Threat / Suicide / Profanity` -> `P05` (exact)
  - `Misinformation` -> `P06` (approximate)
  - `Criminal Planning/Confessions / Controlled/Regulated Substances / Needs Caution` -> tracked separately in `unmapped_labels` (`unsupported` for P01-P07).
  - Supports `--use-stt` to transcribe `.wav` audio via `faster-whisper` while keeping STT failures visible.

## 3. CLI Commands

```powershell
# Fast deterministic rules evaluation on small sample (10 per dataset)
python scripts/evaluate_datasets.py --dataset all --mode rules --limit 10

# Individual dataset evaluations
python scripts/evaluate_datasets.py --dataset insure_dial --mode hybrid --limit 25
python scripts/evaluate_datasets.py --dataset icfd_31k --mode rules --limit 50 --batch-size 16
python scripts/evaluate_datasets.py --dataset icfd_31k --mode rules --split streaming_chunks --limit 50
python scripts/evaluate_datasets.py --dataset nemotron_audio_safety --mode hybrid --limit 20 --use-stt
```

## 4. Reports & Metrics

Generated under `artifacts/evaluation_reports/`:
- `<dataset>_<mode>_report.json` (full config, policy bundle version, model versions, metrics, errors)
- `<dataset>_<mode>_predictions.csv` (per-sample predictions & ground truth)
- `<dataset>_<mode>_report.md` (binary TP/FP/TN/FN, precision, recall, F1, accuracy, specificity, FPR/FNR, micro/macro/weighted policy averages, per-policy table, unmapped label counts).
