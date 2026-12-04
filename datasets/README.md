# Dataset Integration Guide

VoiceGuard **does not** download external datasets automatically and **does not** fabricate dataset records or benchmark scores.

## Implemented Adapter Interfaces

1. **ICFD-31k** (`datasets/adapters/icfd_31k.py`)
2. **INSURE-Dial** (`datasets/adapters/insure_dial.py`)
3. **NVIDIA Nemotron Content Safety Audio Dataset** (`datasets/adapters/nemotron_safety_audio.py`)

Each adapter implements `DatasetAdapter` (`datasets/adapters/base.py`) to normalize locally stored JSONL records into `TranscriptEventIn` objects with dataset-specific label mappings.

## Pre-Import Governance Checklist

Before importing any external dataset:
1. Inspect the official license and acceptable-use restrictions.
2. Review the dataset card, file formats, speaker tags, and label definitions (these three datasets are **not** semantically interchangeable).
3. Keep raw audio files and restricted datasets in `data/raw/` (git-ignored).
4. Note that raw audio ASR transcription is represented only as a typed boundary (`AudioSegmentMetadata`) and is not implemented in this prototype.
