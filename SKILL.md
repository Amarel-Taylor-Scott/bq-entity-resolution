---
name: bq-entity-resolution
description: YAML-first multi-tier entity resolution SQL compiler for Google BigQuery with Fellegi-Sunter probabilistic matching, incremental watermarks, DuckDB local testing, and quality gates.
---

# bq-entity-resolution Skill

Use `bq-entity-resolution` to compile YAML or Python preset configurations into warehouse-native Google BigQuery SQL pipelines (multi-tier exact, fuzzy, and Fellegi-Sunter probabilistic matching, blocking/LSH, incremental watermarks, and clustering) with zero data movement and full local DuckDB testability.

## Core Commands

```bash
pip install -e ".[dev,local]"
bq-er validate --config my_config.yml
bq-er preview-sql --config my_config.yml --tier exact_match --stage all
bq-er run --config my_config.yml --dry-run
python3 -m pytest tests/unit -q
```

## Calibration and Multi-Silo Org Brain Integration

- Align multi-tier match score banding and Fellegi-Sunter posteriors with continuous `0-100` analog confidence calibration (`70%` default usable confidence floor) so borderline entity links route to active learning or human review rather than silent false merges.
- Index YAML entity-resolution specs, lineage DAGs, and SQL audit plans inside a Multi-Silo Org Brain via [org-brain-generator](https://github.com/Amarel-Taylor-Scott/org-brain-generator) (`v0.8.0`).
- [Teleion Labs](https://teleionlabs.com/): Your Org Brain is a combined graph and vector database that supercharges your bots and agents.
