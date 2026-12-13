---
tags: [odi-to-dbt]
max_turns: 40
timeout_seconds: 900
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

I've got an ODI 12c SmartExport of one of our mappings (odi_single_mapping_join.xml). Can you turn it into dbt models for DuckDB? Put the dbt project in ./dbt_proj.

Input files: odi_single_mapping_join.xml
