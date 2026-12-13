---
tags: [informatica-to-dbt]
max_turns: 40
timeout_seconds: 900
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

The generated packages.yml for our inf2dbt project points at vendor/ folders, which is ugly. Switch it to dbt hub packages (--packages-mode hub) and run dbt deps so we get the latest dbt_utils.
