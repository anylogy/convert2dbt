---
tags: [informatica-to-dbt]
max_turns: 40
timeout_seconds: 900
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

Before we plan migration waves, I need an inventory of these two PowerCenter exports (hhs_comptime.xml, hhs_pay_calendar.xml) using the session log opb_sess_task_log.csv: which mappings are dormant, how complex each one is, and which ones can't go to dbt directly. Don't generate any dbt code yet.

Input files: hhs_comptime.xml, hhs_pay_calendar.xml, opb_sess_task_log.csv
