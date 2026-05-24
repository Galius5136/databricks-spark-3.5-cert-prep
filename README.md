# databricks-spark-3.5-cert-prep

A study system for the **Databricks Certified Associate Developer for Apache Spark 3.5** exam (Python track), built as a set of Claude Code / agent skills.

## What this is

5 interconnected agent skills that together cover every objective on the Oct 2025 exam guide:

| Skill | Coverage | Anchor |
|---|---|---|
| **[`apache-spark`](skills/apache-spark/)** | Exam Sections 1–5 (Architecture, DataFrames, Spark SQL, Tuning, Structured Streaming) | Learning Spark 2nd Edition (Damji et al.) — Spark 3.0 baseline + 3.5 extensions for date functions, accumulators, broadcast variables, logging |
| **[`spark-connect`](skills/spark-connect/)** | Exam Section 6 (Spark Connect) | Apache Spark 3.5 official docs |
| **[`pandas-on-spark`](skills/pandas-on-spark/)** | Exam Section 7 objective 1 (Pandas API on Spark advantages) | Apache Spark 3.5 official docs |
| **[`spark-3.5-updates`](skills/spark-3.5-updates/)** | Exam Section 7 objective 2 (Pandas UDF) + new built-ins 3.3–3.5 (Sec 3) + AQE evolution (Sec 4) | Apache Spark 3.5 official docs + Databricks engineering blog |
| **[`spark-cert-3.5`](skills/spark-cert-3.5/)** | Meta-orchestrator that coordinates the 4 sub-skills (workflows: study / quiz / mock-exam / progress / weak-spots / gap-check) | — |

Each sub-skill follows the same structure:

```
<skill-name>/
├── SKILL.md           ← entry point with core frameworks + topic index + sources URLs
├── chapters/          ← topic deep-dives
├── glossary.md        ← alphabetical terms
├── patterns.md        ← when/how/trade-offs for concrete techniques
└── cheatsheet.md      ← single-page exam reference
```

## How to use

### As Claude Code skills

Symlink or copy `skills/<skill-name>/` into your `~/.claude/skills/` directory. The skills auto-register and become invocable by name.

Recommended workflow (via the meta-skill):

```
"let's study Spark"        → spark-cert-3.5 activates → guided session
"quiz on AQE"              → multi-source quiz drawn from apache-spark + spark-3.5-updates
"mock exam"                → 45-question practice exam, scored, with section breakdown
"what do I still need to study?"  → progress check
"gap-check"                → confirms each exam objective has skill coverage
```

The orchestrator writes session state to `~/spark-cert/progress.md` (template provided as `progress.template.md`).

### As plain study material

The markdown files are readable on their own. Start from each skill's `SKILL.md` and follow the chapter index.

## Sources & attribution

This system is built on top of, and gives full credit to, the following sources:

- **Damji, Wenig, Das, Lee — _Learning Spark, 2nd Edition_ (O'Reilly, 2020)**: the `apache-spark` skill is a study companion derived from the book's structure and content. It is NOT a replacement — readers serious about learning Spark should buy the book. ISBN 978-1492050049.
- **Apache Spark 3.5 official documentation** (Apache 2.0 License): basis for `spark-connect`, `pandas-on-spark`, and `spark-3.5-updates` skills.
- **Databricks engineering blog**: supplementary context on Spark 3.x evolution.

This repository is a **personal study system**. The skill contents are high-level summaries, mental models, anti-patterns, and code examples synthesized for exam preparation. They are not, and cannot substitute, the original learning materials.

The exact URLs used to build each custom skill are listed in the `## Sources` section of each `SKILL.md`. Anyone can re-fetch them to regenerate or extend the content.

If you are a rights holder and have concerns, please open an issue and I will address them promptly.

## License

[MIT](LICENSE) for the synthesized skill content in this repository. Original source materials retain their respective licenses (Apache 2.0 for Spark docs; Databricks blog content remains Databricks copyright).

## Status

The skills are exam-targeted for the **Oct 30, 2025** version of the exam guide. Every objective in the guide is mapped to at least one skill (verified via the orchestrator's `gap-check` workflow). Anything Spark 4.x is explicitly out of scope and marked as such throughout.
