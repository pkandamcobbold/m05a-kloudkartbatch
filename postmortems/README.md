# Post-mortems

One file per incident, written within a day, named `YYYY-MM-DD-<what-happened>.md`. The instructor's drills had not been
confirmed, so the project owner ran both as practice on the full history. The rehearsals in
[rehearse.txt](../evidence/rehearse.txt) are planned tests on the practice data, not incidents.

| Date | Incident | Post-mortem |
|---|---|---|
| 19 December 2026 | drill 1: a month run killed while it wrote | [2026-12-19-killed-month-run.md](2026-12-19-killed-month-run.md) |
| 19 December 2026 | drill 2: a new export with a renamed column | [2026-12-19-changed-column.md](2026-12-19-changed-column.md) |

A post-mortem describes what happened and what will change. It names roles and systems, never a guilty person.

| Section | What it answers |
|---|---|
| Timeline | what happened at which time (GMT), from the first sign to the recovery |
| Effect on Nana's numbers | which figures were wrong or missing, for how long, and who could have seen them |
| How it was noticed | by a check, by the log, or by a person |
| The runbook | which steps of [recovery.md](../runbooks/recovery.md) worked, and which were wrong or missing |
| Why it could happen | all conditions that had to come together, not one cause |
| Actions | what was changed, with a link to the change |

A report may add a short header, a section on what was done to the system, and earlier tries of the same drill.
