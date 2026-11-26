# 外排归并段与稳定序位台

An offline Python and SQLite workbench for publishing ordered editions of museum transfer receipts. Each physical occurrence has an ordinal from the original transfer ledger. Two receipts can have identical keys and payloads while retaining separate identities. The records office authorizes a full register. The digest editor independently authorizes an ordinal sample for the weekly bulletin.

## Run

Use Python 3.10 or later from the checkout. The workbench uses the standard library and runs without installation or network access.

```powershell
python -B -m runsort --db transfer.sqlite demo
python -B -m runsort --db transfer.sqlite snapshot edition_manifests
python -B -m runsort --db transfer.sqlite audit
python -B -m unittest discover -s tests -t . -v
```

The demonstration imports three runs from `fixtures/transfer.json`. An incomplete plan fails before work starts. The archive job exhausts its reservation, increases it, resumes and publishes all eight occurrences. The bulletin samples ordinals divisible by three and publishes three occurrences, including both equal glass receipts. For both editions a repeated publication request finds the original manifest.

## Operator commands

Supply a JSON object as a filename or use `-` for stdin. Every `command` has a client-generated ID. Reuse the same ID to retrieve a lost decision, including a refusal. Use a fresh ID when submitting modified input or trying again after a prerequisite changes.

```powershell
python -B -m runsort --db transfer.sqlite command merge-step transfer-29 step.json
```

| Desk | Action | JSON fields |
| --- | --- | --- |
| Input | `create-dataset` | `dataset`, `rows_expected`, `spill_ceiling` |
| Input | `add-run` | `dataset`, `run`, `rows` of `{key, ordinal, payload}` |
| Input | `seal-dataset` | `dataset` |
| Merge | `check-plan` | `plan`, `dataset`, `seal`, `runs` |
| Merge | `start-merge` | `job`, `plan`, `permit`, `worker`, `reservation` |
| Merge | `reserve` | `job`, `worker`, `reservation` |
| Merge | `merge-step` | `job`, `worker`, `limit` of source rows to consume |
| Merge | `cancel-merge` | `job`, `worker` |
| Publication | `grant-full` | `permit`, `dataset`, `issuer` with value `records-office`, `worker` |
| Publication | `grant-sample` | `permit`, `dataset`, `issuer` with value `digest-editor`, `worker`, `stride`, `phase` |
| Publication | `publish-edition` | `job`, `worker` |

`rows MANIFEST --after 2 --limit 3` returns output positions 3 through 5 when present. `snapshot` with no table lists business projections. `export` writes an array of original command envelopes to stdout. Save that JSON and pass it to `replay FILE` with a fresh database. `audit` reconstructs the projections in memory and exits with a failure status when a command, receipt or row differs.

## Operational guarantees

- Keys are signed integers. An input run is ordered by `(key, ordinal)`. Sealing requires all declared ordinals to appear exactly once, including those later omitted by a sample.
- The plan fixes every run fingerprint and count. Each step reads one current row per run and buffers at most its step limit in memory. Checkpoint, output chunk and logical spill charge commit together. A budget refusal leaves the previous frontier available for retry.
- Logical spill accounting charges the ASCII canonical JSON length plus one newline per retained occurrence. A dataset ceiling bounds all active reservations. SQLite storage overhead, free pages and journaling bytes are outside that accounting.
- Publication streams the spill against input occurrence identity, expected selection cardinality, chunk checksums and the edition head. A competing job based on an obsolete head must be cancelled and replaced. The output manifest and its durable rows commit together.
- The fixture models issuer names and worker identities as trusted local inputs. Identity authentication and protection against someone rewriting an entire local ledger are outside this single-operator tool.
