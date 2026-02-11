# Tempo worklogs sync

**Runtime:** Python 3.9+

Sync Tempo worklogs to PostgreSQL. Idempotent: re-runs skip duplicates (by `data_hash`).

## Files in this folder

| File | Description |
|------|-------------|
| **Tempo.py** | Sync script. Run with `python -m Tempo.Tempo` from repo root. |
| **tempo_team.py** | Sync Tempo team memberships and weekly workload to `aso.tempo_team_users`. Uses same `.env`. Run with `python -m Tempo.tempo_team`. |
| **.env.example** | Template for required env vars. Copy to `.env` and fill in. |
| requirements.txt | Python dependencies for Tempo.py. |
| requirements-dev.txt | Dev dependencies (pytest) for tests. |
| README.md | This file. |
| TEMPO_IMPROVEMENT_PLAN.md | Implementation plan and feedback notes. |
| tests/ | Unit tests for Tempo.py. |

## Setup

From the **repository root** (using root or Tempo requirements):

```bash
pip install -r Tempo/requirements.txt
# Optional: for tests
pip install -r Tempo/requirements-dev.txt
```

Or from the **Tempo folder** (self-contained):

```bash
cd Tempo
pip install -r requirements.txt
pip install -r requirements-dev.txt   # optional, for tests
```

Copy `Tempo/.env.example` to `.env` in the **repository root** (or in `Tempo/` if you run from there). The script loads `.env` via `python-dotenv`. Fill in all values; there are no built-in defaults—missing required variables cause an error listing what to set.

## Credentials

All of the following are required for a full sync. Do not commit `.env` (it is in `.gitignore`).

| Variable | Description |
|----------|-------------|
| **Tempo** | |
| `TEMPO_API_TOKEN` | Tempo API token |
| `TEMPO_API_BASE_URL` | Tempo API base URL (e.g. `https://api.tempo.io`) |
| `TEMPO_WORKLOGS_PATH` | Worklogs path (e.g. `/4/worklogs/team`) |
| `TEMPO_TEAMS` | JSON array of team objects. Must be **one line**. Example: `[{"name":"Team A","id":8},{"name":"Team B","id":9}]` |
| **Jira** | |
| `JIRA_EMAIL` | Jira user email |
| `JIRA_API_TOKEN` | Jira API token |
| `JIRA_REST_BASE_URL` | Jira instance URL (e.g. `https://your-instance.atlassian.net`) |
| `JIRA_REST_API_PATH` | Jira REST path (e.g. `/rest/api/3`) |
| **PostgreSQL** | |
| `DB_HOST` | Database host |
| `DB_NAME` | Database name |
| `DB_USER` | Database user |
| `DB_PASSWORD` | Database password |
| `DB_PORT` | Database port (integer) |

If any required variable is missing or empty, the script exits with an error listing the variables to set.

## Connection tests

You can test credentials without running a full sync. Only the env vars needed for the test are required.

| Flag | What is tested | Env vars required |
|------|----------------|-------------------|
| `--test-db` | Database connection (with a 10s timeout) | `DB_*` |
| `--test-jira` | Jira credentials (calls `/myself`) | `JIRA_*` |
| `--test-tempo` | Tempo token (one worklog request) | `TEMPO_*` (including `TEMPO_TEAMS`) |
| `--test-connections` | All of the above | All |

Examples:

```bash
# Test only Jira (no Tempo or DB vars needed)
python -m Tempo.py --test-jira

# Test all three
python -m Tempo.py --test-connections
```

Exit code is 0 only if every requested check succeeds.

## Usage

From the **repository root**:

```bash
# Show help
python -m Tempo.py --help

# Or run the script directly
python Tempo/Tempo.py --help

# Default: sync worklogs until yesterday
python -m Tempo.py

# Dry run (fetch and parse only; no DB insert)
python -m Tempo.py --dry-run

# Custom end date and batch size
python -m Tempo.py --end-date 2025-01-20 --batch-size 200

# Limit runtime and reduce noise
python -m Tempo.py --max-runtime 3600 --quiet

# Sync Tempo team memberships and weekly workload (aso.tempo_team_users)
python -m Tempo.tempo_team

# Run unit tests (requires: pip install -r Tempo/requirements-dev.txt)
pytest Tempo/tests/ -v
```

## Options

- `--end-date` – End date for worklogs (YYYY-MM-DD). Default: yesterday.
- `--batch-size` – DB insert batch size.
- `--dry-run` – Fetch and parse only; do not insert.
- `--max-runtime SECONDS` – Exit gracefully after this many seconds.
- `--no-parallel-teams` – Fetch Tempo teams sequentially.
- `--test-db` – Test database connection only, then exit.
- `--test-jira` – Test Jira credentials only, then exit.
- `--test-tempo` – Test Tempo credentials only, then exit.
- `--test-connections` – Test DB, Jira, and Tempo, then exit.
- `--verbose` / `-v` – Debug logging.
- `--quiet` / `-q` – Only warnings and errors.

## Tests

From the **repository root**:

```bash
pytest Tempo/tests/ -v
```

## Idempotency

Re-running the script is safe. Inserts use `ON CONFLICT (data_hash) DO NOTHING`, so duplicate worklogs are skipped.
