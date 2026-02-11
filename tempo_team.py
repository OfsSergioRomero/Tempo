"""
Sync Tempo team memberships and weekly workload to PostgreSQL (aso.tempo_team_users).
Uses same .env as Tempo.py: TEMPO_*, JIRA_*, DB_*, TEMPO_TEAMS.
Run from repo root: python -m Tempo.tempo_team
"""
from __future__ import annotations

import json
import os
import time
from datetime import date, datetime, timedelta

import psycopg2
import requests
from psycopg2.extras import execute_batch

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

# =========================
# Config from env
# =========================
_REQUIRED = (
    "TEMPO_API_TOKEN",
    "TEMPO_API_BASE_URL",
    "JIRA_EMAIL",
    "JIRA_API_TOKEN",
    "JIRA_REST_BASE_URL",
    "JIRA_REST_API_PATH",
    "DB_HOST",
    "DB_NAME",
    "DB_USER",
    "DB_PASSWORD",
    "DB_PORT",
    "TEMPO_TEAMS",
)


def _get_config():
    values = {k: os.environ.get(k, "").strip() for k in _REQUIRED}
    missing = [k for k in _REQUIRED if not values[k]]
    if missing:
        raise SystemExit(
            f"Missing required env vars (set in .env or environment): {', '.join(missing)}"
        )
    try:
        teams = json.loads(values["TEMPO_TEAMS"])
    except json.JSONDecodeError as e:
        raise SystemExit(f"TEMPO_TEAMS must be valid JSON: {e}")
    if not isinstance(teams, list):
        raise SystemExit("TEMPO_TEAMS must be a JSON array of team objects with 'name' and 'id'")

    tempo_base = values["TEMPO_API_BASE_URL"].rstrip("/")
    # Tempo API v4 paths live under /4
    tempo_base_v4 = tempo_base if "/4" in tempo_base else f"{tempo_base}/4"
    return {
        "tempo_token": values["TEMPO_API_TOKEN"],
        "tempo_base": tempo_base_v4,
        "jira_email": values["JIRA_EMAIL"],
        "jira_api_token": values["JIRA_API_TOKEN"],
        "jira_base_url": values["JIRA_REST_BASE_URL"].rstrip("/"),
        "jira_api_path": values["JIRA_REST_API_PATH"].rstrip("/"),
        "db": {
            "host": values["DB_HOST"],
            "dbname": values["DB_NAME"],
            "user": values["DB_USER"],
            "password": values["DB_PASSWORD"],
            "port": int(values["DB_PORT"]),
        },
        "teams": teams,
    }


# Throttle: Tempo ~5 req/s
TEMPO_SLEEP_SECONDS = 0.25
JIRA_NAME_CACHE: dict[str, str] = {}
WORKLOAD_CACHE: dict[tuple[str, str, str], float] = {}  # (account_id, week_from, week_to) -> hours


# =========================
# Helpers
# =========================
def tempo_get(path: str, base: str, token: str, params=None, retries: int = 5):
    url = f"{base}{path}"
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    last_err = None
    for i in range(retries):
        try:
            r = requests.get(url, headers=headers, params=params, timeout=60)
            if r.status_code == 429:
                wait = int(r.headers.get("Retry-After", "2"))
                time.sleep(wait)
                continue
            r.raise_for_status()
            time.sleep(TEMPO_SLEEP_SECONDS)
            return r.json()
        except Exception as e:
            last_err = e
            time.sleep(2 ** i)
    raise RuntimeError(f"Tempo GET failed for {url}: {last_err}")


def jira_get_user_display_name(config: dict, account_id: str) -> str:
    if account_id in JIRA_NAME_CACHE:
        return JIRA_NAME_CACHE[account_id]
    url = f"{config['jira_base_url']}{config['jira_api_path']}/user"
    auth = (config["jira_email"], config["jira_api_token"])
    params = {"accountId": account_id}
    headers = {"Accept": "application/json"}
    r = requests.get(url, headers=headers, params=params, auth=auth, timeout=60)
    r.raise_for_status()
    data = r.json()
    name = data.get("displayName") or account_id
    JIRA_NAME_CACHE[account_id] = name
    return name


def current_week_monday_sunday(today: date) -> tuple[date, date]:
    start = today - timedelta(days=today.weekday())
    end = start + timedelta(days=6)
    return start, end


def parse_required_seconds(user_schedule_json) -> int:
    if user_schedule_json is None:
        return 0
    if isinstance(user_schedule_json, dict) and "requiredSeconds" in user_schedule_json:
        try:
            return int(user_schedule_json.get("requiredSeconds") or 0)
        except Exception:
            return 0
    items = None
    if isinstance(user_schedule_json, dict) and "results" in user_schedule_json:
        items = user_schedule_json.get("results")
    elif isinstance(user_schedule_json, list):
        items = user_schedule_json
    elif isinstance(user_schedule_json, dict):
        for k in ("days", "values", "schedule", "periods"):
            if k in user_schedule_json and isinstance(user_schedule_json[k], list):
                items = user_schedule_json[k]
                break
    if not items:
        return 0
    total = 0
    for it in items:
        if not isinstance(it, dict):
            continue
        rs = it.get("requiredSeconds")
        if rs is None:
            rs = (it.get("required") or {}).get("seconds")
        try:
            total += int(rs or 0)
        except Exception:
            pass
    return total


def get_weekly_workload_hours(
    config: dict, account_id: str, week_from: date, week_to: date
) -> float:
    cache_key = (account_id, week_from.isoformat(), week_to.isoformat())
    if cache_key in WORKLOAD_CACHE:
        return WORKLOAD_CACHE[cache_key]
    params = {"from": week_from.isoformat(), "to": week_to.isoformat()}
    data = tempo_get(
        f"/user-schedule/{account_id}",
        config["tempo_base"],
        config["tempo_token"],
        params=params,
    )
    required_seconds = parse_required_seconds(data)
    hours = required_seconds / 3600.0
    WORKLOAD_CACHE[cache_key] = hours
    return hours


def get_team_memberships(config: dict, team_id: int):
    return tempo_get(
        f"/team-memberships/team/{team_id}",
        config["tempo_base"],
        config["tempo_token"],
    )


# =========================
# Main
# =========================
def main():
    config = _get_config()
    today = date.today()
    week_from, week_to = current_week_monday_sunday(today)

    conn = psycopg2.connect(**config["db"])
    cur = conn.cursor()
    rows = []

    for team in config["teams"]:
        team_id = team["id"]
        team_name = team["name"]
        data = get_team_memberships(config, team_id)
        memberships = data.get("results") if isinstance(data, dict) else data
        memberships = memberships or []

        for m in memberships:
            member_obj = m.get("member", {}) or {}
            jira_id = member_obj.get("accountId")
            role_name = (m.get("role") or {}).get("name")
            commitment = m.get("commitmentPercent")

            if not jira_id or not role_name:
                continue

            engineer_name = jira_get_user_display_name(config, jira_id)
            weekly_workload_hours = get_weekly_workload_hours(
                config, jira_id, week_from, week_to
            )
            rows.append((
                engineer_name,
                team_name,
                jira_id,
                role_name,
                commitment,
                weekly_workload_hours,
            ))

    sql = """
        INSERT INTO aso.tempo_team_users (
            engineer_name,
            team_name,
            jira_id,
            role_name,
            commitment_pct,
            weekly_workload_hours
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (team_name, jira_id)
        DO UPDATE SET
            engineer_name = EXCLUDED.engineer_name,
            role_name = EXCLUDED.role_name,
            commitment_pct = EXCLUDED.commitment_pct,
            weekly_workload_hours = EXCLUDED.weekly_workload_hours,
            fetched_at = now();
    """
    execute_batch(cur, sql, rows, page_size=500)
    conn.commit()
    cur.close()
    conn.close()

    print(
        f"Inserted/updated {len(rows)} rows. "
        f"Workload week: {week_from.isoformat()} -> {week_to.isoformat()}"
    )


if __name__ == "__main__":
    main()
