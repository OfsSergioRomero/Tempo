"""
Tempo worklogs sync: fetch from Tempo API, enrich with Jira, insert into PostgreSQL.
Requires Python 3.9+. Run with: python -m Tempo.Tempo --help (from repo root) or python Tempo/Tempo.py
Credentials: set env vars (TEMPO_API_TOKEN, JIRA_EMAIL, JIRA_API_TOKEN, DB_*) or use .env in repo root.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Set, Tuple

import psycopg2
from psycopg2.extras import execute_batch
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

try:
    from tqdm import tqdm
except ImportError:
    def tqdm(iterable, **kwargs):
        return iterable

# --- Constants (operational only; URLs/teams come from env) ---
HTTP_CONNECT_TIMEOUT = 10
HTTP_READ_TIMEOUT = 30
DB_CONNECT_TIMEOUT = 10
DEFAULT_BATCH_SIZE = 500
DEFAULT_PARALLEL_WORKERS = 10
MIN_PYTHON_VERSION = (3, 9)

# --- Logging ---
logger = logging.getLogger(__name__)


def _mask_secret(s: Optional[str], visible: int = 4) -> str:
    if not s or len(s) <= visible:
        return "***"
    return "*" * (len(s) - visible) + s[-visible:]


def configure_logging(verbose: bool = False, quiet: bool = False) -> None:
    level = logging.DEBUG if verbose else (logging.WARNING if quiet else logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stderr,
    )
    if quiet:
        logging.getLogger("urllib3").setLevel(logging.WARNING)


# --- Config from env ---
_REQUIRED_ENV_VARS = (
    "TEMPO_API_TOKEN",
    "TEMPO_API_BASE_URL",
    "TEMPO_WORKLOGS_PATH",
    "TEMPO_TEAMS",
    "JIRA_EMAIL",
    "JIRA_API_TOKEN",
    "JIRA_REST_BASE_URL",
    "JIRA_REST_API_PATH",
    "DB_HOST",
    "DB_NAME",
    "DB_USER",
    "DB_PASSWORD",
    "DB_PORT",
)


def _parse_teams_json(raw: str) -> List[Dict[str, Any]]:
    """Parse TEMPO_TEAMS env var: JSON array of { \"name\": str, \"id\": int }."""
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as e:
        logger.error("TEMPO_TEAMS must be valid JSON: %s", e)
        sys.exit(1)
    if not isinstance(data, list):
        logger.error("TEMPO_TEAMS must be a JSON array of team objects")
        sys.exit(1)
    teams: List[Dict[str, Any]] = []
    for i, item in enumerate(data):
        if not isinstance(item, dict):
            logger.error("TEMPO_TEAMS[%s] must be an object with \"name\" and \"id\"", i)
            sys.exit(1)
        name = item.get("name")
        id_val = item.get("id")
        if name is None or id_val is None:
            logger.error(
                "TEMPO_TEAMS[%s] must have \"name\" and \"id\" (e.g. {\"name\": \"MyTeam\", \"id\": 8})",
                i,
            )
            sys.exit(1)
        try:
            team_id = int(id_val)
        except (TypeError, ValueError):
            logger.error("TEMPO_TEAMS[%s].id must be an integer", i)
            sys.exit(1)
        teams.append({"name": str(name), "id": team_id})
    return teams


def get_config() -> Dict[str, Any]:
    """Load config from environment. No defaults; missing required vars cause exit with error."""
    values = {k: os.environ.get(k, "").strip() for k in _REQUIRED_ENV_VARS}
    missing = [k for k in _REQUIRED_ENV_VARS if not values[k]]

    if missing:
        logger.error(
            "The .env file is missing required information. Set the following variables: %s",
            ", ".join(missing),
        )
        sys.exit(1)

    try:
        db_port = int(values["DB_PORT"])
    except ValueError:
        logger.error("DB_PORT must be a valid integer, got: %s", values["DB_PORT"] or "(empty)")
        sys.exit(1)

    teams = _parse_teams_json(values["TEMPO_TEAMS"])

    return {
        "tempo_api_token": values["TEMPO_API_TOKEN"],
        "tempo_base_url": values["TEMPO_API_BASE_URL"],
        "tempo_worklogs_path": values["TEMPO_WORKLOGS_PATH"],
        "teams": teams,
        "jira_email": values["JIRA_EMAIL"],
        "jira_api_token": values["JIRA_API_TOKEN"],
        "jira_rest_base_url": values["JIRA_REST_BASE_URL"],
        "jira_rest_api_path": values["JIRA_REST_API_PATH"],
        "db": {
            "host": values["DB_HOST"],
            "dbname": values["DB_NAME"],
            "user": values["DB_USER"],
            "password": values["DB_PASSWORD"],
            "port": db_port,
        },
    }


def validate_token_formats(config: Dict[str, Any]) -> None:
    t = config.get("tempo_api_token") or ""
    if len(t) < 10:
        logger.warning("TEMPO_API_TOKEN looks too short; API may reject it")
    j = config.get("jira_api_token") or ""
    if not j.startswith("ATATT") and len(j) > 20:
        logger.debug("JIRA_API_TOKEN format may be non-standard (expected ATATT...)")


# --- JSON response validation ---
def safe_json_response(response: requests.Response) -> Optional[Dict[str, Any]]:
    """Parse response as JSON after checking content type. Returns None on failure."""
    ct = response.headers.get("Content-Type", "")
    if "application/json" not in ct and response.text.strip():
        logger.warning("Response Content-Type is not JSON: %s", ct[:50])
    try:
        return response.json()
    except (json.JSONDecodeError, ValueError) as e:
        logger.error("Invalid JSON in response: %s", e)
        logger.debug("Response text (first 500 chars): %s", response.text[:500])
        return None


# --- Rate limit: respect 429 and Retry-After ---
def wait_for_retry_after(response: requests.Response) -> None:
    if response.status_code != 429:
        return
    retry_after = response.headers.get("Retry-After")
    if retry_after:
        try:
            seconds = int(retry_after)
        except ValueError:
            seconds = 60
        seconds = min(seconds, 300)
        logger.warning("Rate limited (429). Waiting %s seconds (Retry-After).", seconds)
        time.sleep(seconds)
    else:
        logger.warning("Rate limited (429). Waiting 60 seconds (default).")
        time.sleep(60)


# --- HTTP session with retry ---
def create_session() -> requests.Session:
    retry = Retry(
        total=3,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=10, pool_maxsize=20)
    s = requests.Session()
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    return s


# --- Tempo client ---
class TempoClient:
    def __init__(
        self,
        token: str,
        base_url: str,
        path: str,
        timeout: Tuple[int, int] = (HTTP_CONNECT_TIMEOUT, HTTP_READ_TIMEOUT),
    ) -> None:
        self.token = token
        self.base_url = base_url.rstrip("/")
        self.path = path.rstrip("/")
        self.timeout = timeout
        self._session = create_session()

    def _headers(self) -> Dict[str, str]:
        return {"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"}

    def get_worklogs_page(
        self,
        team_id: int,
        updated_from: str,
        limit: int = 50,
        offset: int = 0,
    ) -> Tuple[List[Dict[str, Any]], bool]:
        url = f"{self.base_url}{self.path}/{team_id}"
        params = {"updatedFrom": updated_from, "limit": limit, "offset": offset}
        response = self._session.get(
            url, headers=self._headers(), params=params, timeout=self.timeout
        )
        if response.status_code == 429:
            wait_for_retry_after(response)
            return self.get_worklogs_page(team_id, updated_from, limit, offset)

        if response.status_code != 200:
            logger.error("Tempo API error %s: %s", response.status_code, response.text[:200])
            return [], False

        data = safe_json_response(response)
        if data is None:
            return [], False
        results = data.get("results") if isinstance(data.get("results"), list) else []
        return results, len(results) < limit

    def get_all_worklogs_for_team(
        self, team_id: int, team_name: str, updated_from: str
    ) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        offset = 0
        limit = 50
        while True:
            results, done = self.get_worklogs_page(team_id, updated_from, limit, offset)
            for wl in results:
                wl["_team_name"] = team_name
                out.append(wl)
            if done or not results:
                break
            offset += limit
        return out

    def get_worklogs_for_teams(
        self,
        teams: List[Dict[str, Any]],
        updated_from: str,
        parallel: bool = True,
        max_workers: int = DEFAULT_PARALLEL_WORKERS,
    ) -> List[Dict[str, Any]]:
        all_worklogs: List[Dict[str, Any]] = []
        if parallel and len(teams) > 1:
            with ThreadPoolExecutor(max_workers=min(max_workers, len(teams))) as ex:
                futures = {
                    ex.submit(
                        self.get_all_worklogs_for_team,
                        t["id"],
                        t.get("name", "Unknown"),
                        updated_from,
                    ): t
                    for t in teams
                }
                for fut in as_completed(futures):
                    try:
                        all_worklogs.extend(fut.result())
                    except Exception as e:
                        logger.exception("Team fetch failed: %s", e)
        else:
            for t in teams:
                all_worklogs.extend(
                    self.get_all_worklogs_for_team(
                        t["id"], t.get("name", "Unknown"), updated_from
                    )
                )
        return all_worklogs

    def close(self) -> None:
        self._session.close()


# --- Jira client ---
class JiraClient:
    def __init__(
        self,
        email: str,
        token: str,
        base_url: str,
        api_path: str,
        timeout: int = HTTP_READ_TIMEOUT,
    ) -> None:
        self.auth = (email, token)
        self.base_url = base_url.rstrip("/")
        self.api_path = api_path.rstrip("/")
        self.timeout = timeout
        self._session = create_session()
        self._user_cache: Dict[str, str] = {}
        self._issue_cache: Dict[str, Tuple[str, str]] = {}

    def _user_url(self) -> str:
        return f"{self.base_url}{self.api_path}/user"

    def get_user(self, account_id: str) -> str:
        if account_id in self._user_cache:
            return self._user_cache[account_id]
        try:
            r = self._session.get(
                self._user_url(),
                headers={"Accept": "application/json"},
                auth=self.auth,
                params={"accountId": account_id},
                timeout=self.timeout,
            )
            if r.status_code == 429:
                wait_for_retry_after(r)
                return self.get_user(account_id)
            if r.status_code != 200:
                self._user_cache[account_id] = "N/A"
                return "N/A"
            data = safe_json_response(r)
            name = (data.get("displayName") if isinstance(data, dict) else None) or "N/A"
            self._user_cache[account_id] = name
            return name
        except Exception as e:
            logger.debug("get_user %s failed: %s", _mask_secret(account_id), e)
            self._user_cache[account_id] = "N/A"
            return "N/A"

    def get_issue(self, issue_url: str) -> Tuple[str, str]:
        if issue_url in self._issue_cache:
            return self._issue_cache[issue_url]
        try:
            r = self._session.get(
                issue_url,
                headers={"Accept": "application/json"},
                auth=self.auth,
                timeout=self.timeout,
            )
            if r.status_code == 429:
                wait_for_retry_after(r)
                return self.get_issue(issue_url)
            if r.status_code != 200:
                self._issue_cache[issue_url] = ("N/A", "N/A")
                return "N/A", "N/A"
            data = safe_json_response(r)
            if not isinstance(data, dict):
                self._issue_cache[issue_url] = ("N/A", "N/A")
                return "N/A", "N/A"
            key = data.get("key", "N/A")
            fields = data.get("fields") if isinstance(data.get("fields"), dict) else {}
            summary = (fields.get("summary") if fields else None) or "N/A"
            self._issue_cache[issue_url] = (key, summary)
            return key, summary
        except Exception as e:
            logger.debug("get_issue failed: %s", e)
            self._issue_cache[issue_url] = ("N/A", "N/A")
            return "N/A", "N/A"

    def fetch_users_batch(self, account_ids: Set[str], max_workers: int = DEFAULT_PARALLEL_WORKERS) -> None:
        with ThreadPoolExecutor(max_workers=max_workers) as ex:
            for _ in ex.map(self.get_user, list(account_ids)):
                pass

    def fetch_issues_batch(self, urls: Set[str], max_workers: int = DEFAULT_PARALLEL_WORKERS) -> None:
        with ThreadPoolExecutor(max_workers=max_workers) as ex:
            for _ in ex.map(self.get_issue, list(urls)):
                pass

    def close(self) -> None:
        self._session.close()


# --- Domain: parse worklog to row ---
def parse_worklog_entry(
    worklog: Dict[str, Any],
    jira_client: JiraClient,
) -> Dict[str, Any]:
    team_name = worklog.get("_team_name", "N/A")
    issue_info = worklog.get("issue") if isinstance(worklog.get("issue"), dict) else {}
    issue_self = issue_info.get("self")
    issue_key, summary = jira_client.get_issue(issue_self) if issue_self else ("N/A", "N/A")
    date = worklog.get("startDateTimeUtc", "N/A")
    user_id = (
        (worklog.get("author") or {}).get("accountId")
        or (worklog.get("user") or {}).get("accountId")
    )
    user_name = jira_client.get_user(user_id) if user_id else "N/A"
    time_spent_seconds = worklog.get("timeSpentSeconds") or 0
    try:
        time_spent_seconds = int(time_spent_seconds)
    except (TypeError, ValueError):
        time_spent_seconds = 0
    time_spent_hours = round(time_spent_seconds / 3600, 2)
    hash_input = f"{issue_key}|{summary}|{date}|{user_name}|{time_spent_hours}"
    data_hash = hashlib.sha256(hash_input.encode("utf-8")).hexdigest()
    return {
        "team": team_name,
        "issue_key": issue_key,
        "summary": summary,
        "date": date,
        "user": user_name,
        "time_spent_hours": time_spent_hours,
        "raw_data": worklog,
        "data_hash": data_hash,
    }


# --- Connection tests ---
def test_db_connection(db_config: Dict[str, Any]) -> bool:
    """Try to connect to the database and run a simple query. Returns True if OK."""
    conn = None
    try:
        connect_kwargs = {**db_config, "connect_timeout": DB_CONNECT_TIMEOUT}
        conn = psycopg2.connect(**connect_kwargs)
        cur = conn.cursor()
        cur.execute("SELECT 1")
        cur.close()
        logger.info("Database: connection OK")
        return True
    except Exception as e:
        logger.error("Database connection failed: %s", e)
        return False
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass


def test_jira_credentials(config: Dict[str, Any]) -> bool:
    """Verify Jira credentials by calling the /myself endpoint. Returns True if OK."""
    session = create_session()
    try:
        base = config["jira_rest_base_url"].rstrip("/")
        path = config["jira_rest_api_path"].rstrip("/")
        url = f"{base}{path}/myself"
        r = session.get(
            url,
            headers={"Accept": "application/json"},
            auth=(config["jira_email"], config["jira_api_token"]),
            timeout=HTTP_READ_TIMEOUT,
        )
        if r.status_code != 200:
            logger.error(
                "Jira credentials invalid or request failed: %s %s",
                r.status_code,
                r.text[:200],
            )
            return False
        data = safe_json_response(r)
        if not data or not isinstance(data, dict):
            logger.error("Jira /myself returned invalid JSON")
            return False
        logger.info("Jira: credentials OK")
        return True
    except Exception as e:
        logger.error("Jira connection failed: %s", e)
        return False
    finally:
        session.close()


def test_tempo_credentials(config: Dict[str, Any]) -> bool:
    """Verify Tempo token by requesting one worklog page. Returns True if OK."""
    if not config.get("teams"):
        logger.error("No teams configured; cannot test Tempo API")
        return False
    team = config["teams"][0]
    session = create_session()
    try:
        base = config["tempo_base_url"].rstrip("/")
        path = config["tempo_worklogs_path"].rstrip("/")
        url = f"{base}{path}/{team['id']}"
        r = session.get(
            url,
            headers={
                "Authorization": f"Bearer {config['tempo_api_token']}",
                "Content-Type": "application/json",
            },
            params={"updatedFrom": "2020-01-01", "limit": 1, "offset": 0},
            timeout=(HTTP_CONNECT_TIMEOUT, HTTP_READ_TIMEOUT),
        )
        if r.status_code == 200:
            logger.info("Tempo: credentials OK")
            return True
        if r.status_code in (401, 403):
            logger.error("Tempo credentials invalid: %s %s", r.status_code, r.text[:200])
        else:
            logger.error("Tempo API error: %s %s", r.status_code, r.text[:200])
        return False
    except Exception as e:
        logger.error("Tempo connection failed: %s", e)
        return False
    finally:
        session.close()


# --- DB insert (idempotent: ON CONFLICT DO NOTHING) ---
def insert_worklogs(
    data: List[Dict[str, Any]],
    db_config: Dict[str, Any],
    batch_size: int = DEFAULT_BATCH_SIZE,
    dry_run: bool = False,
) -> int:
    if not data:
        logger.warning("No worklogs to insert.")
        return 0
    if dry_run:
        logger.info("Dry run: would insert %s worklogs (skipped).", len(data))
        return 0

    conn = None
    try:
        conn = psycopg2.connect(**db_config)
        cur = conn.cursor()
        insert_sql = """
            INSERT INTO aso.tempo_worklogs (
                team, issue_key, summary, date, username, time_spent_hours, raw_data, data_hash
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (data_hash) DO NOTHING
        """
        total_inserted = 0
        for i in range(0, len(data), batch_size):
            batch = data[i : i + batch_size]
            values = [
                (
                    e["team"],
                    e["issue_key"],
                    e["summary"],
                    e["date"],
                    e["user"],
                    e["time_spent_hours"],
                    json.dumps(e["raw_data"]),
                    e["data_hash"],
                )
                for e in batch
            ]
            try:
                execute_batch(cur, insert_sql, values, page_size=batch_size)
                conn.commit()
                total_inserted += cur.rowcount
            except Exception as e:
                conn.rollback()
                logger.warning("Batch insert error (batch %s): %s", i // batch_size + 1, e)
        logger.info("Insert complete: %s new rows inserted.", total_inserted)
        return total_inserted
    except Exception as e:
        logger.exception("Database error: %s", e)
        return 0
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass


# --- Orchestration ---
def run_sync(
    config: Dict[str, Any],
    end_date: str,
    batch_size: int = DEFAULT_BATCH_SIZE,
    dry_run: bool = False,
    max_runtime_seconds: Optional[int] = None,
    parallel_teams: bool = True,
) -> None:
    if not dry_run and not (config["db"].get("password")):
        logger.error("DB_PASSWORD is required when not using --dry-run")
        sys.exit(1)

    start_time = time.monotonic()

    def check_runtime() -> None:
        if max_runtime_seconds is None:
            return
        if time.monotonic() - start_time > max_runtime_seconds:
            logger.warning("Max runtime (%s s) exceeded; stopping.", max_runtime_seconds)
            raise SystemExit(0)

    tempo = TempoClient(
        token=config["tempo_api_token"],
        base_url=config["tempo_base_url"],
        path=config["tempo_worklogs_path"],
    )
    jira = JiraClient(
        email=config["jira_email"],
        token=config["jira_api_token"],
        base_url=config["jira_rest_base_url"],
        api_path=config["jira_rest_api_path"],
    )
    try:
        logger.info("Fetching worklogs until %s", end_date)
        worklogs = tempo.get_worklogs_for_teams(config["teams"], end_date, parallel=parallel_teams)
        check_runtime()
        logger.info("Found %s worklogs. Pre-fetching user and issue data.", len(worklogs))

        unique_users: Set[str] = set()
        unique_issues: Set[str] = set()
        for wl in worklogs:
            author = wl.get("author") or wl.get("user") or {}
            if isinstance(author, dict) and author.get("accountId"):
                unique_users.add(author["accountId"])
            issue = wl.get("issue")
            if isinstance(issue, dict) and issue.get("self"):
                unique_issues.add(issue["self"])
        logger.info("Unique users: %s, unique issues: %s", len(unique_users), len(unique_issues))
        check_runtime()

        jira.fetch_users_batch(unique_users)
        check_runtime()
        jira.fetch_issues_batch(unique_issues)
        check_runtime()

        processed: List[Dict[str, Any]] = []
        for wl in worklogs:
            processed.append(parse_worklog_entry(wl, jira))
        check_runtime()

        insert_worklogs(processed, config["db"], batch_size=batch_size, dry_run=dry_run)
        logger.info("Sync complete.")
    finally:
        tempo.close()
        jira.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Sync Tempo worklogs to PostgreSQL. Idempotent: re-runs skip duplicates by data_hash.",
        epilog="Set all required env vars (see .env.example) or use .env in repo root.",
    )
    parser.add_argument(
        "--end-date",
        default=(datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d"),
        help="End date for worklogs (YYYY-MM-DD). Default: yesterday",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help="DB insert batch size (default: %s)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch and parse only; do not insert into DB",
    )
    parser.add_argument(
        "--max-runtime",
        type=int,
        default=None,
        metavar="SECONDS",
        help="Exit gracefully after this many seconds",
    )
    parser.add_argument(
        "--no-parallel-teams",
        action="store_true",
        help="Fetch Tempo teams sequentially",
    )
    parser.add_argument(
        "--verbose", "-v",
        action="store_true",
        help="Debug logging",
    )
    parser.add_argument(
        "--quiet", "-q",
        action="store_true",
        help="Only warnings and errors",
    )
    parser.add_argument(
        "--test-db",
        action="store_true",
        help="Test database connection then exit (no sync)",
    )
    parser.add_argument(
        "--test-jira",
        action="store_true",
        help="Test Jira credentials then exit (no sync)",
    )
    parser.add_argument(
        "--test-tempo",
        action="store_true",
        help="Test Tempo credentials then exit (no sync)",
    )
    parser.add_argument(
        "--test-connections",
        action="store_true",
        help="Test DB, Jira, and Tempo credentials then exit (no sync)",
    )
    return parser.parse_args()


def main() -> None:
    if sys.version_info < MIN_PYTHON_VERSION:
        print("This script requires Python %s.%s or later." % MIN_PYTHON_VERSION, file=sys.stderr)
        sys.exit(1)

    args = parse_args()
    configure_logging(verbose=args.verbose, quiet=args.quiet)

    # Validate --end-date
    try:
        datetime.strptime(args.end_date, "%Y-%m-%d")
    except ValueError:
        logger.error("Invalid --end-date: must be YYYY-MM-DD")
        sys.exit(1)

    config = get_config()
    validate_token_formats(config)

    run_db = args.test_db or args.test_connections
    run_jira = args.test_jira or args.test_connections
    run_tempo = args.test_tempo or args.test_connections
    if run_db or run_jira or run_tempo:
        ok_db = test_db_connection(config["db"]) if run_db else True
        ok_jira = test_jira_credentials(config) if run_jira else True
        ok_tempo = test_tempo_credentials(config) if run_tempo else True
        if ok_db and ok_jira and ok_tempo:
            if run_db and run_jira and run_tempo:
                logger.info("All connections OK (DB, Jira, Tempo).")
            return
        logger.error("One or more connection checks failed.")
        sys.exit(1)

    try:
        run_sync(
            config,
            end_date=args.end_date,
            batch_size=args.batch_size,
            dry_run=args.dry_run,
            max_runtime_seconds=args.max_runtime,
            parallel_teams=not args.no_parallel_teams,
        )
    except KeyboardInterrupt:
        logger.warning("Interrupted by user")
        sys.exit(130)
    except SystemExit as e:
        raise
    except Exception as e:
        logger.exception("Fatal error: %s", e)
        sys.exit(1)


if __name__ == "__main__":
    main()
