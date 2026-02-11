"""
Unit tests for Tempo.Tempo.
Run from repo root: pytest Tempo/tests/ -v
"""
from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

import pytest

# Import from the Tempo package (repo root must be on path, e.g. run pytest from repo root)
from Tempo.Tempo import (
    safe_json_response,
    parse_worklog_entry,
    _mask_secret,
    test_db_connection as check_db_connection,
    test_jira_credentials as check_jira_credentials,
    test_tempo_credentials as check_tempo_credentials,
)


class MockJiraClient:
    """Minimal JiraClient that returns fixed values for testing parse_worklog_entry."""

    def __init__(self, user_name: str = "Test User", issue_key: str = "PROJ-1", summary: str = "Test issue"):
        self.user_name = user_name
        self.issue_key = issue_key
        self.summary = summary

    def get_user(self, account_id: str) -> str:
        return self.user_name if account_id else "N/A"

    def get_issue(self, issue_url: str) -> tuple[str, str]:
        return (self.issue_key, self.summary) if issue_url else ("N/A", "N/A")


# --- safe_json_response ---
def test_safe_json_response_valid():
    class Resp:
        headers = {"Content-Type": "application/json"}
        text = '{"a": 1}'
        def json(self):
            return {"a": 1}
    r = Resp()
    assert safe_json_response(r) == {"a": 1}


def test_safe_json_response_invalid():
    class Resp:
        headers = {}
        text = "not json at all"
        def json(self):
            raise ValueError("invalid json")
    r = Resp()
    assert safe_json_response(r) is None


# --- _mask_secret ---
def test_mask_secret():
    assert _mask_secret("abc") == "***"
    assert _mask_secret("abcdefgh") == "****efgh"
    assert _mask_secret(None) == "***"
    assert _mask_secret("") == "***"


# --- parse_worklog_entry ---
def test_parse_worklog_entry_full():
    worklog = {
        "_team_name": "ASE",
        "issue": {"self": "https://jira/rest/api/3/issue/123"},
        "startDateTimeUtc": "2025-01-15T10:00:00.000Z",
        "author": {"accountId": "user-1"},
        "timeSpentSeconds": 3600,
    }
    client = MockJiraClient(user_name="Alice", issue_key="OFS-1", summary="Do something")
    row = parse_worklog_entry(worklog, client)
    assert row["team"] == "ASE"
    assert row["issue_key"] == "OFS-1"
    assert row["summary"] == "Do something"
    assert row["date"] == "2025-01-15T10:00:00.000Z"
    assert row["user"] == "Alice"
    assert row["time_spent_hours"] == 1.0
    assert "data_hash" in row
    assert len(row["data_hash"]) == 64
    assert row["raw_data"] is worklog


def test_parse_worklog_entry_minimal():
    worklog = {}
    client = MockJiraClient()
    row = parse_worklog_entry(worklog, client)
    assert row["team"] == "N/A"
    assert row["issue_key"] == "N/A"
    assert row["summary"] == "N/A"
    assert row["user"] == "N/A"
    assert row["time_spent_hours"] == 0
    assert "data_hash" in row


def test_parse_worklog_entry_user_from_user_key():
    worklog = {
        "_team_name": "DSO",
        "user": {"accountId": "u2"},
        "timeSpentSeconds": 7200,
    }
    client = MockJiraClient(user_name="Bob")
    row = parse_worklog_entry(worklog, client)
    assert row["user"] == "Bob"
    assert row["time_spent_hours"] == 2.0
    assert row["team"] == "DSO"


def test_parse_worklog_entry_time_spent_null():
    worklog = {"_team_name": "OffSec", "timeSpentSeconds": None}
    client = MockJiraClient()
    row = parse_worklog_entry(worklog, client)
    assert row["time_spent_hours"] == 0


# --- Connection tests (unit tests with mocks; no real DB or APIs) ---

def test_db_connection_ok():
    """test_db_connection returns True when connect and SELECT 1 succeed."""
    db_config = {"host": "localhost", "dbname": "test", "user": "u", "password": "p", "port": 5432}
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.cursor.return_value = mock_cur

    with patch("Tempo.Tempo.psycopg2.connect", return_value=mock_conn):
        assert check_db_connection(db_config) is True
    mock_cur.execute.assert_called_once_with("SELECT 1")
    mock_cur.close.assert_called_once()
    mock_conn.close.assert_called_once()


def test_db_connection_fail():
    """test_db_connection returns False when connect raises."""
    db_config = {"host": "localhost", "dbname": "test", "user": "u", "password": "p", "port": 5432}
    with patch("Tempo.Tempo.psycopg2.connect", side_effect=Exception("connection refused")):
        assert check_db_connection(db_config) is False


def test_db_connection_closes_on_execute_error():
    """test_db_connection closes connection when execute raises."""
    db_config = {"host": "localhost", "dbname": "test", "user": "u", "password": "p", "port": 5432}
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_cur.execute.side_effect = Exception("syntax error")
    mock_conn.cursor.return_value = mock_cur

    with patch("Tempo.Tempo.psycopg2.connect", return_value=mock_conn):
        assert check_db_connection(db_config) is False
    mock_conn.close.assert_called_once()


def test_jira_credentials_ok():
    """test_jira_credentials returns True when /myself returns 200 and valid JSON."""
    config = {
        "jira_rest_base_url": "https://jira.example.com",
        "jira_rest_api_path": "/rest/api/3",
        "jira_email": "u@example.com",
        "jira_api_token": "secret",
    }
    mock_session = MagicMock()
    mock_resp = MagicMock()
    mock_resp.status_code = 200
    mock_resp.headers = {"Content-Type": "application/json"}
    mock_resp.text = '{"key": "user"}'
    mock_resp.json.return_value = {"key": "user"}
    mock_session.get.return_value = mock_resp

    with patch("Tempo.Tempo.create_session", return_value=mock_session):
        assert check_jira_credentials(config) is True
    mock_session.close.assert_called_once()


def test_jira_credentials_fail_status():
    """test_jira_credentials returns False when /myself returns non-200."""
    config = {
        "jira_rest_base_url": "https://jira.example.com",
        "jira_rest_api_path": "/rest/api/3",
        "jira_email": "u@example.com",
        "jira_api_token": "secret",
    }
    mock_session = MagicMock()
    mock_resp = MagicMock()
    mock_resp.status_code = 401
    mock_resp.text = "Unauthorized"
    mock_session.get.return_value = mock_resp

    with patch("Tempo.Tempo.create_session", return_value=mock_session):
        assert check_jira_credentials(config) is False
    mock_session.close.assert_called_once()


def test_jira_credentials_fail_invalid_json():
    """test_jira_credentials returns False when response is not valid JSON dict."""
    config = {
        "jira_rest_base_url": "https://jira.example.com",
        "jira_rest_api_path": "/rest/api/3",
        "jira_email": "u@example.com",
        "jira_api_token": "secret",
    }
    mock_session = MagicMock()
    mock_resp = MagicMock()
    mock_resp.status_code = 200
    mock_resp.headers = {}
    mock_resp.text = "not json"
    mock_resp.json.side_effect = ValueError("invalid")
    mock_session.get.return_value = mock_resp

    with patch("Tempo.Tempo.create_session", return_value=mock_session):
        assert check_jira_credentials(config) is False
    mock_session.close.assert_called_once()


def test_jira_credentials_connection_error():
    """test_jira_credentials returns False when request raises."""
    config = {
        "jira_rest_base_url": "https://jira.example.com",
        "jira_rest_api_path": "/rest/api/3",
        "jira_email": "u@example.com",
        "jira_api_token": "secret",
    }
    mock_session = MagicMock()
    mock_session.get.side_effect = Exception("timeout")

    with patch("Tempo.Tempo.create_session", return_value=mock_session):
        assert check_jira_credentials(config) is False
    mock_session.close.assert_called_once()


def test_tempo_credentials_no_teams():
    """test_tempo_credentials returns False when no teams configured."""
    config = {"teams": [], "tempo_api_token": "x", "tempo_base_url": "https://tempo.io", "tempo_worklogs_path": "/4/worklogs"}
    assert check_tempo_credentials(config) is False


def test_tempo_credentials_ok():
    """test_tempo_credentials returns True when API returns 200."""
    config = {
        "teams": [{"name": "Team A", "id": 8}],
        "tempo_api_token": "token",
        "tempo_base_url": "https://api.tempo.io",
        "tempo_worklogs_path": "/4/worklogs/team",
    }
    mock_session = MagicMock()
    mock_resp = MagicMock()
    mock_resp.status_code = 200
    mock_session.get.return_value = mock_resp

    with patch("Tempo.Tempo.create_session", return_value=mock_session):
        assert check_tempo_credentials(config) is True
    mock_session.close.assert_called_once()
    # URL should include team id
    call_args = mock_session.get.call_args
    assert "/8" in call_args[0][0] or "8" in str(call_args)


def test_tempo_credentials_fail_401():
    """test_tempo_credentials returns False when API returns 401."""
    config = {
        "teams": [{"name": "Team A", "id": 8}],
        "tempo_api_token": "bad",
        "tempo_base_url": "https://api.tempo.io",
        "tempo_worklogs_path": "/4/worklogs/team",
    }
    mock_session = MagicMock()
    mock_resp = MagicMock()
    mock_resp.status_code = 401
    mock_resp.text = "Unauthorized"
    mock_session.get.return_value = mock_resp

    with patch("Tempo.Tempo.create_session", return_value=mock_session):
        assert check_tempo_credentials(config) is False
    mock_session.close.assert_called_once()


def test_tempo_credentials_fail_5xx():
    """test_tempo_credentials returns False when API returns 5xx."""
    config = {
        "teams": [{"name": "Team A", "id": 8}],
        "tempo_api_token": "token",
        "tempo_base_url": "https://api.tempo.io",
        "tempo_worklogs_path": "/4/worklogs/team",
    }
    mock_session = MagicMock()
    mock_resp = MagicMock()
    mock_resp.status_code = 502
    mock_resp.text = "Bad Gateway"
    mock_session.get.return_value = mock_resp

    with patch("Tempo.Tempo.create_session", return_value=mock_session):
        assert check_tempo_credentials(config) is False
    mock_session.close.assert_called_once()


def test_tempo_credentials_connection_error():
    """test_tempo_credentials returns False when request raises."""
    config = {
        "teams": [{"name": "Team A", "id": 8}],
        "tempo_api_token": "token",
        "tempo_base_url": "https://api.tempo.io",
        "tempo_worklogs_path": "/4/worklogs/team",
    }
    mock_session = MagicMock()
    mock_session.get.side_effect = Exception("timeout")

    with patch("Tempo.Tempo.create_session", return_value=mock_session):
        assert check_tempo_credentials(config) is False
    mock_session.close.assert_called_once()
