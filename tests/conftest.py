"""
Pytest configuration for Tempo tests.
Loads .env from repo root or Tempo/ so tests (and Tempo module) see env vars.
"""
from pathlib import Path

try:
    from dotenv import load_dotenv
except ImportError:
    pass
else:
    # Load .env from cwd (repo root when running: pytest Tempo/tests/ -v)
    load_dotenv()
    # Also load from Tempo/ in case .env lives there
    _tempo_dir = Path(__file__).resolve().parent.parent
    load_dotenv(_tempo_dir / ".env")
