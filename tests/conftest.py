import pytest
import os
import sqlite3
from pathlib import Path

@pytest.fixture
def temp_db_path(tmp_path):
    db_file = tmp_path / "test_movies.db"
    return str(db_file)

@pytest.fixture
def db_connection(temp_db_path):
    conn = sqlite3.connect(temp_db_path)
    yield conn
    conn.close()
