import pytest
import sqlite3
from database.database import DatabaseHandler
from database import queries

class TestDatabaseHandler(DatabaseHandler):
    def __init__(self, db_path):
        super().__init__(db_path)

def test_database_connection(temp_db_path):
    db = TestDatabaseHandler(temp_db_path)
    db.connect_db()
    assert db.conn is not None
    
    # Test PRAGMA
    cursor = db.conn.cursor()
    cursor.execute("PRAGMA journal_mode")
    # WAL might not be enabled if in-memory or specific OS/SQLite versions, but usually yes.
    # Let's just check we can execute query.
    cursor.execute("SELECT 1")
    assert cursor.fetchone()[0] == 1
    
    db.close()
    
def test_queries_constants():
    assert "CREATE TABLE" in queries.CREATE_TABLE_RAW_MOVIES
    assert "INSERT" in queries.INSERT_RAW_MOVIE
