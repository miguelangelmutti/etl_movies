import pytest
from unittest.mock import patch, MagicMock
from ingestion.ingestion_tmdb import TMDBSQLiteProcessor
from config import TABLE_RAW_MOVIES
import os

@patch('ingestion.ingestion_tmdb.requests.get')
def test_get_json_from_tmdb(mock_get, temp_db_path, tmp_path):
    # Setup
    processor = TMDBSQLiteProcessor(api_key="fake_key", db_path=temp_db_path, exports_dir=str(tmp_path))
    
    # Mock response
    mock_response = MagicMock()
    mock_response.status_code = 200
    mock_response.content = b'{"id": 1, "original_title": "Test Movie"}'
    mock_get.return_value = mock_response
    
    # Execute
    processor.get_json_from_tmdb_and_save()
    
    # Verify
    assert mock_get.called
    # Check if any file was created in tmp_path
    assert len(list(tmp_path.iterdir())) > 0

def test_create_tables(temp_db_path):
    processor = TMDBSQLiteProcessor(api_key="fake_key", db_path=temp_db_path)
    processor.connect_db()
    processor.create_tables()
    
    cursor = processor.conn.cursor()
    cursor.execute(f"SELECT name FROM sqlite_master WHERE type='table' AND name='{TABLE_RAW_MOVIES}'")
    assert cursor.fetchone() is not None
    processor.close()
