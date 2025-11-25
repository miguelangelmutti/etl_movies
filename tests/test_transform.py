import pytest
import pandas as pd
from transform.transformacion_tmdb import Transformador
from config import TABLE_MOVIES, TABLE_GENRES, TABLE_MOVIE_GENRES, TABLE_GENRES_KPIS

def test_transformar_agg_generos(temp_db_path):
    # Setup data
    transformer = Transformador(temp_db_path)
    transformer.connect_db()
    
    # Create tables
    cursor = transformer.conn.cursor()
    cursor.execute(f"CREATE TABLE IF NOT EXISTS {TABLE_MOVIES} (id INTEGER, original_title TEXT, budget REAL, revenue REAL, release_date TEXT, vote_average REAL, vote_count INTEGER, popularity REAL)")
    cursor.execute(f"CREATE TABLE IF NOT EXISTS {TABLE_GENRES} (GENRE_ID INTEGER, GENRE TEXT)")
    cursor.execute(f"CREATE TABLE IF NOT EXISTS {TABLE_MOVIE_GENRES} (MOVIE_ID INTEGER, GENERO_ID INTEGER)")
    
    # Insert sample data
    cursor.execute(f"INSERT INTO {TABLE_MOVIES} VALUES (1, 'Movie 1', 100, 200, '2020-01-01', 8.0, 100, 10.0)")
    cursor.execute(f"INSERT INTO {TABLE_GENRES} VALUES (1, 'Action')")
    cursor.execute(f"INSERT INTO {TABLE_MOVIE_GENRES} VALUES (1, 1)")
    transformer.conn.commit()
    
    # Execute transformation
    transformer.transformar_agg_generos()
    
    # Verify
    import sqlite3
    conn = sqlite3.connect(temp_db_path)
    df = pd.read_sql_query(f"SELECT * FROM {TABLE_GENRES_KPIS}", conn)
    conn.close()
    
    assert not df.empty
    assert df.iloc[0]['GENRE'] == 'Action'
    assert df.iloc[0]['int_peliculas'] == 1
    assert df.iloc[0]['ROI'] == 1.0 # (200-100)/100 = 1.0
    
    # transformer.close() # Already closed

