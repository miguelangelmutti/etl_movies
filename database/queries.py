from config import (
    TABLE_RAW_MOVIES, TABLE_PROCESSED_FILES, TABLE_MOVIES, 
    TABLE_ENRICHMENT_LOG, TABLE_MOVIE_CREDITS, TABLE_PERSONS,
    TABLE_MOVIE_PERSON, TABLE_PERSONS_RAW
)

# Ingestion Queries
CREATE_TABLE_RAW_MOVIES = f'''
    CREATE TABLE IF NOT EXISTS {TABLE_RAW_MOVIES} (
        id INTEGER PRIMARY KEY,
        adult BOOLEAN NOT NULL,
        original_title TEXT NOT NULL,
        popularity REAL NOT NULL,
        video BOOLEAN NOT NULL,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )
'''

CREATE_INDEX_RAW_MOVIES_POPULARITY = f'CREATE INDEX IF NOT EXISTS idx_movies_popularity ON {TABLE_RAW_MOVIES}(popularity DESC)'
CREATE_INDEX_RAW_MOVIES_ADULT = f'CREATE INDEX IF NOT EXISTS idx_movies_adult ON {TABLE_RAW_MOVIES}(adult)'
CREATE_INDEX_RAW_MOVIES_VIDEO = f'CREATE INDEX IF NOT EXISTS idx_movies_video ON {TABLE_RAW_MOVIES}(video)'
CREATE_INDEX_RAW_MOVIES_TITLE = f'CREATE INDEX IF NOT EXISTS idx_movies_title ON {TABLE_RAW_MOVIES}(original_title)'

CREATE_TABLE_PROCESSED_FILES = f'''
    CREATE TABLE IF NOT EXISTS {TABLE_PROCESSED_FILES} (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        filename TEXT UNIQUE NOT NULL,
        processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        records_count INTEGER NOT NULL,
        file_size INTEGER,
        errors_count INTEGER DEFAULT 0
    )
'''

INSERT_RAW_MOVIE = f'''
    INSERT OR REPLACE INTO {TABLE_RAW_MOVIES} 
    (id, adult, original_title, popularity, video, updated_at)
    VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
'''

INSERT_PROCESSED_FILE = f'''
    INSERT OR REPLACE INTO {TABLE_PROCESSED_FILES} 
    (filename, records_count, file_size, errors_count)
    VALUES (?, ?, ?, ?)
'''

# Enrichment Queries
CREATE_TABLE_MOVIES_ENRICHED = f'''
    CREATE TABLE IF NOT EXISTS {TABLE_MOVIES} (
        -- Campos básicos
        id INTEGER PRIMARY KEY,
        imdb_id TEXT,
        adult BOOLEAN,
        backdrop_path TEXT,
        belongs_to_collection TEXT, -- JSON string
        budget INTEGER DEFAULT 0,
        homepage TEXT,
        original_language TEXT,
        original_title TEXT,
        overview TEXT,
        popularity REAL,
        poster_path TEXT,
        release_date DATE,
        revenue INTEGER DEFAULT 0,
        runtime INTEGER,
        status TEXT,
        tagline TEXT,
        title TEXT,
        video BOOLEAN,
        vote_average REAL,
        vote_count INTEGER,
        
        -- Campos JSON como texto (para flexibilidad)
        genres TEXT, -- JSON array de géneros
        production_companies TEXT, -- JSON array de compañías
        production_countries TEXT, -- JSON array de países  
        spoken_languages TEXT, -- JSON array de idiomas
        
        -- Metadatos de procesamiento
        api_fetched_at TIMESTAMP,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )
'''

CREATE_TABLE_ENRICHMENT_LOG = f'''
    CREATE TABLE IF NOT EXISTS {TABLE_ENRICHMENT_LOG} (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        batch_start INTEGER,
        batch_end INTEGER,
        processed_count INTEGER,
        error_count INTEGER,
        started_at TIMESTAMP,
        completed_at TIMESTAMP,
        status TEXT DEFAULT 'in_progress'
    )
'''

INSERT_MOVIE_ENRICHED = f'''
    INSERT INTO {TABLE_MOVIES} (id, imdb_id, adult, backdrop_path, belongs_to_collection, budget, homepage, original_language, original_title, overview, popularity, poster_path, release_date, revenue, runtime, status, tagline, title, video, vote_average, vote_count, genres, production_companies, production_countries, spoken_languages, api_fetched_at)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(id) DO UPDATE SET
    imdb_id=excluded.imdb_id, adult=excluded.adult, backdrop_path=excluded.backdrop_path, belongs_to_collection=excluded.belongs_to_collection, budget=excluded.budget, homepage=excluded.homepage, original_language=excluded.original_language, original_title=excluded.original_title, overview=excluded.overview, popularity=excluded.popularity, poster_path=excluded.poster_path, release_date=excluded.release_date, revenue=excluded.revenue, runtime=excluded.runtime, status=excluded.status, tagline=excluded.tagline, title=excluded.title, video=excluded.video, vote_average=excluded.vote_average, vote_count=excluded.vote_count, genres=excluded.genres, production_companies=excluded.production_companies, production_countries=excluded.production_countries, spoken_languages=excluded.spoken_languages, api_fetched_at=excluded.api_fetched_at, updated_at=CURRENT_TIMESTAMP
'''

GET_PENDING_MOVIES = f'''
    SELECT rm.id, rm.original_title
    FROM {TABLE_RAW_MOVIES} rm
    LEFT JOIN {TABLE_MOVIES} m ON rm.id = m.id
    WHERE m.id IS NULL OR m.api_fetched_at IS NULL
    ORDER BY rm.popularity DESC
'''

# Credits Queries
CREATE_TABLE_MOVIE_CREDITS = f'''
    CREATE TABLE IF NOT EXISTS {TABLE_MOVIE_CREDITS} (
        movie_id INTEGER PRIMARY KEY,
        cast TEXT,
        directors TEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )
'''

INSERT_MOVIE_CREDITS = f'''
    INSERT INTO {TABLE_MOVIE_CREDITS} (movie_id, cast, directors)
    VALUES (?, ?, ?)
    ON CONFLICT(movie_id) DO UPDATE SET
        cast=excluded.cast,
        directors=excluded.directors,
        created_at=CURRENT_TIMESTAMP
'''

# Persons Queries
CREATE_TABLE_PERSONS = f'''
    CREATE TABLE IF NOT EXISTS {TABLE_PERSONS} (
        id INTEGER PRIMARY KEY,
        name TEXT,
        known_for_department TEXT,
        biography TEXT,
        birthday TEXT,
        deathday TEXT,
        gender INTEGER,
        homepage TEXT,
        imdb_id TEXT,
        place_of_birth TEXT,
        popularity REAL,
        profile_path TEXT,
        adult BOOLEAN,
        also_known_as TEXT
    )
'''

INSERT_PERSON = f'''
    INSERT INTO {TABLE_PERSONS} (
        id, name, known_for_department, biography, birthday, deathday, gender, homepage, imdb_id, place_of_birth, popularity, profile_path, adult, also_known_as
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(id) DO UPDATE SET
        name=excluded.name,
        known_for_department=excluded.known_for_department,
        biography=excluded.biography,
        birthday=excluded.birthday,
        deathday=excluded.deathday,
        gender=excluded.gender,
        homepage=excluded.homepage,
        imdb_id=excluded.imdb_id,
        place_of_birth=excluded.place_of_birth,
        popularity=excluded.popularity,
        profile_path=excluded.profile_path,
        adult=excluded.adult,
        also_known_as=excluded.also_known_as
'''

# Utility Queries
CHECK_FILE_PROCESSED = f'SELECT COUNT(*) FROM {TABLE_PROCESSED_FILES} WHERE filename = ?'

GET_MOVIES_WITH_BUDGET_NO_CREDITS = f'''
    SELECT id 
    FROM {TABLE_MOVIES} m
    LEFT JOIN {TABLE_MOVIE_CREDITS} mc 
        ON m.id = mc.movie_id 
    WHERE m.budget > 0
    AND mc.movie_id IS NULL
'''

GET_PERSONS_TO_FETCH = f'SELECT person_id FROM {TABLE_PERSONS_RAW} pr LEFT JOIN {TABLE_PERSONS} p ON pr.person_id = p.id WHERE p.id IS NULL'

# Complex Table Creations
CREATE_TABLE_MOVIE_PERSON = f'''
    CREATE TABLE IF NOT EXISTS {TABLE_MOVIE_PERSON} AS
    WITH movie_persons_raw AS (
        SELECT DISTINCT mc.movie_id,
                        actores.value ->> 'id' AS actor_id,
                        'Acting' as Job
        FROM {TABLE_MOVIE_CREDITS} mc, json_each(mc.cast) AS actores
        UNION ALL
        SELECT DISTINCT mc.movie_id,
                        actores.value ->> 'id' AS actor_id,
                        actores.value ->> 'job' as Job
        FROM {TABLE_MOVIE_CREDITS} mc, json_each(mc.directors) AS actores
    )
    SELECT DISTINCT movie_id, actor_id AS person_id, job
    FROM movie_persons_raw
'''

CREATE_TABLE_PERSONS_RAW = f"""
    CREATE TABLE IF NOT EXISTS {TABLE_PERSONS_RAW} AS
    WITH persons_raw AS (
        SELECT DISTINCT actores.value ->> 'id' AS actor_id,
                        actores.value ->> 'name' AS actor,
                        actores.value ->> 'known_for_department' AS known_for_department
        FROM {TABLE_MOVIE_CREDITS} mc, json_each(mc.cast) AS actores
        UNION ALL
        SELECT DISTINCT actores.value ->> 'id' AS actor_id,
                        actores.value ->> 'name' AS actor,
                        actores.value ->> 'known_for_department' AS known_for_department
        FROM {TABLE_MOVIE_CREDITS} mc, json_each(mc.directors) AS actores
    )
    SELECT DISTINCT actor_id AS person_id, actor AS name, known_for_department
    FROM persons_raw
"""

# Dimension Tables Templates
CREATE_DIMENSION_TABLE_TEMPLATE = '''
    CREATE TABLE IF NOT EXISTS {table_name} AS 
    SELECT DISTINCT items.value ->> '{id_key}' AS {id_column}, 
                    items.value ->> '{name_key}' AS {name_column}
    FROM MOVIES M, JSON_EACH(M.{json_field}) AS items 
    WHERE {filter_condition}
'''

CREATE_MOVIE_DIMENSION_TABLE_TEMPLATE = '''
    CREATE TABLE IF NOT EXISTS {table_name} AS 
    SELECT DISTINCT M.ID AS MOVIE_ID, 
                    items.value ->> '{id_key}' AS {dimension_id_column}
    FROM MOVIES M, JSON_EACH(M.{json_field}) AS items 
    WHERE {filter_condition}
'''

