import os
from dotenv import load_dotenv

load_dotenv()

# Rutas
DATABASE_NAME = 'tmdb_movies.db'
DB_PATH = os.path.join(os.path.dirname(__file__), 'database', DATABASE_NAME)
EXPORTS_LANDING_DIRNAME = 'exports_landing'
EXPORTS_PATH = os.path.join(os.path.dirname(__file__), EXPORTS_LANDING_DIRNAME)
REPORTS_PATH = os.path.join(os.path.dirname(__file__), 'reports')

# API Configuration
API_KEY = os.getenv("TOKEN")
TMDB_BASE_URL = "https://api.themoviedb.org/3"
TMDB_EXPORTS_URL = "https://files.tmdb.org/p/exports"

# Rate Limiting
RATE_LIMIT = 0.25  # 4 requests por segundo (límite de TMDB)
BATCH_SIZE = 50    # Tamaño del lote para commits

# Logging
LOG_FILE = 'tmdb_processor.log'
LOG_LEVEL = 'INFO'
LOG_FORMAT = '%(asctime)s - %(levelname)s - %(message)s'

# Database Configuration
PRAGMA_JOURNAL_MODE = 'WAL'
PRAGMA_SYNCHRONOUS = 'NORMAL'
PRAGMA_CACHE_SIZE = 10000

# Table Names
TABLE_RAW_MOVIES = 'raw_movies'
TABLE_MOVIES = 'movies'
TABLE_MOVIE_CREDITS = 'movie_credits'
TABLE_PERSONS = 'persons'
TABLE_PERSONS_RAW = 'persons_raw'
TABLE_MOVIE_PERSON = 'movie_person'
TABLE_PROCESSED_FILES = 'processed_files'
TABLE_ENRICHMENT_LOG = 'enrichment_log'
TABLE_GENRES = 'GENRES'
TABLE_MOVIE_GENRES = 'MOVIE_GENRES'
TABLE_COUNTRIES = 'COUNTRIES'
TABLE_MOVIE_COUNTRIES = 'MOVIE_COUNTRIES'
TABLE_LANGUAGES = 'LANGUAGES'
TABLE_MOVIE_LANGUAJES = 'MOVIE_LANGUAJES'
TABLE_PRODUCTION_COMPANIES = 'PRODUCTION_COMPANIES'
TABLE_PRODUCTION_MOVIE = 'PRODUCTION_MOVIE'

# Table Names for transformation module
TABLE_GENRES_KPIS = 'AGG_GENRES_KPI'

# API Language
API_LANGUAGE = 'es-ES'

# File Processing
PROGRESS_LOG_INTERVAL = 10000  # Log progreso cada N líneas
EXPORT_FILE_TEMPLATE = "movie_ids_MM_DD_YYYY.json.gz"
