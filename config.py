import os
from dotenv import load_dotenv

load_dotenv()

DB_PATH = os.path.join(os.path.dirname(__file__), 'database', 'tmdb_movies.db')
EXPORTS_PATH = os.path.join(os.path.dirname(__file__), 'exports')
RATE_LIMIT = 0.25  # 4 requests por segundo (límite de TMDB)
BATCH_SIZE = 50    # Tamaño del lote para commits
API_KEY = os.getenv("TOKEN")
