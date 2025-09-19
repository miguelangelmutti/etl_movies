import os
import sys
import logging
from ingestion.ingestion_tmdb import TMDBSQLiteProcessor, TMDBEnricher
from dotenv import load_dotenv



if __name__ == "__main__":
    sys.stdout.reconfigure(encoding='utf-8')
    # Configurar logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s',
        handlers=[
            logging.FileHandler('tmdb_processor.log'),
            logging.StreamHandler()
        ]
    )
    logger = logging.getLogger(__name__)

    # Cargar variables de entorno
    load_dotenv()

    DB_PATH = os.path.join(os.path.dirname(__file__), 'database', 'tmdb_movies.db')    
    EXPORTS_PATH = os.path.join(os.path.dirname(__file__), 'exports')
    API_KEY = os.getenv("TOKEN")
    RATE_LIMIT = 0.25  # 4 requests por segundo (límite de TMDB)
    BATCH_SIZE = 50    # Tamaño del lote para commits
    
    # Ejecutar ingesta y enriquecimiento
    ingestador = TMDBSQLiteProcessor(API_KEY, DB_PATH,EXPORTS_PATH)
    ingestador.get_json_from_tmdb_and_save()
    #ingestador.ingestation_tmdb()

    #enricher = TMDBEnricher(API_KEY, DB_PATH, RATE_LIMIT, BATCH_SIZE)
    #enricher.enrich_tmdb()
