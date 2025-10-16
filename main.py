import os
import sys
import logging
from ingestion.ingestion_tmdb import TMDBSQLiteProcessor, TMDBEnricher
from transform.transformacion_tmdb import Transformador
from dotenv import load_dotenv
from config import DB_PATH, EXPORTS_PATH, RATE_LIMIT, BATCH_SIZE, API_KEY
import calidad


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

    # Ejecutar ingesta y enriquecimiento
    ingestador = TMDBSQLiteProcessor(API_KEY, DB_PATH,EXPORTS_PATH)
    ingestador.get_json_from_tmdb_and_save()
    ingestador.ingestation_tmdb()

    enricher = TMDBEnricher(API_KEY, DB_PATH, RATE_LIMIT, BATCH_SIZE)
    enricher.enrich_tmdb()

    transformador = Transformador(DB_PATH)
    transformador.transformar_agg_generos()
    
    # Ejecutar chequeos de calidad
    calidad.run_quality_checks()