import sys
import argparse
import logging
from ingestion.ingestion_tmdb import TMDBSQLiteProcessor, TMDBEnricher
from transform.transformacion_tmdb import Transformador
from load.load_tmdb import Loader
from dotenv import load_dotenv
from config import DB_PATH, EXPORTS_PATH, RATE_LIMIT, BATCH_SIZE, API_KEY,LOG_FILE, TABLE_GENRES_KPIS
import calidad


def run_ingestion():
    ingestador = TMDBSQLiteProcessor(API_KEY, DB_PATH, EXPORTS_PATH)
    ingestador.get_json_from_tmdb_and_save()
    ingestador.ingestation_tmdb()

def run_enrichment():
    enricher = TMDBEnricher(API_KEY, DB_PATH, RATE_LIMIT, BATCH_SIZE)
    enricher.enrich_tmdb()

def run_transformation():
    transformador = Transformador(DB_PATH)
    transformador.transformar_agg_generos()

def run_load():
    loader = Loader(DB_PATH)
    loader.save_report_in_folder(f"{TABLE_GENRES_KPIS}")

def ETL_process():
        run_ingestion()
        run_enrichment()
        run_transformation()


    

if __name__ == "__main__":
    load_dotenv()
    sys.stdout.reconfigure(encoding='utf-8')

    # Creo el parser
    parser = argparse.ArgumentParser(
        description='ETL que consume datos de peliculas, generos, actores y directores de TMDB en una base de datos SQLite, realiza transformaciones analíticas y chequeos de calidad.',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
        Ejemplos de uso:
        python main.py --ingest
        python main.py --transform
        """
    )
    parser.add_argument('--transform', action='store_true',
                       help='Solo transformar datos')
    parser.add_argument('--ingest', action='store_true',
                       help='Solo ingestar y enriquecer datos')
    parser.add_argument('--load', action='store_true',
                       help='Solo guardar reportes')
    parser.add_argument('--all', action='store_true',
                       help='Ejecuta todo el proceso ETL')
    args = parser.parse_args()

    
    # Configurar logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s',
        handlers=[
            logging.FileHandler(LOG_FILE),
            logging.StreamHandler()
        ]
    )
    logger = logging.getLogger(__name__)

    if not any([args.ingest, args.transform,args.load, args.all]):
        args.all = True
    # Ejecutar todo
    
    if args.all:
     ETL_process()
    
    if args.ingest:
            run_ingestion()
            run_enrichment()
    if args.transform:
            run_transformation()
    if args.load:
            run_load()
    # Ejecutar chequeos de calidad
    calidad.run_quality_checks()