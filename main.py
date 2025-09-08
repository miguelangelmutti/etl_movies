import os
import sys
import logging
from ingestion.ingestion_tmdb import TMDBSQLiteProcessor
from transform.transformacion_tmdb import TMDBEnricher
from dotenv import load_dotenv

def ingestation_tmdb(path_to_db, export_dir):
    """Función principal para la ingesta de datos de TMDB"""
    processor = TMDBSQLiteProcessor(path_to_db)
    
    try:
        # Conectar y preparar base de datos
        processor.connect_db()
        processor.create_tables()
        
        # Directorio con archivos de export
        export_dir = 'exports'  # Cambia por tu directorio
        
        if not os.path.exists(export_dir):
            logger.error(f"Directorio {export_dir} no existe")
            logger.info("Crea el directorio y coloca los archivos de export de TMDB ahí")
            return
        
        # Procesar todos los archivos JSON en el directorio
        json_files = [f for f in os.listdir(export_dir) 
                     if f.endswith('.json') or f.endswith('.json.gz')]
        
        if not json_files:
            logger.warning(f"No se encontraron archivos JSON en {export_dir}")
            return
        
        logger.info(f"Encontrados {len(json_files)} archivos para procesar")
        
        for json_file in sorted(json_files):
            file_path = os.path.join(export_dir, json_file)
            processor.process_json_file(file_path)        
        
    except Exception as e:
        logger.error(f"Error en el proceso principal: {e}")
    
    finally:
        processor.close()

def transform_tmdb(API_KEY, DB_PATH, RATE_LIMIT, BATCH_SIZE):
  
    enricher = TMDBEnricher(API_KEY, DB_PATH, RATE_LIMIT, BATCH_SIZE)
    
    try:
        #enricher.connect_db()
        #enricher.create_enriched_table()
        enricher.connect_db()
        #enricher.create_credits_table()
        enricher.enrich_credits_for_movies_with_budget()

        
        # Mostrar estadísticas iniciales
        initial_stats = enricher.get_enrichment_stats()
        logger.info("\n📊 ESTADÍSTICAS INICIALES:")
        logger.info(f"Películas raw: {initial_stats['total_raw_movies']:,}")
        logger.info(f"Películas enriquecidas: {initial_stats['total_enriched']:,}")
        logger.info(f"Completado: {initial_stats['completion_rate']:.1f}%")
        
        # Procesar todas las películas pendientes
        # Para procesar solo una cantidad limitada, usar: limit=1000
        enricher.enrich_all_movies(limit=None)
        
        # Estadísticas finales
        final_stats = enricher.get_enrichment_stats()
        logger.info("\n📊 ESTADÍSTICAS FINALES:")
        logger.info(f"Películas enriquecidas: {final_stats['total_enriched']:,}")
        logger.info(f"Completado: {final_stats['completion_rate']:.1f}%")
        logger.info(f"Con datos de revenue: {final_stats['movies_with_revenue']:,}")
        logger.info(f"Con runtime: {final_stats['movies_with_runtime']:,}")
        logger.info(f"Rating promedio: {final_stats['average_rating']}/10")
        
    except KeyboardInterrupt:
        logger.info("\n⏸️ Proceso interrumpido por el usuario")
    except Exception as e:
        logger.error(f"Error en proceso principal: {e}")
    finally:
        enricher.close()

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

    #ingestation_tmdb(DB_PATH, EXPORTS_PATH)
    transform_tmdb(API_KEY, DB_PATH, RATE_LIMIT, BATCH_SIZE)
