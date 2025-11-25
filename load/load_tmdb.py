from database import DatabaseHandler
import logging
import pandas as pd
from config import LOG_FILE, LOG_FORMAT, REPORTS_PATH, TABLE_GENRES_KPIS
from utils.logger import setup_logger

# Configurar logging
logger = setup_logger(__name__, LOG_FILE)

class Loader(DatabaseHandler):
    """Clase para salvar los reportes generados en la carpeta de reports"""
    
    def __init__(self, db_path: str):
        """
        Inicializa el cargador de datos
        
        Args:
            db_path: Ruta del archivo de base de datos SQLite
        """
        super().__init__(db_path)
        self.connect_db()
    
    def save_report_in_folder(self, table_report_name: str):
        """Guarda el reporte alojado en la base de datos en un archivo csv generado en la carpeta de reports"""
        try:
            logger.info(f"Exporting report {table_report_name} using Pandas...")
            
            query = f"SELECT * FROM {table_report_name}"
            df = pd.read_sql_query(query, self.conn)
            
            report_filename = self.obtener_nombre_archivo_reporte(table_report_name)
            
            # Ensure directory exists
            report_filename.parent.mkdir(parents=True, exist_ok=True)
            
            df.to_csv(report_filename, index=False, encoding='utf-8')
            
            logger.info(f"Reporte {table_report_name} guardado en {report_filename}.")
        except Exception as e:
            logger.error(f"Error guardando el reporte {table_report_name}: {e}")
            raise
        finally:
            self.close()
    
    def obtener_nombre_archivo_reporte(self, table_report_name: str):
        """Genera el nombre del archivo de reporte basado en el nombre de la tabla"""
        return REPORTS_PATH / f'{table_report_name.lower()}_report.csv'