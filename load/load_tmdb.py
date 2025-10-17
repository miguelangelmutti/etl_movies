from database import DatabaseHandler
import logging
from config import LOG_FILE, LOG_FORMAT,REPORTS_PATH,TABLE_GENRES_KPIS


# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format=LOG_FORMAT,
    handlers=[
        logging.FileHandler(LOG_FILE),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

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
            cursor = self.conn.cursor()
            cursor.execute(f"SELECT * FROM {table_report_name}")
            rows = cursor.fetchall()
            report_filename = self.obtener_nombre_archivo_reporte(table_report_name)
            with open(report_filename, 'w', encoding='utf-8') as f:
                # Escribir encabezados
                headers = [description[0] for description in cursor.description]
                f.write(','.join(headers) + '\n')
                # Escribir filas
                for row in rows:
                    f.write(','.join([str(item) for item in row]) + '\n')
            logger.info(f"Reporte {table_report_name} guardado en {report_filename}.")
        except Exception as e:
            logger.error(f"Error guardando el reporte {table_report_name}: {e}")
            raise
        finally:
            self.close()
    
    def obtener_nombre_archivo_reporte(self, table_report_name: str) -> str:
        """Genera el nombre del archivo de reporte basado en el nombre de la tabla"""
        return f'{REPORTS_PATH}/{table_report_name.lower()}_report.csv'
    