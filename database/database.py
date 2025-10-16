import sqlite3
import logging
from config import (
    LOG_FILE, LOG_FORMAT,
    PRAGMA_JOURNAL_MODE, PRAGMA_SYNCHRONOUS, PRAGMA_CACHE_SIZE, DATABASE_NAME
)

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

class DatabaseHandler:
    """Clase base para manejar conexiones a la base de datos SQLite"""
    
    def __init__(self, db_path: str = DATABASE_NAME):
        """
        Inicializa el manejador de base de datos
        
        Args:
            db_path: Ruta del archivo de base de datos SQLite
        """
        self.db_path = db_path
        self.conn = None
    
    def connect_db(self):
        """Establece conexión con la base de datos"""
        try:
            self.conn = sqlite3.connect(self.db_path, check_same_thread=False)
            self.conn.execute(f'PRAGMA journal_mode={PRAGMA_JOURNAL_MODE}')
            self.conn.execute(f'PRAGMA synchronous={PRAGMA_SYNCHRONOUS}')
            self.conn.execute(f'PRAGMA cache_size={PRAGMA_CACHE_SIZE}')
            logger.info(f"Conexión establecida con {self.db_path}")
        except Exception as e:
            logger.error(f"Error conectando a la base de datos: {e}")
            raise
    
    def close(self):
        """Cierra la conexión a la base de datos"""
        if self.conn:
            self.conn.close()
            logger.info("Conexión cerrada")