import sqlite3
import json
import os
import gzip
from datetime import datetime
import logging
from typing import List, Dict, Any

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

class TMDBSQLiteProcessor:
    def __init__(self, db_path: str = 'tmdb_movies.db'):
        """
        Inicializa el procesador de exports de TMDB
        
        Args:
            db_path: Ruta del archivo de base de datos SQLite
        """
        self.db_path = db_path
        self.conn = None
        self.processed_count = 0
        self.error_count = 0
        
    def connect_db(self):
        """Establece conexión con la base de datos"""
        try:
            self.conn = sqlite3.connect(self.db_path)
            self.conn.execute('PRAGMA journal_mode=WAL')  # Mejora performance
            self.conn.execute('PRAGMA synchronous=NORMAL')
            logger.info(f"Conexión establecida con {self.db_path}")
        except Exception as e:
            logger.error(f"Error conectando a la base de datos: {e}")
            raise
    
    def create_tables(self):
        """Crea las tablas necesarias en la base de datos"""
        try:
            cursor = self.conn.cursor()
            
            # Tabla principal de películas
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS movies (
                    id INTEGER PRIMARY KEY,
                    adult BOOLEAN NOT NULL,
                    original_title TEXT NOT NULL,
                    popularity REAL NOT NULL,
                    video BOOLEAN NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            ''')
            
            # Índices para mejorar performance
            cursor.execute('''
                CREATE INDEX IF NOT EXISTS idx_movies_popularity 
                ON movies(popularity DESC)
            ''')
            
            cursor.execute('''
                CREATE INDEX IF NOT EXISTS idx_movies_adult 
                ON movies(adult)
            ''')
            
            cursor.execute('''
                CREATE INDEX IF NOT EXISTS idx_movies_video 
                ON movies(video)
            ''')
            
            cursor.execute('''
                CREATE INDEX IF NOT EXISTS idx_movies_title 
                ON movies(original_title)
            ''')
            
            # Tabla para tracking de archivos procesados
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS processed_files (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    filename TEXT UNIQUE NOT NULL,
                    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    records_count INTEGER NOT NULL,
                    file_size INTEGER,
                    errors_count INTEGER DEFAULT 0
                )
            ''')
            
            self.conn.commit()
            logger.info("Tablas creadas/verificadas correctamente")
            
        except Exception as e:
            logger.error(f"Error creando tablas: {e}")
            raise
    
    def file_already_processed(self, filename: str) -> bool:
        """Verifica si un archivo ya fue procesado"""
        cursor = self.conn.cursor()
        cursor.execute(
            'SELECT COUNT(*) FROM processed_files WHERE filename = ?',
            (filename,)
        )
        return cursor.fetchone()[0] > 0
    
    def process_json_file(self, file_path: str, batch_size: int = 1000):
        """
        Procesa un archivo JSON de export de TMDB
        
        Args:
            file_path: Ruta al archivo JSON
            batch_size: Número de registros a procesar por lote
        """
        filename = os.path.basename(file_path)
        
        # Verificar si ya fue procesado
        if self.file_already_processed(filename):
            logger.info(f"Archivo {filename} ya fue procesado anteriormente")
            return
        
        logger.info(f"Procesando archivo: {filename}")
        
        try:
            file_size = os.path.getsize(file_path)
            open_func = gzip.open if file_path.endswith('.gz') else open
            
            with open_func(file_path, 'rt', encoding='utf-8') as file:
                batch = []
                line_count = 0
                error_count = 0
                
                for line in file:
                    line_count += 1
                    
                    try:
                        # Parsear JSON de cada línea
                        movie_data = json.loads(line.strip())
                        
                        # Validar campos requeridos
                        if self.validate_movie_data(movie_data):
                            batch.append(self.extract_movie_fields(movie_data))
                        
                        # Procesar lote cuando alcance el tamaño
                        if len(batch) >= batch_size:
                            self.insert_batch(batch)
                            batch = []
                            
                        # Log progreso cada 10000 líneas
                        if line_count % 10000 == 0:
                            logger.info(f"Procesadas {line_count:,} líneas...")
                            
                    except json.JSONDecodeError as e:
                        error_count += 1
                        logger.warning(f"Error JSON en línea {line_count}: {e}")
                        
                    except Exception as e:
                        error_count += 1
                        logger.warning(f"Error procesando línea {line_count}: {e}")
                
                # Procesar último lote si existe
                if batch:
                    self.insert_batch(batch)
                
                # Registrar archivo como procesado
                self.mark_file_as_processed(filename, line_count, file_size, error_count)
                
                logger.info(f"✅ Archivo {filename} procesado: {line_count:,} líneas, {error_count} errores")
                
        except Exception as e:
            logger.error(f"Error procesando archivo {file_path}: {e}")
            raise
    
    def validate_movie_data(self, data: Dict[Any, Any]) -> bool:
        """
        Valida que los datos de la película tengan los campos requeridos
        
        Args:
            data: Diccionario con datos de la película
            
        Returns:
            True si los datos son válidos
        """
        required_fields = ['adult', 'id', 'original_title', 'popularity', 'video']
        
        for field in required_fields:
            if field not in data:
                return False
            
            # Validaciones específicas
            if field == 'id' and not isinstance(data[field], int):
                return False
            if field == 'adult' and not isinstance(data[field], bool):
                return False
            if field == 'video' and not isinstance(data[field], bool):
                return False
            if field == 'original_title' and not isinstance(data[field], str):
                return False
            if field == 'popularity' and not isinstance(data[field], (int, float)):
                return False
        
        return True
    
    def extract_movie_fields(self, data: Dict[Any, Any]) -> tuple:
        """
        Extrae los campos necesarios de los datos de la película
        
        Args:
            data: Diccionario con datos completos de la película
            
        Returns:
            Tupla con los campos para insertar en la base de datos
        """
        return (
            data['id'],
            data['adult'],
            data['original_title'],
            float(data['popularity']),
            data['video']
        )
    
    def insert_batch(self, batch: List[tuple]):
        """
        Inserta un lote de películas en la base de datos
        
        Args:
            batch: Lista de tuplas con datos de películas
        """
        try:
            cursor = self.conn.cursor()
            cursor.executemany('''
                INSERT OR REPLACE INTO movies 
                (id, adult, original_title, popularity, video, updated_at)
                VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            ''', batch)
            
            self.conn.commit()
            self.processed_count += len(batch)
            
        except Exception as e:
            logger.error(f"Error insertando lote: {e}")
            self.conn.rollback()
            raise
    
    def mark_file_as_processed(self, filename: str, records_count: int, 
                             file_size: int, errors_count: int):
        """Marca un archivo como procesado"""
        cursor = self.conn.cursor()
        cursor.execute('''
            INSERT OR REPLACE INTO processed_files 
            (filename, records_count, file_size, errors_count)
            VALUES (?, ?, ?, ?)
        ''', (filename, records_count, file_size, errors_count))
        self.conn.commit()
    
    def get_statistics(self) -> Dict[str, Any]:
        """Obtiene estadísticas de la base de datos"""
        cursor = self.conn.cursor()
        
        # Estadísticas básicas
        cursor.execute('SELECT COUNT(*) FROM movies')
        total_movies = cursor.fetchone()[0]
        
        cursor.execute('SELECT COUNT(*) FROM movies WHERE adult = 0')
        non_adult_movies = cursor.fetchone()[0]
        
        cursor.execute('SELECT COUNT(*) FROM movies WHERE video = 0')
        theatrical_movies = cursor.fetchone()[0]
        
        cursor.execute('SELECT AVG(popularity) FROM movies')
        avg_popularity = cursor.fetchone()[0]
        
        cursor.execute('SELECT MAX(popularity) FROM movies')
        max_popularity = cursor.fetchone()[0]
        
        cursor.execute('SELECT COUNT(*) FROM processed_files')
        processed_files = cursor.fetchone()[0]
        
        return {
            'total_movies': total_movies,
            'non_adult_movies': non_adult_movies,
            'theatrical_movies': theatrical_movies,
            'avg_popularity': round(avg_popularity, 4) if avg_popularity else 0,
            'max_popularity': max_popularity,
            'processed_files': processed_files
        }
    
    def query_top_movies(self, limit: int = 100, exclude_adult: bool = True, 
                        exclude_video: bool = True) -> List[Dict]:
        """
        Consulta las películas más populares
        
        Args:
            limit: Número máximo de resultados
            exclude_adult: Excluir contenido para adultos
            exclude_video: Excluir videos (no películas teatrales)
            
        Returns:
            Lista de diccionarios con datos de películas
        """
        cursor = self.conn.cursor()
        
        where_conditions = []
        params = []
        
        if exclude_adult:
            where_conditions.append('adult = 0')
        
        if exclude_video:
            where_conditions.append('video = 0')
        
        where_clause = 'WHERE ' + ' AND '.join(where_conditions) if where_conditions else ''
        
        query = f'''
            SELECT id, adult, original_title, popularity, video
            FROM movies 
            {where_clause}
            ORDER BY popularity DESC 
            LIMIT ?
        '''
        
        params.append(limit)
        cursor.execute(query, params)
        
        columns = [desc[0] for desc in cursor.description]
        return [dict(zip(columns, row)) for row in cursor.fetchall()]
    
    def close(self):
        """Cierra la conexión a la base de datos"""
        if self.conn:
            self.conn.close()
            logger.info("Conexión cerrada")

def main():
    """Función principal del script"""
    processor = TMDBSQLiteProcessor('tmdb_movies.db')
    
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

if __name__ == "__main__":
    main()