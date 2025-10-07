import sqlite3
import json
import os
import gzip
from datetime import datetime, timedelta
import logging
from typing import List, Dict, Any, Optional
import requests
import time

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
    def __init__(self,api_key: str, db_path: str = 'tmdb_movies.db', exports_dir: str = 'exports'):
        """
        Inicializa el procesador de exports de TMDB
        
        Args:
            db_path: Ruta del archivo de base de datos SQLite
        """
        self.api_key = api_key
        self.db_path = db_path
        self.exports_dir = exports_dir
        self.conn = None
        self.processed_count = 0
        self.error_count = 0
    
    def get_json_from_tmdb_and_save(self) -> Optional[Dict[str, Any]]:
        """
        Realiza una petición GET a la API de TMDB y devuelve el JSON
        
        Args:
            endpoint: Endpoint de la API (e.g. '/movie/550')
            params: Parámetros adicionales para la petición
            
        Returns:
            Diccionario con la respuesta JSON o None si hay error
        """
        base_url = "https://api.themoviedb.org/3"
        headers = {
            'accept': 'application/json',
            'Authorization': f'Bearer {self.api_key}'
        }
        
        try:    
            ayer = datetime.today() - timedelta(days=1)
            fecha = ayer.strftime("%m_%d_%Y")
            template = "movie_ids_MM_DD_YYYY.json.gz"
            filename = template.replace("MM_DD_YYYY", fecha)
            url = f"https://files.tmdb.org/p/exports/{filename}"
            r = requests.get(url=url,headers=headers)
            # Verificar si la solicitud fue exitosa 
            if r.status_code == 200:
                logger.info("Datos obtenidos correctamente")
                with open(os.path.join(self.exports_dir,filename), "wb") as f:
                    f.write(r.content)
                    logger.info(f"guardados en : {os.path.join(self.exports_dir,filename)}")
                
        except Exception as e:
            logger.error(f"Excepción en petición a {endpoint}: {e}")
            return None
        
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
                CREATE TABLE IF NOT EXISTS raw_movies (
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
                ON raw_movies(popularity DESC)
            ''')
            
            cursor.execute('''
                CREATE INDEX IF NOT EXISTS idx_movies_adult 
                ON raw_movies(adult)
            ''')
            
            cursor.execute('''
                CREATE INDEX IF NOT EXISTS idx_movies_video 
                ON raw_movies(video)
            ''')
            
            cursor.execute('''
                CREATE INDEX IF NOT EXISTS idx_movies_title 
                ON raw_movies(original_title)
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
                INSERT OR REPLACE INTO raw_movies 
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
        cursor.execute('SELECT COUNT(*) FROM raw_movies')
        total_movies = cursor.fetchone()[0]
        
        cursor.execute('SELECT COUNT(*) FROM raw_movies WHERE adult = 0')
        non_adult_movies = cursor.fetchone()[0]
        
        cursor.execute('SELECT COUNT(*) FROM raw_movies WHERE video = 0')
        theatrical_movies = cursor.fetchone()[0]
        
        cursor.execute('SELECT AVG(popularity) FROM raw_movies')
        avg_popularity = cursor.fetchone()[0]
        
        cursor.execute('SELECT MAX(popularity) FROM raw_movies')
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
            FROM raw_movies 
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

    def incremental_insert_from_latest_json(self):
        """
        Inserta de forma incremental los IDs nuevos del último archivo NDJSON descargado en exports_dir a la tabla raw_movies.
        Soporta archivos .json y .json.gz, pero espera NDJSON (una película por línea).
        """
        files = [f for f in os.listdir(self.exports_dir) if f.endswith('.json') or f.endswith('.json.gz')]
        if not files:
            logger.info("No hay archivos JSON en exports.")
            return
        latest_file = max(files, key=lambda f: os.path.getmtime(os.path.join(self.exports_dir, f)))
        latest_path = os.path.join(self.exports_dir, latest_file)

        if self.file_already_processed(latest_file):
            logger.info(f"Archivo {latest_file} ya fue procesado anteriormente")
            return

        # Leer NDJSON línea por línea
        open_func = gzip.open if latest_file.endswith('.gz') else open
        data = []
        try:
            #self.process_json_file(latest_path)
            with open_func(latest_path, 'rt', encoding='utf-8') as f:
                for line in f:
                    line = line.strip()
                    if line.strip():
                        try:
                            data.append(json.loads(line))
                        except json.JSONDecodeError as e:
                            logger.warning(f"Error JSON en línea: {e}")
        except Exception as e:
            logger.error(f"Error leyendo archivo {latest_path}: {e}")
            return

        # Extraer IDs
        ids_in_json = {item['id'] for item in data if 'id' in item}

        # Consultar IDs existentes en raw_movies
        cursor = self.conn.cursor()
        cursor.execute('SELECT id FROM raw_movies')
        ids_in_db = {row[0] for row in cursor.fetchall()}

        # Filtrar nuevos IDs
        new_ids = ids_in_json - ids_in_db
        logger.info(f"Nuevos IDs a insertar: {len(new_ids)}")

        # Insertar nuevos registros (adapta según estructura de raw_movies)
        batch = []
        for item in data:
            if item.get('id') in new_ids:
                if self.validate_movie_data(item):
                    batch.append(self.extract_movie_fields(item))
        if batch:
            self.insert_batch(batch)
            logger.info(f"Insertados {len(batch)} nuevos registros en raw_movies.")
            self.mark_file_as_processed(latest_file, len(data), os.path.getsize(latest_path), 0)
        else:
            logger.info("No hay registros nuevos válidos para insertar.")

    def ingestation_tmdb(self):
        """Función principal para la ingesta de datos de TMDB"""        
    
        try:
            # Conectar y preparar base de datos
            self.connect_db()
            self.create_tables()
                                                
            if not os.path.exists(self.exports_dir):
                logger.error(f"Directorio {self.exports_dir} no existe")
                logger.info("Creando el directorio y coloca los archivos de export de TMDB ahí...")
                self.get_json_from_tmdb_and_save()
                                        
            # Procesar el archivo más reciente
            self.incremental_insert_from_latest_json()
            
            
        except Exception as e:
            logger.error(f"Error en el proceso principal: {e}")
        
        finally:
            self.close()


class TMDBEnricher:
    def __init__(self, api_key: str, db_path: str = 'tmdb_movies.db', 
                 rate_limit: float = 0.25, batch_size: int = 100):
        """
        Enriquecedor de datos de películas usando la API de TMDB
        
        Args:
            api_key: Clave de API de TMDB
            db_path: Ruta de la base de datos SQLite
            rate_limit: Tiempo de espera entre requests (segundos)
            batch_size: Tamaño del lote para commits
        """
        self.api_key = api_key
        self.db_path = db_path
        self.rate_limit = rate_limit
        self.batch_size = batch_size
        
        self.base_url = "https://api.themoviedb.org/3"
        self.headers = {
            'accept': 'application/json',
            'Authorization': f'Bearer {api_key}'
        }
        
        self.conn = None
        self.processed_count = 0
        self.error_count = 0
        self.skipped_count = 0
        
    def connect_db(self):
        """Conecta a la base de datos"""
        try:
            self.conn = sqlite3.connect(self.db_path, check_same_thread=False)
            self.conn.execute('PRAGMA journal_mode=WAL')
            self.conn.execute('PRAGMA synchronous=NORMAL')
            self.conn.execute('PRAGMA cache_size=10000')
            logger.info(f"Conectado a {self.db_path}")
        except Exception as e:
            logger.error(f"Error conectando a BD: {e}")
            raise
    
    def create_enriched_table(self):
        """Crea la tabla movies enriquecida con todos los campos de la API"""
        try:
            cursor = self.conn.cursor()
            
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS movies (
                    -- Campos básicos
                    id INTEGER PRIMARY KEY,
                    imdb_id TEXT,
                    adult BOOLEAN,
                    backdrop_path TEXT,
                    belongs_to_collection TEXT, -- JSON string
                    budget INTEGER DEFAULT 0,
                    homepage TEXT,
                    original_language TEXT,
                    original_title TEXT,
                    overview TEXT,
                    popularity REAL,
                    poster_path TEXT,
                    release_date DATE,
                    revenue INTEGER DEFAULT 0,
                    runtime INTEGER,
                    status TEXT,
                    tagline TEXT,
                    title TEXT,
                    video BOOLEAN,
                    vote_average REAL,
                    vote_count INTEGER,
                    
                    -- Campos JSON como texto (para flexibilidad)
                    genres TEXT, -- JSON array de géneros
                    production_companies TEXT, -- JSON array de compañías
                    production_countries TEXT, -- JSON array de países  
                    spoken_languages TEXT, -- JSON array de idiomas
                    
                    -- Metadatos de procesamiento
                    api_fetched_at TIMESTAMP,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            ''')
            
            # Crear índices para consultas eficientes
            indices = [
                'CREATE INDEX IF NOT EXISTS idx_movies_release_date ON movies(release_date)',
                'CREATE INDEX IF NOT EXISTS idx_movies_vote_average ON movies(vote_average)',
                'CREATE INDEX IF NOT EXISTS idx_movies_popularity ON movies(popularity DESC)',
                'CREATE INDEX IF NOT EXISTS idx_movies_revenue ON movies(revenue DESC)',
                'CREATE INDEX IF NOT EXISTS idx_movies_budget ON movies(budget DESC)',
                'CREATE INDEX IF NOT EXISTS idx_movies_runtime ON movies(runtime)',
                'CREATE INDEX IF NOT EXISTS idx_movies_status ON movies(status)',
                'CREATE INDEX IF NOT EXISTS idx_movies_adult ON movies(adult)',
                'CREATE INDEX IF NOT EXISTS idx_movies_original_language ON movies(original_language)',
                'CREATE INDEX IF NOT EXISTS idx_movies_api_fetched ON movies(api_fetched_at)'
            ]
            
            for index_sql in indices:
                cursor.execute(index_sql)
            
            # Tabla para tracking de procesamiento por lotes
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS enrichment_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    batch_start INTEGER,
                    batch_end INTEGER,
                    processed_count INTEGER,
                    error_count INTEGER,
                    started_at TIMESTAMP,
                    completed_at TIMESTAMP,
                    status TEXT DEFAULT 'in_progress'
                )
            ''')
            
            self.conn.commit()
            logger.info(" Tabla movies enriquecida creada/verificada")
            
        except Exception as e:
            logger.error(f"Error creando tabla enriquecida: {e}")
            raise
    
    def get_pending_movies(self, limit: Optional[int] = None, 
                          offset: int = 0) -> List[tuple]:
        """
        Obtiene películas que aún no han sido enriquecidas con la API
        
        Args:
            limit: Número máximo de películas a procesar
            offset: Offset para paginación
            
        Returns:
            Lista de tuplas (id, original_title) de películas pendientes
        """
        cursor = self.conn.cursor()
        
        # Películas en raw_movies que no están en movies o que no tienen api_fetched_at
        query = '''
            SELECT rm.id, rm.original_title
            FROM raw_movies rm
            LEFT JOIN movies m ON rm.id = m.id
            WHERE m.id IS NULL OR m.api_fetched_at IS NULL
            ORDER BY rm.popularity DESC
        '''
        
        if limit:
            query += f' LIMIT {limit} OFFSET {offset}'
        
        cursor.execute(query)
        return cursor.fetchall()
    
    def fetch_movie_details(self, movie_id: int) -> Optional[Dict[Any, Any]]:
        """
        Obtiene detalles completos de una película desde la API
        
        Args:
            movie_id: ID de la película en TMDB
            
        Returns:
            Diccionario con datos de la película o None si hay error
        """
        try:
            url = f"{self.base_url}/movie/{movie_id}"
            params = {'language': 'es-ES'}
            
            response = requests.get(url, headers=self.headers, params=params)
            
            if response.status_code == 200:
                return response.json()
            elif response.status_code == 404:
                logger.warning(f"Película {movie_id} no encontrada (404)")
                return None
            elif response.status_code == 429:
                logger.warning("Rate limit alcanzado, esperando...")
                time.sleep(2)
                return self.fetch_movie_details(movie_id)  # Reintentar
            else:
                logger.warning(f"Error {response.status_code} para película {movie_id}")
                return None
                
        except Exception as e:
            logger.error(f"Error fetching película {movie_id}: {e}")
            return None
    
    def process_movie_data(self, movie_data: Dict[Any, Any]) -> Dict[str, Any]:
        """
        Procesa y limpia los datos de la película para inserción
        
        Args:
            movie_data: Datos raw de la API
            
        Returns:
            Diccionario con datos procesados
        """
        def safe_get(data, key, default=None):
            """Obtiene valor de forma segura"""
            value = data.get(key, default)
            return value if value is not None else default
        
        def json_or_null(data):
            """Convierte a JSON string o NULL"""
            return json.dumps(data, ensure_ascii=False) if data else None
        
        processed = {
            'id': movie_data.get('id'),
            'imdb_id': safe_get(movie_data, 'imdb_id'),
            'adult': safe_get(movie_data, 'adult', False),
            'backdrop_path': safe_get(movie_data, 'backdrop_path'),
            'belongs_to_collection': json_or_null(movie_data.get('belongs_to_collection')),
            'budget': safe_get(movie_data, 'budget', 0),
            'homepage': safe_get(movie_data, 'homepage'),
            'original_language': safe_get(movie_data, 'original_language'),
            'original_title': safe_get(movie_data, 'original_title'),
            'overview': safe_get(movie_data, 'overview'),
            'popularity': safe_get(movie_data, 'popularity', 0.0),
            'poster_path': safe_get(movie_data, 'poster_path'),
            'release_date': safe_get(movie_data, 'release_date') or None,
            'revenue': safe_get(movie_data, 'revenue', 0),
            'runtime': safe_get(movie_data, 'runtime'),
            'status': safe_get(movie_data, 'status'),
            'tagline': safe_get(movie_data, 'tagline'),
            'title': safe_get(movie_data, 'title'),
            'video': safe_get(movie_data, 'video', False),
            'vote_average': safe_get(movie_data, 'vote_average', 0.0),
            'vote_count': safe_get(movie_data, 'vote_count', 0),
            'genres': json_or_null(movie_data.get('genres')),
            'production_companies': json_or_null(movie_data.get('production_companies')),
            'production_countries': json_or_null(movie_data.get('production_countries')),
            'spoken_languages': json_or_null(movie_data.get('spoken_languages')),
            'api_fetched_at': datetime.now().isoformat()
        }
        
        return processed
    
    def insert_movie(self, movie_data: Dict[str, Any]):
        """Inserta o actualiza una película en la tabla movies"""
        try:
            cursor = self.conn.cursor()
            
            placeholders = ', '.join(['?' for _ in movie_data.keys()])
            columns = ', '.join(movie_data.keys())
            update_clause = ', '.join([f'{k} = excluded.{k}' for k in movie_data.keys() if k != 'id'])
            
            sql = f'''
                INSERT INTO movies ({columns})
                VALUES ({placeholders})
                ON CONFLICT(id) DO UPDATE SET
                {update_clause},
                updated_at = CURRENT_TIMESTAMP
            '''
            
            cursor.execute(sql, list(movie_data.values()))
            
        except Exception as e:
            logger.error(f"Error insertando película {movie_data.get('id')}: {e}")
            raise
    
    def create_credits_table(self):
        """Crea la tabla para almacenar cast y directores de cada película"""
        try:
            cursor = self.conn.cursor()
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS movie_credits (
                    movie_id INTEGER PRIMARY KEY,
                    cast TEXT,
                    directors TEXT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            ''')
            self.conn.commit()
            logger.info("Tabla movie_credits creada/verificada")
        except Exception as e:
            logger.error(f"Error creando tabla movie_credits: {e}")
            raise

    def drop_tables_if_exists(self,tables: List[str]):
        """Elimina tablas si existen"""
        try:
            cursor = self.conn.cursor()
            for table in tables:
                cursor.execute(f'DROP TABLE IF EXISTS {table}')
                logger.info(f"Tabla {table} eliminada si existía")
            self.conn.commit()
        except Exception as e:
            logger.error(f"Error eliminando tablas: {e}")
            raise
    
    def create_genres_table(self):
        """Crea la tabla para almacenar géneros únicos"""
        try:
            cursor = self.conn.cursor()
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS GENRES AS 
                SELECT DISTINCT GENEROS.VALUE ->> 'id' AS GENERO_ID, GENEROS.VALUE ->> 'name' AS GENERO
                FROM MOVIES M , JSON_EACH(M.GENRES) AS GENEROS 
                WHERE BUDGET > 0
            ''')
            self.conn.commit()
            logger.info("Tabla genres creada/verificada")
        except Exception as e:
            logger.error(f"Error creando tabla genres: {e}")
            raise

    def create_movie_genres_table(self):
        """Crea la tabla para almacenar los géneros de las películas"""
        try:
            cursor = self.conn.cursor()
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS MOVIE_GENRES AS 
                SELECT DISTINCT M.ID MOVIE_ID, GENEROS.VALUE ->> 'id'
                FROM MOVIES M , JSON_EACH(M.GENRES) AS GENEROS 
                WHERE BUDGET > 0
            ''')
            self.conn.commit()
            logger.info("Tabla movie_genres creada/verificada")
        except Exception as e:
            logger.error(f"Error creando tabla genres: {e}")
            raise
    # Funciones para COUNTRIES
    def create_countries_table(self):
        """Crea la tabla para almacenar países únicos"""
        try:
            cursor = self.conn.cursor()
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS COUNTRIES AS 
                SELECT DISTINCT PAISES.VALUE ->> 'iso_3166_1' AS PAIS_ID, 
                            PAISES.VALUE ->> 'name' AS PAIS
                FROM MOVIES M, JSON_EACH(M.production_countries) AS PAISES 
                WHERE BUDGET > 0
            ''')
            self.conn.commit()
            logger.info("Tabla countries creada/verificada")
        except Exception as e:
            logger.error(f"Error creando tabla countries: {e}")
            raise

    def create_movie_countries_table(self):
        """Crea la tabla para almacenar los países de las películas"""
        try:
            cursor = self.conn.cursor()
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS MOVIE_COUNTRIES AS 
                SELECT DISTINCT M.ID AS MOVIE_ID, 
                            PAISES.VALUE ->> 'iso_3166_1' AS PAIS_ID
                FROM MOVIES M, JSON_EACH(M.production_countries) AS PAISES 
                WHERE BUDGET > 0
            ''')
            self.conn.commit()
            logger.info("Tabla movie_countries creada/verificada")
        except Exception as e:
            logger.error(f"Error creando tabla movie_countries: {e}")
            raise

    # Funciones para LANGUAGES
    def create_languages_table(self):
        """Crea la tabla para almacenar idiomas únicos"""
        try:
            cursor = self.conn.cursor()
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS LANGUAGES AS 
                SELECT DISTINCT LENGUAJES.VALUE ->> 'iso_639_1' AS LENGUAJE_ID, 
                            LENGUAJES.VALUE ->> 'english_name' AS LENGUAJE
                FROM MOVIES M, JSON_EACH(M.spoken_languages) AS LENGUAJES 
                WHERE BUDGET > 0
            ''')
            self.conn.commit()
            logger.info("Tabla languages creada/verificada")
        except Exception as e:
            logger.error(f"Error creando tabla languages: {e}")
            raise

    def create_movie_languages_table(self):
        """Crea la tabla para almacenar los idiomas de las películas"""
        try:
            cursor = self.conn.cursor()
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS MOVIE_LANGUAJES AS 
                SELECT DISTINCT M.ID AS MOVIE_ID, 
                            LENGUAJES.VALUE ->> 'iso_639_1' AS LENGUAJE_ID
                FROM MOVIES M, JSON_EACH(M.spoken_languages) AS LENGUAJES 
                WHERE BUDGET > 0
            ''')
            self.conn.commit()
            logger.info("Tabla movie_languajes creada/verificada")
        except Exception as e:
            logger.error(f"Error creando tabla movie_languajes: {e}")
            raise

    # Funciones para PRODUCTION COMPANIES
    def create_production_companies_table(self):
        """Crea la tabla para almacenar productoras únicas"""
        try:
            cursor = self.conn.cursor()
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS PRODUCTION_COMPANIES AS 
                SELECT DISTINCT PRODUCTORAS.VALUE ->> 'id' AS PRODUCTORA_ID, 
                            PRODUCTORAS.VALUE ->> 'name' AS PRODUCTORA
                FROM MOVIES M, JSON_EACH(M.production_companies) AS PRODUCTORAS 
                WHERE BUDGET > 0
            ''')
            self.conn.commit()
            logger.info("Tabla production_companies creada/verificada")
        except Exception as e:
            logger.error(f"Error creando tabla production_companies: {e}")
            raise

    def create_production_movie_table(self):
        """Crea la tabla para almacenar las productoras de las películas"""
        try:
            cursor = self.conn.cursor()
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS PRODUCTION_MOVIE AS 
                SELECT DISTINCT M.ID AS MOVIE_ID, 
                            PRODUCTORAS.VALUE ->> 'id' AS PRODUCTORA_ID
                FROM MOVIES M, JSON_EACH(M.production_companies) AS PRODUCTORAS 
                WHERE BUDGET > 0
            ''')
            self.conn.commit()
            logger.info("Tabla production_movie creada/verificada")
        except Exception as e:
            logger.error(f"Error creando tabla production_movie: {e}")
            raise        
    
    def create_models_table(self):
        """Crea las tablas de generos, países, idiomas y productoras en base a los datos de movies"""
        self.drop_tables_if_exist(['GENRES', 'MOVIE_GENRES', 'COUNTRIES', 'MOVIE_COUNTRIES',
                                   'LANGUAGES', 'MOVIE_LANGUAJES', 'PRODUCTION_COMPANIES', 'PRODUCTION_MOVIE'])
        self.create_genres_table()
        self.create_movie_genres_table()
        self.create_countries_table()
        self.create_movie_countries_table()
        self.create_languages_table()
        self.create_movie_languages_table()
        self.create_production_companies_table()
        self.create_production_movie_table()


    def insert_movie_credits(self, movie_id: int, cast: list, directors: list):
        """Inserta o actualiza los créditos de una película"""
        try:
            cursor = self.conn.cursor()
            cursor.execute('''
                INSERT INTO movie_credits (movie_id, cast, directors)
                VALUES (?, ?, ?)
                ON CONFLICT(movie_id) DO UPDATE SET
                    cast=excluded.cast,
                    directors=excluded.directors,
                    created_at=CURRENT_TIMESTAMP
            ''', (movie_id, json.dumps(cast, ensure_ascii=False), json.dumps(directors, ensure_ascii=False)))
            self.conn.commit()
            logger.info(f"Créditos insertados para película {movie_id}")
        except Exception as e:
            logger.error(f"Error insertando créditos para película {movie_id}: {e}")
            raise
    
    def create_persons_raw_table(self):
        """
        Crea la tabla persons_raw a partir de los ids y nombres únicos de actores y directores en movie_credits.
        """
        try:
            cursor = self.conn.cursor()
            cursor.execute('DROP TABLE IF EXISTS movie_person')
            cursor.execute('''
                    CREATE TABLE IF NOT EXISTS movie_person AS
                    WITH movie_persons_raw AS (
                        SELECT DISTINCT mc.movie_id,
                                        actores.value ->> 'id' AS actor_id,
                                        'Acting' as Job
                        FROM movie_credits mc, json_each(mc.cast) AS actores
                        UNION ALL
                        SELECT DISTINCT mc.movie_id,
                                        actores.value ->> 'id' AS actor_id,
                                        actores.value ->> 'job' as Job
                        FROM movie_credits mc, json_each(mc.directors) AS actores
                    )
                    SELECT DISTINCT movie_id, actor_id AS person_id, job
                    FROM movie_persons_raw
                    ''')           
            cursor.execute('DROP TABLE IF EXISTS persons_raw')
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS persons_raw AS
                WITH persons_raw AS (
                    SELECT DISTINCT actores.value ->> 'id' AS actor_id,
                                    actores.value ->> 'name' AS actor,
                                    actores.value ->> 'known_for_department' AS known_for_department
                    FROM movie_credits mc, json_each(mc.cast) AS actores
                    UNION ALL
                    SELECT DISTINCT actores.value ->> 'id' AS actor_id,
                                    actores.value ->> 'name' AS actor,
                                    actores.value ->> 'known_for_department' AS known_for_department
                    FROM movie_credits mc, json_each(mc.directors) AS actores
                )
                SELECT DISTINCT actor_id AS person_id, actor AS name, known_for_department
                FROM persons_raw
                ''')
            self.conn.commit()
            logger.info("Tabla persons_raw creada/verificada")
        except Exception as e:
            logger.error(f"Error creando tabla persons_raw: {e}")
            raise

    def create_persons_table(self):
        """
        Crea la tabla persons con los campos detallados para almacenar información de personas desde la API de TMDb.
        """
        try:
            cursor = self.conn.cursor()
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS persons (
                    id INTEGER PRIMARY KEY,
                    name TEXT,
                    known_for_department TEXT,
                    biography TEXT,
                    birthday TEXT,
                    deathday TEXT,
                    gender INTEGER,
                    homepage TEXT,
                    imdb_id TEXT,
                    place_of_birth TEXT,
                    popularity REAL,
                    profile_path TEXT,
                    adult BOOLEAN,
                    also_known_as TEXT
                )
            ''')
            self.conn.commit()
            logger.info("Tabla persons creada/verificada")
        except Exception as e:
            logger.error(f"Error creando tabla persons: {e}")
            raise

    def process_batch(self, movies_batch: List[tuple]) -> Dict[str, int]:
        """
        Procesa un lote de películas
        
        Args:
            movies_batch: Lista de tuplas (id, original_title)
            
        Returns:
            Diccionario con estadísticas del lote
        """
        batch_stats = {'processed': 0, 'errors': 0, 'skipped': 0}
        
        for movie_id, original_title in movies_batch:
            try:
                # Fetch data from API
                movie_data = self.fetch_movie_details(movie_id)
                
                if movie_data:
                    # Process and insert
                    processed_data = self.process_movie_data(movie_data)
                    self.insert_movie(processed_data)
                    batch_stats['processed'] += 1
                    
                    logger.info(f" {movie_id}: {original_title}")
                else:
                    batch_stats['skipped'] += 1
                    # Insertar registro con datos mínimos para marcar como procesado
                    minimal_data = {
                        'id': movie_id,
                        'original_title': original_title,
                        'api_fetched_at': datetime.now().isoformat(),
                        'adult': False,
                        'video': False,
                        'popularity': 0.0,
                        'vote_average': 0.0,
                        'vote_count': 0,
                        'budget': 0,
                        'revenue': 0
                    }
                    self.insert_movie(minimal_data)
                    logger.warning(f"⚠️ {movie_id}: {original_title} (no data)")
                
                # Rate limiting
                time.sleep(self.rate_limit)
                
            except Exception as e:
                batch_stats['errors'] += 1
                logger.error(f"{movie_id}: {original_title} - {e}")
        
        # Commit batch
        try:
            self.conn.commit()
        except Exception as e:
            logger.error(f"Error committing batch: {e}")
            self.conn.rollback()
        
        return batch_stats
    
    def enrich_all_movies(self, limit: Optional[int] = None, 
                         resume_from: int = 0):
        """
        Enriquece todas las películas pendientes
        
        Args:
            limit: Límite de películas a procesar (None = todas)
            resume_from: ID de película desde donde reanudar
        """
        logger.info("Iniciando enriquecimiento de películas...")
        
        # Obtener películas pendientes
        pending_movies = self.get_pending_movies(limit, resume_from)
        total_pending = len(pending_movies)
        
        if not pending_movies:
            logger.info(" No hay películas pendientes para procesar")
            return
        
        logger.info(f"{total_pending:,} películas pendientes")
        
        # Registrar inicio del batch
        cursor = self.conn.cursor()
        cursor.execute('''
            INSERT INTO enrichment_log 
            (batch_start, batch_end, started_at, status)
            VALUES (?, ?, ?, ?)
        ''', (
            pending_movies[0][0] if pending_movies else 0,
            pending_movies[-1][0] if pending_movies else 0,
            datetime.now(),
            'in_progress'
        ))
        batch_id = cursor.lastrowid
        self.conn.commit()
        
        # Procesar en lotes
        total_processed = 0
        total_errors = 0
        total_skipped = 0
        
        start_time = datetime.now()
        
        for i in range(0, len(pending_movies), self.batch_size):
            batch = pending_movies[i:i + self.batch_size]
            batch_num = (i // self.batch_size) + 1
            total_batches = (len(pending_movies) + self.batch_size - 1) // self.batch_size
            
            logger.info(f"Procesando lote {batch_num}/{total_batches} ({len(batch)} películas)...")
            
            batch_stats = self.process_batch(batch)
            
            total_processed += batch_stats['processed']
            total_errors += batch_stats['errors']
            total_skipped += batch_stats['skipped']
            
            # Log progreso
            progress = (i + len(batch)) / len(pending_movies) * 100
            elapsed = datetime.now() - start_time
            estimated_total = elapsed / progress * 100 if progress > 0 else None
            eta = estimated_total - elapsed if estimated_total else None
            
            logger.info(f"Progreso: {progress:.1f}% - "
                       f"Procesadas: {total_processed:,} - "
                       f"Errores: {total_errors} - "
                       f"Omitidas: {total_skipped} - "
                       f"ETA: {eta}")
        
        # Actualizar log del batch
        cursor.execute('''
            UPDATE enrichment_log 
            SET processed_count = ?, error_count = ?, completed_at = ?, status = ?
            WHERE id = ?
        ''', (total_processed, total_errors, datetime.now(), 'completed', batch_id))
        self.conn.commit()
        
        duration = datetime.now() - start_time
        logger.info(f"\nENRIQUECIMIENTO COMPLETADO!")
        logger.info(f"Duración: {duration}")
        logger.info(f" Procesadas: {total_processed:,}")
        logger.info(f"Errores: {total_errors}")
        logger.info(f"Omitidas: {total_skipped}")
        logger.info(f"Rate: {total_processed / duration.total_seconds():.2f} películas/seg")
    
    def get_enrichment_stats(self) -> Dict[str, Any]:
        """Obtiene estadísticas del enriquecimiento"""
        cursor = self.conn.cursor()
        
        # Estadísticas básicas
        cursor.execute('SELECT COUNT(*) FROM raw_movies')
        total_raw = cursor.fetchone()[0]
        
        cursor.execute('SELECT COUNT(*) FROM movies WHERE api_fetched_at IS NOT NULL')
        total_enriched = cursor.fetchone()[0]
        
        cursor.execute('SELECT COUNT(*) FROM movies WHERE revenue > 0')
        with_revenue = cursor.fetchone()[0]
        
        cursor.execute('SELECT COUNT(*) FROM movies WHERE runtime > 0')
        with_runtime = cursor.fetchone()[0]
        
        cursor.execute('SELECT AVG(vote_average) FROM movies WHERE vote_count > 100')
        avg_rating = cursor.fetchone()[0]
        
        return {
            'total_raw_movies': total_raw,
            'total_enriched': total_enriched,
            'completion_rate': (total_enriched / total_raw * 100) if total_raw > 0 else 0,
            'movies_with_revenue': with_revenue,
            'movies_with_runtime': with_runtime,
            'average_rating': round(avg_rating, 2) if avg_rating else 0
        }
    
    def close(self):
        """Cierra conexión a la base de datos"""
        if self.conn:
            self.conn.close()
    
    def get_movie_credits(self, movie_id: int) -> tuple[list, list]:
        """
        Obtiene los actores y directores de una película desde la API de TMDb.
        Devuelve el JSON completo de cast y directores (lista de dicts), no solo los nombres.
        
        Args:
            movie_id: ID de la película en TMDb
            
        Returns:
            Tuple (cast, directors):
                cast: lista de dicts de actores
                directors: lista de dicts de directores
        """
        try:
            url = f"{self.base_url}/movie/{movie_id}/credits"
            params = {"api_key": self.api_key}
            response = requests.get(url, headers=self.headers, params=params)
            if response.status_code == 200:
                data = response.json()
                cast = data.get('cast', [])
                directors = [member for member in data.get('crew', []) if member.get('job') == 'Director']
                return cast, directors
            elif response.status_code == 404:
                logger.warning(f"Película {movie_id} no encontrada (404)")
                return [], []
            elif response.status_code == 429:
                logger.warning("Rate limit alcanzado, esperando...")
                time.sleep(2)
                return self.get_movie_credits(movie_id)  # Reintentar
            else:
                logger.warning(f"Error {response.status_code} para película {movie_id}")
                return [], []
        except Exception as e:
            logger.error(f"Error fetching créditos de película {movie_id}: {e}")
            return [], []
    
    def enrich_credits_for_movies_with_budget(self):
        """
        Obtiene todas las películas con budget > 0 y enriquece la tabla movie_credits
        con cast y directores usando la API de TMDb.
        """
        cursor = self.conn.cursor()
        cursor.execute("""SELECT id 
                            FROM movies m
                            left join movie_credits mc 
                                on m.id = mc.movie_id 
                            WHERE m.budget > 0
                            and mc.movie_id is null""")
        movie_ids = [row[0] for row in cursor.fetchall()]
        logger.info(f"Procesando créditos para {len(movie_ids)} películas con budget...")
        for movie_id in movie_ids:
            try:
                cast, directors = self.get_movie_credits(movie_id)
                self.insert_movie_credits(movie_id, cast, directors)
                time.sleep(self.rate_limit)
            except Exception as e:
                logger.error(f"Error procesando créditos para película {movie_id}: {e}")
    
    def fetch_and_insert_persons(self):
        """
        Consulta la API de TMDb por cada persona en persons_raw e inserta los datos en la tabla persons.
        """
        cursor = self.conn.cursor()
        cursor.execute('SELECT person_id FROM persons_raw pr left join persons p on pr.person_id = p.id WHERE p.id is null')
        person_ids = [row[0] for row in cursor.fetchall()]
        logger.info(f"Procesando información de {len(person_ids)} personas desde TMDb...")
        for person_id in person_ids:
            try:
                url = f"{self.base_url}/person/{person_id}"
                params = {"api_key": self.api_key}
                response = requests.get(url, headers=self.headers, params=params)
                if response.status_code == 200:
                    data = response.json()
                    # Insertar en tabla persons
                    self.insert_person(data)
                elif response.status_code == 404:
                    logger.warning(f"Persona {person_id} no encontrada (404)")
                elif response.status_code == 429:
                    logger.warning("Rate limit alcanzado, esperando...")
                    time.sleep(2)
                    continue  # Reintentar en el siguiente ciclo
                else:
                    logger.warning(f"Error {response.status_code} para persona {person_id}")
                time.sleep(self.rate_limit)
            except Exception as e:
                logger.error(f"Error procesando persona {person_id}: {e}")

    def insert_person(self, data: dict):
        """
        Inserta o actualiza una persona en la tabla persons.
        """
        try:
            cursor = self.conn.cursor()
            cursor.execute('''
                INSERT INTO persons (
                    id, name, known_for_department, biography, birthday, deathday, gender, homepage, imdb_id, place_of_birth, popularity, profile_path, adult, also_known_as
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    name=excluded.name,
                    known_for_department=excluded.known_for_department,
                    biography=excluded.biography,
                    birthday=excluded.birthday,
                    deathday=excluded.deathday,
                    gender=excluded.gender,
                    homepage=excluded.homepage,
                    imdb_id=excluded.imdb_id,
                    place_of_birth=excluded.place_of_birth,
                    popularity=excluded.popularity,
                    profile_path=excluded.profile_path,
                    adult=excluded.adult,
                    also_known_as=excluded.also_known_as
            ''', (
                data.get('id'),
                data.get('name'),
                data.get('known_for_department'),
                data.get('biography'),
                data.get('birthday'),
                data.get('deathday'),
                data.get('gender'),
                data.get('homepage'),
                data.get('imdb_id'),
                data.get('place_of_birth'),
                data.get('popularity'),
                data.get('profile_path'),
                data.get('adult'),
                json.dumps(data.get('also_known_as', []), ensure_ascii=False)
            ))
            self.conn.commit()
            logger.info(f"Persona {data.get('id')} insertada/actualizada")
        except Exception as e:
            logger.error(f"Error insertando persona {data.get('id')}: {e}")
            raise

    def enrich_tmdb(self):
        
        try:
            self.connect_db()
            self.create_enriched_table()                
            self.create_credits_table()
            self.create_models_table()
            self.enrich_all_movies()
            self.enrich_credits_for_movies_with_budget()
            self.create_persons_raw_table()
            self.create_persons_table()
            self.fetch_and_insert_persons()

                    
        except KeyboardInterrupt:
            logger.info("\n Proceso interrumpido por el usuario")
        except Exception as e:
            logger.error(f"Error en proceso principal: {e}")
        finally:
            self.close()