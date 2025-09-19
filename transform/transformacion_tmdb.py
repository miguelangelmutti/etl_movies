import sqlite3
import requests
import time
import json
from datetime import datetime, date
import logging
from typing import Dict, Any, Optional, List
import threading
from queue import Queue
from dotenv import load_dotenv
import os

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('tmdb_enricher.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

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
                logger.error(f"❌ {movie_id}: {original_title} - {e}")
        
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
        logger.info("🚀 Iniciando enriquecimiento de películas...")
        
        # Obtener películas pendientes
        pending_movies = self.get_pending_movies(limit, resume_from)
        total_pending = len(pending_movies)
        
        if not pending_movies:
            logger.info(" No hay películas pendientes para procesar")
            return
        
        logger.info(f"📊 {total_pending:,} películas pendientes")
        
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
            
            logger.info(f"🔄 Procesando lote {batch_num}/{total_batches} ({len(batch)} películas)...")
            
            batch_stats = self.process_batch(batch)
            
            total_processed += batch_stats['processed']
            total_errors += batch_stats['errors']
            total_skipped += batch_stats['skipped']
            
            # Log progreso
            progress = (i + len(batch)) / len(pending_movies) * 100
            elapsed = datetime.now() - start_time
            estimated_total = elapsed / progress * 100 if progress > 0 else None
            eta = estimated_total - elapsed if estimated_total else None
            
            logger.info(f"📈 Progreso: {progress:.1f}% - "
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
        logger.info(f"\n🎉 ENRIQUECIMIENTO COMPLETADO!")
        logger.info(f"⏱️ Duración: {duration}")
        logger.info(f" Procesadas: {total_processed:,}")
        logger.info(f"❌ Errores: {total_errors}")
        logger.info(f"⚠️ Omitidas: {total_skipped}")
        logger.info(f"🎯 Rate: {total_processed / duration.total_seconds():.2f} películas/seg")
    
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
    
    def get_movie_credits(self, movie_id: int) -> (list, list):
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
        cursor.execute('SELECT id FROM movies WHERE budget > 0')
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
