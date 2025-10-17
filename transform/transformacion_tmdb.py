from database import DatabaseHandler
import logging
from config import LOG_FILE, LOG_FORMAT,TABLE_GENRES_KPIS,TABLE_MOVIES, TABLE_MOVIE_GENRES,TABLE_GENRES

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

class Transformador(DatabaseHandler):
    """Clase para transformar y crear modelos de datos que respondan a las necesidades analíticas"""
    
    def __init__(self, db_path: str):
        """
        Inicializa el transformador de datos
        
        Args:
            db_path: Ruta del archivo de base de datos SQLite
        """
        super().__init__(db_path)
        self.connect_db()
    
    def transformar_agg_generos(self):
        """Realiza las transformaciones necesarias en los datos"""
        try:
            cursor = self.conn.cursor()
            
            # Ejemplo de transformación: Normalizar nombres en la tabla persons
            cursor.execute(f"DROP TABLE IF EXISTS {TABLE_GENRES_KPIS}")
            cursor.execute(f"""
                    CREATE TABLE IF NOT EXISTS {TABLE_GENRES_KPIS} AS
                    with movie_genres_rn as (
                    select movie_id, genero_id, row_number() over(partition by movie_id order by genero_id) as rn
                    from {TABLE_MOVIE_GENRES} mg 
                    ), 
                    movie_genres_d as (
                    
                    select g.GENRE,m.id,m.original_title, m.budget,m.revenue, m.release_date, m.vote_average, m.vote_count,m.popularity,strftime('%Y', m.release_date)  as year,
                        round(cast(1.00*(m.revenue - m.budget)/m.budget as real),2)  as ROI 
                    from {TABLE_MOVIES} m
                        inner join movie_genres_rn mg on m.id = mg.MOVIE_ID 
                        inner join {TABLE_GENRES} g on  g.GENRE_ID = mg.GENERO_ID  
                    where budget > 0 and revenue > 0
                    and cast(strftime('%Y', m.release_date) as int) >= 2019
                    and mg.rn = 1)
                    select GENRE, count(distinct id) as int_peliculas, sum(budget) as fc_presupuesto_total, round(avg(budget),2) avg_budget, 
                                sum(revenue) as fc_revenue_total, round(avg(revenue),2) avg_revenue,
                                avg(vote_average) avg_votes, sum(vote_count) sum_votos, avg(mgd.popularity) as avg_popularity,			  
                                round(cast(1.00*(mgd.revenue - mgd.budget)/mgd.budget as real),2)  as ROI 
                    from movie_genres_d mgd
                    group by GENRE
            """)
            self.conn.commit()
            logger.info(f"Transformación y creacion de {TABLE_GENRES_KPIS} completado.")
            
            # Otras transformaciones pueden ser añadidas aquí
            
        except Exception as e:
            logger.error(f"Error durante la transformación de datos: {e}")
            self.conn.rollback()
        finally:
            self.close()            

