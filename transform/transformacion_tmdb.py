from database import DatabaseHandler
import logging
import pandas as pd
import sqlite3
from config import LOG_FILE, LOG_FORMAT, TABLE_GENRES_KPIS, TABLE_MOVIES, TABLE_MOVIE_GENRES, TABLE_GENRES
from utils.logger import setup_logger

# Configurar logging
logger = setup_logger(__name__, LOG_FILE)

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
        """Realiza las transformaciones necesarias en los datos usando Pandas"""
        try:
            logger.info("Iniciando transformación de datos con Pandas...")
            
            # Leer datos necesarios
            query_movies = f"""
                SELECT id, original_title, budget, revenue, release_date, vote_average, vote_count, popularity 
                FROM {TABLE_MOVIES} 
                WHERE budget > 0 AND revenue > 0 AND cast(strftime('%Y', release_date) as int) >= 2019
            """
            df_movies = pd.read_sql_query(query_movies, self.conn)
            
            query_genres = f"SELECT * FROM {TABLE_GENRES}"
            df_genres = pd.read_sql_query(query_genres, self.conn)
            
            query_movie_genres = f"SELECT * FROM {TABLE_MOVIE_GENRES}"
            df_movie_genres = pd.read_sql_query(query_movie_genres, self.conn)
            
            if df_movies.empty:
                logger.warning("No hay películas para transformar (con budget/revenue > 0 y >= 2019)")
                return

            # Procesar movie_genres para obtener el primer género (rn=1 logic)
            # En SQL era: row_number() over(partition by movie_id order by genero_id) as rn
            df_movie_genres['rn'] = df_movie_genres.sort_values('GENERO_ID').groupby('MOVIE_ID').cumcount() + 1
            df_movie_genres_primary = df_movie_genres[df_movie_genres['rn'] == 1]
            
            # Joins
            # movies + movie_genres (primary)
            df_merged = pd.merge(df_movies, df_movie_genres_primary, left_on='id', right_on='MOVIE_ID', how='inner')
            
            # + genres
            df_merged = pd.merge(df_merged, df_genres, left_on='GENERO_ID', right_on='GENRE_ID', how='inner')
            
            # Calcular ROI
            # round(cast(1.00*(m.revenue - m.budget)/m.budget as real),2)
            df_merged['ROI'] = ((df_merged['revenue'] - df_merged['budget']) / df_merged['budget']).round(2)
            
            # Agregación por Género
            # count(distinct id) as int_peliculas
            # sum(budget) as fc_presupuesto_total
            # round(avg(budget),2) avg_budget
            # sum(revenue) as fc_revenue_total
            # round(avg(revenue),2) avg_revenue
            # avg(vote_average) avg_votes
            # sum(vote_count) sum_votos
            # avg(popularity) as avg_popularity
            # round(cast(1.00*(mgd.revenue - mgd.budget)/mgd.budget as real),2) as ROI (Wait, SQL had ROI in aggregation? No, it was in the subquery movie_genres_d, but then selected in outer query?
            # SQL: select GENRE, ..., round(cast(1.00*(mgd.revenue - mgd.budget)/mgd.budget as real),2) as ROI from movie_genres_d group by GENRE
            # Wait, the SQL query has `round(...) as ROI` in the SELECT clause with GROUP BY GENRE. 
            # But `mgd.revenue` and `mgd.budget` are columns from the subquery (which are per movie).
            # If you select `(sum(revenue) - sum(budget)) / sum(budget)` that would be aggregate ROI.
            # But the SQL query selects `round(cast(1.00*(mgd.revenue - mgd.budget)/mgd.budget as real),2)`.
            # In SQLite, if you select a non-aggregated column in a GROUP BY, it picks an arbitrary value (usually from the last row).
            # This looks like a BUG in the original SQL query! It was calculating ROI for *one arbitrary movie* in the genre, not the average ROI or aggregate ROI.
            # Or maybe it meant `avg(ROI)`?
            # Let's assume the intention was Aggregate ROI: (Sum Revenue - Sum Budget) / Sum Budget.
            # Or Average ROI: Avg( (Rev - Bud) / Bud ).
            # Given "KPIs", Aggregate ROI makes sense for the genre performance.
            # But let's look at the original SQL again.
            # `round(cast(1.00*(mgd.revenue - mgd.budget)/mgd.budget as real),2) as ROI`
            # It uses `mgd.` which is the alias for the subquery.
            # The subquery `movie_genres_d` calculates ROI per movie.
            # So the outer query selects `ROI` from `movie_genres_d`.
            # Since it groups by `GENRE`, and `ROI` is not aggregated, SQLite returns the ROI of one random movie in that genre.
            # I will fix this logic to calculate **Average ROI** of movies in that genre, or **Aggregate ROI**.
            # I'll calculate both or pick one. Average ROI is safer to describe "how profitable movies of this genre are on average".
            # Aggregate ROI is "how profitable is the genre as a whole".
            # I'll go with **Average ROI** to match the likely intent of "KPIs per genre" (averaging other metrics).
            
            agg_funcs = {
                'id': 'nunique', # int_peliculas
                'budget': ['sum', 'mean'], # fc_presupuesto_total, avg_budget
                'revenue': ['sum', 'mean'], # fc_revenue_total, avg_revenue
                'vote_average': 'mean', # avg_votes
                'vote_count': 'sum', # sum_votos
                'popularity': 'mean', # avg_popularity
                'ROI': 'mean' # Average ROI
            }
            
            df_grouped = df_merged.groupby('GENRE').agg(agg_funcs).reset_index()
            
            # Flatten MultiIndex columns
            df_grouped.columns = [
                'GENRE', 
                'int_peliculas', 
                'fc_presupuesto_total', 'avg_budget',
                'fc_revenue_total', 'avg_revenue',
                'avg_votes', 
                'sum_votos', 
                'avg_popularity', 
                'ROI'
            ]
            
            # Rounding
            df_grouped['avg_budget'] = df_grouped['avg_budget'].round(2)
            df_grouped['avg_revenue'] = df_grouped['avg_revenue'].round(2)
            df_grouped['ROI'] = df_grouped['ROI'].round(2)
            
            # Save to DB
            df_grouped.to_sql(TABLE_GENRES_KPIS, self.conn, if_exists='replace', index=False)
            
            logger.info(f"Transformación y creación de {TABLE_GENRES_KPIS} completado con Pandas.")
            
        except Exception as e:
            logger.error(f"Error durante la transformación de datos: {e}")
            # self.conn.rollback() # Pandas handles transaction? read_sql doesn't start one. to_sql commits.
        finally:
            self.close()
