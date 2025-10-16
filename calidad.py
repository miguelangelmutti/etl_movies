import sqlite3
import logging
from config import DB_PATH


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('tmdb_processor.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

def check_duplicates(table, pk):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    query = f"""
        SELECT {pk}, COUNT(*) as count
        FROM {table}
        GROUP BY {pk}
        HAVING count > 1
    """
    cursor.execute(query)
    duplicates = cursor.fetchall()
    conn.close()
    return duplicates

def check_referential_integrity():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    # Verificar que todos los person_id en movie_person existen en persons
    cursor.execute('''
        SELECT mp.person_id
        FROM movie_person mp
        LEFT JOIN persons p ON mp.person_id = p.id
        WHERE p.id IS NULL
    ''')
    missing_persons = cursor.fetchall()
    if missing_persons:
        logger.error(f"person_id en movie_person sin referencia en persons: {len(missing_persons)}")
        #for row in missing_persons:
        #    logger.error(f"person_id faltante: {row[0]}")
    else:
        logger.info("Integridad referencial OK entre persons y movie_person.")

    # Verificar que todos los movie_id en movie_person existen en movies
    cursor.execute('''
        SELECT mp.movie_id
        FROM movie_person mp
        LEFT JOIN movies m ON mp.movie_id = m.id
        WHERE m.id IS NULL
    ''')
    missing_movies = cursor.fetchall()
    if missing_movies:
        logger.error(f"movie_id en movie_person sin referencia en movies: {len(missing_movies)}")
        #for row in missing_movies:
        #    logger.error(f"movie_id faltante: {row[0]}")
    else:
        logger.info("Integridad referencial OK entre movies y movie_person.")

    conn.close()

tables = [
    ("movies", "id"),
    ("movie_credits", "movie_id"),
    ("persons", "id")
]

def check_all_tables():
    for table, pk in tables:
        dups = check_duplicates(table, pk)
        if dups:
            logger.warning(f"Duplicados en {table} por {pk}:")
            for row in dups:
                logger.warning(f"{row}")
        else:
            logger.info(f"No hay duplicados en {table} por {pk}.")

def run_quality_checks():
    check_all_tables()
    check_referential_integrity()

if __name__ == "__main__":
    run_quality_checks()