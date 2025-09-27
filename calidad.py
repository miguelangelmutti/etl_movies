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

if __name__ == "__main__":
    check_all_tables()