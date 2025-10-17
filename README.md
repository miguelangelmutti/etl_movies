# TMDB Movie Data ETL Pipeline

Este proyecto implementa un pipeline ETL (Extract, Transform, Load) para procesar y analizar datos de películas de The Movie Database (TMDB). El sistema extrae datos de la API de TMDB, los procesa, realiza transformaciones analíticas y genera reportes.

## Estructura del Proyecto

```
movies/
├── ingestion/
│   └── ingestion_tmdb.py      # Módulo de ingesta de datos
├── transform/
│   └── transformacion_tmdb.py  # Módulo de transformación de datos
├── load/
│   └── load_tmdb.py           # Módulo de carga y reportes
├── config.py                  # Configuración centralizada
├── main.py                    # Punto de entrada principal
└── requirements.txt          # Dependencias del proyecto
```

## Características

- Extracción de datos de la API de TMDB
- Procesamiento incremental de archivos JSON
- Almacenamiento en base de datos SQLite
- Transformaciones analíticas de datos
- Generación de reportes
- Chequeos de calidad de datos
- Logging completo de operaciones

## Requisitos

- Python 3.x
- Dependencias listadas en `requirements.txt`
- API Key de TMDB

## Configuración

1. Crea un archivo `.env` en la raíz del proyecto con tu API key de TMDB:
   ```
   TMDB_API_KEY=tu_api_key_aquí
   ```

2. Instala las dependencias:
   ```bash
   pip install -r requirements.txt
   ```

## Uso

El script principal `main.py` soporta diferentes modos de ejecución:

```bash
# Ejecutar todo el proceso ETL
python main.py --all

# Solo ingesta y enriquecimiento de datos
python main.py --ingest

# Solo transformaciones
python main.py --transform

# Solo generación de reportes
python main.py --load
```

## Componentes Principales

### Ingesta de Datos (`ingestion_tmdb.py`)

- Clase `TMDBSQLiteProcessor`: Maneja la ingesta inicial de datos
- Clase `TMDBEnricher`: Enriquece los datos con información detallada de la API
- Procesamiento por lotes para optimizar rendimiento
- Control de archivos procesados
- Manejo de errores y logging

### Transformación (`transformacion_tmdb.py`)

- Agregaciones y análisis por géneros
- Transformaciones analíticas
- Generación de KPIs

### Carga (`load_tmdb.py`)

- Generación de reportes
- Exportación de datos transformados
- Guardado de resultados

## Control de Calidad

El sistema incluye chequeos de calidad automatizados para validar:
- Integridad de datos
- Completitud de campos requeridos
- Consistencia de datos
- Validación de tipos de datos

## Logging

- Logging detallado de todas las operaciones
- Archivo de log configurable
- Salida a consola y archivo simultáneamente
- Tracking de errores y estadísticas

## Estructura de la Base de Datos

El sistema utiliza SQLite como base de datos, con las siguientes tablas principales:

- `raw_movies`: Datos crudos de películas
- `processed_files`: Tracking de archivos procesados
- Tablas adicionales para datos transformados y KPIs

## Limitaciones de Tasa (Rate Limiting)

El sistema implementa control de tasa para respetar los límites de la API de TMDB:
- Configurable a través de variables de entorno
- Manejo automático de pausas entre requests
- Monitoreo de límites de API

## Contribuir

1. Fork el repositorio
2. Crea una rama para tu feature
3. Commit tus cambios
4. Push a la rama
5. Crea un Pull Request

## Licencia

[MIT License](https://opensource.org/licenses/MIT)

## Contacto

Para preguntas o sugerencias, por favor abre un issue en el repositorio.