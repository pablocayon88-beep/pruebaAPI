# pruebaAPI

Extractor de partidas ranked de **Brawl Stars** usando la API oficial de Supercell.
Genera el dataset con el que se entrena la IA de [Brawlyzer](https://github.com/pablocayon88-beep/app_brawlizer_version2.0).

> Proyecto no oficial, sin relación con Supercell. Brawl Stars y sus datos son
> propiedad de Supercell.

## Qué hace

`testAPI.py` recorre jugadores de ranked y guarda sus partidas:

1. **Semilla:** parte del top 200 de rankings (global y varios países) y calcula el
   rango real de cada jugador.
2. **Exploración por prioridad:** expande desde los jugadores de mayor rango hacia
   abajo, usando los compañeros y rivales de sus partidas para encontrar más tags.
   Usa hasta 50 hilos y espera 6 horas antes de volver a consultar al mismo jugador.
3. **Guardado:** inserta las partidas en una base de datos SQLite, sin duplicados
   (la clave es `battletime`).
4. **Ajuste de proporciones:** el dataset final debe ser ~85 % "núcleo"
   (Mítico 1 a Máster 1) y ~15 % "borde" (rangos más altos). Las partidas sobrantes
   se marcan con `activa = 0`.
5. **Exportación:** escribe un CSV solo con las partidas activas.

Si lo paras con `Ctrl+C`, guarda su estado en `estado_extractor.json` y retoma desde
ahí en la siguiente ejecución.

## Requisitos

- Python 3
- La librería `requests`
- Una clave de la API de Supercell, gratis en https://developer.brawlstars.com
  (queda ligada a la IP pública desde la que la crees)

## Cómo usarlo

```powershell
pip install requests
copy .env.example .env
```

Abre `.env` y pon tu clave:

```
BRAWL_API_KEY=tu_clave_aqui
```

Después ejecuta:

```powershell
python testAPI.py
```

Sin clave, el script se detiene con un mensaje explicándolo. El `.env` no se sube al
repositorio (está en `.gitignore`).

## Datos incluidos (`datos/`)

Para no superar los límites de GitHub, los datos están comprimidos en zips:

| Archivo | Contenido |
|---|---|
| `partidas_ranked_db.zip` | Base de datos SQLite (`partidas_ranked.db`, más sus archivos `-wal` y `-shm`) |
| `partidas_ranked_export.zip` | CSV con las partidas activas |
| `estado_extractor.zip` | Estado guardado para reanudar la extracción |

Para usarlos, descomprímelos en la carpeta del proyecto. En PowerShell:

```powershell
Expand-Archive datos\partidas_ranked_db.zip -DestinationPath .
Expand-Archive datos\partidas_ranked_export.zip -DestinationPath .
Expand-Archive datos\estado_extractor.zip -DestinationPath .
```

Descomprime los archivos `.db`, `.db-wal` y `.db-shm` **juntos y en la misma carpeta**,
para que SQLite lea las últimas partidas guardadas.

## Estructura de los datos

Tabla `partidas` (SQLite) y columnas del CSV:

| Columna | Descripción |
|---|---|
| `battletime` | Fecha y hora de la partida (clave primaria) |
| `rango_jugador` | Rango del jugador, en escala numérica |
| `modo` | Modo de juego |
| `mapa` | Mapa |
| `resultado` | Resultado de la partida |
| `aliado_1` a `aliado_3` | Brawlers del equipo del jugador |
| `enemigo_1` a `enemigo_3` | Brawlers del equipo rival |
| `activa` | Solo en la base de datos: `1` si la partida entra en el dataset final |

La base de datos incluida tiene unas 1,17 millones de partidas, de las cuales unas
1,06 millones están activas.

## Archivos

- `testAPI.py`: el extractor.
- `.env.example`: plantilla para la clave de la API.
- `datos/`: datos comprimidos.
