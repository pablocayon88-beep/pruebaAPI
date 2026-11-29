import requests
import time
import os
import csv
import sqlite3
import json
import heapq
import itertools
import sys
import threading
from pathlib import Path
from collections import deque
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED

# ============================================================
# CONFIGURACIÓN
# ============================================================
BASE_DIR = Path(__file__).resolve().parent


def _cargar_token():
    """Devuelve la clave de la API de Supercell SIN tenerla escrita en el codigo.

    Orden de busqueda:
      1) variable de entorno BRAWL_API_KEY (o BRAWL_STARS_TOKEN, nombre antiguo)
      2) fichero .env junto a este script
      3) fichero ../backend/.env (el mismo que usa la app)
    """
    for var in ("BRAWL_API_KEY", "BRAWL_STARS_TOKEN"):
        valor = os.environ.get(var, "").strip()
        if valor:
            return valor
    for env_file in (BASE_DIR / ".env", BASE_DIR.parent / "backend" / ".env"):
        try:
            for linea in env_file.read_text(encoding="utf-8").splitlines():
                linea = linea.strip()
                if linea.startswith("#") or "=" not in linea:
                    continue
                nombre, _, valor = linea.partition("=")
                if nombre.strip() in ("BRAWL_API_KEY", "BRAWL_STARS_TOKEN") and valor.strip().strip("\"'"):
                    return valor.strip().strip("\"'")
        except OSError:
            continue
    return ""


TOKEN = _cargar_token()
HEADERS = {"Authorization": f"Bearer {TOKEN}"}
BASE = "https://api.brawlstars.com/v1"

MAX_HILOS = 50

RANGO_MAXIMO = 22          # Pro: máxima prioridad posible
RANGO_MINIMO = 13          # Mítico 1: por debajo de esto, la rama muere (no se extiende)
UMBRAL_REINICIO = 9        # Diamante 1: tocar esto = señal de que nos pasamos, relanzar desde el techo

# CORRECCIÓN TEMPORAL POR RESET DE TEMPORADA: la ladder bajó a todos hasta
# 6 divisiones (con suelo en Bronce 1). Eso significa que el valor crudo
# que ahora devuelve la API para "Leg 1" es el mismo que antes daba para
# "Pro" (22 - 6 = 16). En vez de tocar RANGO_MAXIMO/RANGO_MINIMO/
# UMBRAL_REINICIO/PROPORCIONES_OBJETIVO (que representan la escala de
# HABILIDAD real de siempre), se suma este desplazamiento al valor crudo
# justo al leerlo de la API, así todo el resto del script sigue
# funcionando en la escala de siempre sin cambios.
# Cuando la temporada avance y la gente recupere sus rangos "de verdad",
# basta con poner esto a 0 para desactivar la corrección.
DESPLAZAMIENTO_TEMPORADA = 0

TIEMPO_REFRIGERACION = 21600  # 6 horas de cooldown por jugador

# --- NÚCLEO: Mítico 2-3 (14, 15) a Máster 1 (19) ---
# Sin forma de campana ni cuotas por rango individual: da igual cómo se
# reparta internamente (puede haber más Máster 1 que Leg 2, por ejemplo).
# Lo único que importa es que este grupo, en conjunto, sea el 95% del
# dataset final.
RANGOS_NUCLEO = [13, 14, 15, 16, 17, 18, 19]
FRACCION_NUCLEO = 0.85

# --- BORDE: Mítico 1 (13) + Máster 2/3/Pro (20, 21, 22) ---
# Igual: sin forma propia. Solo se limita el TOTAL del grupo al 5% del
# dataset final.
RANGOS_BORDE = [13, 20, 21, 22]
FRACCION_BORDE = 0.15

TOP_LADDER_SEMILLA = 200  # tope real de la API por llamada

# Cuántos de los mejores tags conocidos se guardan como "red de seguridad"
# para relanzar la búsqueda hacia arriba. No basta con guardar solo 1
# (mejor_tag_visto): si ESE jugador en concreto está privado, da error o
# no aporta partidas nuevas, el reinicio se queda sin nadie válido. Con
# varios candidatos de rango alto guardados, el reinicio tiene margen.
MAX_TOP_CONOCIDOS = 25

# Códigos de ranking que acepta /rankings/{codigo}/players.
# "global" es el ranking mundial; se añaden países grandes para poder
# juntar más de 200 tags únicos combinando varias listas de 200.
REGIONES_SEMILLA = [
    "global", "US", "MX", "BR", "DE", "FR", "GB", "KR", "JP", "TR", "AR", "CL",
]

DB_PATH = str(BASE_DIR / "partidas_ranked.db")
CSV_EXPORT = str(BASE_DIR / "partidas_ranked_export.csv")
ESTADO_PATH = str(BASE_DIR / "estado_extractor.json")

COLUMNAS_EXPORT = [
    "battletime", "rango_jugador", "modo", "mapa", "resultado",
    "aliado_1", "aliado_2", "aliado_3",
    "enemigo_1", "enemigo_2", "enemigo_3",
]

# ============================================================
# THREAD-LOCAL STORAGE (Sesiones Privadas)
# ============================================================
thread_local = threading.local()

def get_session():
    if not hasattr(thread_local, "session"):
        thread_local.session = requests.Session()
        adapter = requests.adapters.HTTPAdapter(pool_connections=1, pool_maxsize=1)
        thread_local.session.mount('https://', adapter)
        thread_local.session.headers.update(HEADERS)
    return thread_local.session

# ============================================================
# COLA DE PRIORIDAD (heapq): siempre se procesa primero el tag
# con MAYOR rango conocido/estimado. heapq es un min-heap, así que
# guardamos la prioridad en negativo para simular un max-heap.
# ============================================================
contador_heap = itertools.count()  # desempate estable, evita comparar tags entre sí

def push_heap(heap, tag, prioridad):
    heapq.heappush(heap, (-prioridad, next(contador_heap), tag))

def pop_heap(heap):
    _, _, tag = heapq.heappop(heap)
    return tag

# ============================================================
# MEMORIA DE ESTADO
# ============================================================
def cargar_estado():
    """
    Devuelve: visitados (dict tag->timestamp), heap (lista de tuplas
    heapq), mejor_rango_visto, mejor_tag_visto.
    Compatible con el formato viejo (cola en FIFO) por si vienes de una
    versión anterior: esos tags se re-encolan asumiendo prioridad máxima
    (se corregirá en cuanto se verifiquen).
    """
    if os.path.exists(ESTADO_PATH):
        try:
            with open(ESTADO_PATH, "r") as f:
                data = json.load(f)
                visitados = data.get("visitados", {})
                if isinstance(visitados, list):
                    visitados = {t: 0 for t in visitados}

                heap = []
                if "heap" in data:
                    for prioridad, tag in data["heap"]:
                        push_heap(heap, tag, prioridad)
                elif "cola" in data:
                    # Formato viejo (FIFO): re-encolamos con prioridad máxima asumida
                    for tag in data["cola"]:
                        push_heap(heap, tag, RANGO_MAXIMO)

                mejor_rango_visto = data.get("mejor_rango_visto", 0)
                mejor_tag_visto = data.get("mejor_tag_visto")
                # top_conocidos: lista de [rango, tag] de los mejores vistos.
                # Si no existe (estado de una versión anterior), se arranca
                # con lo que haya en mejor_tag_visto como único elemento.
                top_conocidos = data.get("top_conocidos", [])
                top_conocidos = [(r, t) for r, t in top_conocidos]
                if not top_conocidos and mejor_tag_visto:
                    top_conocidos = [(mejor_rango_visto, mejor_tag_visto)]
                return visitados, heap, mejor_rango_visto, mejor_tag_visto, top_conocidos
        except Exception as e:
            print(f"⚠️ Error cargando estado ({e}). Empezando de cero.")
    return {}, [], 0, None, []

def actualizar_top_conocidos(top_conocidos, tag, rango):
    """
    Inserta/actualiza (rango, tag) en la lista de mejores conocidos,
    manteniéndola ordenada de mayor a menor rango, sin tags duplicados,
    y recortada a MAX_TOP_CONOCIDOS. Esta lista es la "red de seguridad"
    que se usa para relanzar la búsqueda hacia arriba cuando la rama
    actual se hunde por debajo del umbral de reinicio.
    """
    top_conocidos = [(r, t) for r, t in top_conocidos if t != tag]
    top_conocidos.append((rango, tag))
    top_conocidos.sort(key=lambda x: x[0], reverse=True)
    return top_conocidos[:MAX_TOP_CONOCIDOS]

def guardar_estado(visitados_dict, heap, mejor_rango_visto, mejor_tag_visto, top_conocidos):
    heap_serializable = [(-prioridad_neg, tag) for prioridad_neg, _, tag in list(heap)[:100000]]
    with open(ESTADO_PATH, "w") as f:
        json.dump({
            "visitados": visitados_dict,
            "heap": heap_serializable,
            "mejor_rango_visto": mejor_rango_visto,
            "mejor_tag_visto": mejor_tag_visto,
            "top_conocidos": [[r, t] for r, t in top_conocidos],
        }, f)

# ============================================================
# BASE DE DATOS
# ============================================================
def conectar_db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA cache_size=-64000;")
    conn.execute("PRAGMA temp_store=MEMORY;")

    conn.execute("""
        CREATE TABLE IF NOT EXISTS partidas (
            battletime TEXT PRIMARY KEY, rango_jugador INTEGER, modo TEXT, mapa TEXT,
            resultado TEXT, aliado_1 TEXT, aliado_2 TEXT, aliado_3 TEXT,
            enemigo_1 TEXT, enemigo_2 TEXT, enemigo_3 TEXT, activa INTEGER DEFAULT 1
        )
    """)
    conn.commit()
    return conn

def cargar_battletimes_existentes(conn):
    return {fila[0] for fila in conn.execute("SELECT battletime FROM partidas").fetchall()}

def insertar_partidas(conn, partidas_batch):
    if not partidas_batch: return
    conn.executemany("""
        INSERT OR IGNORE INTO partidas
        VALUES (:battletime, :rango_jugador, :modo, :mapa, :resultado,
                :aliado_1, :aliado_2, :aliado_3, :enemigo_1, :enemigo_2, :enemigo_3, 1)
    """, partidas_batch)
    conn.commit()

# ============================================================
# PETICIONES API
# ============================================================
def pedir(url, reintentos=3):
    session = get_session()
    for _ in range(reintentos):
        r = session.get(url)
        if r.status_code == 200: return r.json()
        elif r.status_code == 429:
            time.sleep(3)
        else: return None
    return None

def ajustar_rango(rango_api):
    """
    Aplica la corrección temporal del reset de temporada al valor crudo
    que devuelve la API (perfil.get("rankedRank")). 0 se deja tal cual
    (perfil sin rango / privado, no confundir con Bronce). Cualquier otro
    valor se sube por el desplazamiento, tope en RANGO_MAXIMO.
    Ej.: "Leg 1" ahora da 16 en crudo -> se convierte en 22 (Pro), igual
    que representaba antes del reset.
    """
    if rango_api <= 0:
        return 0
    return min(rango_api + DESPLAZAMIENTO_TEMPORADA, RANGO_MAXIMO)

def obtener_tags_semilla(limite=None):
    """
    La API topa en 200 resultados por región/llamada, así que para llegar a
    TOP_LADDER_SEMILLA combinamos el ranking global con varias regiones,
    deduplicando tags repetidos, hasta juntar el total pedido.
    OJO: esto es un ranking de TROFEOS, no de Ranked (la API pública no
    expone un ranking de Ranked), se usa como aproximación inicial.
    """
    limite = limite or TOP_LADDER_SEMILLA
    tags_unicos = []
    vistos = set()

    for region in REGIONES_SEMILLA:
        if len(tags_unicos) >= limite:
            break
        data = pedir(f"{BASE}/rankings/{region}/players?limit=200")
        if not data:
            continue
        nuevos_de_esta_region = 0
        for p in data.get("items", []):
            tag = p.get("tag")
            if tag and tag not in vistos:
                vistos.add(tag)
                tags_unicos.append(tag)
                nuevos_de_esta_region += 1
        print(f"   [Semilla] Región '{region}': +{nuevos_de_esta_region} tags nuevos (total: {len(tags_unicos)})")

    return tags_unicos[:limite]

def verificar_y_priorizar_semilla(tags):
    """
    ANTES de ramificar nada: consulta el perfil real de cada tag de la
    semilla (en paralelo) para saber su rankedRank verdadero, y devuelve
    la lista ordenada de mayor a menor rango.

    Esto reemplaza la suposición de "todos son RANGO_MAXIMO": ahora se
    sabe de verdad quién es el más alto de los 200 antes de encolar a
    nadie, y esa info se usa como prioridad real en el heap. Así, cuando
    se empieza a ramificar, se arranca literalmente por el jugador de
    mayor rango conocido y se va bajando en orden estricto de rango.
    """
    resultados = []
    with ThreadPoolExecutor(max_workers=MAX_HILOS) as executor:
        futuro_a_tag = {
            executor.submit(pedir, f"{BASE}/players/%23{t.replace('#', '')}"): t
            for t in tags
        }
        for futuro in futuro_a_tag:
            tag = futuro_a_tag[futuro]
            try:
                perfil = futuro.result()
            except Exception:
                perfil = None
            rango = ajustar_rango(perfil.get("rankedRank", 0)) if perfil else 0
            resultados.append((tag, rango))

    resultados.sort(key=lambda x: x[1], reverse=True)

    print(f"🔬 [Semilla verificada] Rango real de {len(resultados)} jugadores, ordenados de mayor a menor:")
    for tag, rango in resultados[:20]:
        print(f"   {tag}: rango {rango}")
    if len(resultados) > 20:
        print(f"   ... y {len(resultados) - 20} más (todos encolados con su rango real como prioridad)")

    if resultados and resultados[0][1] < 18:
        print("   ⚠️  Ninguno llega a rango 18+. La semilla de trofeos NO está dando jugadores altos en Ranked.")

    return resultados

# ============================================================
# EL CEREBRO DEL HILO TRABAJADOR (FILTRO DE PUREZA)
# ============================================================
def extraer_datos_jugador(tag_actual, battletimes_vistos_copia):
    perfil = pedir(f"{BASE}/players/%23{tag_actual.replace('#', '')}")
    if not perfil: return tag_actual, 0, [], [], "Perfil Privado/Error"

    rango = ajustar_rango(perfil.get("rankedRank", 0))
    if rango < RANGO_MINIMO:
        # RAMA CORTADA: no pedimos el battlelog, así que este jugador no
        # aporta NINGÚN tag nuevo a la cola. La exploración por este camino
        # muere aquí y no sigue "hacia abajo" a través de él.
        return tag_actual, rango, [], [], f"🚫 Rama cortada: Rango Bajo (<{RANGO_MINIMO})"

    log = pedir(f"{BASE}/players/%23{tag_actual.replace('#', '')}/battlelog")
    if not log: return tag_actual, rango, [], [], "Sin Battlelog"

    partidas_batch = []
    tags_descubiertos = []
    rankeds_vistas = 0

    for item in log.get("items", []):
        batalla = item.get("battle", {})

        if batalla.get("type") not in ["soloRanked", "teamRanked"]: continue
        if "teams" not in batalla or len(batalla["teams"]) != 2: continue

        equipo_aliado, equipo_enemigo = [], []
        todos_nivel_11 = True
        tags_equipo_rival = []  # SOLO el rival: el matchmaking real (no amistad) está aquí

        for equipo in batalla["teams"]:
            es_aliado = any(j.get("tag") == tag_actual for j in equipo)
            brawlers = []
            tags_de_este_equipo = []
            for j in equipo:
                brawlers.append(j["brawler"]["name"])
                if j.get("brawler", {}).get("power", 1) != 11: todos_nivel_11 = False
                if j.get("tag"): tags_de_este_equipo.append(j.get("tag"))

            if es_aliado:
                equipo_aliado = brawlers
                # NO añadimos tags de aliados: en teamRanked puedes jugar con
                # amigos de CUALQUIER rango (elegidos por amistad, no por
                # matchmaking), así es como un rango alto "contamina" hacia
                # bronces sin que exista un link real de habilidad.
            else:
                equipo_enemigo = brawlers
                tags_equipo_rival = tags_de_este_equipo

        if len(equipo_aliado) != 3 or len(equipo_enemigo) != 3 or not todos_nivel_11: continue
        if len(set(equipo_aliado + equipo_enemigo)) != 6: continue

        rankeds_vistas += 1
        tags_descubiertos.extend(tags_equipo_rival)

        battletime = item.get("battleTime")
        if not battletime or battletime in battletimes_vistos_copia: continue

        partidas_batch.append({
            "battletime": battletime, "rango_jugador": rango,
            "modo": batalla.get("mode"), "mapa": item.get("event", {}).get("map", "Desconocido"),
            "resultado": batalla.get("result"),
            "aliado_1": equipo_aliado[0], "aliado_2": equipo_aliado[1], "aliado_3": equipo_aliado[2],
            "enemigo_1": equipo_enemigo[0], "enemigo_2": equipo_enemigo[1], "enemigo_3": equipo_enemigo[2],
        })

    if rankeds_vistas == 0:
        motivo = "Cero Rankeds 3v3 (Puros al 11)"
    elif len(partidas_batch) == 0:
        motivo = "0 Nuevas (Partidas Viejas)"
    else:
        motivo = f"Extraídas {len(partidas_batch)} nuevas"

    return tag_actual, rango, partidas_batch, tags_descubiertos, motivo

# ============================================================
# AJUSTE FINAL (se ejecuta SOLO al parar el script)
# ============================================================
def ajustar_proporcion_final(conn):
    """
    Divide el dataset en dos bloques SIN cuotas internas por rango:
    NÚCLEO (Mítico 3-Máster 1) debe ser el 95% del total final, y
    BORDE (Mítico 1-2 + Máster 2+) el 5% restante. Dentro de cada
    bloque no importa cómo se reparta entre sus rangos — solo se
    recorta el bloque entero si le sobra, respetando el total máximo
    factible sin inventar datos.
    """
    conteos = dict(conn.execute(
        "SELECT rango_jugador, COUNT(*) FROM partidas GROUP BY rango_jugador"
    ).fetchall())

    total_nucleo = sum(conteos.get(r, 0) for r in RANGOS_NUCLEO)
    total_borde = sum(conteos.get(r, 0) for r in RANGOS_BORDE)

    if total_nucleo == 0:
        print("⚠️ No hay partidas en el núcleo (Mítico 3-Máster 1), nada que ajustar.")
        return

    # Total máximo del dataset final que permite mantener el 95/5 sin
    # inventar partidas: manda el bloque que se quede corto antes.
    total_max_por_nucleo = total_nucleo / FRACCION_NUCLEO
    total_max_por_borde = (total_borde / FRACCION_BORDE) if FRACCION_BORDE > 0 else float("inf")
    total_final = min(total_max_por_nucleo, total_max_por_borde)

    objetivo_nucleo = round(total_final * FRACCION_NUCLEO)
    objetivo_borde = round(total_final * FRACCION_BORDE)

    print(f"\n=== AJUSTE FINAL (95% Mítico 3-Máster 1 / 5% resto, sin cuotas internas) ===")
    print(f"Total máximo factible manteniendo el 95/5: {int(total_final)}")
    print(f"   (Límite por núcleo: {int(total_max_por_nucleo)} | Límite por borde: {int(total_max_por_borde)})")

    conn.execute("UPDATE partidas SET activa = 1")

    # --- Recorte del NÚCLEO como bloque único (sin distinguir rango) ---
    if total_nucleo > objetivo_nucleo:
        exceso = total_nucleo - objetivo_nucleo
        placeholders = ",".join("?" * len(RANGOS_NUCLEO))
        conn.execute(
            f"UPDATE partidas SET activa = 0 WHERE battletime IN "
            f"(SELECT battletime FROM partidas WHERE rango_jugador IN ({placeholders}) AND activa = 1 "
            f"ORDER BY RANDOM() LIMIT ?)",
            (*RANGOS_NUCLEO, exceso)
        )
        print(f"  [Núcleo] {total_nucleo} -> {objetivo_nucleo} (quitadas {exceso})")
    else:
        print(f"  [Núcleo] {total_nucleo} (sin cambios — es el cuello de botella o ya encaja)")

    # --- Recorte del BORDE como bloque único (sin distinguir rango) ---
    if total_borde > objetivo_borde:
        exceso = total_borde - objetivo_borde
        placeholders = ",".join("?" * len(RANGOS_BORDE))
        conn.execute(
            f"UPDATE partidas SET activa = 0 WHERE battletime IN "
            f"(SELECT battletime FROM partidas WHERE rango_jugador IN ({placeholders}) AND activa = 1 "
            f"ORDER BY RANDOM() LIMIT ?)",
            (*RANGOS_BORDE, exceso)
        )
        print(f"  [Borde] {total_borde} -> {objetivo_borde} (quitadas {exceso})")
    else:
        print(f"  [Borde] {total_borde} (sin cambios — es el cuello de botella o ya encaja)")

    conn.commit()

    cur = conn.execute(f"SELECT {', '.join(COLUMNAS_EXPORT)} FROM partidas WHERE activa = 1")
    with open(CSV_EXPORT, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(COLUMNAS_EXPORT)
        writer.writerows(cur.fetchall())

    total_final_real = conn.execute("SELECT COUNT(*) FROM partidas WHERE activa = 1").fetchone()[0]
    print(f"✅ CSV final generado en '{CSV_EXPORT}' con {total_final_real} partidas ({FRACCION_NUCLEO*100:.0f}% núcleo / {FRACCION_BORDE*100:.0f}% borde).\n")

# ============================================================
# MOTOR PRINCIPAL (ORQUESTADOR MULTIHILO CON COLA DE PRIORIDAD)
# ============================================================
def main():
    if not TOKEN:
        sys.exit(
            "Falta la clave de la API de Supercell.\n"
            "Crea una en https://developer.brawlstars.com (ligada a tu IP publica) y ponla en un\n"
            "archivo .env junto a este script como BRAWL_API_KEY=... (o en la variable de entorno BRAWL_API_KEY)."
        )
    conn = conectar_db()
    battletimes_vistos = cargar_battletimes_existentes(conn)
    tags_visitados, heap, mejor_rango_visto, mejor_tag_visto, top_conocidos = cargar_estado()

    tags_en_cola = {tag for _, _, tag in heap}

    if not heap:
        print("Buscando Semilla Global (Top 200)...")
        semilla_inicial = obtener_tags_semilla()

        # PASO CLAVE: antes de ramificar nada, miramos el rango REAL de
        # los 200 y los ordenamos de mayor a menor. Se encolan con su
        # rango verdadero como prioridad (no una suposición), así que la
        # ramificación empieza de verdad por el de mayor rango y va
        # bajando en orden estricto, dando más prioridad a los rangos
        # altos y menos a los bajos.
        semilla_priorizada = verificar_y_priorizar_semilla(semilla_inicial)

        for tag, rango in semilla_priorizada:
            push_heap(heap, tag, rango)
            tags_en_cola.add(tag)

        for tag, rango in semilla_priorizada:
            top_conocidos = actualizar_top_conocidos(top_conocidos, tag, rango)

        if semilla_priorizada:
            tag_top, rango_top = semilla_priorizada[0]
            if rango_top > mejor_rango_visto:
                mejor_rango_visto = rango_top
                mejor_tag_visto = tag_top
                print(f"🏔️  Techo inicial fijado desde la semilla: rango {rango_top} ({tag_top})")

    buffer_partidas = []
    tiempo_ultimo_guardado = time.time()

    print(f"🚀 MOTOR DE ÉLITE ACTIVADO ({MAX_HILOS} Hilos, cola de prioridad por rango) | Memoria: {len(tags_visitados)} | Cola: {len(heap)} | Techo actual: {mejor_rango_visto} ({mejor_tag_visto}) | Candidatos top de respaldo: {len(top_conocidos)}")

    with ThreadPoolExecutor(max_workers=MAX_HILOS) as executor:
        futuros = set()

        try:
            while heap or futuros:

                while len(futuros) < MAX_HILOS and heap:
                    tag_actual = pop_heap(heap)
                    tags_en_cola.discard(tag_actual)

                    ahora = time.time()
                    if (ahora - tags_visitados.get(tag_actual, 0)) < TIEMPO_REFRIGERACION:
                        continue

                    tags_visitados[tag_actual] = ahora
                    futuro = executor.submit(extraer_datos_jugador, tag_actual, battletimes_vistos.copy())
                    futuros.add(futuro)

                if futuros:
                    done, futuros = wait(futuros, return_when=FIRST_COMPLETED)

                    for futuro in done:
                        try:
                            tag_res, rango_res, batch_res, nuevos_tags, motivo = futuro.result()
                            ahora_res = time.time()

                            # Actualizamos el "techo" (mejor rango verificado hasta ahora),
                            # que sirve de ancla para relanzar la búsqueda si nos hundimos.
                            if rango_res > mejor_rango_visto:
                                mejor_rango_visto = rango_res
                                mejor_tag_visto = tag_res
                                print(f"🏔️  Nuevo techo alcanzado: rango {rango_res} ({tag_res})")

                            # Guardamos también en la red de seguridad de candidatos top,
                            # aunque no sea un nuevo récord: cuantos más rangos altos
                            # tengamos guardados, más margen hay al reinsertar.
                            if rango_res >= UMBRAL_REINICIO:
                                top_conocidos = actualizar_top_conocidos(top_conocidos, tag_res, rango_res)

                            # Los tags descubiertos heredan como prioridad el rango REAL
                            # verificado del jugador que los descubrió (su rival de
                            # matchmaking está en un rango similar).
                            for t in nuevos_tags:
                                if t not in tags_en_cola and (ahora_res - tags_visitados.get(t, 0)) >= TIEMPO_REFRIGERACION:
                                    push_heap(heap, t, rango_res)
                                    tags_en_cola.add(t)

                            if batch_res:
                                buffer_partidas.extend(batch_res)
                                for p in batch_res: battletimes_vistos.add(p["battletime"])

                            if len(batch_res) > 0:
                                print(f"⚡ [NUEVAS] {tag_res} (R: {rango_res}) | +{len(batch_res)} partidas")
                            else:
                                print(f"  - [Salto] {tag_res} (R: {rango_res}) | Motivo: {motivo}")

                            # DISPARADOR DE REINICIO: si tocamos por debajo de Diamante 1,
                            # nos hemos pasado de largo. En vez de fiarnos solo de lo que
                            # ya hemos descubierto ramificando (top_conocidos puede estar
                            # "atascado" en un rango bajo si nunca hemos tocado de verdad
                            # el top real), consultamos SIEMPRE el Top 200 real del ladder
                            # mundial, verificamos su rango real y relanzamos desde el más
                            # alto de verdad. top_conocidos se usa solo como respaldo extra
                            # (por si algún tag del ladder falla/está privado), no como
                            # sustituto de la consulta al ladder.
                            if 0 < rango_res < UMBRAL_REINICIO:
                                print(f"⬇️  Rango {rango_res} (< Diamante 1) -> demasiado profundo. Consultando el Top 200 real del ladder mundial antes de relanzar...")
                                semilla_fresca = obtener_tags_semilla()
                                semilla_fresca_priorizada = verificar_y_priorizar_semilla(semilla_fresca)

                                for t, r in semilla_fresca_priorizada:
                                    top_conocidos = actualizar_top_conocidos(top_conocidos, t, r)
                                    if r > mejor_rango_visto:
                                        mejor_rango_visto = r
                                        mejor_tag_visto = t

                                if top_conocidos:
                                    print(f"🏔️  Relanzando desde {len(top_conocidos)} candidatos (rango más alto real: {top_conocidos[0][0]}, {top_conocidos[0][1]}).")
                                else:
                                    print("⚠️ No se pudo verificar ningún candidato del ladder (¿token inválido o API caída?).")

                                # Reinsertamos TODOS los candidatos (ladder fresco + los ya
                                # conocidos), no solo el mejor: si uno solo está privado, da
                                # error, o no tiene partidas nuevas, los demás igual permiten
                                # seguir subiendo. Se desbloquea el cooldown de cada uno
                                # (bypass explícito) para que el reinicio nunca se quede
                                # bloqueado arriba; si de verdad no aportan nada nuevo,
                                # simplemente no se añadirán partidas, pero sí servirán como
                                # "punto de entrada" para ramificar de nuevo hacia rivales altos.
                                for r, t in top_conocidos:
                                    tags_visitados.pop(t, None)  # bypass del cooldown
                                    push_heap(heap, t, RANGO_MAXIMO + 1)  # máxima prioridad posible
                                    tags_en_cola.add(t)

                        except Exception as e:
                            print(f"⚠️ Error en hilo: {e}")

                        if len(buffer_partidas) >= 1000:
                            insertar_partidas(conn, buffer_partidas)
                            print(f"💾 ¡VUELCO MASIVO DE DATOS! ({len(buffer_partidas)} partidas guardadas al instante)")
                            buffer_partidas = []

                        ahora_bucle = time.time()
                        if (ahora_bucle - tiempo_ultimo_guardado) >= 60:
                            guardar_estado(tags_visitados, heap, mejor_rango_visto, mejor_tag_visto, top_conocidos)
                            tiempo_ultimo_guardado = ahora_bucle
                            print("🕒 [Autoguardado de memoria realizado con éxito]")

        except KeyboardInterrupt:
            print("\n\n⏸️ Apagando el motor...")
            guardar_estado(tags_visitados, heap, mejor_rango_visto, mejor_tag_visto, top_conocidos)
            print("✅ Progreso guardado.")
        finally:
            if buffer_partidas:
                insertar_partidas(conn, buffer_partidas)
                print(f"💾 Vuelco final de emergencia ({len(buffer_partidas)} partidas)")
            ajustar_proporcion_final(conn)
            conn.close()

if __name__ == "__main__":
    main()  