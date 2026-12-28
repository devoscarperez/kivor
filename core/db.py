import os
from datetime import date, datetime
from zoneinfo import ZoneInfo

import psycopg
from urllib.parse import urlparse, parse_qs, urlencode, urlunparse

CHILE_TZ = ZoneInfo("America/Santiago")


def today_chile() -> date:
    # date.today() usa el reloj del servidor (UTC en Render), que
    # adelanta hasta 3 horas respecto a Chile -cruza la medianoche
    # antes que Santiago y hace que "hoy" filtre el dia equivocado
    # durante esa ventana. Esto calcula "hoy" con la hora de Chile
    # explicita, sin depender de en que timezone corra el proceso.
    return datetime.now(CHILE_TZ).date()


def get_connection():
    database_url = os.getenv("DATABASE_URL")

    if not database_url:
        raise Exception("DATABASE_URL no está configurada")

    parsed = urlparse(database_url)
    query = parse_qs(parsed.query)

    # eliminar parámetro problemático
    query.pop("options", None)

    new_query = urlencode(query, doseq=True)

    clean_url = urlunparse((
        parsed.scheme,
        parsed.netloc,
        parsed.path,
        parsed.params,
        new_query,
        parsed.fragment
    ))

    conn = psycopg.connect(clean_url)
    with conn.cursor() as cur:
        cur.execute("SET TIME ZONE 'America/Santiago'")

    return conn


def set_tenant_schema(conn, schema):
    with conn.cursor() as cur:
        cur.execute(f"SET search_path TO {schema}")
