# services/ticket_service.py

from datetime import date, datetime

from psycopg import sql

from core.db import get_connection

# Claves expuestas hacia el frontend (API/JSON) - se mantienen iguales
# aunque las columnas reales de la tabla "ticket" se renombraron (se
# les quitó el prefijo "ticket_"), para no tener que tocar el frontend.
TICKET_COLUMNS = [
    "ticket_id", "ticket_status", "ticket_created_at",
    "ticket_updated_at", "ticket_status_changed_at", "ticket_customer_id",
    "ticket_booking_date", "ticket_booking_deposit",
]

# Columnas reales de lindasylunaticas.ticket, en el mismo orden que TICKET_COLUMNS.
TICKET_DB_COLUMNS = [
    "id", "status", "created_at",
    "updated_at", "status_changed_at", "customer_id",
    "booking_date", "booking_deposit",
]

BOOKING_DEPOSIT_MIN = 0
BOOKING_DEPOSIT_MAX = 99999

VALID_STATUSES = ["Inactive", "Assigned", "Started", "Completed", "Approved", "Finished", "Canceled"]

TICKET_LIST_RESULT_COLUMNS = TICKET_COLUMNS + [
    "customer_full_name", "customer_nickname", "customer_mobile", "professional_count",
    "professional_aliases", "primera_atencion", "whatsapp_sent", "sent_date",
]


def _validated_schema(tenant_schema: str) -> str:
    if not tenant_schema or not tenant_schema.isidentifier():
        raise Exception("invalid_tenant")
    return tenant_schema


def list_product_families(tenant_schema: str, organization_id: int) -> list:
    tenant_schema = _validated_schema(tenant_schema)

    query = sql.SQL("""
        SELECT product_family_name
        FROM {schema}.product_family
        WHERE organization_id = %s AND product_family_active = true
        ORDER BY sort ASC, product_family_name ASC
    """).format(schema=sql.Identifier(tenant_schema))

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, (organization_id,))
            rows = cur.fetchall()

    return [row[0] for row in rows]


def create_ticket(tenant_schema: str, organization_id: int, booking_date: datetime) -> dict:
    tenant_schema = _validated_schema(tenant_schema)

    query = sql.SQL("""
        INSERT INTO {schema}.ticket (organization_id, booking_date)
        VALUES (%s, %s)
        RETURNING {columns}
    """).format(
        schema=sql.Identifier(tenant_schema),
        columns=sql.SQL(", ").join(sql.Identifier(c) for c in TICKET_DB_COLUMNS),
    )

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, (organization_id, booking_date))
            row = cur.fetchone()
        conn.commit()

    return dict(zip(TICKET_COLUMNS, row))


VALID_DATE_FIELDS = ("created", "booking")


def list_tickets(
    tenant_schema: str,
    organization_id: int,
    date_from: date,
    date_to: date,
    statuses: list,
    order: str,
    date_field: str = "created",
) -> list:
    tenant_schema = _validated_schema(tenant_schema)

    if date_field not in VALID_DATE_FIELDS:
        raise Exception(f"date_field inválido: '{date_field}'. Debe ser 'created' o 'booking'.")

    order_sql = sql.SQL("ASC") if order == "asc" else sql.SQL("DESC")

    if date_field == "created":
        date_condition = sql.SQL("t.created_at::date BETWEEN %s AND %s")
        params = [organization_id, date_from, date_to]
    else:
        # "booking" no puede ser solo t.booking_date (la cabecera del
        # ticket): esa fecha puede no coincidir con cuándo son las
        # atenciones reales (ver Especificacion Ticket.md §14.7 en
        # kivor-frontend) -eso dejaba afuera tickets con una atención
        # agendada hoy cuya cabecera quedó fechada otro día. Se
        # mantiene también la cabecera en el OR (no solo la atención)
        # para no perder tickets recién creados que todavía no tienen
        # ninguna atención asignada (Inactive, sin ticket_professional_
        # customer todavía) pero sí una fecha de cabecera en el rango.
        date_condition = sql.SQL("""
            (
                t.booking_date::date BETWEEN %s AND %s
                OR EXISTS (
                    SELECT 1
                    FROM {schema}.ticket_professional tp5
                    JOIN {schema}.ticket_professional_customer tpc5
                        ON tpc5.ticket_professional_id = tp5.id
                    WHERE tp5.ticket_id = t.id
                      AND tpc5.booking_date::date BETWEEN %s AND %s
                )
            )
        """).format(schema=sql.Identifier(tenant_schema))
        params = [organization_id, date_from, date_to, date_from, date_to]

    conditions = [
        sql.SQL("t.organization_id = %s"),
        date_condition,
    ]

    if statuses:
        conditions.append(sql.SQL("t.status = ANY(%s)"))
        params.append(statuses)

    query = sql.SQL("""
        SELECT t.id, t.status, t.created_at, t.updated_at,
               t.status_changed_at, t.customer_id, t.booking_date, t.booking_deposit,
               c.customer_full_name, c.customer_nickname, c.customer_mobile,
               (SELECT COUNT(*) FROM {schema}.ticket_professional tp2 WHERE tp2.ticket_id = t.id) AS professional_count,
               (SELECT ARRAY_AGG(alias ORDER BY primera_fecha)
                FROM (
                    SELECT COALESCE(p.professional_nickname, p.professional_name) AS alias,
                           MIN(tpc.booking_date) AS primera_fecha
                    FROM {schema}.ticket_professional tp3
                    JOIN core.professional p ON p.professional_id = tp3.professional_id
                    LEFT JOIN {schema}.ticket_professional_customer tpc ON tpc.ticket_professional_id = tp3.id
                    WHERE tp3.ticket_id = t.id
                    GROUP BY p.professional_id, COALESCE(p.professional_nickname, p.professional_name)
                ) agg
               ) AS professional_aliases,
               pa.primera_atencion,
               t.whatsapp_sent, t.sent_date
        FROM {schema}.ticket t
        LEFT JOIN {schema}.customer c ON c.customer_id = t.customer_id
        LEFT JOIN LATERAL (
            SELECT MIN(tpc4.booking_date) AS primera_atencion
            FROM {schema}.ticket_professional tp4
            JOIN {schema}.ticket_professional_customer tpc4 ON tpc4.ticket_professional_id = tp4.id
            WHERE tp4.ticket_id = t.id
        ) pa ON true
        WHERE {conditions}
        ORDER BY (pa.primera_atencion IS NULL) ASC,
                 COALESCE(pa.primera_atencion, t.created_at) {order}
    """).format(
        schema=sql.Identifier(tenant_schema),
        conditions=sql.SQL(" AND ").join(conditions),
        order=order_sql,
    )

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, params)
            rows = cur.fetchall()

    return [dict(zip(TICKET_LIST_RESULT_COLUMNS, row)) for row in rows]


def get_ticket(tenant_schema: str, ticket_id: int) -> dict:
    tenant_schema = _validated_schema(tenant_schema)

    query = sql.SQL("""
        SELECT t.id, t.status, t.created_at, t.updated_at,
               t.status_changed_at, t.customer_id, t.booking_date, t.booking_deposit,
               c.customer_full_name, c.customer_nickname, c.customer_mobile
        FROM {schema}.ticket t
        LEFT JOIN {schema}.customer c ON c.customer_id = t.customer_id
        WHERE t.id = %s
    """).format(
        schema=sql.Identifier(tenant_schema),
    )

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, (ticket_id,))
            row = cur.fetchone()

    if not row:
        raise Exception("ticket_not_found")

    return dict(zip(TICKET_LIST_RESULT_COLUMNS[:-1], row))


def set_ticket_customer(tenant_schema: str, ticket_id: int, customer_id: int) -> dict:
    tenant_schema = _validated_schema(tenant_schema)

    query = sql.SQL("""
        UPDATE {schema}.ticket
        SET customer_id = %s,
            updated_at = NOW(),
            status_changed_at = CASE WHEN status = 'Inactive' THEN NOW() ELSE status_changed_at END,
            status = CASE WHEN status = 'Inactive' THEN 'Assigned' ELSE status END
        WHERE id = %s
        RETURNING {columns}
    """).format(
        schema=sql.Identifier(tenant_schema),
        columns=sql.SQL(", ").join(sql.Identifier(c) for c in TICKET_DB_COLUMNS),
    )

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, (customer_id, ticket_id))
            row = cur.fetchone()
        conn.commit()

    if not row:
        raise Exception("ticket_not_found")

    return dict(zip(TICKET_COLUMNS, row))


def set_ticket_booking_deposit(tenant_schema: str, ticket_id: int, booking_deposit: int) -> dict:
    tenant_schema = _validated_schema(tenant_schema)

    if booking_deposit is None or not (BOOKING_DEPOSIT_MIN <= booking_deposit <= BOOKING_DEPOSIT_MAX):
        raise Exception(
            f"booking_deposit inválido: debe ser un entero entre {BOOKING_DEPOSIT_MIN} y {BOOKING_DEPOSIT_MAX}."
        )

    query = sql.SQL("""
        UPDATE {schema}.ticket
        SET booking_deposit = %s,
            updated_at = NOW()
        WHERE id = %s
        RETURNING {columns}
    """).format(
        schema=sql.Identifier(tenant_schema),
        columns=sql.SQL(", ").join(sql.Identifier(c) for c in TICKET_DB_COLUMNS),
    )

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, (booking_deposit, ticket_id))
            row = cur.fetchone()
        conn.commit()

    if not row:
        raise Exception("ticket_not_found")

    return dict(zip(TICKET_COLUMNS, row))


def set_ticket_status(tenant_schema: str, ticket_id: int, status: str) -> dict:
    tenant_schema = _validated_schema(tenant_schema)

    if status not in VALID_STATUSES:
        raise Exception(f"status inválido: '{status}'")

    query = sql.SQL("""
        UPDATE {schema}.ticket
        SET status = %s,
            status_changed_at = NOW(),
            updated_at = NOW()
        WHERE id = %s
        RETURNING {columns}
    """).format(
        schema=sql.Identifier(tenant_schema),
        columns=sql.SQL(", ").join(sql.Identifier(c) for c in TICKET_DB_COLUMNS),
    )

    # Cancelar un ticket cancela tambien todas sus atenciones -un ticket
    # cancelado no puede dejar atenciones sueltas en Assigned/Completed
    # como si el trabajo siguiera vigente.
    cancel_attentions_query = sql.SQL("""
        UPDATE {schema}.ticket_professional_customer
        SET status = 'Canceled',
            changed_at = NOW(),
            updated_at = NOW()
        WHERE ticket_id = %s
    """).format(schema=sql.Identifier(tenant_schema))

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, (status, ticket_id))
            row = cur.fetchone()

            if row and status == "Canceled":
                cur.execute(cancel_attentions_query, (ticket_id,))
        conn.commit()

    if not row:
        raise Exception("ticket_not_found")

    return dict(zip(TICKET_COLUMNS, row))


def registrar_envio_whatsapp(tenant_schema: str, ticket_id: int, username: str) -> dict:
    tenant_schema = _validated_schema(tenant_schema)

    update_query = sql.SQL("""
        UPDATE {schema}.ticket
        SET whatsapp_sent = %s,
            sent_date = NOW()
        WHERE id = %s AND whatsapp_sent IS NULL
        RETURNING whatsapp_sent, sent_date
    """).format(schema=sql.Identifier(tenant_schema))

    select_query = sql.SQL("""
        SELECT whatsapp_sent, sent_date FROM {schema}.ticket WHERE id = %s
    """).format(schema=sql.Identifier(tenant_schema))

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(update_query, (username, ticket_id))
            row = cur.fetchone()

            if not row:
                cur.execute(select_query, (ticket_id,))
                row = cur.fetchone()
        conn.commit()

    if not row:
        raise Exception("ticket_not_found")

    return {"whatsapp_sent": row[0], "sent_date": row[1]}


def set_ticket_booking_date(tenant_schema: str, ticket_id: int, booking_date: datetime) -> dict:
    tenant_schema = _validated_schema(tenant_schema)

    query = sql.SQL("""
        UPDATE {schema}.ticket
        SET booking_date = %s,
            updated_at = NOW()
        WHERE id = %s
        RETURNING {columns}
    """).format(
        schema=sql.Identifier(tenant_schema),
        columns=sql.SQL(", ").join(sql.Identifier(c) for c in TICKET_DB_COLUMNS),
    )

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, (booking_date, ticket_id))
            row = cur.fetchone()
        conn.commit()

    if not row:
        raise Exception("ticket_not_found")

    return dict(zip(TICKET_COLUMNS, row))
