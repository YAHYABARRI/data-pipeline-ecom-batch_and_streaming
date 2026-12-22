from __future__ import annotations

from psycopg import connect, sql

from db.config import get_settings


CAPTURED_TABLES = (
    "orders",
    "order_items",
    "products",
    "deliveries",
    "delivery_events",
    "carriers",
    "returns",
)
PUBLICATION_NAME = "ecommerce_cdc"


def configure_cdc() -> None:
    """Prepare PostgreSQL for the Debezium connector.

    This operation is additive and idempotent. It never drops a publication,
    replication slot, table, or persistent database volume.
    """

    settings = get_settings()
    with connect(settings.psycopg_database_url) as connection:
        with connection.cursor() as cursor:
            role_exists = cursor.execute(
                "SELECT 1 FROM pg_roles WHERE rolname = %s",
                (settings.postgres_replication_user,),
            ).fetchone()
            role_sql = sql.Identifier(settings.postgres_replication_user)
            password_sql = sql.Literal(settings.postgres_replication_password)
            if role_exists:
                cursor.execute(
                    sql.SQL("ALTER ROLE {} WITH LOGIN REPLICATION PASSWORD {}").format(
                        role_sql, password_sql
                    )
                )
            else:
                cursor.execute(
                    sql.SQL("CREATE ROLE {} WITH LOGIN REPLICATION PASSWORD {}").format(
                        role_sql, password_sql
                    )
                )

            cursor.execute(
                sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
                    sql.Identifier(settings.postgres_db), role_sql
                )
            )
            cursor.execute(sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(role_sql))
            cursor.execute(
                sql.SQL("GRANT SELECT ON TABLE {} TO {}").format(
                    sql.SQL(", ").join(
                        sql.Identifier("public", table) for table in CAPTURED_TABLES
                    ),
                    role_sql,
                )
            )
            cursor.execute(
                sql.SQL("ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO {}")
                .format(role_sql)
            )

            publication_exists = cursor.execute(
                "SELECT 1 FROM pg_publication WHERE pubname = %s",
                (PUBLICATION_NAME,),
            ).fetchone()
            if not publication_exists:
                cursor.execute(
                    sql.SQL("CREATE PUBLICATION {} FOR TABLE {}").format(
                        sql.Identifier(PUBLICATION_NAME),
                        sql.SQL(", ").join(
                            sql.Identifier("public", table) for table in CAPTURED_TABLES
                        ),
                    )
                )
            else:
                current_tables = {
                    row[0]
                    for row in cursor.execute(
                        """
                        SELECT tablename
                        FROM pg_publication_tables
                        WHERE pubname = %s AND schemaname = 'public'
                        """,
                        (PUBLICATION_NAME,),
                    ).fetchall()
                }
                missing_tables = [
                    table for table in CAPTURED_TABLES if table not in current_tables
                ]
                if missing_tables:
                    cursor.execute(
                        sql.SQL("ALTER PUBLICATION {} ADD TABLE {}").format(
                            sql.Identifier(PUBLICATION_NAME),
                            sql.SQL(", ").join(
                                sql.Identifier("public", table) for table in missing_tables
                            ),
                        )
                    )

            for table in CAPTURED_TABLES:
                cursor.execute(
                    sql.SQL("ALTER TABLE {} REPLICA IDENTITY DEFAULT").format(
                        sql.Identifier("public", table)
                    )
                )

        connection.commit()

    print(
        f"PostgreSQL CDC preparation complete: publication={PUBLICATION_NAME}, "
        f"tables={','.join(CAPTURED_TABLES)}, "
        f"replication_user={settings.postgres_replication_user}"
    )


if __name__ == "__main__":
    configure_cdc()
