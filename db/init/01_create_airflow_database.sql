-- Airflow uses a separate metadata database so its migrations cannot conflict
-- with the application's Alembic migration history in the ecommerce database.
CREATE DATABASE airflow OWNER ecommerce_app;
