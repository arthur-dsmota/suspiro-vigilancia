"""Cria a estrutura de tabelas PostgreSQL a partir de sql/schema.sql."""

from __future__ import annotations

import os
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
if str(RAIZ) not in sys.path:
    sys.path.insert(0, str(RAIZ))

import psycopg
from dotenv import load_dotenv

SCHEMA_PADRAO = RAIZ / "sql" / "schema.sql"


def obter_database_url(env_path: str | Path | None = None) -> str:
    """Carrega a variável DATABASE_URL a partir do arquivo .env."""
    caminho_env = Path(env_path) if env_path is not None else RAIZ / ".env"
    load_dotenv(caminho_env)
    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        raise RuntimeError("Variável DATABASE_URL não encontrada no arquivo .env")
    return database_url


def criar_tabelas(
    conn: psycopg.Connection,
    schema_path: str | Path = SCHEMA_PADRAO,
) -> None:
    """Executa o DDL em sql/schema.sql na conexão fornecida."""
    ddl = Path(schema_path).read_text(encoding="utf-8")
    with conn.cursor() as cur:
        cur.execute(ddl)


def main() -> None:
    """Ponto de entrada para criação do esquema no PostgreSQL."""
    database_url = obter_database_url()
    with psycopg.connect(database_url) as conn:
        criar_tabelas(conn)
        conn.commit()
    print("Estrutura PostgreSQL criada/verificada com sucesso.")


if __name__ == "__main__":
    main()
