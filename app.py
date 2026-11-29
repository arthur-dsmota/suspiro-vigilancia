"""Servidor web Flask para consulta e visualização de dados de SRAG no PostgreSQL."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractContextManager, contextmanager
from typing import Any

import psycopg
from flask import Flask, jsonify, render_template, request

from etl.criar_schema import obter_database_url

ConnectionProvider = Callable[[], AbstractContextManager[Any]]


@contextmanager
def _conectar_padrao():
    """Abre conexão PostgreSQL usando DATABASE_URL do arquivo .env."""
    database_url = obter_database_url()
    with psycopg.connect(database_url) as conn:
        yield conn


def _calcular_taxa(numerador: int, denominador: int, fator: int) -> float:
    """Calcula razão escalada arredondada em 2 casas decimais com proteção para zero."""
    if denominador <= 0:
        return 0.0
    return round((numerador / denominador) * fator, 2)


def _normalizar_filtro(valor: str | None, *, upper: bool = False) -> str | None:
    """Normaliza parâmetro de filtro de query string para None quando vazio."""
    if valor is None:
        return None
    limpo = valor.strip()
    if not limpo:
        return None
    return limpo.upper() if upper else limpo


def listar_agentes(conn: Any) -> list[str]:
    """Retorna os nomes dos agentes etiológicos cadastrados no banco."""
    with conn.cursor() as cur:
        cur.execute("SELECT nome_agente FROM agentes_etiologicos ORDER BY id ASC")
        return [str(row[0]) for row in cur.fetchall()]


def consultar_panorama_estados(
    conn: Any,
    uf: str | None = None,
    agente: str | None = None,
) -> dict[str, Any]:
    """Consulta casos, óbitos e população por UF no PostgreSQL (apenas is_teste = FALSE)."""
    uf_norm = _normalizar_filtro(uf, upper=True)
    agente_norm = _normalizar_filtro(agente)

    sql = """
        SELECT
            e.uf,
            e.nome,
            e.populacao,
            e.ano_referencia,
            COALESCE(SUM(r.total_casos), 0) AS total_casos,
            COALESCE(SUM(r.total_obitos), 0) AS total_obitos
        FROM estados e
        LEFT JOIN registros_srag r
            ON r.uf = e.uf
            AND r.is_teste = FALSE
            AND (
                %s::text IS NULL
                OR EXISTS (
                    SELECT 1
                    FROM agentes_etiologicos a
                    WHERE a.id = r.agente_id
                      AND a.nome_agente = %s
                )
            )
        WHERE (%s::text IS NULL OR e.uf = %s)
        GROUP BY e.uf, e.nome, e.populacao, e.ano_referencia
        ORDER BY total_casos DESC, e.uf ASC
    """

    with conn.cursor() as cur:
        cur.execute(sql, (agente_norm, agente_norm, uf_norm, uf_norm))
        linhas = cur.fetchall()

    estados: list[dict[str, Any]] = []
    soma_casos = 0
    soma_obitos = 0
    soma_populacao = 0

    for row in linhas:
        sigla, nome, populacao, ano_ref, casos, obitos = row
        pop_int = int(populacao)
        casos_int = int(casos)
        obitos_int = int(obitos)
        soma_populacao += pop_int
        soma_casos += casos_int
        soma_obitos += obitos_int

        estados.append(
            {
                "uf": str(sigla),
                "nome": str(nome),
                "populacao": pop_int,
                "ano_referencia": int(ano_ref),
                "total_casos": casos_int,
                "total_obitos": obitos_int,
                "taxa_incidencia_100k": _calcular_taxa(casos_int, pop_int, 100_000),
                "taxa_letalidade_pct": _calcular_taxa(obitos_int, casos_int, 100),
            }
        )

    return {
        "filtros": {"uf": uf_norm, "agente": agente_norm},
        "resumo_geral": {
            "total_estados": len(estados),
            "populacao_total": soma_populacao,
            "total_casos": soma_casos,
            "total_obitos": soma_obitos,
            "taxa_incidencia_100k": _calcular_taxa(soma_casos, soma_populacao, 100_000),
            "taxa_letalidade_pct": _calcular_taxa(soma_obitos, soma_casos, 100),
        },
        "agentes": listar_agentes(conn),
        "estados": estados,
    }


def create_app(get_conn: ConnectionProvider | None = None) -> Flask:
    """Cria e configura a aplicação Flask."""
    app = Flask(__name__)
    obter_conexao = get_conn or _conectar_padrao

    def _carregar_dados_requisicao() -> tuple[str | None, str | None, dict[str, Any]]:
        uf = request.args.get("uf")
        agente = request.args.get("agente")
        with obter_conexao() as conn:
            dados = consultar_panorama_estados(conn, uf=uf, agente=agente)
        return uf, agente, dados

    @app.get("/")
    def index():
        uf = request.args.get("uf")
        agente = request.args.get("agente")
        try:
            _, _, dados = _carregar_dados_requisicao()
            return render_template("index.html", dados=dados, erro=None)
        except (psycopg.Error, RuntimeError, OSError):
            app.logger.exception("Falha ao consultar PostgreSQL na rota /")
            dados_vazios = {
                "filtros": {
                    "uf": _normalizar_filtro(uf, upper=True),
                    "agente": _normalizar_filtro(agente),
                },
                "resumo_geral": {
                    "total_estados": 0,
                    "populacao_total": 0,
                    "total_casos": 0,
                    "total_obitos": 0,
                    "taxa_incidencia_100k": 0.0,
                    "taxa_letalidade_pct": 0.0,
                },
                "agentes": [],
                "estados": [],
            }
            return (
                render_template(
                    "index.html",
                    dados=dados_vazios,
                    erro="Não foi possível consultar o banco de dados PostgreSQL.",
                ),
                503,
            )

    @app.get("/api/health")
    def api_health():
        try:
            with obter_conexao() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                    cur.fetchone()
            return jsonify({"status": "ok", "database": "connected"}), 200
        except (psycopg.Error, RuntimeError, OSError):
            app.logger.exception("Falha no health check do PostgreSQL")
            return (
                jsonify(
                    {
                        "status": "erro",
                        "database": "unavailable",
                        "mensagem": "Falha ao conectar ao banco de dados.",
                    }
                ),
                503,
            )

    @app.get("/api/estados")
    def api_estados():
        try:
            _, _, dados = _carregar_dados_requisicao()
            return jsonify(dados), 200
        except (psycopg.Error, RuntimeError, OSError):
            app.logger.exception("Falha ao consultar PostgreSQL na rota /api/estados")
            return (
                jsonify({"erro": "Falha ao consultar os dados no PostgreSQL."}),
                503,
            )

    return app


app = create_app()

if __name__ == "__main__":
    app.run(debug=False, host="127.0.0.1", port=5000)
