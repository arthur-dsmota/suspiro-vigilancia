"""Servidor web Flask para consulta e visualização de dados de SRAG no PostgreSQL."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractContextManager, contextmanager
from typing import Any

import psycopg
from flask import Flask, jsonify, render_template, request

from etl.criar_schema import obter_database_url
from etl.processar_srag import FAIXAS_ETARIAS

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


def listar_ufs(conn: Any) -> list[dict[str, str]]:
    """Retorna todas as UFs cadastradas ordenadas por sigla."""
    with conn.cursor() as cur:
        cur.execute("SELECT uf, nome FROM estados ORDER BY uf ASC")
        return [{"uf": str(row[0]), "nome": str(row[1])} for row in cur.fetchall()]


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


def consultar_serie_semanal(
    conn: Any,
    uf: str | None = None,
    agente: str | None = None,
) -> dict[str, Any]:
    """Consulta a série semanal de casos/óbitos cruzada com o histórico sazonal."""
    uf_norm = _normalizar_filtro(uf, upper=True)
    agente_norm = _normalizar_filtro(agente)

    sql = """
        WITH casos_sem AS (
            SELECT
                r.semana_epidemiologica,
                COALESCE(SUM(r.total_casos), 0) AS total_casos,
                COALESCE(SUM(r.total_obitos), 0) AS total_obitos
            FROM registros_srag r
            LEFT JOIN agentes_etiologicos a ON a.id = r.agente_id
            WHERE r.is_teste = FALSE
              AND (%s::text IS NULL OR r.uf = %s)
              AND (%s::text IS NULL OR a.nome_agente = %s)
            GROUP BY r.semana_epidemiologica
        ),
        hist_sem AS (
            SELECT
                h.semana_epidemiologica,
                COALESCE(SUM(h.media_3_anos), 0) AS media_3_anos,
                COALESCE(SUM(h.limiar_alerta), 0) AS limiar_alerta
            FROM historico_sazonal h
            WHERE (%s::text IS NULL OR h.uf = %s)
            GROUP BY h.semana_epidemiologica
        )
        SELECT
            COALESCE(c.semana_epidemiologica, h.semana_epidemiologica) AS semana_epidemiologica,
            COALESCE(c.total_casos, 0) AS total_casos,
            COALESCE(c.total_obitos, 0) AS total_obitos,
            COALESCE(h.media_3_anos, 0) AS media_3_anos,
            COALESCE(h.limiar_alerta, 0) AS limiar_alerta
        FROM casos_sem c
        FULL OUTER JOIN hist_sem h
            ON h.semana_epidemiologica = c.semana_epidemiologica
        ORDER BY semana_epidemiologica ASC
    """

    with conn.cursor() as cur:
        cur.execute(sql, (uf_norm, uf_norm, agente_norm, agente_norm, uf_norm, uf_norm))
        linhas = cur.fetchall()

    limiar_comparavel = agente_norm is None
    semanas: list[dict[str, Any]] = []
    pico_semana: int | None = None
    pico_casos = 0
    semanas_acima = 0

    for row in linhas:
        sem, casos, obitos, media_3_anos, limiar_alerta = row
        sem_int = int(sem)
        casos_int = int(casos)
        obitos_int = int(obitos)
        media_flt = round(float(media_3_anos), 2)
        limiar_flt = round(float(limiar_alerta), 2)
        acima = bool(limiar_comparavel and limiar_flt > 0 and casos_int > limiar_flt)

        if acima:
            semanas_acima += 1
        if pico_semana is None or casos_int > pico_casos:
            pico_semana = sem_int
            pico_casos = casos_int

        semanas.append(
            {
                "semana_epidemiologica": sem_int,
                "total_casos": casos_int,
                "total_obitos": obitos_int,
                "taxa_letalidade_pct": _calcular_taxa(obitos_int, casos_int, 100),
                "media_3_anos": media_flt,
                "limiar_alerta": limiar_flt,
                "acima_limiar": acima,
            }
        )

    return {
        "filtros": {"uf": uf_norm, "agente": agente_norm},
        "resumo_serie": {
            "total_semanas": len(semanas),
            "pico_semana": pico_semana,
            "pico_casos": pico_casos,
            "semanas_acima_limiar": semanas_acima,
            "limiar_comparavel": limiar_comparavel,
        },
        "semanas": semanas,
    }


def consultar_distribuicao(
    conn: Any,
    uf: str | None = None,
    agente: str | None = None,
) -> dict[str, Any]:
    """Consulta a distribuição de casos e óbitos por agente etiológico e faixa etária."""
    uf_norm = _normalizar_filtro(uf, upper=True)
    agente_norm = _normalizar_filtro(agente)

    sql_agentes = """
        SELECT
            a.codigo_sus,
            a.nome_agente,
            COALESCE(SUM(r.total_casos), 0) AS total_casos,
            COALESCE(SUM(r.total_obitos), 0) AS total_obitos
        FROM agentes_etiologicos a
        LEFT JOIN registros_srag r
            ON r.agente_id = a.id
            AND r.is_teste = FALSE
            AND (%s::text IS NULL OR r.uf = %s)
            AND (%s::text IS NULL OR a.nome_agente = %s)
        GROUP BY a.id, a.codigo_sus, a.nome_agente
        ORDER BY total_casos DESC, a.id ASC
    """

    sql_faixas = """
        SELECT
            r.faixa_etaria,
            COALESCE(SUM(r.total_casos), 0) AS total_casos,
            COALESCE(SUM(r.total_obitos), 0) AS total_obitos
        FROM registros_srag r
        LEFT JOIN agentes_etiologicos a ON a.id = r.agente_id
        WHERE r.is_teste = FALSE
          AND (%s::text IS NULL OR r.uf = %s)
          AND (%s::text IS NULL OR a.nome_agente = %s)
        GROUP BY r.faixa_etaria
    """

    with conn.cursor() as cur:
        cur.execute(sql_agentes, (uf_norm, uf_norm, agente_norm, agente_norm))
        linhas_agentes = cur.fetchall()
        cur.execute(sql_faixas, (uf_norm, uf_norm, agente_norm, agente_norm))
        linhas_faixas = cur.fetchall()

    total_casos_agentes = sum(int(row[2]) for row in linhas_agentes)
    por_agente = [
        {
            "codigo_sus": str(codigo),
            "agente": str(nome),
            "total_casos": int(casos),
            "total_obitos": int(obitos),
            "participacao_pct": _calcular_taxa(int(casos), total_casos_agentes, 100),
            "taxa_letalidade_pct": _calcular_taxa(int(obitos), int(casos), 100),
        }
        for codigo, nome, casos, obitos in linhas_agentes
    ]

    mapa_faixas = {
        str(faixa): (int(casos), int(obitos))
        for faixa, casos, obitos in linhas_faixas
    }
    total_casos_faixas = sum(casos for casos, _ in mapa_faixas.values())

    chaves_faixas = list(FAIXAS_ETARIAS) + [
        f for f in sorted(mapa_faixas.keys()) if f not in FAIXAS_ETARIAS
    ]
    por_faixa_etaria = []
    for faixa in chaves_faixas:
        casos_int, obitos_int = mapa_faixas.get(faixa, (0, 0))
        por_faixa_etaria.append(
            {
                "faixa_etaria": faixa,
                "total_casos": casos_int,
                "total_obitos": obitos_int,
                "participacao_pct": _calcular_taxa(casos_int, total_casos_faixas, 100),
                "taxa_letalidade_pct": _calcular_taxa(obitos_int, casos_int, 100),
            }
        )

    return {
        "filtros": {"uf": uf_norm, "agente": agente_norm},
        "total_casos": total_casos_faixas,
        "por_agente": por_agente,
        "por_faixa_etaria": por_faixa_etaria,
    }


def consultar_dashboard(
    conn: Any,
    uf: str | None = None,
    agente: str | None = None,
) -> dict[str, Any]:
    """Consolida panorama por UF, série semanal e distribuições para a tela principal."""
    panorama = consultar_panorama_estados(conn, uf=uf, agente=agente)
    serie = consultar_serie_semanal(conn, uf=uf, agente=agente)
    distribuicao = consultar_distribuicao(conn, uf=uf, agente=agente)

    return {
        "filtros": panorama["filtros"],
        "resumo_geral": panorama["resumo_geral"],
        "ufs_disponiveis": listar_ufs(conn),
        "agentes": panorama["agentes"],
        "estados": panorama["estados"],
        "resumo_serie": serie["resumo_serie"],
        "serie_semanal": serie["semanas"],
        "por_agente": distribuicao["por_agente"],
        "por_faixa_etaria": distribuicao["por_faixa_etaria"],
    }


def _dados_dashboard_vazios(uf: str | None, agente: str | None) -> dict[str, Any]:
    """Retorna estrutura vazia segura para renderização quando o banco falhar."""
    return {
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
        "ufs_disponiveis": [],
        "agentes": [],
        "estados": [],
        "resumo_serie": {
            "total_semanas": 0,
            "pico_semana": None,
            "pico_casos": 0,
            "semanas_acima_limiar": 0,
            "limiar_comparavel": True,
        },
        "serie_semanal": [],
        "por_agente": [],
        "por_faixa_etaria": [],
    }


def create_app(get_conn: ConnectionProvider | None = None) -> Flask:
    """Cria e configura a aplicação Flask."""
    app = Flask(__name__)
    obter_conexao = get_conn or _conectar_padrao

    def _responder_json(consulta_fn: Callable[..., dict[str, Any]]):
        uf = request.args.get("uf")
        agente = request.args.get("agente")
        try:
            with obter_conexao() as conn:
                dados = consulta_fn(conn, uf=uf, agente=agente)
            return jsonify(dados), 200
        except (psycopg.Error, RuntimeError, OSError):
            app.logger.exception("Falha ao consultar PostgreSQL na rota %s", request.path)
            return (
                jsonify({"erro": "Falha ao consultar os dados no PostgreSQL."}),
                503,
            )

    @app.get("/")
    def index():
        uf = request.args.get("uf")
        agente = request.args.get("agente")
        try:
            with obter_conexao() as conn:
                dados = consultar_dashboard(conn, uf=uf, agente=agente)
            return render_template("index.html", dados=dados, erro=None)
        except (psycopg.Error, RuntimeError, OSError):
            app.logger.exception("Falha ao consultar PostgreSQL na rota /")
            return (
                render_template(
                    "index.html",
                    dados=_dados_dashboard_vazios(uf, agente),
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
        return _responder_json(consultar_panorama_estados)

    @app.get("/api/serie-semanal")
    def api_serie_semanal():
        return _responder_json(consultar_serie_semanal)

    @app.get("/api/distribuicao")
    def api_distribuicao():
        return _responder_json(consultar_distribuicao)

    @app.get("/api/dashboard")
    def api_dashboard():
        return _responder_json(consultar_dashboard)

    return app


app = create_app()

if __name__ == "__main__":
    app.run(debug=False, host="127.0.0.1", port=5000)
