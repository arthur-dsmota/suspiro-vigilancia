"""Servidor web Flask para consulta e visualização de dados de SRAG no PostgreSQL com Plano B."""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Callable
from contextlib import AbstractContextManager, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import psycopg
from flask import Flask, jsonify, render_template, request

from etl.criar_schema import obter_database_url
from etl.popular_banco import AGENTES_PADRAO, calcular_historico_sazonal
from etl.processar_srag import FAIXAS_ETARIAS, carregar_series_populacao_ibge

RAIZ = Path(__file__).resolve().parent
FALLBACK_JSON_PADRAO = RAIZ / "data" / "srag_resumo.json"
IBGE_JSON_PADRAO = RAIZ / "populacao_ibge.json"
ORIENTACAO_JSON_PADRAO = RAIZ / "content" / "orientacao.json"
BRT = timezone(timedelta(hours=-3))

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


def _normalizar_ano(valor: int | str | None) -> int | None:
    """Converte o parâmetro opcional ano para inteiro ou None."""
    if valor is None or isinstance(valor, bool):
        return None
    if isinstance(valor, int):
        return valor
    limpo = valor.strip()
    if not limpo:
        return None
    try:
        return int(limpo)
    except ValueError:
        return None


def _formatar_data_coleta(valor: datetime | str | None) -> str | None:
    """Formata data/hora da coleta em horário local (BRT) legível."""
    if valor is None:
        return None
    if isinstance(valor, datetime):
        dt = valor.astimezone(BRT) if valor.tzinfo is not None else valor
        return dt.strftime("%d/%m/%Y %H:%M")
    return str(valor)


def carregar_orientacao(
    orientacao_path: str | Path = ORIENTACAO_JSON_PADRAO,
) -> dict[str, Any]:
    """Carrega o conteúdo educativo de content/orientacao.json com fallback seguro."""
    caminho = Path(orientacao_path)
    if not caminho.is_file():
        return {"titulo": "", "subtitulo": "", "secoes": []}
    try:
        conteudo = json.loads(caminho.read_text(encoding="utf-8"))
        if isinstance(conteudo, dict):
            return conteudo
    except (OSError, json.JSONDecodeError):
        pass
    return {"titulo": "", "subtitulo": "", "secoes": []}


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


def listar_anos(conn: Any) -> list[int]:
    """Retorna a lista ordenada dos anos disponíveis em registros_srag."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT ano FROM registros_srag WHERE is_teste = FALSE ORDER BY ano ASC"
        )
        return sorted(int(row[0]) for row in cur.fetchall() if row[0] is not None)


def consultar_data_coleta(conn: Any) -> str | None:
    """Retorna a data mais recente de coleta registrada no banco."""
    with conn.cursor() as cur:
        cur.execute("SELECT MAX(data_coleta) FROM registros_srag WHERE is_teste = FALSE")
        row = cur.fetchone()
    return _formatar_data_coleta(row[0]) if row else None


def _metadados_banco(conn: Any) -> dict[str, Any]:
    """Coleta metadados comuns do banco para respostas do painel e APIs."""
    return {
        "anos_disponiveis": listar_anos(conn),
        "data_coleta": consultar_data_coleta(conn),
        "plano_b_ativo": False,
    }


def _carregar_series_ibge(
    ibge_path: Path | None = IBGE_JSON_PADRAO,
) -> dict[str, dict[int, int]]:
    """Carrega todas as séries anuais de população por UF a partir de populacao_ibge.json."""
    if ibge_path is None or not ibge_path.is_file():
        return {}
    try:
        return carregar_series_populacao_ibge(ibge_path)
    except (OSError, json.JSONDecodeError, KeyError, IndexError, ValueError):
        return {}


def _resolver_populacao_uf(
    uf: str,
    pop_fallback: int,
    ano_ref_fallback: int,
    ano_norm: int | None,
    series_ibge: dict[str, dict[int, int]],
    series_extra: dict[str, int] | None = None,
) -> tuple[int, int]:
    """Seleciona a população do ano filtrado ou a do ano mais recente disponível."""
    serie_uf: dict[int, int] = {}
    if series_extra:
        serie_uf.update({int(k): int(v) for k, v in series_extra.items()})
    if uf in series_ibge:
        serie_uf.update(series_ibge[uf])

    if not serie_uf:
        return pop_fallback, ano_ref_fallback
    if ano_norm is not None and ano_norm in serie_uf:
        return serie_uf[ano_norm], ano_norm
    ano_recente = max(serie_uf.keys())
    return serie_uf[ano_recente], ano_recente


def consultar_panorama_estados(
    conn: Any,
    uf: str | None = None,
    agente: str | None = None,
    ano: int | str | None = None,
    *,
    metadados: dict[str, Any] | None = None,
    series_ibge: dict[str, dict[int, int]] | None = None,
) -> dict[str, Any]:
    """Consulta casos, óbitos e população por UF no PostgreSQL (apenas is_teste = FALSE)."""
    uf_norm = _normalizar_filtro(uf, upper=True)
    agente_norm = _normalizar_filtro(agente)
    ano_norm = _normalizar_ano(ano)
    meta = metadados if metadados is not None else _metadados_banco(conn)
    mapa_ibge = series_ibge if series_ibge is not None else _carregar_series_ibge()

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
            AND (%s::integer IS NULL OR r.ano = %s)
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
        cur.execute(
            sql,
            (ano_norm, ano_norm, agente_norm, agente_norm, uf_norm, uf_norm),
        )
        linhas = cur.fetchall()

    estados: list[dict[str, Any]] = []
    soma_casos = 0
    soma_obitos = 0
    soma_populacao = 0

    for row in linhas:
        sigla, nome, populacao, ano_ref, casos, obitos = row
        uf_str = str(sigla)
        pop_int, ano_ref_int = _resolver_populacao_uf(
            uf_str,
            int(populacao),
            int(ano_ref),
            ano_norm,
            mapa_ibge,
        )
        casos_int = int(casos)
        obitos_int = int(obitos)
        soma_populacao += pop_int
        soma_casos += casos_int
        soma_obitos += obitos_int

        estados.append(
            {
                "uf": uf_str,
                "nome": str(nome),
                "populacao": pop_int,
                "ano_referencia": ano_ref_int,
                "total_casos": casos_int,
                "total_obitos": obitos_int,
                "taxa_incidencia_100k": _calcular_taxa(casos_int, pop_int, 100_000),
                "taxa_letalidade_pct": _calcular_taxa(obitos_int, casos_int, 100),
            }
        )

    return {
        "filtros": {"uf": uf_norm, "ano": ano_norm, "agente": agente_norm},
        **meta,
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


def _montar_semanas_serie(
    linhas: list[tuple[Any, ...]],
    agente_norm: str | None,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Constrói resumo e pontos da série semanal a partir das linhas agregadas."""
    limiar_comparavel = agente_norm is None
    semanas: list[dict[str, Any]] = []
    pico_semana: int | None = None
    pico_casos = 0
    semanas_acima = 0

    for sem, casos, obitos, media_3_anos, limiar_alerta in linhas:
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

    resumo_serie = {
        "total_semanas": len(semanas),
        "pico_semana": pico_semana,
        "pico_casos": pico_casos,
        "semanas_acima_limiar": semanas_acima,
        "limiar_comparavel": limiar_comparavel,
    }
    return resumo_serie, semanas


def consultar_serie_semanal(
    conn: Any,
    uf: str | None = None,
    agente: str | None = None,
    ano: int | str | None = None,
    *,
    metadados: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Consulta a série semanal de casos/óbitos cruzada com o histórico sazonal."""
    uf_norm = _normalizar_filtro(uf, upper=True)
    agente_norm = _normalizar_filtro(agente)
    ano_norm = _normalizar_ano(ano)
    meta = metadados if metadados is not None else _metadados_banco(conn)

    sql = """
        WITH casos_sem AS (
            SELECT
                r.semana_epidemiologica,
                COALESCE(SUM(r.total_casos), 0) AS total_casos,
                COALESCE(SUM(r.total_obitos), 0) AS total_obitos
            FROM registros_srag r
            LEFT JOIN agentes_etiologicos a ON a.id = r.agente_id
            WHERE r.is_teste = FALSE
              AND (%s::integer IS NULL OR r.ano = %s)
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
        cur.execute(
            sql,
            (
                ano_norm,
                ano_norm,
                uf_norm,
                uf_norm,
                agente_norm,
                agente_norm,
                uf_norm,
                uf_norm,
            ),
        )
        linhas = cur.fetchall()

    resumo_serie, semanas = _montar_semanas_serie(linhas, agente_norm)
    return {
        "filtros": {"uf": uf_norm, "ano": ano_norm, "agente": agente_norm},
        **meta,
        "resumo_serie": resumo_serie,
        "semanas": semanas,
    }


def _montar_distribuicao(
    linhas_agentes: list[tuple[Any, ...]],
    linhas_faixas: list[tuple[Any, ...]],
) -> tuple[int, list[dict[str, Any]], list[dict[str, Any]]]:
    """Formata listas de participação e letalidade por agente e faixa etária."""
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

    return total_casos_faixas, por_agente, por_faixa_etaria


def consultar_distribuicao(
    conn: Any,
    uf: str | None = None,
    agente: str | None = None,
    ano: int | str | None = None,
    *,
    metadados: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Consulta a distribuição de casos e óbitos por agente etiológico e faixa etária."""
    uf_norm = _normalizar_filtro(uf, upper=True)
    agente_norm = _normalizar_filtro(agente)
    ano_norm = _normalizar_ano(ano)
    meta = metadados if metadados is not None else _metadados_banco(conn)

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
            AND (%s::integer IS NULL OR r.ano = %s)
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
          AND (%s::integer IS NULL OR r.ano = %s)
          AND (%s::text IS NULL OR r.uf = %s)
          AND (%s::text IS NULL OR a.nome_agente = %s)
        GROUP BY r.faixa_etaria
    """

    params = (ano_norm, ano_norm, uf_norm, uf_norm, agente_norm, agente_norm)
    with conn.cursor() as cur:
        cur.execute(sql_agentes, params)
        linhas_agentes = cur.fetchall()
        cur.execute(sql_faixas, params)
        linhas_faixas = cur.fetchall()

    total_casos_faixas, por_agente, por_faixa_etaria = _montar_distribuicao(
        linhas_agentes, linhas_faixas
    )

    return {
        "filtros": {"uf": uf_norm, "ano": ano_norm, "agente": agente_norm},
        **meta,
        "total_casos": total_casos_faixas,
        "por_agente": por_agente,
        "por_faixa_etaria": por_faixa_etaria,
    }


def consultar_dashboard(
    conn: Any,
    uf: str | None = None,
    agente: str | None = None,
    ano: int | str | None = None,
    *,
    series_ibge: dict[str, dict[int, int]] | None = None,
) -> dict[str, Any]:
    """Consolida panorama por UF, série semanal e distribuições para a tela principal."""
    meta = _metadados_banco(conn)
    panorama = consultar_panorama_estados(
        conn, uf=uf, agente=agente, ano=ano, metadados=meta, series_ibge=series_ibge
    )
    serie = consultar_serie_semanal(
        conn, uf=uf, agente=agente, ano=ano, metadados=meta
    )
    distribuicao = consultar_distribuicao(
        conn, uf=uf, agente=agente, ano=ano, metadados=meta
    )

    return {
        "filtros": panorama["filtros"],
        **meta,
        "resumo_geral": panorama["resumo_geral"],
        "ufs_disponiveis": listar_ufs(conn),
        "agentes": panorama["agentes"],
        "estados": panorama["estados"],
        "resumo_serie": serie["resumo_serie"],
        "serie_semanal": serie["semanas"],
        "por_agente": distribuicao["por_agente"],
        "por_faixa_etaria": distribuicao["por_faixa_etaria"],
    }


def _dados_dashboard_vazios(
    uf: str | None,
    agente: str | None,
    ano: int | str | None = None,
) -> dict[str, Any]:
    """Retorna estrutura vazia segura para renderização quando banco e Plano B falharem."""
    return {
        "filtros": {
            "uf": _normalizar_filtro(uf, upper=True),
            "ano": _normalizar_ano(ano),
            "agente": _normalizar_filtro(agente),
        },
        "anos_disponiveis": [],
        "data_coleta": None,
        "plano_b_ativo": False,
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


def _carregar_plano_b(
    fallback_path: Path | None,
) -> tuple[dict[str, Any], str | None] | None:
    """Carrega data/srag_resumo.json quando disponível e retorna seus dados + data_coleta."""
    if fallback_path is None or not fallback_path.is_file():
        return None
    try:
        resumo = json.loads(fallback_path.read_text(encoding="utf-8"))
        if not isinstance(resumo, dict) or "por_uf" not in resumo:
            return None
        mtime = datetime.fromtimestamp(fallback_path.stat().st_mtime, tz=BRT)
        return resumo, _formatar_data_coleta(mtime)
    except (OSError, json.JSONDecodeError):
        return None


def _filtrar_registros_plano_b(
    resumo: dict[str, Any],
    uf_norm: str | None,
    agente_norm: str | None,
    ano_norm: int | None,
) -> list[dict[str, Any]]:
    """Filtra registros_agregados do JSON de contingência por UF, ano e agente."""
    registros = resumo.get("registros_agregados", [])
    return [
        reg
        for reg in registros
        if (uf_norm is None or str(reg.get("uf", "")).upper() == uf_norm)
        and (ano_norm is None or int(reg.get("ano", 0)) == ano_norm)
        and (agente_norm is None or str(reg.get("agente", "")) == agente_norm)
    ]


def _metadados_plano_b(
    resumo: dict[str, Any], data_coleta: str | None
) -> dict[str, Any]:
    """Extrai anos disponíveis e flags de contingência do JSON local."""
    anos = sorted(
        {
            int(reg["ano"])
            for reg in resumo.get("registros_agregados", [])
            if reg.get("ano") is not None
        }
    )
    if not anos:
        ano_ref = _normalizar_ano(
            resumo.get("metadados", {}).get("ano_referencia_populacao")
        )
        if ano_ref is not None:
            anos = [ano_ref]

    return {
        "anos_disponiveis": anos,
        "data_coleta": data_coleta,
        "plano_b_ativo": True,
    }


def _consultar_plano_b_estados(
    resumo: dict[str, Any],
    data_coleta: str | None,
    uf: str | None = None,
    agente: str | None = None,
    ano: int | str | None = None,
    series_ibge: dict[str, dict[int, int]] | None = None,
) -> dict[str, Any]:
    uf_norm = _normalizar_filtro(uf, upper=True)
    agente_norm = _normalizar_filtro(agente)
    ano_norm = _normalizar_ano(ano)
    meta = _metadados_plano_b(resumo, data_coleta)
    mapa_ibge = series_ibge if series_ibge is not None else _carregar_series_ibge()

    por_uf = resumo.get("por_uf", {})
    ano_ref_padrao = (
        _normalizar_ano(resumo.get("metadados", {}).get("ano_referencia_populacao"))
        or 2024
    )

    totais_uf: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    for reg in _filtrar_registros_plano_b(resumo, uf_norm, agente_norm, ano_norm):
        sigla = str(reg["uf"]).upper()
        totais_uf[sigla][0] += int(reg["total_casos"])
        totais_uf[sigla][1] += int(reg["total_obitos"])

    estados: list[dict[str, Any]] = []
    soma_casos = 0
    soma_obitos = 0
    soma_populacao = 0

    ufs_alvo = (
        [uf_norm]
        if uf_norm and uf_norm in por_uf
        else ([] if uf_norm else sorted(por_uf.keys()))
    )
    for sigla in ufs_alvo:
        info = por_uf[sigla]
        pop_int, ano_ref_int = _resolver_populacao_uf(
            sigla,
            int(info.get("populacao", 0)),
            int(info.get("ano_populacao", ano_ref_padrao)),
            ano_norm,
            mapa_ibge,
            series_extra=info.get("populacao_por_ano"),
        )
        casos_int, obitos_int = totais_uf.get(sigla, [0, 0])
        soma_populacao += pop_int
        soma_casos += casos_int
        soma_obitos += obitos_int
        estados.append(
            {
                "uf": sigla,
                "nome": str(info.get("nome", sigla)),
                "populacao": pop_int,
                "ano_referencia": ano_ref_int,
                "total_casos": casos_int,
                "total_obitos": obitos_int,
                "taxa_incidencia_100k": _calcular_taxa(casos_int, pop_int, 100_000),
                "taxa_letalidade_pct": _calcular_taxa(obitos_int, casos_int, 100),
            }
        )

    estados.sort(key=lambda item: (-item["total_casos"], item["uf"]))

    return {
        "filtros": {"uf": uf_norm, "ano": ano_norm, "agente": agente_norm},
        **meta,
        "resumo_geral": {
            "total_estados": len(estados),
            "populacao_total": soma_populacao,
            "total_casos": soma_casos,
            "total_obitos": soma_obitos,
            "taxa_incidencia_100k": _calcular_taxa(soma_casos, soma_populacao, 100_000),
            "taxa_letalidade_pct": _calcular_taxa(soma_obitos, soma_casos, 100),
        },
        "agentes": [nome for _, nome in AGENTES_PADRAO],
        "estados": estados,
    }


def _consultar_plano_b_serie(
    resumo: dict[str, Any],
    data_coleta: str | None,
    uf: str | None = None,
    agente: str | None = None,
    ano: int | str | None = None,
) -> dict[str, Any]:
    uf_norm = _normalizar_filtro(uf, upper=True)
    agente_norm = _normalizar_filtro(agente)
    ano_norm = _normalizar_ano(ano)
    meta = _metadados_plano_b(resumo, data_coleta)

    casos_sem: dict[int, list[int]] = defaultdict(lambda: [0, 0])
    for reg in _filtrar_registros_plano_b(resumo, uf_norm, agente_norm, ano_norm):
        sem = int(reg["semana_epidemiologica"])
        casos_sem[sem][0] += int(reg["total_casos"])
        casos_sem[sem][1] += int(reg["total_obitos"])

    hist_sem: dict[int, list[float]] = defaultdict(lambda: [0.0, 0.0])
    for uf_h, sem_h, media_h, limiar_h in calcular_historico_sazonal(
        resumo.get("series_uf_semana", [])
    ):
        if uf_norm is not None and uf_h != uf_norm:
            continue
        hist_sem[sem_h][0] += float(media_h)
        hist_sem[sem_h][1] += float(limiar_h)

    todas_semanas = sorted(set(casos_sem.keys()) | set(hist_sem.keys()))
    linhas = [
        (
            sem,
            casos_sem[sem][0],
            casos_sem[sem][1],
            hist_sem[sem][0],
            hist_sem[sem][1],
        )
        for sem in todas_semanas
    ]
    resumo_serie, semanas = _montar_semanas_serie(linhas, agente_norm)

    return {
        "filtros": {"uf": uf_norm, "ano": ano_norm, "agente": agente_norm},
        **meta,
        "resumo_serie": resumo_serie,
        "semanas": semanas,
    }


def _consultar_plano_b_distribuicao(
    resumo: dict[str, Any],
    data_coleta: str | None,
    uf: str | None = None,
    agente: str | None = None,
    ano: int | str | None = None,
) -> dict[str, Any]:
    uf_norm = _normalizar_filtro(uf, upper=True)
    agente_norm = _normalizar_filtro(agente)
    ano_norm = _normalizar_ano(ano)
    meta = _metadados_plano_b(resumo, data_coleta)

    totais_agente: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    totais_faixa: dict[str, list[int]] = defaultdict(lambda: [0, 0])

    for reg in _filtrar_registros_plano_b(resumo, uf_norm, agente_norm, ano_norm):
        ag = str(reg["agente"])
        faixa = str(reg["faixa_etaria"])
        casos = int(reg["total_casos"])
        obitos = int(reg["total_obitos"])
        totais_agente[ag][0] += casos
        totais_agente[ag][1] += obitos
        totais_faixa[faixa][0] += casos
        totais_faixa[faixa][1] += obitos

    linhas_agentes = sorted(
        [
            (codigo, nome, totais_agente[nome][0], totais_agente[nome][1])
            for codigo, nome in AGENTES_PADRAO
        ],
        key=lambda item: -item[2],
    )
    linhas_faixas = [
        (faixa, vals[0], vals[1]) for faixa, vals in totais_faixa.items()
    ]
    total_casos_faixas, por_agente, por_faixa_etaria = _montar_distribuicao(
        linhas_agentes, linhas_faixas
    )

    return {
        "filtros": {"uf": uf_norm, "ano": ano_norm, "agente": agente_norm},
        **meta,
        "total_casos": total_casos_faixas,
        "por_agente": por_agente,
        "por_faixa_etaria": por_faixa_etaria,
    }


def _consultar_plano_b_dashboard(
    resumo: dict[str, Any],
    data_coleta: str | None,
    uf: str | None = None,
    agente: str | None = None,
    ano: int | str | None = None,
    series_ibge: dict[str, dict[int, int]] | None = None,
) -> dict[str, Any]:
    panorama = _consultar_plano_b_estados(
        resumo, data_coleta, uf=uf, agente=agente, ano=ano, series_ibge=series_ibge
    )
    serie = _consultar_plano_b_serie(
        resumo, data_coleta, uf=uf, agente=agente, ano=ano
    )
    distribuicao = _consultar_plano_b_distribuicao(
        resumo, data_coleta, uf=uf, agente=agente, ano=ano
    )
    por_uf = resumo.get("por_uf", {})
    ufs_disponiveis = [
        {"uf": sigla, "nome": str(por_uf[sigla].get("nome", sigla))}
        for sigla in sorted(por_uf.keys())
    ]

    return {
        "filtros": panorama["filtros"],
        "anos_disponiveis": panorama["anos_disponiveis"],
        "data_coleta": panorama["data_coleta"],
        "plano_b_ativo": True,
        "resumo_geral": panorama["resumo_geral"],
        "ufs_disponiveis": ufs_disponiveis,
        "agentes": panorama["agentes"],
        "estados": panorama["estados"],
        "resumo_serie": serie["resumo_serie"],
        "serie_semanal": serie["semanas"],
        "por_agente": distribuicao["por_agente"],
        "por_faixa_etaria": distribuicao["por_faixa_etaria"],
    }


def create_app(
    get_conn: ConnectionProvider | None = None,
    fallback_json_path: str | Path | None = FALLBACK_JSON_PADRAO,
    orientacao_json_path: str | Path = ORIENTACAO_JSON_PADRAO,
    ibge_json_path: str | Path | None = IBGE_JSON_PADRAO,
) -> Flask:
    """Cria e configura a aplicação Flask."""
    app = Flask(__name__)
    obter_conexao = get_conn or _conectar_padrao
    caminho_fallback = (
        Path(fallback_json_path) if fallback_json_path is not None else None
    )
    caminho_ibge = Path(ibge_json_path) if ibge_json_path is not None else None

    def _responder_json(
        consulta_fn: Callable[..., dict[str, Any]],
        plano_b_fn: Callable[..., dict[str, Any]],
        *,
        usa_ibge: bool = False,
    ):
        uf = request.args.get("uf")
        agente = request.args.get("agente")
        ano = request.args.get("ano")
        series_ibge = _carregar_series_ibge(caminho_ibge) if usa_ibge else None
        try:
            with obter_conexao() as conn:
                if usa_ibge:
                    dados = consulta_fn(
                        conn, uf=uf, agente=agente, ano=ano, series_ibge=series_ibge
                    )
                else:
                    dados = consulta_fn(conn, uf=uf, agente=agente, ano=ano)
            return jsonify(dados), 200
        except (psycopg.Error, RuntimeError, OSError):
            app.logger.exception("Falha ao consultar PostgreSQL na rota %s", request.path)
            plano_b = _carregar_plano_b(caminho_fallback)
            if plano_b is not None:
                resumo, data_coleta = plano_b
                if usa_ibge:
                    dados_pb = plano_b_fn(
                        resumo,
                        data_coleta,
                        uf=uf,
                        agente=agente,
                        ano=ano,
                        series_ibge=series_ibge,
                    )
                else:
                    dados_pb = plano_b_fn(
                        resumo, data_coleta, uf=uf, agente=agente, ano=ano
                    )
                return jsonify(dados_pb), 200
            return (
                jsonify({"erro": "Falha ao consultar os dados no PostgreSQL."}),
                503,
            )

    @app.get("/")
    def index():
        uf = request.args.get("uf")
        agente = request.args.get("agente")
        ano = request.args.get("ano")
        orientacao = carregar_orientacao(orientacao_json_path)
        series_ibge = _carregar_series_ibge(caminho_ibge)
        try:
            with obter_conexao() as conn:
                dados = consultar_dashboard(
                    conn, uf=uf, agente=agente, ano=ano, series_ibge=series_ibge
                )
            return render_template(
                "index.html", dados=dados, orientacao=orientacao, erro=None
            )
        except (psycopg.Error, RuntimeError, OSError):
            app.logger.exception("Falha ao consultar PostgreSQL na rota /")
            plano_b = _carregar_plano_b(caminho_fallback)
            if plano_b is not None:
                resumo, data_coleta = plano_b
                dados = _consultar_plano_b_dashboard(
                    resumo,
                    data_coleta,
                    uf=uf,
                    agente=agente,
                    ano=ano,
                    series_ibge=series_ibge,
                )
                return render_template(
                    "index.html", dados=dados, orientacao=orientacao, erro=None
                )
            return (
                render_template(
                    "index.html",
                    dados=_dados_dashboard_vazios(uf, agente, ano),
                    orientacao=orientacao,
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
        return _responder_json(
            consultar_panorama_estados, _consultar_plano_b_estados, usa_ibge=True
        )

    @app.get("/api/serie-semanal")
    def api_serie_semanal():
        return _responder_json(consultar_serie_semanal, _consultar_plano_b_serie)

    @app.get("/api/distribuicao")
    def api_distribuicao():
        return _responder_json(
            consultar_distribuicao, _consultar_plano_b_distribuicao
        )

    @app.get("/api/dashboard")
    def api_dashboard():
        return _responder_json(
            consultar_dashboard, _consultar_plano_b_dashboard, usa_ibge=True
        )

    return app


app = create_app()

if __name__ == "__main__":
    app.run(debug=False, host="127.0.0.1", port=5000)
