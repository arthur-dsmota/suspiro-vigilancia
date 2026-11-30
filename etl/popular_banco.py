"""Carrega os dados agregados de SRAG e população IBGE para o PostgreSQL."""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

RAIZ = Path(__file__).resolve().parent.parent
if str(RAIZ) not in sys.path:
    sys.path.insert(0, str(RAIZ))

import psycopg
from psycopg import Connection

from etl.criar_schema import criar_tabelas, obter_database_url
from etl.processar_srag import carregar_populacao_ibge

AGENTES_PADRAO: tuple[tuple[str, str], ...] = (
    ("1", "Influenza"),
    ("VSR", "VSR"),
    ("5", "COVID-19"),
    ("OUTROS", "Outros"),
)

FONTE_IBGE_PADRAO = "IBGE SIDRA Agregado 6579"


def calcular_historico_sazonal(
    series_uf_semana: list[dict[str, Any]],
) -> list[tuple[str, int, float, float]]:
    """Calcula a linha de base sazonal (média entre anos ou média móvel) por UF e semana."""
    anos_distintos = {
        int(item["ano"]) for item in series_uf_semana if item.get("ano") is not None
    }
    casos_por_uf_sem: dict[str, dict[int, list[int]]] = defaultdict(
        lambda: defaultdict(list)
    )
    for item in series_uf_semana:
        uf = str(item["uf"])
        sem = int(item["semana_epidemiologica"])
        casos_por_uf_sem[uf][sem].append(int(item["total_casos"]))

    linhas: list[tuple[str, int, float, float]] = []
    for uf in sorted(casos_por_uf_sem.keys()):
        mapa_semanas = casos_por_uf_sem[uf]
        todos_valores = [v for lista in mapa_semanas.values() for v in lista]
        media_uf = sum(todos_valores) / len(todos_valores) if todos_valores else 0.0
        variancia = (
            sum((v - media_uf) ** 2 for v in todos_valores) / len(todos_valores)
            if todos_valores
            else 0.0
        )
        desvio_uf = math.sqrt(variancia)

        for sem in sorted(mapa_semanas.keys()):
            if len(anos_distintos) > 1:
                valores_sem = mapa_semanas[sem]
                media_base = round(sum(valores_sem) / len(valores_sem), 2)
            else:
                janela = [
                    mapa_semanas[s][0]
                    for s in (sem - 1, sem, sem + 1)
                    if s in mapa_semanas and mapa_semanas[s]
                ]
                media_base = round(sum(janela) / len(janela), 2) if janela else 0.0
            limiar = round(media_base + 1.5 * desvio_uf, 2)
            linhas.append((uf, sem, media_base, limiar))

    return linhas


def preparar_dados_estados(
    populacao_uf: dict[str, dict[str, Any]],
    fonte_coleta: str = FONTE_IBGE_PADRAO,
) -> list[tuple[str, str, int, int, str, str]]:
    """Prepara os registros da tabela estados incluindo a série completa do IBGE."""
    return [
        (
            uf,
            info["nome"],
            int(info["populacao"]),
            int(info["ano_populacao"]),
            fonte_coleta,
            json.dumps(info.get("series", {str(info["ano_populacao"]): int(info["populacao"])})),
        )
        for uf, info in sorted(populacao_uf.items())
    ]


def _upsert_estados(
    conn: Connection,
    linhas_estados: list[tuple[str, str, int, int, str, str]],
) -> int:
    sql = """
        INSERT INTO estados (
            uf, nome, populacao, ano_referencia, fonte_coleta, populacao_series
        )
        VALUES (%s, %s, %s, %s, %s, %s::jsonb)
        ON CONFLICT (uf) DO UPDATE SET
            nome = EXCLUDED.nome,
            populacao = EXCLUDED.populacao,
            ano_referencia = EXCLUDED.ano_referencia,
            fonte_coleta = EXCLUDED.fonte_coleta,
            populacao_series = EXCLUDED.populacao_series
    """
    with conn.cursor() as cur:
        cur.executemany(sql, linhas_estados)
    return len(linhas_estados)


def _upsert_agentes(conn: Connection) -> dict[str, int]:
    sql_upsert = """
        INSERT INTO agentes_etiologicos (codigo_sus, nome_agente)
        VALUES (%s, %s)
        ON CONFLICT (codigo_sus) DO UPDATE SET
            nome_agente = EXCLUDED.nome_agente
    """
    with conn.cursor() as cur:
        cur.executemany(sql_upsert, AGENTES_PADRAO)
        cur.execute("SELECT id, nome_agente FROM agentes_etiologicos")
        return {nome: int(agente_id) for agente_id, nome in cur.fetchall()}


def _copy_upsert(
    conn: Connection,
    tabela_temp: str,
    definicao_colunas: str,
    colunas: tuple[str, ...],
    linhas: list[tuple[Any, ...]],
    sql_merge: str,
) -> int:
    """Executa carga em lote via tabela temporária + COPY e faz upsert na tabela final."""
    if not linhas:
        return 0

    lista_colunas = ", ".join(colunas)
    with conn.cursor() as cur:
        cur.execute(
            f"CREATE TEMP TABLE {tabela_temp} ({definicao_colunas}) ON COMMIT DROP"
        )
        with cur.copy(
            f"COPY {tabela_temp} ({lista_colunas}) FROM STDIN"
        ) as copy:
            for linha in linhas:
                copy.write_row(linha)
        cur.execute(sql_merge)
    return len(linhas)


def _upsert_registros_srag(
    conn: Connection,
    registros_agregados: list[dict[str, Any]],
    mapa_agentes: dict[str, int],
) -> int:
    linhas = [
        (
            str(reg["uf"]),
            mapa_agentes[str(reg["agente"])],
            int(reg["ano"]),
            int(reg["semana_epidemiologica"]),
            str(reg["faixa_etaria"]),
            int(reg["total_casos"]),
            int(reg["total_obitos"]),
            False,
        )
        for reg in registros_agregados
    ]
    return _copy_upsert(
        conn=conn,
        tabela_temp="tmp_registros_srag",
        definicao_colunas=(
            "uf VARCHAR(2), agente_id INTEGER, ano INTEGER, "
            "semana_epidemiologica INTEGER, faixa_etaria VARCHAR(30), "
            "total_casos INTEGER, total_obitos INTEGER, is_teste BOOLEAN"
        ),
        colunas=(
            "uf",
            "agente_id",
            "ano",
            "semana_epidemiologica",
            "faixa_etaria",
            "total_casos",
            "total_obitos",
            "is_teste",
        ),
        linhas=linhas,
        sql_merge="""
            INSERT INTO registros_srag (
                uf, agente_id, ano, semana_epidemiologica, faixa_etaria,
                total_casos, total_obitos, is_teste, data_coleta
            )
            SELECT
                uf, agente_id, ano, semana_epidemiologica, faixa_etaria,
                total_casos, total_obitos, is_teste, NOW()
            FROM tmp_registros_srag
            ON CONFLICT (uf, agente_id, ano, semana_epidemiologica, faixa_etaria, is_teste)
            DO UPDATE SET
                total_casos = EXCLUDED.total_casos,
                total_obitos = EXCLUDED.total_obitos,
                data_coleta = NOW()
        """,
    )


def _upsert_historico_sazonal(
    conn: Connection,
    linhas_historico: list[tuple[str, int, float, float]],
) -> int:
    return _copy_upsert(
        conn=conn,
        tabela_temp="tmp_historico_sazonal",
        definicao_colunas=(
            "uf VARCHAR(2), semana_epidemiologica INTEGER, "
            "media_3_anos NUMERIC(12, 2), limiar_alerta NUMERIC(12, 2)"
        ),
        colunas=("uf", "semana_epidemiologica", "media_3_anos", "limiar_alerta"),
        linhas=linhas_historico,
        sql_merge="""
            INSERT INTO historico_sazonal (
                uf, semana_epidemiologica, media_3_anos, limiar_alerta
            )
            SELECT uf, semana_epidemiologica, media_3_anos, limiar_alerta
            FROM tmp_historico_sazonal
            ON CONFLICT (uf, semana_epidemiologica)
            DO UPDATE SET
                media_3_anos = EXCLUDED.media_3_anos,
                limiar_alerta = EXCLUDED.limiar_alerta
        """,
    )


def popular_banco(
    resumo_json_path: str | Path,
    ibge_json_path: str | Path,
    env_path: str | Path | None = None,
    ano_referencia: str | None = None,
) -> dict[str, int]:
    """Lê data/srag_resumo.json e populacao_ibge.json e popula o PostgreSQL."""
    resumo = json.loads(Path(resumo_json_path).read_text(encoding="utf-8"))
    populacao_uf = carregar_populacao_ibge(ibge_json_path, ano_referencia=ano_referencia)

    linhas_estados = preparar_dados_estados(populacao_uf)
    linhas_historico = calcular_historico_sazonal(resumo.get("series_uf_semana", []))
    registros_agregados = resumo.get("registros_agregados", [])
    if not registros_agregados:
        raise ValueError(
            "O arquivo srag_resumo.json não possui 'registros_agregados'. "
            "Execute etl/processar_srag.py novamente."
        )

    database_url = obter_database_url(env_path)
    with psycopg.connect(database_url) as conn:
        criar_tabelas(conn)
        qtd_estados = _upsert_estados(conn, linhas_estados)
        mapa_agentes = _upsert_agentes(conn)
        qtd_registros = _upsert_registros_srag(conn, registros_agregados, mapa_agentes)
        qtd_historico = _upsert_historico_sazonal(conn, linhas_historico)
        conn.commit()

    return {
        "estados": qtd_estados,
        "agentes_etiologicos": len(mapa_agentes),
        "registros_srag": qtd_registros,
        "historico_sazonal": qtd_historico,
    }


def main() -> None:
    """Ponto de entrada CLI para carga no PostgreSQL."""
    parser = argparse.ArgumentParser(
        description="Popula as tabelas PostgreSQL com data/srag_resumo.json e populacao_ibge.json"
    )
    parser.add_argument(
        "--resumo",
        type=Path,
        default=RAIZ / "data" / "srag_resumo.json",
        help="Caminho do JSON agregado de SRAG",
    )
    parser.add_argument(
        "--ibge",
        type=Path,
        default=RAIZ / "populacao_ibge.json",
        help="Caminho do JSON de população do IBGE",
    )
    parser.add_argument(
        "--ano",
        type=str,
        default=None,
        help="Ano de referência padrão da população IBGE (padrão: mais recente disponível)",
    )
    args = parser.parse_args()

    totais = popular_banco(
        resumo_json_path=args.resumo,
        ibge_json_path=args.ibge,
        ano_referencia=args.ano,
    )
    print(
        "Carga PostgreSQL concluída: "
        f"{totais['estados']} estados, "
        f"{totais['agentes_etiologicos']} agentes, "
        f"{totais['registros_srag']} registros SRAG (is_teste=false), "
        f"{totais['historico_sazonal']} linhas em historico_sazonal."
    )


if __name__ == "__main__":
    main()
