"""Testes unitários para o pipeline ETL de SRAG."""

from __future__ import annotations

import csv
import json
from pathlib import Path

from etl.popular_banco import calcular_historico_sazonal, preparar_dados_estados
from etl.processar_srag import carregar_populacao_ibge, processar_srag

RAIZ = Path(__file__).resolve().parent.parent
IBGE_JSON = RAIZ / "populacao_ibge.json"


def _criar_csv_ficticio(destino: Path) -> None:
    """Cria um CSV fictício com 10 registros incluindo colunas pessoais/municipais (LGPD)."""
    colunas = [
        "NU_NOTIFIC",
        "DT_NASC",
        "ID_MUNICIP",
        "CO_MUN_NOT",
        "NM_UN_INTE",
        "TEM_CPF",
        "SEM_NOT",
        "SG_UF_NOT",
        "NU_IDADE_N",
        "TP_IDADE",
        "CLASSI_FIN",
        "PCR_VSR",
        "AN_VSR",
        "EVOLUCAO",
    ]
    linhas = [
        # 1: SP, sem 1, 20 dias (0-4 anos), VSR via PCR_VSR, Cura
        ["900001", "2024-01-01", "SAO PAULO", "355030", "HOSP A", "1", "01", "SP", "20", "1", "2", "1", "", "1"],
        # 2: SP, sem 1, 8 meses (0-4 anos), VSR via AN_VSR, Cura
        ["900002", "2023-05-10", "CAMPINAS", "350950", "HOSP B", "1", "01", "SP", "8", "2", "2", "", "1", "1"],
        # 3: SP, sem 2, 70 anos (60+ anos), COVID-19, Óbito
        ["900003", "1954-03-15", "SANTOS", "354850", "HOSP C", "2", "02", "SP", "70", "3", "5", "", "", "2"],
        # 4: RJ, sem 1, 10 anos (5-14 anos), Influenza, Cura
        ["900004", "2014-07-20", "RIO DE JANEIRO", "330455", "HOSP D", "1", "01", "RJ", "10", "3", "1", "", "", "1"],
        # 5: RJ, sem 2, 25 anos (15-29 anos), Outros (CLASSI_FIN=2 sem VSR), Ignorado (9)
        ["900005", "1999-02-11", "NITEROI", "330330", "HOSP E", "2", "02", "RJ", "25", "3", "2", "", "", "9"],
        # 6: RJ, sem 2, 40 anos (30-44 anos), Outros (CLASSI_FIN=4), Óbito por outras causas (3)
        ["900006", "1984-08-01", "DUQUE DE CAXIAS", "330170", "HOSP F", "1", "02", "RJ", "40", "3", "4", "", "", "3"],
        # 7: MG, sem 3, 50 anos (45-59 anos), Influenza, Óbito
        ["900007", "1974-11-30", "BELO HORIZONTE", "310620", "HOSP G", "1", "03", "MG", "50", "3", "1", "", "", "2"],
        # 8: MG, sem 3, 65 anos (60+ anos), COVID-19, Cura
        ["900008", "1959-04-22", "UBERLANDIA", "317020", "HOSP H", "2", "03", "MG", "65", "3", "5", "", "", "1"],
        # 9: BA, sem 10, idade negativa -> Ignorado, Outros (CLASSI_FIN=3), Ignorado ("")
        ["900009", "2024-01-01", "SALVADOR", "292740", "HOSP I", "2", "10", "BA", "-1", "3", "3", "", "", ""],
        # 10: PR, sem 52, 3 anos (0-4 anos), VSR via PCR_VSR, Cura
        ["900010", "2021-09-09", "CURITIBA", "410690", "HOSP J", "1", "52", "PR", "3", "3", "2", "1", "", "1"],
    ]

    with destino.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh, delimiter=";", quoting=csv.QUOTE_ALL)
        writer.writerow(colunas)
        writer.writerows(linhas)


def test_processar_srag_agregacao_e_lgpd(tmp_path: Path) -> None:
    csv_ficticio = tmp_path / "srag_10_linhas.csv"
    saida_json = tmp_path / "srag_resumo.json"
    _criar_csv_ficticio(csv_ficticio)

    # Usa chunksize=3 para garantir múltiplos blocos nos 10 registros
    resumo = processar_srag(
        csv_path=csv_ficticio,
        ibge_json_path=IBGE_JSON,
        output_path=saida_json,
        chunksize=3,
        ano_populacao="2024",
    )

    assert saida_json.exists()
    conteudo_json = json.loads(saida_json.read_text(encoding="utf-8"))
    assert conteudo_json == resumo

    # Validação de metadados
    meta = resumo["metadados"]
    assert meta["total_registros_lidos"] == 10
    assert meta["total_registros_validos"] == 10
    assert meta["registros_descartados"] == 0
    assert meta["chunksize"] == 3

    # Validação LGPD: nenhuma coluna ou dado pessoal/municipal presente
    colunas_proibidas = {
        "NU_NOTIFIC",
        "DT_NASC",
        "ID_MUNICIP",
        "CO_MUN_NOT",
        "NM_UN_INTE",
        "TEM_CPF",
    }
    assert colunas_proibidas.isdisjoint(set(meta["colunas_mantidas_lgpd"]))
    texto_bruto = saida_json.read_text(encoding="utf-8")
    for termo_sensivel in ("NU_NOTIFIC", "SAO PAULO", "900001", "HOSP A", "1954-03-15"):
        assert termo_sensivel not in texto_bruto

    # Totais gerais
    geral = resumo["resumo_geral"]
    assert geral["total_casos"] == 10
    assert geral["total_obitos"] == 2
    assert geral["taxa_letalidade_pct"] == 20.0
    assert geral["por_classificacao"] == {
        "Influenza": 2,
        "VSR": 3,
        "COVID-19": 2,
        "Outros": 3,
    }
    assert geral["por_evolucao"] == {
        "Cura": 5,
        "Óbito": 2,
        "Óbito por outras causas": 1,
        "Ignorado": 2,
    }
    assert geral["por_faixa_etaria"] == {
        "0-4 anos": 3,
        "5-14 anos": 1,
        "15-29 anos": 1,
        "30-44 anos": 1,
        "45-59 anos": 1,
        "60+ anos": 2,
        "Ignorado": 1,
    }

    # Validação por UF + cruzamento IBGE
    sp = resumo["por_uf"]["SP"]
    assert sp["populacao"] == 45973194
    assert sp["total_casos"] == 3
    assert sp["total_obitos"] == 1
    assert sp["por_classificacao"] == {
        "Influenza": 0,
        "VSR": 2,
        "COVID-19": 1,
        "Outros": 0,
    }
    assert sp["taxa_incidencia_100k"] == round((3 / 45973194) * 100_000, 2)

    rj = resumo["por_uf"]["RJ"]
    assert rj["total_casos"] == 3
    assert rj["por_evolucao"]["Óbito por outras causas"] == 1
    assert rj["por_evolucao"]["Ignorado"] == 1

    # Validação por semana epidemiológica
    semanas = {item["semana_epidemiologica"]: item for item in resumo["por_semana"]}
    assert list(semanas.keys()) == [1, 2, 3, 10, 52]
    assert semanas[1]["total_casos"] == 3
    assert semanas[1]["por_classificacao"]["VSR"] == 2
    assert semanas[1]["por_classificacao"]["Influenza"] == 1
    assert semanas[52]["total_casos"] == 1

    # Validação dos registros detalhados para carga relacional
    registros = resumo["registros_agregados"]
    assert sum(r["total_casos"] for r in registros) == 10
    assert sum(r["total_obitos"] for r in registros) == 2
    assert all(r["ano"] == 2024 for r in registros)


def test_preparar_dados_banco(tmp_path: Path) -> None:
    populacao_uf = carregar_populacao_ibge(IBGE_JSON)
    estados = preparar_dados_estados(populacao_uf)
    assert len(estados) == 27
    sp = next(item for item in estados if item[0] == "SP")
    assert sp[:5] == ("SP", "São Paulo", 46179008, 2026, "IBGE SIDRA Agregado 6579")
    series_sp = json.loads(sp[5])
    assert series_sp == {"2024": 45973194, "2025": 46081801, "2026": 46179008}

    # Histórico sazonal com um único ano (média móvel de 3 semanas)
    series_1_ano = [
        {"uf": "SP", "semana_epidemiologica": 1, "total_casos": 10},
        {"uf": "SP", "semana_epidemiologica": 2, "total_casos": 20},
        {"uf": "SP", "semana_epidemiologica": 3, "total_casos": 30},
    ]
    historico = calcular_historico_sazonal(series_1_ano)
    assert len(historico) == 3
    assert historico[0][:3] == ("SP", 1, 15.0)
    assert historico[1][:3] == ("SP", 2, 20.0)
    assert historico[2][:3] == ("SP", 3, 25.0)
    assert all(item[3] >= item[2] for item in historico)

    # Histórico sazonal com múltiplos anos (média entre anos da mesma semana)
    series_multi = [
        {"ano": 2024, "uf": "SP", "semana_epidemiologica": 1, "total_casos": 10},
        {"ano": 2025, "uf": "SP", "semana_epidemiologica": 1, "total_casos": 20},
        {"ano": 2026, "uf": "SP", "semana_epidemiologica": 1, "total_casos": 30},
    ]
    historico_multi = calcular_historico_sazonal(series_multi)
    assert len(historico_multi) == 1
    assert historico_multi[0][:3] == ("SP", 1, 20.0)

    # Processamento de diretório com múltiplos CSVs (ex.: INFLUD24 + INFLUD25)
    pasta_raw = tmp_path / "raw"
    pasta_raw.mkdir()
    _criar_csv_ficticio(pasta_raw / "INFLUD24-teste.csv")
    _criar_csv_ficticio(pasta_raw / "INFLUD25-teste.csv")
    resumo_multi = processar_srag(
        csv_path=pasta_raw,
        ibge_json_path=IBGE_JSON,
        output_path=tmp_path / "srag_multi.json",
        chunksize=4,
    )
    assert resumo_multi["metadados"]["anos_processados"] == [2024, 2025]
    assert resumo_multi["resumo_geral"]["total_casos"] == 20
    anos_nos_registros = {r["ano"] for r in resumo_multi["registros_agregados"]}
    assert anos_nos_registros == {2024, 2025}
