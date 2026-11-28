"""ETL para processamento em blocos de notificações de SRAG (OpenDataSUS) com dados do IBGE."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import pandas as pd

DEFAULT_CHUNKSIZE = 50_000

COLUNAS_OBRIGATORIAS = (
    "SEM_NOT",
    "SG_UF_NOT",
    "NU_IDADE_N",
    "TP_IDADE",
    "CLASSI_FIN",
    "EVOLUCAO",
)
COLUNAS_OPCIONAIS = ("PCR_VSR", "AN_VSR")
COLUNAS_PERMITIDAS = set(COLUNAS_OBRIGATORIAS) | set(COLUNAS_OPCIONAIS)

CATEGORIAS_CLASSIFICACAO = ("Influenza", "VSR", "COVID-19", "Outros")
CATEGORIAS_EVOLUCAO = ("Cura", "Óbito", "Óbito por outras causas", "Ignorado")
FAIXAS_ETARIAS = (
    "0-4 anos",
    "5-14 anos",
    "15-29 anos",
    "30-44 anos",
    "45-59 anos",
    "60+ anos",
    "Ignorado",
)

CODIGO_IBGE_PARA_UF: dict[str, str] = {
    "11": "RO",
    "12": "AC",
    "13": "AM",
    "14": "RR",
    "15": "PA",
    "16": "AP",
    "17": "TO",
    "21": "MA",
    "22": "PI",
    "23": "CE",
    "24": "RN",
    "25": "PB",
    "26": "PE",
    "27": "AL",
    "28": "SE",
    "29": "BA",
    "31": "MG",
    "32": "ES",
    "33": "RJ",
    "35": "SP",
    "41": "PR",
    "42": "SC",
    "43": "RS",
    "50": "MS",
    "51": "MT",
    "52": "GO",
    "53": "DF",
}

MAPA_EVOLUCAO = {
    "1": "Cura",
    "2": "Óbito",
    "3": "Óbito por outras causas",
}


def carregar_populacao_ibge(
    ibge_json_path: str | Path,
    ano_referencia: str = "2024",
) -> dict[str, dict[str, Any]]:
    """Carrega estimativas populacionais por UF a partir do JSON da API SIDRA/IBGE."""
    caminho = Path(ibge_json_path)
    with caminho.open("r", encoding="utf-8") as fh:
        payload = json.load(fh)

    series = payload[0]["resultados"][0]["series"]
    populacao_por_uf: dict[str, dict[str, Any]] = {}

    for item in series:
        localidade = item["localidade"]
        codigo_ibge = str(localidade["id"]).strip()
        uf = CODIGO_IBGE_PARA_UF.get(codigo_ibge)
        if not uf:
            continue

        serie_anos = item.get("serie", {})
        if ano_referencia in serie_anos:
            ano_usado = ano_referencia
        elif serie_anos:
            ano_usado = sorted(serie_anos.keys())[-1]
        else:
            continue

        populacao_por_uf[uf] = {
            "codigo_ibge": codigo_ibge,
            "uf": uf,
            "nome": localidade["nome"],
            "ano_populacao": ano_usado,
            "populacao": int(serie_anos[ano_usado]),
        }

    return populacao_por_uf


def _normalizar_codigo(series: pd.Series) -> pd.Series:
    """Normaliza códigos categóricos lidos como string (ex.: '1.0' -> '1')."""
    s = series.fillna("").astype(str).str.strip()
    return s.str.replace(r"\.0$", "", regex=True)


def _calcular_faixa_etaria(nu_idade: pd.Series, tp_idade: pd.Series) -> pd.Series:
    """Converte NU_IDADE_N e TP_IDADE em faixas etárias padronizadas."""
    idade_num = pd.to_numeric(nu_idade, errors="coerce")
    tp = _normalizar_codigo(tp_idade)

    idade_anos = pd.Series(float("nan"), index=nu_idade.index, dtype="float64")
    valido = idade_num.notna() & (idade_num >= 0)

    mask_dia = valido & (tp == "1")
    mask_mes = valido & (tp == "2")
    mask_ano = valido & (tp == "3") & (idade_num <= 130)

    idade_anos.loc[mask_dia] = idade_num.loc[mask_dia] // 365
    idade_anos.loc[mask_mes] = idade_num.loc[mask_mes] // 12
    idade_anos.loc[mask_ano] = idade_num.loc[mask_ano]

    faixas = pd.cut(
        idade_anos,
        bins=[-0.1, 4.9, 14.9, 29.9, 44.9, 59.9, float("inf")],
        labels=FAIXAS_ETARIAS[:-1],
    ).astype("object")

    return faixas.fillna("Ignorado")


def _classificar_casos(chunk: pd.DataFrame) -> pd.Series:
    """Classifica os registros em Influenza, VSR, COVID-19 ou Outros."""
    classi_fin = _normalizar_codigo(chunk["CLASSI_FIN"])
    pcr_vsr = (
        _normalizar_codigo(chunk["PCR_VSR"])
        if "PCR_VSR" in chunk.columns
        else pd.Series("", index=chunk.index)
    )
    an_vsr = (
        _normalizar_codigo(chunk["AN_VSR"])
        if "AN_VSR" in chunk.columns
        else pd.Series("", index=chunk.index)
    )

    resultado = pd.Series("Outros", index=chunk.index, dtype="object")
    vsr_positivo = (pcr_vsr == "1") | (an_vsr == "1")

    resultado.loc[vsr_positivo] = "VSR"
    resultado.loc[classi_fin == "1"] = "Influenza"
    resultado.loc[classi_fin == "5"] = "COVID-19"
    return resultado


def _classificar_evolucao(series: pd.Series) -> pd.Series:
    """Mapeia os códigos de evolução clínica para rótulos legíveis."""
    cod = _normalizar_codigo(series)
    return cod.map(MAPA_EVOLUCAO).fillna("Ignorado")


def _transformar_bloco(chunk: pd.DataFrame, ufs_validas: set[str]) -> tuple[pd.DataFrame, int]:
    """Filtra registros válidos e retorna o cubo agregado de um bloco."""
    total_lidos = len(chunk)

    sem_num = pd.to_numeric(chunk["SEM_NOT"], errors="coerce")
    uf = chunk["SG_UF_NOT"].fillna("").astype(str).str.strip().str.upper()

    mascara_valida = (
        sem_num.notna()
        & (sem_num >= 1)
        & (sem_num <= 53)
        & uf.isin(ufs_validas)
    )

    if not mascara_valida.any():
        return pd.DataFrame(), total_lidos

    filtrado = chunk.loc[mascara_valida].copy()
    transformado = pd.DataFrame(
        {
            "semana_epidemiologica": sem_num.loc[mascara_valida].astype(int),
            "uf": uf.loc[mascara_valida],
            "faixa_etaria": _calcular_faixa_etaria(
                filtrado["NU_IDADE_N"], filtrado["TP_IDADE"]
            ),
            "classificacao_final": _classificar_casos(filtrado),
            "evolucao": _classificar_evolucao(filtrado["EVOLUCAO"]),
        }
    )

    agregado = (
        transformado.groupby(
            [
                "semana_epidemiologica",
                "uf",
                "faixa_etaria",
                "classificacao_final",
                "evolucao",
            ],
            as_index=False,
        )
        .size()
        .rename(columns={"size": "total"})
    )
    return agregado, total_lidos


def _contagem_por_categoria(
    df: pd.DataFrame, coluna: str, categorias: tuple[str, ...]
) -> dict[str, int]:
    """Soma a coluna 'total' por categoria garantindo todas as chaves esperadas."""
    soma = df.groupby(coluna)["total"].sum().to_dict() if not df.empty else {}
    return {cat: int(soma.get(cat, 0)) for cat in categorias}


def _construir_resumo(
    cubo: pd.DataFrame,
    populacao_uf: dict[str, dict[str, Any]],
    csv_path: Path,
    ibge_json_path: Path,
    colunas_lidas: list[str],
    chunksize: int,
    total_lidos: int,
    ano_populacao: str,
) -> dict[str, Any]:
    """Monta o dicionário final de resumo epidemiológico para serialização JSON."""
    total_validos = int(cubo["total"].sum()) if not cubo.empty else 0
    descartados = total_lidos - total_validos

    por_classificacao_geral = _contagem_por_categoria(
        cubo, "classificacao_final", CATEGORIAS_CLASSIFICACAO
    )
    por_evolucao_geral = _contagem_por_categoria(
        cubo, "evolucao", CATEGORIAS_EVOLUCAO
    )
    por_faixa_geral = _contagem_por_categoria(
        cubo, "faixa_etaria", FAIXAS_ETARIAS
    )

    total_obitos = por_evolucao_geral["Óbito"]
    taxa_letalidade = (
        round((total_obitos / total_validos) * 100, 2) if total_validos > 0 else 0.0
    )

    por_uf: dict[str, dict[str, Any]] = {}
    for uf in sorted(populacao_uf.keys()):
        info_ibge = populacao_uf[uf]
        df_uf = cubo[cubo["uf"] == uf] if not cubo.empty else cubo
        casos_uf = int(df_uf["total"].sum()) if not df_uf.empty else 0
        evol_uf = _contagem_por_categoria(df_uf, "evolucao", CATEGORIAS_EVOLUCAO)
        pop = info_ibge["populacao"]
        incidencia = round((casos_uf / pop) * 100_000, 2) if pop > 0 else 0.0

        por_uf[uf] = {
            "uf": uf,
            "nome": info_ibge["nome"],
            "codigo_ibge": info_ibge["codigo_ibge"],
            "populacao": pop,
            "total_casos": casos_uf,
            "total_obitos": evol_uf["Óbito"],
            "taxa_incidencia_100k": incidencia,
            "por_classificacao": _contagem_por_categoria(
                df_uf, "classificacao_final", CATEGORIAS_CLASSIFICACAO
            ),
            "por_evolucao": evol_uf,
            "por_faixa_etaria": _contagem_por_categoria(
                df_uf, "faixa_etaria", FAIXAS_ETARIAS
            ),
        }

    por_semana: list[dict[str, Any]] = []
    if not cubo.empty:
        for semana, df_sem in cubo.groupby("semana_epidemiologica"):
            por_semana.append(
                {
                    "semana_epidemiologica": int(semana),
                    "total_casos": int(df_sem["total"].sum()),
                    "por_classificacao": _contagem_por_categoria(
                        df_sem, "classificacao_final", CATEGORIAS_CLASSIFICACAO
                    ),
                    "por_evolucao": _contagem_por_categoria(
                        df_sem, "evolucao", CATEGORIAS_EVOLUCAO
                    ),
                }
            )
        por_semana.sort(key=lambda item: item["semana_epidemiologica"])

    por_faixa_etaria: dict[str, dict[str, Any]] = {}
    for faixa in FAIXAS_ETARIAS:
        df_faixa = cubo[cubo["faixa_etaria"] == faixa] if not cubo.empty else cubo
        por_faixa_etaria[faixa] = {
            "total_casos": int(df_faixa["total"].sum()) if not df_faixa.empty else 0,
            "por_classificacao": _contagem_por_categoria(
                df_faixa, "classificacao_final", CATEGORIAS_CLASSIFICACAO
            ),
            "por_evolucao": _contagem_por_categoria(
                df_faixa, "evolucao", CATEGORIAS_EVOLUCAO
            ),
        }

    series_uf_semana: list[dict[str, Any]] = []
    if not cubo.empty:
        for (semana, uf), df_grupo in cubo.groupby(["semana_epidemiologica", "uf"]):
            series_uf_semana.append(
                {
                    "semana_epidemiologica": int(semana),
                    "uf": uf,
                    "total_casos": int(df_grupo["total"].sum()),
                    "por_classificacao": _contagem_por_categoria(
                        df_grupo, "classificacao_final", CATEGORIAS_CLASSIFICACAO
                    ),
                    "por_evolucao": _contagem_por_categoria(
                        df_grupo, "evolucao", CATEGORIAS_EVOLUCAO
                    ),
                }
            )
        series_uf_semana.sort(
            key=lambda item: (item["semana_epidemiologica"], item["uf"])
        )

    registros_agregados: list[dict[str, Any]] = []
    if not cubo.empty:
        cubo_obitos = cubo.assign(
            obitos=cubo["total"].where(cubo["evolucao"] == "Óbito", 0)
        )
        agrupado_db = (
            cubo_obitos.groupby(
                ["uf", "semana_epidemiologica", "faixa_etaria", "classificacao_final"],
                as_index=False,
            )[["total", "obitos"]]
            .sum()
            .sort_values(
                ["uf", "semana_epidemiologica", "faixa_etaria", "classificacao_final"]
            )
        )
        ano_int = int(ano_populacao)
        for row in agrupado_db.itertuples(index=False):
            registros_agregados.append(
                {
                    "uf": row.uf,
                    "ano": ano_int,
                    "semana_epidemiologica": int(row.semana_epidemiologica),
                    "faixa_etaria": row.faixa_etaria,
                    "agente": row.classificacao_final,
                    "total_casos": int(row.total),
                    "total_obitos": int(row.obitos),
                }
            )

    return {
        "metadados": {
            "fonte_csv": csv_path.name,
            "fonte_ibge": ibge_json_path.name,
            "ano_referencia_populacao": ano_populacao,
            "chunksize": chunksize,
            "total_registros_lidos": total_lidos,
            "total_registros_validos": total_validos,
            "registros_descartados": descartados,
            "colunas_mantidas_lgpd": colunas_lidas,
        },
        "resumo_geral": {
            "total_casos": total_validos,
            "total_obitos": total_obitos,
            "taxa_letalidade_pct": taxa_letalidade,
            "por_classificacao": por_classificacao_geral,
            "por_evolucao": por_evolucao_geral,
            "por_faixa_etaria": por_faixa_geral,
        },
        "por_uf": por_uf,
        "por_semana": por_semana,
        "por_faixa_etaria": por_faixa_etaria,
        "series_uf_semana": series_uf_semana,
        "registros_agregados": registros_agregados,
    }


def processar_srag(
    csv_path: str | Path,
    ibge_json_path: str | Path,
    output_path: str | Path,
    chunksize: int = DEFAULT_CHUNKSIZE,
    ano_populacao: str = "2024",
) -> dict[str, Any]:
    """Lê o CSV de SRAG em blocos, aplica anonimização LGPD, agrega e salva o JSON."""
    csv_file = Path(csv_path)
    ibge_file = Path(ibge_json_path)
    out_file = Path(output_path)

    populacao_uf = carregar_populacao_ibge(ibge_file, ano_referencia=ano_populacao)
    ufs_validas = set(populacao_uf.keys())

    cabecalho = pd.read_csv(csv_file, sep=";", nrows=0, dtype=str).columns.tolist()
    faltantes = [col for col in COLUNAS_OBRIGATORIAS if col not in cabecalho]
    if faltantes:
        raise ValueError(f"Colunas obrigatórias ausentes no CSV: {faltantes}")

    colunas_lidas = [col for col in cabecalho if col in COLUNAS_PERMITIDAS]

    blocos_agregados: list[pd.DataFrame] = []
    total_lidos = 0

    leitor = pd.read_csv(
        csv_file,
        sep=";",
        usecols=colunas_lidas,
        chunksize=chunksize,
        dtype=str,
        encoding="utf-8",
    )

    for chunk in leitor:
        agregado_bloco, lidos_bloco = _transformar_bloco(chunk, ufs_validas)
        total_lidos += lidos_bloco
        if not agregado_bloco.empty:
            blocos_agregados.append(agregado_bloco)

    if blocos_agregados:
        cubo = (
            pd.concat(blocos_agregados, ignore_index=True)
            .groupby(
                [
                    "semana_epidemiologica",
                    "uf",
                    "faixa_etaria",
                    "classificacao_final",
                    "evolucao",
                ],
                as_index=False,
            )["total"]
            .sum()
        )
    else:
        cubo = pd.DataFrame(
            columns=[
                "semana_epidemiologica",
                "uf",
                "faixa_etaria",
                "classificacao_final",
                "evolucao",
                "total",
            ]
        )

    resumo = _construir_resumo(
        cubo=cubo,
        populacao_uf=populacao_uf,
        csv_path=csv_file,
        ibge_json_path=ibge_file,
        colunas_lidas=colunas_lidas,
        chunksize=chunksize,
        total_lidos=total_lidos,
        ano_populacao=ano_populacao,
    )

    out_file.parent.mkdir(parents=True, exist_ok=True)
    with out_file.open("w", encoding="utf-8") as fh:
        json.dump(resumo, fh, ensure_ascii=False, indent=2)

    return resumo


def _encontrar_csv_padrao(raw_dir: Path) -> Path:
    """Localiza o primeiro arquivo CSV dentro da pasta raw/."""
    csvs = sorted(raw_dir.glob("*.csv"))
    if not csvs:
        raise FileNotFoundError(f"Nenhum arquivo CSV encontrado em {raw_dir}")
    return csvs[0]


def main() -> None:
    """Ponto de entrada CLI do ETL SUSpiro."""
    raiz = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(
        description="Processa dados de SRAG em blocos e gera data/srag_resumo.json"
    )
    parser.add_argument(
        "--csv",
        type=Path,
        default=None,
        help="Caminho do arquivo CSV na pasta raw/",
    )
    parser.add_argument(
        "--ibge",
        type=Path,
        default=raiz / "populacao_ibge.json",
        help="Caminho do JSON de população do IBGE",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=raiz / "data" / "srag_resumo.json",
        help="Caminho de saída do JSON agregado",
    )
    parser.add_argument(
        "--chunksize",
        type=int,
        default=DEFAULT_CHUNKSIZE,
        help="Tamanho do bloco de leitura do pandas",
    )
    parser.add_argument(
        "--ano",
        type=str,
        default="2024",
        help="Ano de referência da população IBGE",
    )

    args = parser.parse_args()
    csv_path = args.csv if args.csv is not None else _encontrar_csv_padrao(raiz / "raw")

    resumo = processar_srag(
        csv_path=csv_path,
        ibge_json_path=args.ibge,
        output_path=args.output,
        chunksize=args.chunksize,
        ano_populacao=args.ano,
    )
    meta = resumo["metadados"]
    print(
        f"ETL concluído: {meta['total_registros_validos']}/{meta['total_registros_lidos']} "
        f"registros agregados em {args.output}"
    )


if __name__ == "__main__":
    main()
