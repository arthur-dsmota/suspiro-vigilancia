"""Testes unitários para o servidor Flask e consultas do painel SRAG."""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any

from app import create_app


class _CursorFalso:
    def __init__(
        self,
        estado_rows: list[tuple[Any, ...]],
        agentes: list[str],
        serie_rows: list[tuple[Any, ...]] | None = None,
        agente_dist_rows: list[tuple[Any, ...]] | None = None,
        faixa_dist_rows: list[tuple[Any, ...]] | None = None,
    ) -> None:
        self._estado_rows = estado_rows
        self._agentes = agentes
        self._serie_rows = serie_rows or []
        self._agente_dist_rows = agente_dist_rows or []
        self._faixa_dist_rows = faixa_dist_rows or []
        self.queries: list[tuple[str, Any]] = []
        self._resultado: list[tuple[Any, ...]] = []

    def __enter__(self) -> _CursorFalso:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        self.queries.append((sql, params))
        sql_norm = sql.strip()
        if sql_norm == "SELECT 1":
            self._resultado = [(1,)]
        elif "SELECT uf, nome FROM estados" in sql:
            self._resultado = [(r[0], r[1]) for r in sorted(self._estado_rows, key=lambda x: x[0])]
        elif "SELECT nome_agente FROM agentes_etiologicos" in sql:
            self._resultado = [(ag,) for ag in self._agentes]
        elif "FROM estados e" in sql:
            uf_filtro = params[2] if params else None
            if uf_filtro:
                self._resultado = [r for r in self._estado_rows if r[0] == uf_filtro]
            else:
                self._resultado = list(self._estado_rows)
        elif "WITH casos_sem AS" in sql:
            self._resultado = list(self._serie_rows)
        elif "SELECT\n            a.codigo_sus" in sql or "a.codigo_sus," in sql:
            self._resultado = list(self._agente_dist_rows)
        elif "r.faixa_etaria" in sql:
            self._resultado = list(self._faixa_dist_rows)
        else:
            self._resultado = []

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._resultado

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._resultado[0] if self._resultado else None


class _ConexaoFalsa:
    def __init__(self, **kwargs: Any) -> None:
        self.cursor_falso = _CursorFalso(**kwargs)

    def cursor(self) -> _CursorFalso:
        return self.cursor_falso


def _criar_provider(**kwargs: Any):
    conn = _ConexaoFalsa(**kwargs)

    @contextmanager
    def _provider():
        yield conn

    return _provider, conn


def _dados_exemplo():
    return {
        "estado_rows": [
            ("SP", "São Paulo", 45_973_194, 2024, 1000, 50),
            ("RJ", "Rio de Janeiro", 17_219_679, 2024, 500, 25),
        ],
        "agentes": ["Influenza", "VSR", "COVID-19", "Outros"],
        "serie_rows": [
            (1, 300, 15, 250.0, 310.0),
            (2, 500, 25, 320.0, 400.0),
        ],
        "agente_dist_rows": [
            ("1", "Influenza", 700, 35),
            ("5", "COVID-19", 500, 30),
            ("VSR", "VSR", 200, 5),
            ("OUTROS", "Outros", 100, 5),
        ],
        "faixa_dist_rows": [
            ("60+ anos", 600, 50),
            ("0-4 anos", 900, 25),
        ],
    }


def test_api_estados_e_pagina_principal() -> None:
    provider, conn = _criar_provider(**_dados_exemplo())
    client = create_app(get_conn=provider).test_client()

    resp_api = client.get("/api/estados?uf=sp&agente=Influenza")
    assert resp_api.status_code == 200
    payload = resp_api.get_json()
    assert payload["filtros"] == {"uf": "SP", "agente": "Influenza"}
    assert payload["agentes"] == ["Influenza", "VSR", "COVID-19", "Outros"]
    assert payload["resumo_geral"] == {
        "total_estados": 1,
        "populacao_total": 45_973_194,
        "total_casos": 1000,
        "total_obitos": 50,
        "taxa_incidencia_100k": round((1000 / 45_973_194) * 100_000, 2),
        "taxa_letalidade_pct": 5.0,
    }
    assert payload["estados"][0]["uf"] == "SP"
    assert conn.cursor_falso.queries[0][1] == ("Influenza", "Influenza", "SP", "SP")

    resp_html = client.get("/")
    assert resp_html.status_code == 200
    html = resp_html.get_data(as_text=True)
    assert "SUSpiro Vigilância" in html
    assert "Distribuição por Agente Etiológico" in html
    assert "Distribuição por Faixa Etária" in html
    assert "Série Semanal e Limiar Sazonal" in html
    assert "Acima do limiar" in html
    assert "SE 02 (500)" in html
    assert "São Paulo" in html
    assert "Rio de Janeiro" in html

    resp_health = client.get("/api/health")
    assert resp_health.status_code == 200
    assert resp_health.get_json() == {"status": "ok", "database": "connected"}


def test_endpoints_serie_distribuicao_e_dashboard() -> None:
    provider, _ = _criar_provider(**_dados_exemplo())
    client = create_app(get_conn=provider).test_client()

    resp_serie = client.get("/api/serie-semanal?uf=sp")
    assert resp_serie.status_code == 200
    serie = resp_serie.get_json()
    assert serie["filtros"] == {"uf": "SP", "agente": None}
    assert serie["resumo_serie"] == {
        "total_semanas": 2,
        "pico_semana": 2,
        "pico_casos": 500,
        "semanas_acima_limiar": 1,
        "limiar_comparavel": True,
    }
    assert serie["semanas"][0]["acima_limiar"] is False
    assert serie["semanas"][1]["acima_limiar"] is True

    resp_serie_ag = client.get("/api/serie-semanal?agente=Influenza")
    assert resp_serie_ag.status_code == 200
    assert resp_serie_ag.get_json()["resumo_serie"]["limiar_comparavel"] is False
    assert resp_serie_ag.get_json()["semanas"][1]["acima_limiar"] is False

    resp_dist = client.get("/api/distribuicao")
    assert resp_dist.status_code == 200
    dist = resp_dist.get_json()
    assert dist["total_casos"] == 1500
    assert dist["por_agente"][0]["agente"] == "Influenza"
    assert dist["por_agente"][0]["participacao_pct"] == round((700 / 1500) * 100, 2)
    faixas = [f["faixa_etaria"] for f in dist["por_faixa_etaria"]]
    assert faixas == [
        "0-4 anos",
        "5-14 anos",
        "15-29 anos",
        "30-44 anos",
        "45-59 anos",
        "60+ anos",
        "Ignorado",
    ]
    assert dist["por_faixa_etaria"][0]["total_casos"] == 900
    assert dist["por_faixa_etaria"][1]["total_casos"] == 0

    resp_dash = client.get("/api/dashboard")
    assert resp_dash.status_code == 200
    dash = resp_dash.get_json()
    assert [u["uf"] for u in dash["ufs_disponiveis"]] == ["RJ", "SP"]
    assert len(dash["estados"]) == 2
    assert len(dash["serie_semanal"]) == 2
    assert len(dash["por_agente"]) == 4
    assert len(dash["por_faixa_etaria"]) == 7


def test_erro_conexao_nao_vaza_credenciais() -> None:
    @contextmanager
    def _provider_falha():
        raise RuntimeError("postgresql://postgres:SENHA_SECRETA@host:5432/postgres")
        yield  # pragma: no cover

    client = create_app(get_conn=_provider_falha).test_client()

    for rota in ("/api/estados", "/api/serie-semanal", "/api/distribuicao", "/api/dashboard"):
        resp_api = client.get(rota)
        assert resp_api.status_code == 503
        assert "SENHA_SECRETA" not in resp_api.get_data(as_text=True)

    resp_health = client.get("/api/health")
    assert resp_health.status_code == 503
    assert resp_health.get_json()["database"] == "unavailable"

    resp_html = client.get("/")
    assert resp_html.status_code == 503
    html = resp_html.get_data(as_text=True)
    assert "SENHA_SECRETA" not in html
    assert "Não foi possível consultar o banco de dados PostgreSQL." in html
