"""Testes unitários para o servidor Flask e consulta ao panorama por UF."""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any

from app import create_app


class _CursorFalso:
    def __init__(self, estado_rows: list[tuple[Any, ...]], agentes: list[str]) -> None:
        self._estado_rows = estado_rows
        self._agentes = agentes
        self.queries: list[tuple[str, Any]] = []
        self._resultado: list[tuple[Any, ...]] = []

    def __enter__(self) -> _CursorFalso:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        self.queries.append((sql, params))
        if sql.strip() == "SELECT 1":
            self._resultado = [(1,)]
        elif "FROM agentes_etiologicos" in sql and "FROM estados" not in sql:
            self._resultado = [(ag,) for ag in self._agentes]
        elif "FROM estados e" in sql:
            uf_filtro = params[2] if params else None
            if uf_filtro:
                self._resultado = [r for r in self._estado_rows if r[0] == uf_filtro]
            else:
                self._resultado = list(self._estado_rows)
        else:
            self._resultado = []

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._resultado

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._resultado[0] if self._resultado else None


class _ConexaoFalsa:
    def __init__(self, estado_rows: list[tuple[Any, ...]], agentes: list[str]) -> None:
        self.cursor_falso = _CursorFalso(estado_rows, agentes)

    def cursor(self) -> _CursorFalso:
        return self.cursor_falso


def _criar_provider(estado_rows: list[tuple[Any, ...]], agentes: list[str]):
    conn = _ConexaoFalsa(estado_rows, agentes)

    @contextmanager
    def _provider():
        yield conn

    return _provider, conn


def test_api_estados_e_pagina_principal() -> None:
    linhas = [
        ("SP", "São Paulo", 45_973_194, 2024, 1000, 50),
        ("RJ", "Rio de Janeiro", 17_219_679, 2024, 500, 25),
    ]
    agentes = ["Influenza", "VSR", "COVID-19", "Outros"]
    provider, conn = _criar_provider(linhas, agentes)
    client = create_app(get_conn=provider).test_client()

    resp_api = client.get("/api/estados?uf=sp&agente=Influenza")
    assert resp_api.status_code == 200
    payload = resp_api.get_json()
    assert payload["filtros"] == {"uf": "SP", "agente": "Influenza"}
    assert payload["agentes"] == agentes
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
    assert "São Paulo" in html
    assert "Rio de Janeiro" in html

    resp_health = client.get("/api/health")
    assert resp_health.status_code == 200
    assert resp_health.get_json() == {"status": "ok", "database": "connected"}


def test_erro_conexao_nao_vaza_credenciais() -> None:
    @contextmanager
    def _provider_falha():
        raise RuntimeError("postgresql://postgres:SENHA_SECRETA@host:5432/postgres")
        yield  # pragma: no cover

    client = create_app(get_conn=_provider_falha).test_client()

    resp_api = client.get("/api/estados")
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
