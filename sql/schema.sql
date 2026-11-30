-- Estrutura relacional do banco SUSpiro Vigilância (PostgreSQL)

CREATE TABLE IF NOT EXISTS estados (
    uf VARCHAR(2) PRIMARY KEY,
    nome VARCHAR(100) NOT NULL,
    populacao BIGINT NOT NULL CHECK (populacao > 0),
    ano_referencia INTEGER NOT NULL,
    fonte_coleta VARCHAR(150) NOT NULL,
    populacao_series JSONB
);

ALTER TABLE estados
    ADD COLUMN IF NOT EXISTS populacao_series JSONB;

CREATE TABLE IF NOT EXISTS agentes_etiologicos (
    id SERIAL PRIMARY KEY,
    codigo_sus VARCHAR(20) NOT NULL UNIQUE,
    nome_agente VARCHAR(100) NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS registros_srag (
    id BIGSERIAL PRIMARY KEY,
    uf VARCHAR(2) NOT NULL REFERENCES estados(uf) ON UPDATE CASCADE ON DELETE RESTRICT,
    agente_id INTEGER NOT NULL REFERENCES agentes_etiologicos(id) ON UPDATE CASCADE ON DELETE RESTRICT,
    ano INTEGER NOT NULL,
    semana_epidemiologica INTEGER NOT NULL CHECK (semana_epidemiologica BETWEEN 1 AND 53),
    faixa_etaria VARCHAR(30) NOT NULL,
    total_casos INTEGER NOT NULL DEFAULT 0 CHECK (total_casos >= 0),
    total_obitos INTEGER NOT NULL DEFAULT 0 CHECK (total_obitos >= 0),
    is_teste BOOLEAN NOT NULL DEFAULT FALSE,
    data_coleta TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_registros_srag_chave UNIQUE (
        uf,
        agente_id,
        ano,
        semana_epidemiologica,
        faixa_etaria,
        is_teste
    )
);

CREATE TABLE IF NOT EXISTS historico_sazonal (
    id BIGSERIAL PRIMARY KEY,
    uf VARCHAR(2) NOT NULL REFERENCES estados(uf) ON UPDATE CASCADE ON DELETE RESTRICT,
    semana_epidemiologica INTEGER NOT NULL CHECK (semana_epidemiologica BETWEEN 1 AND 53),
    media_3_anos NUMERIC(12, 2) NOT NULL DEFAULT 0 CHECK (media_3_anos >= 0),
    limiar_alerta NUMERIC(12, 2) NOT NULL DEFAULT 0 CHECK (limiar_alerta >= 0),
    CONSTRAINT uq_historico_sazonal_uf_semana UNIQUE (uf, semana_epidemiologica)
);

CREATE INDEX IF NOT EXISTS idx_registros_srag_uf_ano_sem
    ON registros_srag (uf, ano, semana_epidemiologica);

CREATE INDEX IF NOT EXISTS idx_registros_srag_agente
    ON registros_srag (agente_id);

CREATE INDEX IF NOT EXISTS idx_historico_sazonal_uf_sem
    ON historico_sazonal (uf, semana_epidemiologica);
