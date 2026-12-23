-- Banco "financeiro" (criado pelo POSTGRES_DB). Executado só na primeira criação do volume.

-- BRONZE: o dado cru, exatamente como a Binance entregou (1 vela por ativo e dia).
-- Chave (ativo, data) + UPSERT = reprocessar nunca duplica.
CREATE TABLE IF NOT EXISTS bronze_candles (
    ativo        TEXT        NOT NULL,
    data         DATE        NOT NULL,           -- dia (UTC) de abertura da vela
    payload      JSONB       NOT NULL,           -- array original do kline
    fonte        TEXT        NOT NULL,           -- host que respondeu (api.binance.com ou fallback)
    run_id       TEXT,
    ingerido_em  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (ativo, data)
);

-- SILVER: tipado, validado e sem lacunas. O CHECK é a segunda barreira de qualidade.
CREATE TABLE IF NOT EXISTS silver_candles (
    ativo        TEXT           NOT NULL,
    data         DATE           NOT NULL,
    abertura     NUMERIC(24,8)  NOT NULL CHECK (abertura > 0),
    maxima       NUMERIC(24,8)  NOT NULL,
    minima       NUMERIC(24,8)  NOT NULL CHECK (minima > 0),
    fechamento   NUMERIC(24,8)  NOT NULL CHECK (fechamento > 0),
    volume       NUMERIC(30,8)  NOT NULL CHECK (volume >= 0),
    validado_em  TIMESTAMPTZ    NOT NULL DEFAULT now(),
    PRIMARY KEY (ativo, data),
    CHECK (maxima >= minima)
);

-- GOLD: indicadores técnicos prontos para consumo.
CREATE TABLE IF NOT EXISTS gold_indicadores (
    ativo        TEXT           NOT NULL,
    data         DATE           NOT NULL,
    fechamento   NUMERIC(24,8)  NOT NULL,
    sma_20       NUMERIC(24,8),
    sma_50       NUMERIC(24,8),
    ema_12       NUMERIC(24,8),
    ema_26       NUMERIC(24,8),
    rsi_14       NUMERIC(8,4),
    bb_media     NUMERIC(24,8),
    bb_sup       NUMERIC(24,8),
    bb_inf       NUMERIC(24,8),
    calculado_em TIMESTAMPTZ    NOT NULL DEFAULT now(),
    PRIMARY KEY (ativo, data)
);

-- ALERTAS (padrão "outbox"): o alerta é gravado UMA vez (UNIQUE) e só depois enviado.
-- enviado_em IS NULL = pendente. Retry do envio nunca duplica a mensagem.
CREATE TABLE IF NOT EXISTS alertas (
    id          BIGSERIAL PRIMARY KEY,
    ativo       TEXT          NOT NULL,
    data        DATE          NOT NULL,
    regra       TEXT          NOT NULL,
    mensagem    TEXT          NOT NULL,
    valor       NUMERIC(24,8),
    criado_em   TIMESTAMPTZ   NOT NULL DEFAULT now(),
    enviado_em  TIMESTAMPTZ,
    canal       TEXT,
    UNIQUE (ativo, data, regra)
);
CREATE INDEX IF NOT EXISTS idx_alertas_pendentes ON alertas (id) WHERE enviado_em IS NULL;

-- Visões para consulta/painel
CREATE OR REPLACE VIEW v_ultimos_indicadores AS
SELECT DISTINCT ON (ativo) ativo, data, fechamento, sma_20, sma_50, rsi_14, bb_sup, bb_inf
FROM gold_indicadores
ORDER BY ativo, data DESC;

CREATE OR REPLACE VIEW v_alertas_recentes AS
SELECT data, ativo, regra, mensagem, criado_em, enviado_em, canal
FROM alertas
ORDER BY data DESC, ativo, regra;
