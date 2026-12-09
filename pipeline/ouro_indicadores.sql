-- =============================================================================
-- Ouro: indicadores de portfólio de crédito, prontos para dashboard e Genie
-- Taxas em decimal (0,035 = 3,5%). Inadimplência = carteira com atraso acima de
-- 90 dias / carteira ativa. Ativo problemático = carteira classificada como
-- ativo problemático / carteira ativa.
-- =============================================================================

-- 1. Carteira por mês e pelos principais recortes
CREATE OR REFRESH MATERIALIZED VIEW workspace.ouro.portfolio_mensal
COMMENT 'Carteira de crédito do sistema financeiro por mês, tipo de cliente (PF/PJ), segmento da instituição, modalidade, porte e UF. Valores em R$.'
AS SELECT
  data_base,
  cliente,
  segmento,
  modalidade,
  porte,
  uf,
  SUM(carteira_ativa)            AS carteira_ativa,
  SUM(carteira_inadimplencia)    AS carteira_inadimplente,
  SUM(ativo_problematico)        AS ativo_problematico,
  SUM(vencido_de_15_ate_90_dias) AS vencido_15_a_90_dias,
  SUM(numero_de_operacoes)       AS numero_de_operacoes
FROM workspace.prata.scr_operacoes
GROUP BY ALL;

-- 2. Indicadores por modalidade, com comparação de 12 meses
CREATE OR REFRESH MATERIALIZED VIEW workspace.ouro.indicadores_modalidade
COMMENT 'Indicadores mensais por tipo de cliente e modalidade de crédito: carteira, taxa de inadimplência, taxa de ativo problemático, crescimento em 12 meses e variação da inadimplência em 12 meses (pontos percentuais).'
AS
WITH base AS (
  SELECT
    data_base,
    cliente,
    modalidade,
    SUM(carteira_ativa)                                                AS carteira_ativa,
    SUM(carteira_inadimplencia)                                        AS carteira_inadimplente,
    SUM(ativo_problematico)                                            AS ativo_problematico,
    try_divide(SUM(carteira_inadimplencia), SUM(carteira_ativa))       AS taxa_inadimplencia,
    try_divide(SUM(ativo_problematico), SUM(carteira_ativa))           AS taxa_ativo_problematico
  FROM workspace.prata.scr_operacoes
  GROUP BY ALL
)
SELECT
  b.*,
  try_divide(b.carteira_ativa, a.carteira_ativa) - 1                 AS crescimento_12m,
  (b.taxa_inadimplencia - a.taxa_inadimplencia) * 100                AS variacao_inadimplencia_12m_pp
FROM base b
LEFT JOIN base a                                   -- o mesmo recorte 12 meses antes
  ON  a.cliente    = b.cliente
  AND a.modalidade = b.modalidade
  AND a.data_base  = last_day(add_months(b.data_base, -12));

-- 3. Indicadores por segmento da instituição (banco, fintech, cooperativa...)
CREATE OR REFRESH MATERIALIZED VIEW workspace.ouro.indicadores_segmento
COMMENT 'Indicadores mensais por tipo de cliente e segmento da instituição financeira (Banco, Cooperativa, Fintech, Financeira...).'
AS SELECT
  data_base,
  cliente,
  segmento,
  SUM(carteira_ativa)                                          AS carteira_ativa,
  try_divide(SUM(carteira_inadimplencia), SUM(carteira_ativa)) AS taxa_inadimplencia,
  try_divide(SUM(ativo_problematico), SUM(carteira_ativa))     AS taxa_ativo_problematico
FROM workspace.prata.scr_operacoes
GROUP BY ALL;

-- 4. Indicadores por unidade da federação
CREATE OR REFRESH MATERIALIZED VIEW workspace.ouro.indicadores_uf
COMMENT 'Indicadores mensais por unidade da federação e tipo de cliente.'
AS SELECT
  data_base,
  uf,
  cliente,
  SUM(carteira_ativa)                                          AS carteira_ativa,
  try_divide(SUM(carteira_inadimplencia), SUM(carteira_ativa)) AS taxa_inadimplencia,
  try_divide(SUM(ativo_problematico), SUM(carteira_ativa))     AS taxa_ativo_problematico
FROM workspace.prata.scr_operacoes
GROUP BY ALL;
