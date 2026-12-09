-- Datasets do dashboard AI/BI "Portfólio de Crédito – SCR (Banco Central)"
-- Filtro global: Tipo de cliente (PF/PJ), ligado à coluna `cliente` de todos os datasets.

-- visao_geral: evolução mensal da carteira e da inadimplência
SELECT
  data_base,
  cliente,
  SUM(carteira_ativa) / 1e9                                       AS carteira_bilhoes,
  try_divide(SUM(carteira_inadimplente), SUM(carteira_ativa))     AS taxa_inadimplencia
FROM workspace.ouro.portfolio_mensal
GROUP BY ALL;

-- modalidades: indicadores por modalidade no mês mais recente
SELECT
  cliente,
  modalidade,
  carteira_ativa / 1e9        AS carteira_bilhoes,
  taxa_inadimplencia,
  crescimento_12m,
  variacao_inadimplencia_12m_pp
FROM workspace.ouro.indicadores_modalidade
WHERE data_base = (SELECT MAX(data_base) FROM workspace.ouro.indicadores_modalidade);

-- ufs: inadimplência por estado no mês mais recente
SELECT uf, cliente, carteira_ativa / 1e9 AS carteira_bilhoes, taxa_inadimplencia
FROM workspace.ouro.indicadores_uf
WHERE data_base = (SELECT MAX(data_base) FROM workspace.ouro.indicadores_uf);

-- segmentos: bancos, cooperativas, fintechs etc. ao longo do tempo
SELECT data_base, cliente, segmento, carteira_ativa / 1e9 AS carteira_bilhoes, taxa_inadimplencia
FROM workspace.ouro.indicadores_segmento;
