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
-- Só carteiras de pelo menos R$ 1 bilhão: em carteiras pequenas poucos contratos distorcem a taxa
-- (a mesma regra da carteira mínima do Genie).
SELECT
  cliente,
  modalidade,
  carteira_ativa / 1e9        AS carteira_bilhoes,
  taxa_inadimplencia,
  crescimento_12m,
  variacao_inadimplencia_12m_pp
FROM workspace.ouro.indicadores_modalidade
WHERE data_base = (SELECT MAX(data_base) FROM workspace.ouro.indicadores_modalidade)
  AND carteira_ativa >= 1e9;

-- ufs: inadimplência por estado no mês mais recente
SELECT uf, cliente, carteira_ativa / 1e9 AS carteira_bilhoes, taxa_inadimplencia
FROM workspace.ouro.indicadores_uf
WHERE data_base = (SELECT MAX(data_base) FROM workspace.ouro.indicadores_uf);

-- segmentos: bancos, cooperativas, fintechs etc. ao longo do tempo
SELECT data_base, cliente, segmento, carteira_ativa / 1e9 AS carteira_bilhoes, taxa_inadimplencia
FROM workspace.ouro.indicadores_segmento;

-- ===================== Página 2: Reforma tributária (cenários, não previsões) =====================
-- O ano e a CSLL viram texto para o gráfico tratar como categoria (sem somar ou tirar média).
-- Os cenários do gráfico ficam fixos no SQL: repasse total e intensidade base.

-- reforma_juros: variação do juro efetivo por ano e cliente (linha)
SELECT CAST(ano AS STRING) AS ano, cliente, variacao_juro_pp
FROM workspace.risco.reforma_juros
WHERE cenario_repasse = 'repasse_total';

-- reforma_ecl: diferença no ECL por ano e cliente (barras)
SELECT CAST(ano AS STRING) AS ano, cliente, ecl_base_bi, ecl_reforma_bi, diferenca_bi
FROM workspace.risco.reforma_ecl
WHERE cenario_repasse = 'repasse_total';

-- credito_tributario: crédito tributário do ECL por alíquota de CSLL e visão (linha)
SELECT visao,
       CONCAT(CAST(ROUND(csll * 100, 1) AS STRING), '%') AS csll_pct,
       credito_tributario_bi
FROM workspace.risco.credito_tributario_csll;

-- reforma_setores: diferença no ECL PJ por setor, só setores não neutros (barras deitadas)
SELECT setor, direcao, carteira_bi, taxa_inadimplencia, ecl_base_bi, ecl_reforma_bi, diferenca_bi
FROM workspace.risco.reforma_ecl_setor
WHERE cenario = 'base' AND direcao <> 0;

-- ===================== Página 3: Comparação com bancos (IF.data) =====================
-- Uma linha por banco (tipo = 'banco') e duas de referência (tipo = 'referência'): não somar as duas.
-- Coberturas em %, valores em R$ bilhões e diferença em pontos percentuais.

-- comparacao_bancos: cobertura declarada × esperada pelo mix (barras), diferença (barras) e tabela
SELECT nome AS banco, tipo, trimestre_ifdata,
       round(carteira_bruta_balanco / 1e9, 1) AS carteira_bi,
       round(perda_esperada / 1e9, 1) AS provisao_bi,
       round(cobertura_declarada * 100, 1) AS cobertura_declarada_pct,
       round(cobertura_esperada_mix * 100, 1) AS cobertura_esperada_pct,
       round(diferenca_pp, 1) AS diferenca_pp,
       round(taxa_inadimplencia * 100, 1) AS inadimplencia_pct
FROM workspace.risco.comparacao_bancos;
