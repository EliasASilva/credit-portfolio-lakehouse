# Databricks notebook source
# MAGIC %md
# MAGIC # 09 · Reforma, camada 3: estresse por setor no crédito PJ
# MAGIC
# MAGIC **A ideia:** a reforma não muda a carga de todos os setores do mesmo jeito. Setores com cadeias longas e
# MAGIC muito investimento (indústria) passam a aproveitar créditos que hoje perdem; serviços para o consumidor
# MAGIC final, que hoje pagam ISS de 2% a 5%, tendem a ter aumento de carga. Os estudos **divergem** em vários
# MAGIC setores, então cada classificação vira premissa com justificativa e fonte.
# MAGIC
# MAGIC **Passo a passo**
# MAGIC 1. Tabela de premissas por setor: `direcao` = −1 (ganha), 0 (neutro/incerto), +1 (perde), com meio-termos.
# MAGIC 2. Carteira PJ do último mês por setor (CNAE), a partir da prata.
# MAGIC 3. ECL por setor, usando a cobertura do ECL oficial de cada modalidade × porte e o ativo problemático
# MAGIC    **do próprio setor** (estágio 3).
# MAGIC 4. Choque na PD dos estágios 1 e 2: `fator = 1 + direcao × intensidade`, em três intensidades.
# MAGIC
# MAGIC Saídas: `workspace.risco.premissas_setor_reforma`, `workspace.risco.reforma_ecl_setor`

# COMMAND ----------

from pyspark.sql import functions as F

PRATA = "workspace.prata.scr_operacoes"
ECL = "workspace.risco.ecl_segmento"
SAIDA_PREMISSAS = "workspace.risco.premissas_setor_reforma"
SAIDA = "workspace.risco.reforma_ecl_setor"

# Intensidade do choque na PD por cenário: quanto a PD muda (relativo) para direcao = ±1
INTENSIDADES = {"brando": 0.05, "base": 0.10, "severo": 0.20}

FONTE_GANHA = "Estudos CCiF/Appy e LCA: cadeias longas e investimento passam a gerar crédito"
FONTE_SERV = "Estudos de impacto setorial: serviços com pouco crédito na cadeia tendem a ter aumento de carga"
FONTE_DIVERGE = "Estudos divergem (ex.: Cintra × CCiF); LC 214 tem reduções/regimes próprios"

# Busca por trecho do nome do CNAE (minúsculas). A ordem importa: vale o primeiro que casar,
# então os casos específicos vêm antes do genérico "serviços".
PREMISSAS_SETOR = [
    # trecho,              setor,                         direcao, justificativa,                                  fonte
    ("não informad",       "Não informado",                0.0, "Sem setor na fonte",                                 "SCR.data"),
    ("nao informad",       "Não informado",                0.0, "Sem setor na fonte",                                 "SCR.data"),
    ("transforma",         "Indústria de transformação",  -1.0, "Maior ganho: créditos amplos e fim do resíduo",      FONTE_GANHA),
    ("eletricidade",       "Eletricidade e gás",          -1.0, "Insumos e investimento passam a gerar crédito",      FONTE_GANHA),
    ("informação e comun", "Informação e comunicação",    -0.5, "Telecom ganha quase como a indústria",               FONTE_GANHA),
    ("informacao e comun", "Informação e comunicação",    -0.5, "Telecom ganha quase como a indústria",               FONTE_GANHA),
    ("comércio",           "Comércio",                    -0.5, "Ganho moderado: cadeia longa, mas margem menor",     FONTE_GANHA),
    ("comercio",           "Comércio",                    -0.5, "Ganho moderado: cadeia longa, mas margem menor",     FONTE_GANHA),
    ("extrativ",           "Indústrias extrativas",        0.0, "Estudos divergem; IS sobre extração",                FONTE_DIVERGE),
    ("constru",            "Construção",                   0.0, "Regime específico de imóveis com redutores",         FONTE_DIVERGE),
    ("imobili",            "Atividades imobiliárias",      0.0, "Regime específico de imóveis com redutores",         FONTE_DIVERGE),
    ("agr",                "Agropecuária",                 0.0, "Redução de 60% em insumos; estudos divergem",         FONTE_DIVERGE),
    ("transporte",         "Transporte",                   0.0, "Cargas geram crédito; coletivo tem redução",          FONTE_DIVERGE),
    ("alojamento",         "Alojamento e alimentação",     0.0, "Regime específico de hotelaria, bares e restaurantes", FONTE_DIVERGE),
    ("saúde",              "Saúde",                        0.0, "Redução de 60% na alíquota",                         FONTE_DIVERGE),
    ("saude",              "Saúde",                        0.0, "Redução de 60% na alíquota",                         FONTE_DIVERGE),
    ("educa",              "Educação",                     0.0, "Redução de 60% na alíquota",                         FONTE_DIVERGE),
    ("artes",              "Artes, cultura e esporte",     0.0, "Redução de 60% para atividades culturais e artísticas", FONTE_DIVERGE),
    ("água",               "Água e saneamento",            0.0, "Serviço essencial; efeito incerto",                  FONTE_DIVERGE),
    ("agua",               "Água e saneamento",            0.0, "Serviço essencial; efeito incerto",                  FONTE_DIVERGE),
    ("financ",             "Atividades financeiras",       0.0, "Regime específico (camadas 1 e 2)",                  FONTE_DIVERGE),
    ("administração pública", "Administração pública",     0.0, "Fora do efeito de preço privado",                    FONTE_DIVERGE),
    ("administracao publica", "Administração pública",     0.0, "Fora do efeito de preço privado",                    FONTE_DIVERGE),
    ("organismos",         "Organismos internacionais",    0.0, "Fora do efeito de preço privado",                    FONTE_DIVERGE),
    ("profission",         "Serviços profissionais",       0.5, "Perde, mas profissões regulamentadas têm redução de 30%", FONTE_SERV),
    ("servi",              "Serviços",                     1.0, "Hoje ISS 2-5%, passa à alíquota cheia, pouco crédito", FONTE_SERV),
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Premissas por setor (tabela)

# COMMAND ----------

premissas = spark.createDataFrame(
    [(i, *linha) for i, linha in enumerate(PREMISSAS_SETOR)],
    "prioridade int, trecho string, setor string, direcao double, justificativa string, fonte string",
)
premissas.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(SAIDA_PREMISSAS)

# Classificação: cadeia de "quando o nome contém X", montada de trás para frente (o primeiro vence)
setor = F.lit("Demais (neutro)")
direcao = F.lit(0.0)
nome = F.lower(F.col("cnae_ocupacao"))
for trecho, nome_setor, dir_, _, _ in reversed(PREMISSAS_SETOR):
    setor = F.when(nome.contains(trecho), F.lit(nome_setor)).otherwise(setor)
    direcao = F.when(nome.contains(trecho), F.lit(dir_)).otherwise(direcao)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Carteira PJ do último mês por setor
# MAGIC Primeiro, a lista de nomes de CNAE da fonte e como cada um foi classificado. Confira aqui se algum
# MAGIC nome caiu no setor errado ou em "Demais".

# COMMAND ----------

ultimo_mes = spark.table(ECL).agg(F.max("data_base")).first()[0]

pj = (spark.table(PRATA)
      .where((F.col("data_base") == F.lit(ultimo_mes)) & (F.col("cliente") == "PJ"))
      .withColumn("setor", setor)
      .withColumn("direcao", direcao))

display(pj.groupBy("cnae_ocupacao", "setor", "direcao")
          .agg(F.round(F.sum("carteira_ativa") / 1e9, 1).alias("carteira_bi"))
          .orderBy(F.desc("carteira_bi")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. ECL por setor e choque da reforma
# MAGIC - Estágio 3: ativo problemático **do setor** × LGD da modalidade (PD = 100%).
# MAGIC - Estágios 1 e 2: o resto da carteira × taxa de perda do segmento no ECL oficial
# MAGIC   (`(ECL estágio 1 + 2) ÷ (exposição estágio 1 + 2)`), multiplicada pelo fator do cenário.

# COMMAND ----------

taxas_segmento = (spark.table(ECL).where("cliente = 'PJ'")
    .select("modalidade", "porte", "lgd",
            F.try_divide(F.col("ecl_estagio_1") + F.col("ecl_estagio_2"),
                         F.col("ead_estagio_1") + F.col("ead_estagio_2")).alias("taxa_perda_12")))

base = (pj.groupBy("setor", "direcao", "modalidade", "porte")
          .agg(F.sum("carteira_ativa").cast("double").alias("carteira"),
               F.sum("ativo_problematico").cast("double").alias("ativo_problematico"),
               F.sum("carteira_inadimplencia").cast("double").alias("inadimplente"))
          .join(taxas_segmento, ["modalidade", "porte"], "left")
          .withColumn("ead_3", F.greatest(F.least("ativo_problematico", "carteira"), F.lit(0.0)))
          .withColumn("ecl_3", F.col("ead_3") * F.coalesce("lgd", F.lit(0.6)))
          .withColumn("ecl_12", (F.col("carteira") - F.col("ead_3"))
                                * F.coalesce("taxa_perda_12", F.lit(0.0))))

cenarios = spark.createDataFrame(list(INTENSIDADES.items()), "cenario string, intensidade double")

(base.crossJoin(cenarios)
    .withColumn("fator", F.greatest(1 + F.col("direcao") * F.col("intensidade"), F.lit(0.5)))
    .groupBy("cenario", "intensidade", "setor", "direcao")
    .agg((F.sum("carteira") / 1e9).alias("carteira_bi"),
         F.try_divide(F.sum("inadimplente"), F.sum("carteira")).alias("taxa_inadimplencia"),
         ((F.sum("ecl_12") + F.sum("ecl_3")) / 1e9).alias("ecl_base_bi"),
         ((F.sum(F.col("ecl_12") * F.col("fator")) + F.sum("ecl_3")) / 1e9).alias("ecl_reforma_bi"))
    .withColumn("diferenca_bi", F.col("ecl_reforma_bi") - F.col("ecl_base_bi"))
    .write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(SAIDA))

spark.sql(f"""COMMENT ON TABLE {SAIDA} IS
  'Cenário (não previsão): ECL do crédito PJ por setor (CNAE) no último mês, com choque na PD dos
   estágios 1 e 2 conforme a direção do impacto da reforma no setor. Premissas em premissas_setor_reforma.'""")

display(spark.table(SAIDA).where("cenario = 'base'").orderBy(F.desc("carteira_bi")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Resumo por cenário

# COMMAND ----------

display(spark.sql(f"""
    SELECT cenario,
           round(sum(ecl_base_bi), 1)                                  AS ecl_base_bi,
           round(sum(ecl_reforma_bi), 1)                               AS ecl_reforma_bi,
           round(sum(CASE WHEN direcao > 0 THEN diferenca_bi END), 2)  AS aumento_setores_que_perdem,
           round(sum(CASE WHEN direcao < 0 THEN diferenca_bi END), 2)  AS reducao_setores_que_ganham,
           round(sum(diferenca_bi), 2)                                 AS efeito_liquido_bi
    FROM {SAIDA}
    GROUP BY cenario
    ORDER BY ecl_reforma_bi
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Conferências
# MAGIC - A carteira por setor tem de somar a carteira PJ da prata no mesmo mês.
# MAGIC - Setores neutros não podem mudar de ECL.

# COMMAND ----------

carteira_prata = float(pj.agg(F.sum("carteira_ativa")).first()[0]) / 1e9
carteira_setores = spark.table(SAIDA).where("cenario = 'base'").agg(F.sum("carteira_bi")).first()[0]
neutros = spark.table(SAIDA).where("direcao = 0").agg(F.max(F.abs("diferenca_bi"))).first()[0] or 0.0

assert abs(carteira_prata - carteira_setores) < 0.01, \
    f"Carteira não fecha: prata {carteira_prata:.2f} × setores {carteira_setores:.2f}"
assert neutros < 1e-9, f"Setor neutro mudou de ECL: {neutros}"
print(f"Conferências OK · carteira PJ de R$ {carteira_setores:,.1f} bi distribuída por setor")
