# Databricks notebook source
# MAGIC %md
# MAGIC # 08 · Reforma, camada 2: crédito tributário das provisões e a CSLL
# MAGIC
# MAGIC **A ideia:** a provisão para perdas (ECL) entra no balanço antes de a perda ser dedutível no imposto.
# MAGIC Essa diferença gera um **crédito tributário** (imposto que o banco vai pagar a menos no futuro):
# MAGIC
# MAGIC `crédito tributário ≈ ECL × parcela temporária × (IRPJ + CSLL)`
# MAGIC
# MAGIC Quando a alíquota da CSLL **sobe**, esse crédito passa a valer mais: o banco reconhece um **ganho de
# MAGIC reavaliação** no resultado. Por isso analistas dizem que uma CSLL maior tende a ser mais neutra para
# MAGIC bancos com muito crédito tributário: paga mais imposto no futuro, mas o crédito que já tem vale mais.
# MAGIC
# MAGIC **O que este notebook mede**
# MAGIC 1. O crédito tributário associado ao ECL em cada visão: oficial, cenários macro e reforma (2033).
# MAGIC 2. A sensibilidade a alíquotas de CSLL de 15% a 30%.
# MAGIC 3. O ganho de reavaliação se a CSLL dos bancos passar de 20% para a proposta.
# MAGIC
# MAGIC **Limite:** é uma aproximação do sistema como um todo (o SCR mistura bancos, cooperativas e financeiras,
# MAGIC com alíquotas diferentes) e usa todo o ECL como diferença temporária (limite superior).
# MAGIC
# MAGIC Saídas: `workspace.risco.credito_tributario_csll`, `workspace.risco.credito_tributario_reavaliacao`

# COMMAND ----------

from pyspark.sql import functions as F

PREMISSAS = "workspace.risco.premissas_reforma"
ECL_OFICIAL = "workspace.risco.ecl_segmento"
ECL_CENARIOS = "workspace.risco.ecl_cenarios"
ECL_REFORMA = "workspace.risco.reforma_ecl"
SAIDA_GRADE = "workspace.risco.credito_tributario_csll"
SAIDA_REAVALIACAO = "workspace.risco.credito_tributario_reavaliacao"

GRADE_CSLL = [0.15, 0.175, 0.20, 0.225, 0.25, 0.275, 0.30]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Premissas

# COMMAND ----------

p = {r["parametro"]: r["valor"] for r in spark.table(PREMISSAS).where("ano IS NULL").collect()}
IRPJ = p["irpj_total"]
CSLL_ATUAL = p["csll_bancos_atual"]
CSLL_PROPOSTA = p["csll_bancos_proposta"]
PARCELA = p["parcela_ecl_temporaria"]
print(f"IRPJ {IRPJ:.0%} | CSLL atual {CSLL_ATUAL:.0%} | proposta {CSLL_PROPOSTA:.0%} | parcela {PARCELA:.0%}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. O ECL em cada visão (R$ bilhões, PF + PJ)

# COMMAND ----------

oficial = (spark.table(ECL_OFICIAL)
           .agg((F.sum("ecl_total") / 1e9).alias("ecl_bi"))
           .withColumn("visao", F.lit("oficial (ponderado)")))

cenarios = (spark.table(ECL_CENARIOS)
            .where("cenario <> 'ponderado'")   # o ponderado já é a visão oficial
            .groupBy("cenario").agg(F.sum("ecl_bi").alias("ecl_bi"))
            .withColumn("visao", F.concat(F.lit("cenário "), F.col("cenario"))))

reforma = (spark.table(ECL_REFORMA)
           .where("ano = 2033 AND cenario_repasse = 'repasse_total'")
           .agg(F.sum("ecl_reforma_bi").alias("ecl_bi"))
           .withColumn("visao", F.lit("reforma 2033, repasse total")))

visoes = (oficial.select("visao", "ecl_bi")
          .unionByName(cenarios.select("visao", "ecl_bi"))
          .unionByName(reforma.select("visao", "ecl_bi")))
display(visoes.orderBy("ecl_bi"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Sensibilidade à CSLL

# COMMAND ----------

grade = spark.createDataFrame([(c,) for c in GRADE_CSLL], "csll double")

(visoes.crossJoin(grade)
    .withColumn("aliquota_total", F.lit(IRPJ) + F.col("csll"))
    .withColumn("credito_tributario_bi", F.col("ecl_bi") * F.lit(PARCELA) * F.col("aliquota_total"))
    .withColumn("marcador", F.when(F.abs(F.col("csll") - CSLL_ATUAL) < 1e-9, "atual")
                             .when(F.abs(F.col("csll") - CSLL_PROPOSTA) < 1e-9, "proposta"))
    .write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(SAIDA_GRADE))

display(spark.table(SAIDA_GRADE).where("visao = 'oficial (ponderado)'").orderBy("csll"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Ganho de reavaliação: CSLL atual → proposta
# MAGIC Se a alíquota sobe de 20% para 25%, cada R$ 1 de diferença temporária passa a valer
# MAGIC 5 centavos a mais de crédito. Esse acréscimo entra no resultado do banco no momento da mudança.

# COMMAND ----------

(visoes
    .withColumn("credito_atual_bi", F.col("ecl_bi") * PARCELA * (IRPJ + CSLL_ATUAL))
    .withColumn("credito_proposta_bi", F.col("ecl_bi") * PARCELA * (IRPJ + CSLL_PROPOSTA))
    .withColumn("ganho_reavaliacao_bi", F.col("credito_proposta_bi") - F.col("credito_atual_bi"))
    .write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(SAIDA_REAVALIACAO))

spark.sql(f"""COMMENT ON TABLE {SAIDA_REAVALIACAO} IS
  'Aproximação do crédito tributário associado ao ECL (todo o ECL como diferença temporária, limite superior)
   com a CSLL atual dos bancos e com a proposta, e o ganho de reavaliação entre as duas, por visão do ECL.'""")

display(spark.table(SAIDA_REAVALIACAO).orderBy("ecl_bi"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Conferências

# COMMAND ----------

r = spark.table(SAIDA_REAVALIACAO).where("visao = 'oficial (ponderado)'").first()
esperado = r["ecl_bi"] * PARCELA * (CSLL_PROPOSTA - CSLL_ATUAL)
assert abs(r["ganho_reavaliacao_bi"] - esperado) < 1e-6, "Ganho de reavaliação não bate com ECL × variação da CSLL"
assert spark.table(SAIDA_REAVALIACAO).count() == 5, "Deveriam existir 5 visões do ECL"
print(f"Conferências OK · ganho no oficial: R$ {r['ganho_reavaliacao_bi']:.1f} bi")
