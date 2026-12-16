# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Base do modelo de PD (fase 2: ECL)
# MAGIC
# MAGIC Este notebook monta a **base de treino** do modelo que vai estimar a **PD** (probabilidade de default)
# MAGIC de cada segmento da carteira de crédito.
# MAGIC
# MAGIC **Segmento** = tipo de cliente (PF/PJ) × modalidade × porte.
# MAGIC Cada linha da base é **um segmento em um mês**, com:
# MAGIC - **variáveis** (o que sabemos no mês *t*): inadimplência atual, atraso curto, crescimento, prazo médio...
# MAGIC - **alvo** (o que queremos prever): a taxa de inadimplência do mesmo segmento **12 meses depois** (*t + 12*).
# MAGIC
# MAGIC Como o SCR.data é agregado (não tem contrato por contrato), a inadimplência futura do segmento
# MAGIC funciona como **proxy da PD de 12 meses**. Essa é uma abordagem *top-down*, documentada como premissa.
# MAGIC
# MAGIC Entrada: `workspace.prata.scr_operacoes` · Saída: `workspace.risco.ecl_base`

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuração

# COMMAND ----------

from pyspark.sql import functions as F

PRATA = "workspace.prata.scr_operacoes"
DESTINO = "workspace.risco.ecl_base"

CHAVES = ["cliente", "modalidade", "porte"]   # define o segmento
HORIZONTE = 12                                 # meses à frente que o modelo prevê

# Faixas de vencimento do SCR e o "ponto médio" de cada uma, em meses.
# Servem para calcular o prazo médio restante da carteira (usado na PD "vida toda" do estágio 2).
FAIXAS_PRAZO = {
    "a_vencer_ate_90_dias": 1.5,
    "a_vencer_de_91_ate_360_dias": 7.5,
    "a_vencer_de_361_ate_1080_dias": 24.0,
    "a_vencer_de_1081_ate_1800_dias": 48.0,
    "a_vencer_de_1801_ate_5400_dias": 120.0,
    "a_vencer_acima_de_5400_dias": 200.0,
}

spark.sql("""
    CREATE SCHEMA IF NOT EXISTS workspace.risco
    COMMENT 'Modelagem de risco de crédito: base do modelo de PD, previsões e cálculo de ECL (CMN 4.966)'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Agregar a prata por segmento e mês
# MAGIC A prata tem ~uma linha por recorte (UF, segmento da instituição, CNAE...). Aqui somamos tudo
# MAGIC até o nível do segmento do modelo.

# COMMAND ----------

somas = [
    F.sum("carteira_ativa").alias("carteira_ativa"),
    F.sum("carteira_inadimplencia").alias("carteira_inadimplente"),
    F.sum("ativo_problematico").alias("ativo_problematico"),
    F.sum("vencido_de_15_ate_90_dias").alias("vencido_15_90"),
    F.sum("vencido_acima_de_90_dias").alias("vencido_90"),
    F.sum("carteira_a_vencer").alias("carteira_a_vencer"),
] + [F.sum(c).alias(c) for c in FAIXAS_PRAZO]

seg = spark.table(PRATA).groupBy("data_base", *CHAVES).agg(*somas)

# Prazo médio restante (meses), ponderado pelo saldo de cada faixa de vencimento
numerador = sum(F.coalesce(F.col(c), F.lit(0)) * F.lit(meses) for c, meses in FAIXAS_PRAZO.items())
denominador = sum(F.coalesce(F.col(c), F.lit(0)) for c in FAIXAS_PRAZO)

seg = (
    seg.withColumn("prazo_medio_meses", F.try_divide(numerador, denominador))
       .withColumn("taxa_inadimplencia", F.try_divide("carteira_inadimplente", "carteira_ativa"))
       .withColumn("taxa_atraso_curto", F.try_divide("vencido_15_90", "carteira_ativa"))
       .withColumn("taxa_ativo_problematico", F.try_divide("ativo_problematico", "carteira_ativa"))
       .drop(*FAIXAS_PRAZO)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Olhar para trás e para frente no tempo
# MAGIC Para cada linha (segmento, mês *t*) buscamos o mesmo segmento em outros meses:
# MAGIC - *t − 12* e *t − 6* → variáveis de tendência (crescimento, piora recente);
# MAGIC - *t + 12* → o **alvo**.
# MAGIC
# MAGIC A busca é feita por **data** (e não pela "linha anterior"), igual na camada ouro:
# MAGIC se faltar algum mês, o valor fica vazio em vez de pegar o mês errado.

# COMMAND ----------

def deslocar(df, meses, colunas, sufixo):
    """Devolve o df com a data movida 'meses' para frente, para casar com o mês t.
    Ex.: meses=12 faz a linha de jan/2023 ser encontrada pela linha de jan/2024 (t-12)."""
    return df.select(
        *CHAVES,
        F.last_day(F.add_months("data_base", meses)).alias("data_base"),
        *[F.col(c).alias(f"{c}_{sufixo}") for c in colunas],
    )

passado_12 = deslocar(seg, 12, ["carteira_ativa"], "12m_antes")
passado_6 = deslocar(seg, 6, ["taxa_inadimplencia"], "6m_antes")
futuro_12 = deslocar(seg, -HORIZONTE, ["taxa_inadimplencia", "carteira_ativa"], "futura")

base = (
    seg.join(passado_12, ["data_base", *CHAVES], "left")
       .join(passado_6, ["data_base", *CHAVES], "left")
       .join(futuro_12, ["data_base", *CHAVES], "left")
       .withColumn("crescimento_12m", F.try_divide("carteira_ativa", "carteira_ativa_12m_antes") - 1)
       .withColumn("variacao_inadimplencia_6m", F.col("taxa_inadimplencia") - F.col("taxa_inadimplencia_6m_antes"))
       .withColumn("log_carteira", F.log10(F.greatest(F.col("carteira_ativa"), F.lit(1))))
       .withColumnRenamed("taxa_inadimplencia_futura", "alvo_inadimplencia_12m")
       .withColumn("tem_alvo", F.col("alvo_inadimplencia_12m").isNotNull())
       .drop("carteira_ativa_12m_antes", "taxa_inadimplencia_6m_antes", "carteira_ativa_futura")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Gravar a base

# COMMAND ----------

(base.write.mode("overwrite")
     .option("overwriteSchema", "true")
     .saveAsTable(DESTINO))

spark.sql(f"""
    COMMENT ON TABLE {DESTINO} IS
    'Base do modelo de PD: um segmento (cliente x modalidade x porte) por mês, com variáveis no mês t
     e a taxa de inadimplência 12 meses depois (alvo_inadimplencia_12m), usada como proxy da PD de 12 meses.'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Conferência

# COMMAND ----------

display(spark.sql(f"""
    SELECT
      count(*)                                   AS linhas,
      count(DISTINCT concat_ws('|', {', '.join(CHAVES)})) AS segmentos,
      min(data_base)                             AS primeiro_mes,
      max(data_base)                             AS ultimo_mes,
      sum(CASE WHEN tem_alvo THEN 1 ELSE 0 END)  AS linhas_com_alvo,
      round(avg(taxa_inadimplencia), 4)          AS inadimplencia_media,
      round(avg(prazo_medio_meses), 1)           AS prazo_medio_medio
    FROM {DESTINO}
"""))
