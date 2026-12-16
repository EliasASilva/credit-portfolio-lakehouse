# Databricks notebook source
# MAGIC %md
# MAGIC # 07 · Reforma, camada 1: o imposto no juro e o efeito na inadimplência
# MAGIC
# MAGIC **A pergunta:** a partir de 2027 o banco paga IBS/CBS sobre o **spread** (juro cobrado − custo de captação).
# MAGIC A empresa (PJ) pode **abater** esse imposto como crédito; a pessoa física (PF), não.
# MAGIC O que isso faz com o custo do crédito de cada um, e com a provisão (ECL)?
# MAGIC
# MAGIC **Passo a passo**
# MAGIC 1. Lê as premissas (notebook 06) e o spread médio PF e PJ do Banco Central.
# MAGIC 2. Calcula, ano a ano (2027–2033) e por cenário de repasse, quanto o juro **efetivo** muda para PF e PJ.
# MAGIC 3. Converte essa mudança em um choque na PD e recalcula o ECL da carteira do último mês.
# MAGIC
# MAGIC **As contas**
# MAGIC - `a` = alíquota do ano; `a0` = carga atual equivalente; `s` = spread; `r` = fração repassada ao cliente.
# MAGIC - Aumento bruto do juro: `r × s × (a − a0) / (1 − a)`. Em 2027, `a = a0`, então começa em zero
# MAGIC   e cresce até 2033, quando a alíquota chega a 12,5%.
# MAGIC - PJ desconta o crédito: `parcela_pj_com_credito × a × s`. Por isso o juro efetivo da PJ pode **cair**.
# MAGIC - Fator na PD: `1 + elasticidade × variação do juro (p.p.)`.
# MAGIC
# MAGIC Tudo é **cenário com premissas**, não previsão. Cada premissa está na tabela `premissas_reforma`.
# MAGIC
# MAGIC Saídas: `workspace.risco.spread_bcb`, `workspace.risco.reforma_juros`, `workspace.risco.reforma_ecl`

# COMMAND ----------

from datetime import date

import pandas as pd
import requests
from pyspark.sql import functions as F

PREMISSAS = "workspace.risco.premissas_reforma"
ECL = "workspace.risco.ecl_segmento"
SAIDA_SPREAD = "workspace.risco.spread_bcb"
SAIDA_JUROS = "workspace.risco.reforma_juros"
SAIDA_ECL = "workspace.risco.reforma_ecl"

SERIES_SPREAD = {"PF": 20785, "PJ": 20784}   # spread médio das novas operações (p.p. ao ano), SGS/BCB
MESES_MEDIA = 12                             # média dos últimos 12 meses, para não depender de um mês só
PD_MINIMA = 0.0005                           # mesmo piso do notebook 04

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Premissas

# COMMAND ----------

premissas = spark.table(PREMISSAS)

aliquotas = {r["ano"]: r["valor"] for r in
             premissas.where("parametro = 'aliquota_ibs_cbs_fin'").collect()}
p = {r["parametro"]: r["valor"] for r in premissas.where("ano IS NULL").collect()}

A0 = p["carga_atual_equivalente"]
PARCELA_PJ_CREDITO = p["parcela_pj_com_credito"]
ELASTICIDADE = p["elasticidade_inad_juros"]
REPASSES = {"repasse_zero": p["repasse_zero"], "repasse_metade": p["repasse_metade"],
            "repasse_total": p["repasse_total"]}

print("Alíquotas:", aliquotas)
print(f"Carga atual equivalente: {A0:.4f} | PJ com crédito: {PARCELA_PJ_CREDITO:.0%} | "
      f"elasticidade: {ELASTICIDADE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Spread médio PF e PJ (API do Banco Central)

# COMMAND ----------

def baixar_serie(codigo, inicio="01/01/2019"):
    url = (f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados"
           f"?formato=json&dataInicial={inicio}&dataFinal={date.today():%d/%m/%Y}")
    resposta = requests.get(url, timeout=60)
    resposta.raise_for_status()
    s = pd.DataFrame(resposta.json())
    s["data"] = pd.to_datetime(s["data"], dayfirst=True) + pd.offsets.MonthEnd(0)
    s["valor"] = pd.to_numeric(s["valor"], errors="coerce")
    return s[["data", "valor"]]

spread_pd = pd.concat(
    [baixar_serie(codigo).assign(cliente=cliente) for cliente, codigo in SERIES_SPREAD.items()]
).rename(columns={"data": "data_base", "valor": "spread_pp"})

spark.createDataFrame(spread_pd).write.mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable(SAIDA_SPREAD)

# Média dos últimos 12 meses publicados, por tipo de cliente
spread = {c: g.sort_values("data_base").tail(MESES_MEDIA)["spread_pp"].mean()
          for c, g in spread_pd.groupby("cliente")}
print({c: round(v, 2) for c, v in spread.items()}, "p.p. ao ano")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Variação do juro efetivo por ano, cliente e cenário de repasse

# COMMAND ----------

linhas = []
for ano, a in sorted(aliquotas.items()):
    for cenario, r in REPASSES.items():
        for cliente, s in spread.items():
            aumento_bruto = r * s * (a - A0) / (1 - a)
            credito = PARCELA_PJ_CREDITO * a * s if cliente == "PJ" else 0.0
            variacao = aumento_bruto - credito
            linhas.append((ano, cenario, r, cliente, float(s), float(a),
                           float(aumento_bruto), float(credito), float(variacao),
                           float(max(1 + ELASTICIDADE * variacao, 0.5))))

juros = spark.createDataFrame(linhas, (
    "ano int, cenario_repasse string, repasse double, cliente string, spread_pp double, aliquota double, "
    "aumento_bruto_pp double, credito_pp double, variacao_juro_pp double, fator_pd double"))

juros.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(SAIDA_JUROS)
display(spark.table(SAIDA_JUROS).orderBy("cliente", "cenario_repasse", "ano"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. ECL com o choque da reforma
# MAGIC Parte do ECL oficial (`ecl_segmento`), multiplica a PD de 12 meses pelo fator e recalcula
# MAGIC os estágios 1 e 2. O estágio 3 não muda: já é default (PD = 100%).

# COMMAND ----------

anos_prazo = F.greatest(F.coalesce(F.col("prazo_medio_meses"), F.lit(12.0)) / 12, F.lit(1.0))

choque = (
    spark.table(ECL)
    .join(juros.select("ano", "cenario_repasse", "cliente", "variacao_juro_pp", "fator_pd"), "cliente")
    .withColumn("pd_12m_reforma", F.least(F.greatest(F.col("pd_12m") * F.col("fator_pd"),
                                                     F.lit(PD_MINIMA)), F.lit(1.0)))
    .withColumn("pd_vida_reforma", 1 - F.pow(1 - F.col("pd_12m_reforma"), anos_prazo))
    .withColumn("ecl_reforma", F.col("ead_estagio_1") * F.col("pd_12m_reforma") * F.col("lgd")
                               + F.col("ead_estagio_2") * F.col("pd_vida_reforma") * F.col("lgd")
                               + F.col("ecl_estagio_3"))
)

(choque.groupBy("ano", "cenario_repasse", "cliente")
    .agg(F.first("variacao_juro_pp").alias("variacao_juro_pp"),
         (F.sum("ecl_total") / 1e9).alias("ecl_base_bi"),
         (F.sum("ecl_reforma") / 1e9).alias("ecl_reforma_bi"))
    .withColumn("diferenca_bi", F.col("ecl_reforma_bi") - F.col("ecl_base_bi"))
    .withColumn("diferenca_pct", F.col("ecl_reforma_bi") / F.col("ecl_base_bi") - 1)
    .write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(SAIDA_ECL))

spark.sql(f"""COMMENT ON TABLE {SAIDA_ECL} IS
  'Cenário (não previsão): ECL da carteira do último mês com o choque da reforma tributária na PD,
   por ano (2027-2033), cenário de repasse do IBS/CBS ao juro e tipo de cliente. Premissas em premissas_reforma.'""")

display(spark.table(SAIDA_ECL).orderBy("cliente", "cenario_repasse", "ano"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Conferências
# MAGIC - Sem repasse, a PF não muda: o ECL da PF tem de ser igual ao oficial.
# MAGIC - Em 2027 a alíquota é igual à carga atual: também não pode haver aumento bruto.

# COMMAND ----------

pf_sem_repasse = spark.table(SAIDA_ECL).where(
    "cliente = 'PF' AND cenario_repasse = 'repasse_zero'").agg(F.max(F.abs("diferenca_bi"))).first()[0]
bruto_2027 = spark.table(SAIDA_JUROS).where("ano = 2027").agg(F.max(F.abs("aumento_bruto_pp"))).first()[0]

assert pf_sem_repasse < 1e-6, f"PF sem repasse deveria ficar igual, diferença {pf_sem_repasse}"
assert bruto_2027 < 1e-9, f"Em 2027 não deveria haver aumento bruto, veio {bruto_2027}"
print("Conferências OK")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ano,
# MAGIC        cenario_repasse,
# MAGIC        round(variacao_juro_pp, 3)    AS juro_pp,
# MAGIC        round(ecl_base_bi, 1)         AS ecl_base_bi,
# MAGIC        round(ecl_reforma_bi, 1)      AS ecl_reforma_bi,
# MAGIC        round(diferenca_bi, 2)        AS diferenca_bi,
# MAGIC        round(diferenca_pct * 100, 2) AS diferenca_pct
# MAGIC FROM workspace.risco.reforma_ecl
# MAGIC WHERE cliente = 'PJ' AND ano IN (2027, 2030, 2033)
# MAGIC ORDER BY cenario_repasse, ano
