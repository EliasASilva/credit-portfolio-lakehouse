# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Premissas da reforma tributária (Projeto A)
# MAGIC
# MAGIC Esta tabela guarda **todos os números da reforma** que o projeto usa, cada um com **fonte** e **status**.
# MAGIC Nenhum outro notebook escreve alíquota "na mão": todos leem daqui. Se a lei mudar, você altera **uma linha**
# MAGIC e roda o job de novo.
# MAGIC
# MAGIC **Status possíveis**
# MAGIC - `aprovado`: está em lei ou no texto aprovado.
# MAGIC - `proposta`: anunciado ou em discussão, ainda pode mudar.
# MAGIC - `hipotese`: escolha do projeto para montar cenários (não é previsão).
# MAGIC
# MAGIC Saída: `workspace.risco.premissas_reforma`

# COMMAND ----------

from datetime import date

from pyspark.sql import Row
from pyspark.sql import functions as F

TABELA = "workspace.risco.premissas_reforma"

FONTE_ALIQ = "LC 214/2025 art. 189 e 233; cronograma divulgado (Mattos Filho; reformatributaria.com)"
FONTE_CREDITO = "LC 214/2025, regime específico de serviços financeiros (crédito para adquirente PJ)"
FONTE_CSLL = "LC 224/2025 e IN RFB 2.315/2026 (bancos: 20% desde 01/04/2026)"
FONTE_PACOTE = "Pacote fiscal anunciado em dez/2026 (imprensa); alíquota final a confirmar"

linhas = []

# 1) Alíquota combinada IBS + CBS sobre serviços financeiros (incide sobre o spread)
aliquotas = {2027: 0.1085, 2028: 0.1085, 2029: 0.1100, 2030: 0.1115,
             2031: 0.1130, 2032: 0.1150, 2033: 0.1250}
for ano, valor in aliquotas.items():
    linhas.append(Row(parametro="aliquota_ibs_cbs_fin", ano=ano, valor=valor,
                      unidade="fração", status="aprovado", fonte=FONTE_ALIQ))

# 2) Quem pode aproveitar o crédito do imposto embutido nos juros
linhas.append(Row(parametro="aproveita_credito_pj", ano=None, valor=1.0,
                  unidade="0/1", status="aprovado", fonte=FONTE_CREDITO))
linhas.append(Row(parametro="aproveita_credito_pf", ano=None, valor=0.0,
                  unidade="0/1", status="aprovado", fonte=FONTE_CREDITO))

# 3) Quanto do imposto o banco repassa para o juro do cliente (cenários)
for nome, valor in {"repasse_zero": 0.0, "repasse_metade": 0.5, "repasse_total": 1.0}.items():
    linhas.append(Row(parametro=nome, ano=None, valor=valor,
                      unidade="fração", status="hipotese", fonte="Cenário do projeto"))

# 3b) Premissas da camada 1 (repasse ao juro e efeito na inadimplência)
linhas.append(Row(parametro="carga_atual_equivalente", ano=None, valor=0.1085, unidade="fração",
                  status="hipotese",
                  fonte="A alíquota de 2027 foi calibrada para preservar a carga atual do crédito (LC 214, art. 233)"))
linhas.append(Row(parametro="parcela_pj_com_credito", ano=None, valor=0.70, unidade="fração",
                  status="hipotese",
                  fonte="Parte do crédito PJ tomada por empresas que aproveitam o crédito (sem dado público)"))
linhas.append(Row(parametro="elasticidade_inad_juros", ano=None, valor=0.02, unidade="por p.p.",
                  status="hipotese",
                  fonte="+1 p.p. a.a. no juro → +2% (relativo) na inadimplência; ilustrativo"))

# 4) Tributos sobre o lucro (para o crédito tributário das provisões)
linhas.append(Row(parametro="irpj_total", ano=None, valor=0.25, unidade="fração",
                  status="aprovado", fonte="IRPJ 15% + adicional 10%"))
linhas.append(Row(parametro="csll_bancos_atual", ano=None, valor=0.20, unidade="fração",
                  status="aprovado", fonte=FONTE_CSLL))
linhas.append(Row(parametro="csll_bancos_proposta", ano=None, valor=0.25, unidade="fração",
                  status="proposta", fonte=FONTE_PACOTE))

# 5) Premissa da camada 2: quanto do ECL vira diferença temporária (provisão ainda não dedutível)
linhas.append(Row(parametro="parcela_ecl_temporaria", ano=None, valor=1.0, unidade="fração",
                  status="hipotese",
                  fonte="Limite superior: todo o ECL tratado como diferença temporária; a dedução real "
                        "das perdas (Lei 14.467/2022) é mais complexa"))

# COMMAND ----------

ESQUEMA = "parametro string, ano int, valor double, unidade string, status string, fonte string"
df = spark.createDataFrame(linhas, schema=ESQUEMA).withColumn("atualizado_em", F.lit(date.today()))
df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TABELA)

display(spark.table(TABELA).orderBy("parametro", "ano"))
