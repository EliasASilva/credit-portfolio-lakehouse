# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: ingestão do SCR.data
# MAGIC
# MAGIC Baixa os arquivos anuais do **SCR.data** (Banco Central) para o volume `workspace.bronze.arquivos_scr`
# MAGIC e carrega cada mês na tabela Delta `workspace.bronze.scr_operacoes`, **sem transformar nada**: tudo fica como texto,
# MAGIC exatamente como veio da fonte.
# MAGIC
# MAGIC - **Incremental:** cada linha guarda o arquivo de origem (`_arquivo`); meses já carregados são pulados.
# MAGIC - **Ano corrente sempre atualizado:** o Banco Central acrescenta um mês novo ao ZIP do ano a cada publicação.
# MAGIC - Fonte: https://dadosabertos.bcb.gov.br/dataset/scr_data

# COMMAND ----------

# Configuração
from datetime import date
ANOS = list(range(2019, date.today().year + 1))   # de 2019 até o ano corrente, sem precisar editar a cada ano
VOLUME = "/Volumes/workspace/bronze/arquivos_scr"
TABELA_BRONZE = "workspace.bronze.scr_operacoes"
URL = "https://www.bcb.gov.br/pda/desig/scrdata_{ano}.zip"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Download dos arquivos anuais

# COMMAND ----------

import os
import urllib.request
from datetime import date

ano_atual = date.today().year

for ano in ANOS:
    destino = f"{VOLUME}/scrdata_{ano}.zip"
    # Anos fechados: baixa só uma vez. Ano corrente: baixa sempre (pode ter mês novo).
    if os.path.exists(destino) and ano < ano_atual:
        print(f"{ano}: já existe no volume, não precisa baixar")
        continue
    print(f"{ano}: baixando...")
    urllib.request.urlretrieve(URL.format(ano=ano), destino)
    print(f"{ano}: {os.path.getsize(destino) / 1e6:.0f} MB")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Carga incremental na tabela bronze

# COMMAND ----------

import zipfile
from pyspark.sql import functions as F

# Meses que já estão na tabela (para não carregar duas vezes)
if spark.catalog.tableExists(TABELA_BRONZE):
    ja_carregados = {r[0] for r in spark.sql(f"SELECT DISTINCT _arquivo FROM {TABELA_BRONZE}").collect()}
else:
    ja_carregados = set()
print(f"Meses já na tabela: {len(ja_carregados)}")

pasta_temp = f"{VOLUME}/csv_temp"
os.makedirs(pasta_temp, exist_ok=True)

for ano in ANOS:
    with zipfile.ZipFile(f"{VOLUME}/scrdata_{ano}.zip") as z:
        for nome in sorted(z.namelist()):
            if nome in ja_carregados:
                print(f"   {nome}: já carregado, pulando")
                continue

            caminho = z.extract(nome, pasta_temp)          # descompacta só este mês

            df = (spark.read
                  .option("header", True)
                  .option("sep", ";")
                  .option("quote", '"')        # respeita textos com ";" dentro das aspas
                  .option("encoding", "UTF-8")
                  .csv(caminho))

            # Remove o caractere invisível (BOM, código 65279) do nome da primeira coluna
            df = df.toDF(*[c.replace(chr(65279), "").strip() for c in df.columns])

            df = (df.withColumn("_arquivo", F.lit(nome))
                    .withColumn("_data_ingestao", F.current_timestamp()))

            df.write.mode("append").saveAsTable(TABELA_BRONZE)
            os.remove(caminho)                             # apaga o CSV temporário
            print(f"   {nome}: carregado")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Conferência

# COMMAND ----------

display(spark.sql(f"""
    SELECT _arquivo,
           COUNT(*)                 AS linhas,
           MIN(data_base)           AS data_base,
           MAX(_data_ingestao)      AS carregado_em
    FROM {TABELA_BRONZE}
    GROUP BY _arquivo
    ORDER BY _arquivo
"""))
