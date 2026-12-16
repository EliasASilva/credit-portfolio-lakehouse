# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: ingestão do SCR.data
# MAGIC
# MAGIC Baixa os arquivos anuais do **SCR.data** (Banco Central) para o volume `workspace.bronze.arquivos_scr`
# MAGIC e carrega cada mês na tabela Delta `workspace.bronze.scr_operacoes`, **sem transformar nada**: tudo fica como texto,
# MAGIC exatamente como veio da fonte.
# MAGIC
# MAGIC - **Incremental:** cada linha guarda o arquivo de origem (`_arquivo`); meses já carregados são pulados.
# MAGIC - **Ano incompleto é baixado de novo:** o Banco Central acrescenta um mês ao ZIP do ano a cada publicação,
# MAGIC   e os meses de novembro e dezembro só saem no ano seguinte. Por isso a regra olha a **bronze**, e não o
# MAGIC   calendário: enquanto um ano tiver menos de 12 meses carregados, o ZIP dele é baixado de novo.
# MAGIC - **Ano novo ainda não publicado:** em janeiro e fevereiro o ZIP do ano corrente ainda não existe.
# MAGIC   Isso é esperado e não derruba o job.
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
import re
import shutil
import urllib.error
import urllib.request
from collections import Counter

ano_atual = date.today().year

# Meses já carregados na bronze, por ano (o nome do arquivo é scrdata_AAAAMM.csv)
if spark.catalog.tableExists(TABELA_BRONZE):
    arquivos = [r[0] for r in spark.sql(f"SELECT DISTINCT _arquivo FROM {TABELA_BRONZE}").collect()]
else:
    arquivos = []
meses_carregados = Counter(int(m.group(1)) for a in arquivos if (m := re.search(r"(\d{4})\d{2}", a)))

for ano in ANOS:
    destino = f"{VOLUME}/scrdata_{ano}.zip"
    # Ano completo (12 meses na bronze) e ZIP já no volume: não precisa baixar de novo.
    if os.path.exists(destino) and meses_carregados[ano] == 12:
        print(f"{ano}: completo, não precisa baixar")
        continue
    print(f"{ano}: {meses_carregados[ano]} meses na bronze, baixando o ZIP...")
    temporario = f"{destino}.download"
    try:
        urllib.request.urlretrieve(URL.format(ano=ano), temporario)
    except urllib.error.HTTPError as erro:
        if erro.code == 404 and ano == ano_atual:
            print(f"{ano}: o Banco Central ainda não publicou este ano (esperado em jan/fev)")
            continue
        raise
    shutil.move(temporario, destino)   # só troca o ZIP antigo quando o download terminou inteiro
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
    if not os.path.exists(f"{VOLUME}/scrdata_{ano}.zip"):
        continue                                           # ano ainda não publicado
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
