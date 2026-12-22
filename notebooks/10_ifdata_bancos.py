# Databricks notebook source
# MAGIC %md
# MAGIC # 10 · IF.data: carteira, provisão e inadimplência de cada banco
# MAGIC
# MAGIC O resto do projeto olha o **sistema financeiro inteiro** (SCR.data). Este notebook traz os números
# MAGIC **de cada banco**, para comparar a provisão que cada um declarou com a do sistema (notebook 11).
# MAGIC
# MAGIC **Fonte:** IF.data, do Banco Central, pela API OData pública
# MAGIC (https://olinda.bcb.gov.br/olinda/servico/IFDATA/versao/v1/odata/). É **trimestral** (mar, jun, set, dez)
# MAGIC e sai cerca de 60 dias depois do fim do trimestre (90 dias para dezembro).
# MAGIC
# MAGIC **Visão:** conglomerado prudencial (`TipoInstituicao = 1`): o grupo inteiro do banco, como o Banco Central
# MAGIC supervisiona. O Nubank, por exemplo, aparece como um grupo que junta a Nu Financeira e a Nu Pagamentos.
# MAGIC
# MAGIC **Só desde mar/2025:** com a Resolução CMN 4.966 o IF.data mudou de leiaute. A provisão passou a se chamar
# MAGIC "Perda Esperada" e os relatórios de crédito passaram para a visão prudencial. Antes de 2025 os números não são
# MAGIC comparáveis, então o notebook começa em 2025.
# MAGIC
# MAGIC | Relatório | O que traz |
# MAGIC |---|---|
# MAGIC | 2 · Ativo | Valor contábil bruto e **perda esperada** das operações de crédito, arrendamento, outras operações com característica de crédito e valores a receber de cartão pós-pago |
# MAGIC | 11 · Carteira PF por modalidade | Carteira de pessoa física por modalidade (cartão, consignado, habitação...) e o vencido a partir de 15 dias |
# MAGIC | 13 · Carteira PJ por modalidade | O mesmo para pessoa jurídica (capital de giro, comércio exterior...) |
# MAGIC | 16 · Carteiras de instrumentos financeiros | Carteira por grupo de risco C1 a C5 da 4.966, **inadimplência** (acima de 90 dias) e **ativos problemáticos** |
# MAGIC
# MAGIC **Bronze:** a resposta da API como veio (uma linha por instituição × coluna do relatório), mais o cadastro.
# MAGIC **Prata:** uma linha por instituição e trimestre com carteira, provisão e inadimplência, e uma tabela com a
# MAGIC carteira por modalidade.
# MAGIC
# MAGIC Saídas: `workspace.bronze.ifdata_valores`, `workspace.bronze.ifdata_cadastro`,
# MAGIC `workspace.prata.ifdata_credito_instituicao`, `workspace.prata.ifdata_modalidade_instituicao` e
# MAGIC `workspace.prata.ifdata_bancos_comparacao`

# COMMAND ----------

import time
from datetime import date, datetime, timezone

import requests
from pyspark.sql import functions as F

API = "https://olinda.bcb.gov.br/olinda/servico/IFDATA/versao/v1/odata"
TIPO_INSTITUICAO = 1           # 1 = conglomerados prudenciais e instituições independentes
PRIMEIRO_TRIMESTRE = "202503"  # primeiro trimestre no leiaute da 4.966
RELATORIOS = {
    "2": "Ativo",
    "11": "Carteira PF por modalidade",
    "13": "Carteira PJ por modalidade",
    "16": "Carteira por instrumentos financeiros (C1 a C5)",
}
POR_PAGINA = 20000             # a API devolve em páginas; páginas menores caem menos no meio do download
TENTATIVAS = 5                 # quantas vezes tentar a mesma página antes de desistir

BRONZE_VALORES = "workspace.bronze.ifdata_valores"
BRONZE_CADASTRO = "workspace.bronze.ifdata_cadastro"
PRATA_CREDITO = "workspace.prata.ifdata_credito_instituicao"
PRATA_MODALIDADE = "workspace.prata.ifdata_modalidade_instituicao"
PRATA_BANCOS = "workspace.prata.ifdata_bancos_comparacao"

# Bancos da comparação: nome curto -> CNPJ (8 dígitos) de uma instituição do grupo.
# O código do conglomerado (C00...) é procurado no cadastro de cada trimestre, porque pode mudar.
BANCOS = {
    "Itaú": "60701190",
    "Bradesco": "60746948",
    "Banco do Brasil": "00000000",
    "Caixa": "00360305",
    "Santander": "90400888",
    "BTG Pactual": "30306294",
    "Nubank": "30680829",     # Nu Financeira; o grupo também tem a Nu Pagamentos
    "Inter": "00416968",
    "C6 Bank": "31872495",    # Banco C6; o grupo também tem o C6 Consignado
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Funções de download
# MAGIC
# MAGIC A API recebe os parâmetros na própria URL: `AnoMes` (ex.: `202609`), `TipoInstituicao` e `Relatorio`
# MAGIC (o número do relatório, entre aspas). Pedimos só as colunas úteis com `$select`: a coluna
# MAGIC `DescricaoColuna`, que traz a fórmula das contas Cosif, é longa e repetida em todas as linhas.

# COMMAND ----------

def pedir_pagina(recurso, consulta):
    """Baixa uma página da API. Se a conexão cair no meio (ex.: ChunkedEncodingError) ou o
    servidor responder com erro temporário (429 ou 5xx), espera e tenta de novo:
    10 s, 20 s, 40 s e 80 s. Erro do nosso lado (outro 4xx) para na hora."""
    for tentativa in range(1, TENTATIVAS + 1):
        try:
            resposta = requests.get(f"{API}/{recurso}", params=consulta, timeout=180)
            if resposta.status_code == 429 or resposta.status_code >= 500:
                raise requests.exceptions.HTTPError(f"HTTP {resposta.status_code}", response=resposta)
            resposta.raise_for_status()
            return resposta.json()["value"]
        except requests.exceptions.HTTPError as erro:
            codigo = erro.response.status_code if erro.response is not None else None
            temporario = codigo is None or codigo == 429 or codigo >= 500
            if not temporario or tentativa == TENTATIVAS:
                raise
            motivo = erro
        except (requests.exceptions.RequestException, ValueError) as erro:
            # ValueError cobre um JSON cortado no meio
            if tentativa == TENTATIVAS:
                raise
            motivo = erro
        espera = 10 * 2 ** (tentativa - 1)
        print(f"  tentativa {tentativa} falhou ({type(motivo).__name__}); nova tentativa em {espera} s")
        time.sleep(espera)


def consultar(recurso, parametros, filtros=None):
    """Chama a API do IF.data e devolve todas as linhas, página por página."""
    linhas, pular = [], 0
    while True:
        consulta = {**parametros, "$format": "json", "$top": POR_PAGINA, "$skip": pular}
        if filtros:
            consulta.update(filtros)
        pagina = pedir_pagina(recurso, consulta)
        linhas.extend(pagina)
        if len(pagina) < POR_PAGINA:
            return linhas
        pular += POR_PAGINA


def baixar_valores(ano_mes, relatorio):
    """Um relatório inteiro de um trimestre, em formato longo (instituição × coluna)."""
    return consultar(
        "IfDataValores(AnoMes=@AnoMes,TipoInstituicao=@TipoInstituicao,Relatorio=@Relatorio)",
        {"@AnoMes": ano_mes, "@TipoInstituicao": TIPO_INSTITUICAO, "@Relatorio": f"'{relatorio}'"},
        {"$select": "TipoInstituicao,CodInst,AnoMes,NumeroRelatorio,NomeRelatorio,Grupo,Conta,NomeColuna,Saldo"},
    )


def baixar_cadastro(ano_mes):
    """Cadastro das instituições no trimestre: liga cada CNPJ ao código do seu conglomerado prudencial."""
    return consultar("IfDataCadastro(AnoMes=@AnoMes)", {"@AnoMes": ano_mes})


def trimestres_ate_hoje(inicio=PRIMEIRO_TRIMESTRE, hoje=None):
    """Lista os trimestres (AAAAMM) do início até o trimestre que terminou por último."""
    hoje = hoje or date.today()
    ano, mes = int(inicio[:4]), int(inicio[4:])
    saida = []
    while date(ano, mes, 28) < hoje:
        saida.append(f"{ano}{mes:02d}")
        ano, mes = (ano + 1, 3) if mes == 12 else (ano, mes + 3)
    return saida

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Bronze: trimestres novos, como vieram
# MAGIC
# MAGIC - **Incremental:** um trimestre que já está na bronze com os 4 relatórios e o cadastro é pulado.
# MAGIC - **Queda da conexão:** cada página da API tem até 5 tentativas, com espera de 10 s, 20 s, 40 s e 80 s.
# MAGIC - **Trimestre ainda não publicado:** se o Ativo voltar vazio, o trimestre ainda não saiu. O notebook para
# MAGIC   ali sem erro (o mesmo vale para os seguintes).
# MAGIC - **Sem duplicar:** cada trimestre é gravado com `replaceWhere`, então rodar de novo substitui em vez de somar.
# MAGIC - Os valores vêm em **reais** na API (o arquivo CSV do site vem em milhares).

# COMMAND ----------

ESQUEMA_VALORES = ("ano_mes string, tipo_instituicao int, relatorio string, nome_relatorio string, "
                   "cod_inst string, grupo string, conta string, nome_coluna string, saldo double, "
                   "_data_ingestao timestamp")


def valores_para_spark(linhas, agora):
    """Linhas da API -> DataFrame da bronze, sem mudar nenhum valor."""
    dados = [(str(l["AnoMes"]), int(l["TipoInstituicao"]), str(l["NumeroRelatorio"]), l.get("NomeRelatorio"),
              l["CodInst"], l.get("Grupo"), l.get("Conta"), l.get("NomeColuna"),
              None if l.get("Saldo") is None else float(l["Saldo"]), agora) for l in linhas]
    return spark.createDataFrame(dados, ESQUEMA_VALORES)


COLUNAS_CADASTRO = {  # nome na API -> nome na bronze
    "Data": "ano_mes", "CodInst": "cod_inst", "NomeInstituicao": "nome_instituicao", "Tcb": "tcb", "Td": "td",
    "Tc": "tc", "SegmentoTb": "segmento_tb", "Sr": "sr", "Uf": "uf", "Municipio": "municipio",
    "CodConglomeradoFinanceiro": "cod_conglomerado_financeiro",
    "CodConglomeradoPrudencial": "cod_conglomerado_prudencial",
    "CnpjInstituicaoLider": "cnpj_instituicao_lider", "Situacao": "situacao"}


def cadastro_para_spark(linhas, agora):
    dados = [tuple(None if l.get(api) is None else str(l[api]) for api in COLUNAS_CADASTRO) + (agora,)
             for l in linhas]
    esquema = ", ".join(f"{c} string" for c in COLUNAS_CADASTRO.values()) + ", _data_ingestao timestamp"
    return spark.createDataFrame(dados, esquema)


def gravar_trimestre(df, tabela, ano_mes):
    escrita = df.write.format("delta")
    if spark.catalog.tableExists(tabela):
        escrita.mode("overwrite").option("replaceWhere", f"ano_mes = '{ano_mes}'").saveAsTable(tabela)
    else:
        escrita.saveAsTable(tabela)


if spark.catalog.tableExists(BRONZE_VALORES):
    completos = {r["ano_mes"] for r in spark.table(BRONZE_VALORES)
                 .groupBy("ano_mes").agg(F.countDistinct("relatorio").alias("n")).where("n = 4").collect()}
else:
    completos = set()
# Só conta como completo se o cadastro do trimestre também estiver gravado.
if spark.catalog.tableExists(BRONZE_CADASTRO):
    completos &= {r["ano_mes"] for r in spark.table(BRONZE_CADASTRO).select("ano_mes").distinct().collect()}
else:
    completos = set()

for ano_mes in trimestres_ate_hoje():
    if ano_mes in completos:
        print(f"{ano_mes}: já na bronze, pulado")
        continue
    agora = datetime.now(timezone.utc).replace(tzinfo=None)
    linhas = {rel: baixar_valores(ano_mes, rel) for rel in ["2"]}
    if not linhas["2"]:
        print(f"{ano_mes}: ainda não publicado pelo Banco Central, parando aqui")
        break
    for rel in ["11", "13", "16"]:
        linhas[rel] = baixar_valores(ano_mes, rel)
    vazios = [rel for rel, l in linhas.items() if not l]
    if vazios:
        raise RuntimeError(f"{ano_mes}: relatórios sem dados na API: {vazios}. Nada foi gravado para este trimestre.")
    todas = [linha for rel in RELATORIOS for linha in linhas[rel]]
    cadastro = baixar_cadastro(ano_mes)  # baixa tudo antes de gravar: se a API cair, nada fica pela metade
    gravar_trimestre(valores_para_spark(todas, agora), BRONZE_VALORES, ano_mes)
    gravar_trimestre(cadastro_para_spark(cadastro, agora), BRONZE_CADASTRO, ano_mes)
    print(f"{ano_mes}: {len(todas):,} linhas gravadas "
          + " · ".join(f"rel. {rel}: {len(linhas[rel]):,}" for rel in RELATORIOS))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Prata: uma linha por instituição e trimestre
# MAGIC
# MAGIC **Do relatório Ativo (balanço):**
# MAGIC - `carteira_bruta_balanco` = valor contábil bruto de operações de crédito (e1) + arrendamento (f1)
# MAGIC   + outras operações com característica de crédito (g1) + valores a receber de cartão pós-pago (h1).
# MAGIC   O (h) importa para quem é instituição de pagamento, como o Nubank: boa parte do cartão fica ali.
# MAGIC - `perda_esperada` = soma das linhas "Perda Esperada" (e2 + f2 + g2 + h2). O Banco Central publica com sinal
# MAGIC   **negativo** (é uma conta redutora do ativo); aqui ela vira positiva.
# MAGIC - `cobertura` = perda esperada ÷ carteira bruta.
# MAGIC
# MAGIC **Do relatório 16 (carteira SCR):**
# MAGIC - `carteira_total` = "Total Geral", que **inclui o exterior**; `carteira_brasil` = total − exterior.
# MAGIC - `inadimplencia` = operações com alguma parcela vencida há mais de 90 dias (o contrato inteiro conta).
# MAGIC - `ativos_problematicos` = inadimplência + operações que o banco já vê com indicativo de não pagamento.
# MAGIC - `c1` a `c5` = grupos de risco da 4.966, usados na provisão mínima das operações com problema.
# MAGIC - As taxas usam a carteira do Brasil, porque a soma de C1 a C5 fecha com ela.
# MAGIC
# MAGIC **Atenção:** o balanço e o relatório 16 têm perímetros diferentes. O balanço é contábil e inclui o exterior;
# MAGIC o relatório 16 vem do SCR. Por isso a cobertura usa o balanço e a inadimplência usa o SCR.

# COMMAND ----------

valores = spark.table(BRONZE_VALORES)

def soma_linhas(df, condicao, nome):
    return F.sum(F.when(condicao, F.col("saldo")).otherwise(F.lit(0.0))).alias(nome)

ativo = (valores.where("relatorio = '2' AND grupo IS NOT NULL")
         .groupBy("ano_mes", "cod_inst")
         .agg(soma_linhas(valores, F.col("nome_coluna").startswith("Valor Contábil Bruto"), "carteira_bruta_balanco"),
              soma_linhas(valores, F.col("nome_coluna").startswith("Perda Esperada"), "perda_esperada_negativa"),
              soma_linhas(valores, (F.col("grupo").startswith("Valores a Receber de Transações de Pagamentos"))
                          & F.col("nome_coluna").startswith("Valor Contábil Bruto"), "carteira_cartao_pos_pago"))
         .withColumn("perda_esperada", -F.col("perda_esperada_negativa"))
         .drop("perda_esperada_negativa"))

COLUNAS_RISCO = {"Total Geral": "carteira_total", "Total Exterior": "carteira_exterior",
                 "Inadimplência": "inadimplencia", "Ativos problemáticos": "ativos_problematicos",
                 "C1": "c1", "C2": "c2", "C3": "c3", "C4": "c4", "C5": "c5",
                 "Carteira não Informada ou não se Aplica": "carteira_nao_informada"}
risco = (valores.where(F.col("relatorio") == "16")
         .where(F.col("nome_coluna").isin(list(COLUNAS_RISCO)))
         .withColumn("campo", F.element_at(F.create_map(*[F.lit(x) for kv in COLUNAS_RISCO.items() for x in kv]),
                                           F.col("nome_coluna")))
         .groupBy("ano_mes", "cod_inst").pivot("campo", list(COLUNAS_RISCO.values())).agg(F.sum("saldo")))

credito = (ativo.join(risco, ["ano_mes", "cod_inst"], "full")
           .withColumn("carteira_brasil", F.col("carteira_total") - F.coalesce(F.col("carteira_exterior"), F.lit(0.0)))
           .withColumn("cobertura", F.when(F.col("carteira_bruta_balanco") > 0,
                                           F.col("perda_esperada") / F.col("carteira_bruta_balanco")))
           .withColumn("taxa_inadimplencia", F.when(F.col("carteira_brasil") > 0,
                                                    F.col("inadimplencia") / F.col("carteira_brasil")))
           .withColumn("taxa_ativos_problematicos", F.when(F.col("carteira_brasil") > 0,
                                                           F.col("ativos_problematicos") / F.col("carteira_brasil")))
           .withColumn("data_base", F.last_day(F.to_date(F.concat(F.col("ano_mes"), F.lit("01")), "yyyyMMdd"))))

# Nome do conglomerado = nome da instituição líder no cadastro do mesmo trimestre
cadastro = spark.table(BRONZE_CADASTRO)
nomes = (cadastro.where("cod_conglomerado_prudencial IS NOT NULL AND cod_inst = cnpj_instituicao_lider")
         .select("ano_mes", F.col("cod_conglomerado_prudencial").alias("cod_inst"),
                 F.col("nome_instituicao").alias("nome"), "sr")
         .unionByName(cadastro.where("cod_conglomerado_prudencial IS NULL")       # instituições independentes
                      .select("ano_mes", "cod_inst", F.col("nome_instituicao").alias("nome"), "sr"))
         .dropDuplicates(["ano_mes", "cod_inst"]))

credito = credito.join(nomes, ["ano_mes", "cod_inst"], "left")
(credito.select("data_base", "ano_mes", "cod_inst", "nome", "sr", "carteira_bruta_balanco", "carteira_cartao_pos_pago",
                "perda_esperada", "cobertura", "carteira_total", "carteira_exterior", "carteira_brasil",
                "inadimplencia", "taxa_inadimplencia", "ativos_problematicos", "taxa_ativos_problematicos",
                "c1", "c2", "c3", "c4", "c5", "carteira_nao_informada")
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(PRATA_CREDITO))

spark.sql(f"""COMMENT ON TABLE {PRATA_CREDITO} IS
  'IF.data (Banco Central), conglomerados prudenciais, desde mar/2025 (leiaute da CMN 4.966). Uma linha por
   instituição e trimestre. Valores em R$. Cobertura = perda esperada do balanço ÷ carteira bruta do balanço
   (inclui exterior). Taxas de inadimplência e ativos problemáticos sobre a carteira do Brasil (SCR).'""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Prata: carteira por modalidade
# MAGIC
# MAGIC Uma linha por instituição, trimestre, tipo de cliente e modalidade, com o total e o vencido a partir de
# MAGIC 15 dias. As modalidades do IF.data vêm do SCR, como as do SCR.data, o que permite ligar as duas fontes
# MAGIC no notebook 11. Estas linhas não incluem o exterior.

# COMMAND ----------

modalidade = (valores.where(F.col("relatorio").isin("11", "13") & F.col("grupo").isNotNull())
              .withColumn("cliente", F.when(F.col("relatorio") == "11", "PF").otherwise("PJ"))
              .groupBy("ano_mes", "cod_inst", "cliente", F.col("grupo").alias("modalidade"))
              .agg(soma_linhas(valores, F.col("nome_coluna") == "Total", "carteira"),
                   soma_linhas(valores, F.col("nome_coluna") == "Vencido a Partir de 15 Dias", "vencido_15_dias"))
              .withColumn("data_base", F.last_day(F.to_date(F.concat(F.col("ano_mes"), F.lit("01")), "yyyyMMdd"))))

(modalidade.select("data_base", "ano_mes", "cod_inst", "cliente", "modalidade", "carteira", "vencido_15_dias")
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(PRATA_MODALIDADE))

spark.sql(f"""COMMENT ON TABLE {PRATA_MODALIDADE} IS
  'IF.data (Banco Central), carteira de crédito no Brasil por instituição, trimestre, PF/PJ e modalidade,
   com o vencido a partir de 15 dias. Valores em R$. Conglomerados prudenciais, desde mar/2025.'""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Os bancos da comparação
# MAGIC
# MAGIC Para cada trimestre, o código do conglomerado de cada banco é procurado no cadastro pelo CNPJ de uma
# MAGIC instituição do grupo. Se um banco sumir do cadastro, o notebook para com erro.

# COMMAND ----------

bancos = spark.createDataFrame(list(BANCOS.items()), "banco string, cnpj string")
bancos_trimestre = (bancos.join(cadastro, bancos["cnpj"] == cadastro["cod_inst"], "left")
                    .select("ano_mes", "banco", "cnpj",
                            F.col("cod_conglomerado_prudencial").alias("cod_conglomerado")))
bancos_trimestre = bancos_trimestre.withColumn(
    "cod_inst", F.coalesce(F.col("cod_conglomerado"), F.col("cnpj")))   # sem conglomerado: a própria instituição
bancos_trimestre.select("ano_mes", "banco", "cnpj", "cod_inst").write.mode("overwrite") \
    .option("overwriteSchema", "true").saveAsTable(PRATA_BANCOS)

spark.sql(f"""COMMENT ON TABLE {PRATA_BANCOS} IS
  'Bancos usados na comparação com o sistema (notebook 11) e o código de conglomerado prudencial de cada um,
   por trimestre, achado no cadastro do IF.data pelo CNPJ de uma instituição do grupo.'""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Conferências

# COMMAND ----------

ultimo = spark.table(PRATA_CREDITO).agg(F.max("ano_mes")).first()[0]
assert ultimo is not None, "Nenhum trimestre do IF.data na prata"

escolhidos = spark.table(PRATA_BANCOS).where(F.col("ano_mes") == ultimo)
faltando = [r["banco"] for r in escolhidos.where("ano_mes IS NULL OR cod_inst IS NULL").collect()]
presentes = {r["banco"] for r in escolhidos.collect()}
faltando += [b for b in BANCOS if b not in presentes]
assert not faltando, f"Bancos sem cadastro em {ultimo}: {faltando}"

resumo = (escolhidos.join(spark.table(PRATA_CREDITO), ["ano_mes", "cod_inst"], "left")
          .select("banco", "cod_inst", "carteira_bruta_balanco", "perda_esperada", "cobertura",
                  "carteira_brasil", "taxa_inadimplencia", "taxa_ativos_problematicos"))
linhas_resumo = resumo.collect()

# 1. Cada banco tem balanço e relatório de risco no trimestre
sem_dado = [r["banco"] for r in linhas_resumo if r["carteira_bruta_balanco"] is None or r["carteira_brasil"] is None]
assert not sem_dado, f"Bancos sem dados em {ultimo}: {sem_dado}"

# 2. A provisão fica entre zero e a carteira
fora = [r["banco"] for r in linhas_resumo if not (0 <= r["perda_esperada"] <= r["carteira_bruta_balanco"])]
assert not fora, f"Perda esperada fora de [0, carteira] em {ultimo}: {fora}"

# 3. As modalidades somam a carteira do Brasil de PF e de PJ (tolerância de 0,5%)
totais = (valores.where((F.col("ano_mes") == ultimo) & F.col("relatorio").isin("11", "13") & F.col("grupo").isNull())
          .withColumn("cliente", F.when(F.col("relatorio") == "11", "PF").otherwise("PJ"))
          .groupBy("cod_inst", "cliente")
          .agg(soma_linhas(valores, F.col("nome_coluna").startswith("Total da Carteira"), "total"),
               soma_linhas(valores, F.col("nome_coluna").startswith("Total Exterior"), "exterior")))
somas = (spark.table(PRATA_MODALIDADE).where(F.col("ano_mes") == ultimo)
         .groupBy("cod_inst", "cliente").agg(F.sum("carteira").alias("soma_modalidades")))
diferencas = (escolhidos.select("banco", "cod_inst").join(totais, "cod_inst").join(somas, ["cod_inst", "cliente"])
              .withColumn("diferenca", F.abs(F.col("total") - F.col("exterior") - F.col("soma_modalidades"))
                          / F.greatest(F.col("total") - F.col("exterior"), F.lit(1.0)))
              .where("diferenca > 0.005").collect())
assert not diferencas, ("Modalidades não somam a carteira do Brasil: "
                        + ", ".join(f"{r['banco']} {r['cliente']} ({r['diferenca']:.2%})" for r in diferencas))

print(f"Conferências OK · trimestre {ultimo} · {len(linhas_resumo)} bancos")
display(resumo.orderBy(F.desc("carteira_bruta_balanco")))
