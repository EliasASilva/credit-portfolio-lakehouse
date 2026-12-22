# Databricks notebook source
# MAGIC %md
# MAGIC # 11 · Comparação: a provisão de cada banco × o ECL do sistema
# MAGIC
# MAGIC O notebook 04 estima a perda esperada do **sistema inteiro** com dados públicos (SCR.data). Os bancos
# MAGIC publicam a provisão que eles mesmos calcularam, contrato a contrato (IF.data, notebook 10). Aqui as
# MAGIC duas coisas ficam lado a lado.
# MAGIC
# MAGIC **1. Cobertura declarada** = perda esperada que o banco registrou ÷ carteira bruta do balanço.
# MAGIC
# MAGIC **2. Cobertura esperada pelo mix** = quanto o banco provisionaria se cada modalidade dele tivesse a
# MAGIC cobertura média do sistema calculada no notebook 04. Exemplo: um banco com R$ 60 em crédito imobiliário
# MAGIC (cobertura do sistema perto de 1%) e R$ 40 em empréstimos PF (perto de 18%) teria
# MAGIC (60 × 1% + 40 × 18%) ÷ 100 = 7,8%.
# MAGIC
# MAGIC **3. Diferença** = declarada − esperada. Positiva: o banco provisiona **mais** que o sistema para o mesmo
# MAGIC tipo de crédito (clientes mais arriscados ou mais prudência). Negativa: provisiona **menos** (clientes
# MAGIC melhores, mais garantias ou menos prudência). A diferença sozinha não diz qual dos dois.
# MAGIC
# MAGIC **Limites da comparação:**
# MAGIC - O IF.data agrupa a carteira por **produto** (cartão, consignado, veículos...) e o SCR.data por **modalidade
# MAGIC   contábil** (empréstimos, financiamentos...). A ligação entre os dois está na tabela `DE_PARA` abaixo. Na PF, o
# MAGIC   cartão do IF.data fica parte em "Empréstimos" (rotativo, parcelado) e parte em "Outros créditos" (compras à
# MAGIC   vista) no SCR. Por isso cartão, consignado, crédito pessoal e outros créditos dividem a perda das duas
# MAGIC   modalidades juntas, repartida pelo atraso de cada produto no sistema (seção 2). É uma aproximação: o atraso
# MAGIC   não é o ECL, mas é o que mais pesa nele.
# MAGIC - A cobertura declarada vem do **balanço**, que inclui as operações no exterior; a esperada usa só a
# MAGIC   carteira no Brasil.
# MAGIC - O IF.data é trimestral (set/2026) e o ECL do notebook 04 é do último mês do SCR.data (out/2026).
# MAGIC
# MAGIC Entradas: `workspace.prata.ifdata_credito_instituicao`, `workspace.prata.ifdata_modalidade_instituicao`,
# MAGIC `workspace.prata.ifdata_bancos_comparacao` e `workspace.risco.ecl_segmento`
# MAGIC · Saídas: `workspace.risco.comparacao_bancos` e `workspace.risco.comparacao_bancos_modalidade`

# COMMAND ----------

from pyspark.sql import functions as F

CREDITO = "workspace.prata.ifdata_credito_instituicao"
MODALIDADE = "workspace.prata.ifdata_modalidade_instituicao"
BANCOS = "workspace.prata.ifdata_bancos_comparacao"
ECL = "workspace.risco.ecl_segmento"
SAIDA = "workspace.risco.comparacao_bancos"
SAIDA_MODALIDADE = "workspace.risco.comparacao_bancos_modalidade"

# Produto do IF.data -> trecho do nome da modalidade do SCR.data (minúsculas), por tipo de cliente.
# "empr|outros" junta duas modalidades do SCR: o cartão do IF.data inclui as compras à vista, que no SCR ficam em
# "Outros créditos", e o rotativo e o parcelado, que ficam em "Empréstimos". Por isso, na PF, cartão, consignado,
# crédito pessoal e outros créditos dividem a perda das duas modalidades juntas.
DE_PARA = {
    ("PF", "Cartão de Crédito"): "empr|outros",
    ("PF", "Empréstimo com Consignação em Folha"): "empr|outros",
    ("PF", "Empréstimo sem Consignação em Folha"): "empr|outros",
    ("PF", "Habitação"): "imobili",
    ("PF", "Veículos"): "financiamentos",            # "Financiamentos" (aquisição de bens)
    ("PF", "Rural e Agroindustrial"): "rurais",
    ("PF", "Outros Créditos"): "empr|outros",
    ("PJ", "Capital de Giro"): "empr",
    ("PJ", "Cheque Especial e Conta Garantida"): "empr",
    ("PJ", "Comércio Exterior"): "export",
    ("PJ", "Financiamento de Infraestrutura/Desenvolvimento/Projeto e Outros Créditos"): "infraestrutura",
    ("PJ", "Habitacional"): "imobili",
    ("PJ", "Investimento"): "financiamentos",
    ("PJ", "Operações com Recebíveis"): "direitos credit",
    ("PJ", "Rural e Agroindustrial"): "rurais",
    ("PJ", "Outros Créditos"): "outros",
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Cobertura do sistema por modalidade (notebook 04)
# MAGIC
# MAGIC Para cada tipo de cliente e trecho do `DE_PARA`, soma o ECL e a carteira das modalidades do SCR.data cujo
# MAGIC nome contém o trecho. "financiamentos" pega só a modalidade "Financiamentos" (exatamente), para não misturar
# MAGIC imobiliário, rural e exportação.

# COMMAND ----------

ecl = spark.table(ECL)
data_ecl = ecl.agg(F.max("data_base")).first()[0]
ecl = ecl.where(F.col("data_base") == data_ecl)

def casa(trecho):
    if "|" in trecho:  # mais de uma modalidade do SCR juntas
        condicao = None
        for parte in trecho.split("|"):
            condicao = casa(parte) if condicao is None else (condicao | casa(parte))
        return condicao
    nome = F.lower(F.trim(F.col("modalidade")))
    if trecho == "financiamentos":
        return nome == "financiamentos"
    return nome.contains(trecho)

trechos = sorted(set(DE_PARA.values()))
cobertura_sistema = None
for trecho in trechos:
    parte = (ecl.where(casa(trecho)).groupBy("cliente")
             .agg(F.sum("ecl_total").alias("ecl"), F.sum("carteira_ativa").alias("carteira"))
             .withColumn("trecho", F.lit(trecho)))
    cobertura_sistema = parte if cobertura_sistema is None else cobertura_sistema.unionByName(parte)
cobertura_sistema = cobertura_sistema.withColumn("cobertura_sistema", F.col("ecl") / F.col("carteira"))

total_sistema = (ecl.groupBy("cliente")
                 .agg((F.sum("ecl_total") / F.sum("carteira_ativa")).alias("cobertura_sistema_cliente")))

print(f"ECL do sistema: mês {data_ecl:%m/%Y}")
display(cobertura_sistema.orderBy("cliente", "trecho"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Carteira de cada banco por modalidade, com a cobertura do sistema
# MAGIC
# MAGIC Se um produto do IF.data não estiver no `DE_PARA`, ou se o trecho não achar nenhuma modalidade no SCR.data,
# MAGIC ele recebe a cobertura média do sistema para PF ou PJ, e a coluna `ligacao` mostra isso.
# MAGIC
# MAGIC **Ajuste de risco por produto.** Quando vários produtos caem no mesmo trecho (na PF, cartão, consignado, crédito
# MAGIC pessoal e outros créditos caem todos em "empr|outros"), cada um recebe a cobertura do trecho multiplicada por
# MAGIC `ajuste_risco` = (vencido a partir de 15 dias ÷ carteira do produto) ÷ (o mesmo para o trecho inteiro),
# MAGIC somando **todas as instituições** do IF.data. Exemplo: se o cartão atrasa o dobro da média do trecho, recebe o
# MAGIC dobro da cobertura; o consignado, que atrasa pouco, recebe menos. Somando a carteira do sistema, a perda do
# MAGIC trecho continua a mesma: o ajuste só reparte entre os produtos.

# COMMAND ----------

trimestre = spark.table(CREDITO).agg(F.max("ano_mes")).first()[0]
bancos = spark.table(BANCOS).where(F.col("ano_mes") == trimestre)

de_para = spark.createDataFrame([(c, m, t) for (c, m), t in DE_PARA.items()],
                                "cliente string, modalidade string, trecho string")

# Atraso de cada produto e de cada trecho, somando todas as instituições do IF.data no trimestre
atraso_produto = (spark.table(MODALIDADE).where(F.col("ano_mes") == trimestre)
                  .join(de_para, ["cliente", "modalidade"])
                  .groupBy("cliente", "trecho", "modalidade")
                  .agg(F.sum("vencido_15_dias").alias("vencido"), F.sum("carteira").alias("carteira")))
atraso_trecho = (atraso_produto.groupBy("cliente", "trecho")
                 .agg((F.sum("vencido") / F.sum("carteira")).alias("taxa_trecho")))
ajuste_risco = (atraso_produto.join(atraso_trecho, ["cliente", "trecho"])
                .withColumn("taxa_produto", F.col("vencido") / F.col("carteira"))
                .withColumn("ajuste_risco", F.when(F.col("taxa_trecho") > 0, F.col("taxa_produto") / F.col("taxa_trecho"))
                            .otherwise(F.lit(1.0)))
                .select("cliente", "modalidade", "taxa_produto", "ajuste_risco"))

print("Ajuste de risco por produto (todas as instituições do IF.data):")
display(ajuste_risco.join(de_para, ["cliente", "modalidade"]).orderBy("cliente", "trecho", "modalidade"))

por_modalidade = (spark.table(MODALIDADE).where(F.col("ano_mes") == trimestre)
                  .join(bancos.select("cod_inst", "banco"), "cod_inst")
                  .join(de_para, ["cliente", "modalidade"], "left")
                  .join(cobertura_sistema.select("cliente", "trecho", "cobertura_sistema"), ["cliente", "trecho"], "left")
                  .join(total_sistema, "cliente", "left")
                  .join(ajuste_risco.select("cliente", "modalidade", "ajuste_risco"), ["cliente", "modalidade"], "left")
                  .withColumn("ligacao", F.when(F.col("cobertura_sistema").isNotNull(), F.lit("modalidade"))
                              .otherwise(F.lit("média PF/PJ")))
                  .withColumn("ajuste_risco", F.when(F.col("ligacao") == "modalidade",
                                                     F.coalesce("ajuste_risco", F.lit(1.0))).otherwise(F.lit(1.0)))
                  .withColumn("cobertura_usada", F.least(
                      F.coalesce(F.col("cobertura_sistema") * F.col("ajuste_risco"), F.col("cobertura_sistema_cliente")),
                      F.lit(1.0)))
                  .withColumn("perda_esperada_pelo_mix", F.col("carteira") * F.col("cobertura_usada"))
                  .select("ano_mes", "banco", "cod_inst", "cliente", "modalidade", "trecho", "ligacao", "carteira",
                          "vencido_15_dias", "ajuste_risco", "cobertura_usada", "perda_esperada_pelo_mix"))

(por_modalidade.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(SAIDA_MODALIDADE))
spark.sql(f"""COMMENT ON TABLE {SAIDA_MODALIDADE} IS
  'Carteira de cada banco da comparação por PF/PJ e modalidade (IF.data, Brasil) e a cobertura do ECL do
   sistema usada para essa modalidade (notebook 04), ajustada pelo atraso do produto (ajuste_risco), com a
   perda esperada que o mix do banco teria.'""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. A comparação
# MAGIC
# MAGIC Além das duas coberturas, a tabela traz a inadimplência e os ativos problemáticos de cada banco e a
# MAGIC **cobertura dos ativos problemáticos** (perda esperada ÷ ativos problemáticos), um número que os bancos
# MAGIC mostram nos resultados trimestrais.
# MAGIC
# MAGIC Duas linhas de referência:
# MAGIC - **Sistema (ECL do projeto):** o resultado do notebook 04.
# MAGIC - **Todas as instituições (IF.data):** soma da provisão declarada por todas as instituições do IF.data no
# MAGIC   trimestre. Mostra o quanto o ECL do projeto se aproxima do que o sistema de fato registrou.

# COMMAND ----------

esperada = (por_modalidade.groupBy("banco", "cod_inst")
            .agg(F.sum("perda_esperada_pelo_mix").alias("perda_esperada_pelo_mix"),
                 F.sum("carteira").alias("carteira_modalidades"),
                 F.sum(F.when(F.col("ligacao") == "modalidade", F.col("carteira")).otherwise(0.0))
                 .alias("carteira_ligada")))

credito = spark.table(CREDITO).where(F.col("ano_mes") == trimestre)

linhas_bancos = (bancos.select("banco", "cod_inst")
                 .join(credito, "cod_inst", "left")
                 .join(esperada, ["banco", "cod_inst"], "left")
                 .select(F.col("banco").alias("nome"), F.lit("banco").alias("tipo"), "carteira_bruta_balanco",
                         "perda_esperada", F.col("cobertura").alias("cobertura_declarada"),
                         (F.col("perda_esperada_pelo_mix") / F.col("carteira_modalidades")).alias("cobertura_esperada_mix"),
                         (F.col("carteira_ligada") / F.col("carteira_modalidades")).alias("pct_carteira_ligada"),
                         "carteira_brasil", "taxa_inadimplencia", "taxa_ativos_problematicos",
                         (F.col("perda_esperada") / F.col("ativos_problematicos")).alias("cobertura_ativos_problematicos")))

todas = (credito.agg(F.sum("carteira_bruta_balanco").alias("carteira_bruta_balanco"),
                     F.sum("perda_esperada").alias("perda_esperada"),
                     F.sum("carteira_brasil").alias("carteira_brasil"),
                     F.sum("inadimplencia").alias("inadimplencia"),
                     F.sum("ativos_problematicos").alias("ativos_problematicos"))
         .select(F.lit("Todas as instituições (IF.data)").alias("nome"), F.lit("referência").alias("tipo"),
                 "carteira_bruta_balanco", "perda_esperada",
                 (F.col("perda_esperada") / F.col("carteira_bruta_balanco")).alias("cobertura_declarada"),
                 F.lit(None).cast("double").alias("cobertura_esperada_mix"),
                 F.lit(None).cast("double").alias("pct_carteira_ligada"),
                 "carteira_brasil",
                 (F.col("inadimplencia") / F.col("carteira_brasil")).alias("taxa_inadimplencia"),
                 (F.col("ativos_problematicos") / F.col("carteira_brasil")).alias("taxa_ativos_problematicos"),
                 (F.col("perda_esperada") / F.col("ativos_problematicos")).alias("cobertura_ativos_problematicos")))

projeto = (ecl.agg(F.sum("carteira_ativa").alias("carteira"), F.sum("ecl_total").alias("ecl"),
                   F.sum("ead_estagio_3").alias("estagio_3"))
           .select(F.lit("Sistema (ECL do projeto)").alias("nome"), F.lit("referência").alias("tipo"),
                   F.col("carteira").alias("carteira_bruta_balanco"), F.col("ecl").alias("perda_esperada"),
                   (F.col("ecl") / F.col("carteira")).alias("cobertura_declarada"),
                   (F.col("ecl") / F.col("carteira")).alias("cobertura_esperada_mix"),
                   F.lit(1.0).alias("pct_carteira_ligada"),
                   F.col("carteira").alias("carteira_brasil"),
                   F.lit(None).cast("double").alias("taxa_inadimplencia"),
                   (F.col("estagio_3") / F.col("carteira")).alias("taxa_ativos_problematicos"),
                   (F.col("ecl") / F.col("estagio_3")).alias("cobertura_ativos_problematicos")))

comparacao = (linhas_bancos.unionByName(todas).unionByName(projeto)
              .withColumn("diferenca_pp", (F.col("cobertura_declarada") - F.col("cobertura_esperada_mix")) * 100)
              .withColumn("trimestre_ifdata", F.lit(trimestre))
              .withColumn("mes_ecl", F.lit(data_ecl)))

(comparacao.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(SAIDA))
spark.sql(f"""COMMENT ON TABLE {SAIDA} IS
  'Provisão declarada pelos principais bancos (IF.data) × cobertura que o ECL do sistema (notebook 04) daria ao
   mix de modalidades de cada um. diferenca_pp = declarada − esperada, em pontos percentuais. Linhas de referência:
   o ECL do projeto e a soma de todas as instituições do IF.data.'""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Resultado

# COMMAND ----------

display(spark.sql(f"""
    SELECT nome,
           round(carteira_bruta_balanco / 1e9, 1)        AS carteira_bi,
           round(perda_esperada / 1e9, 1)                AS provisao_bi,
           round(cobertura_declarada * 100, 1)           AS cobertura_declarada_pct,
           round(cobertura_esperada_mix * 100, 1)        AS cobertura_esperada_mix_pct,
           round(diferenca_pp, 1)                        AS diferenca_pp,
           round(taxa_inadimplencia * 100, 1)            AS inadimplencia_pct,
           round(cobertura_ativos_problematicos * 100, 0) AS cobertura_problematicos_pct,
           round(pct_carteira_ligada * 100, 0)           AS pct_carteira_ligada
    FROM {SAIDA}
    ORDER BY tipo, carteira_bruta_balanco DESC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Conferências

# COMMAND ----------

r = {row["nome"]: row for row in spark.table(SAIDA).collect()}
bancos_lidos = [n for n, row in r.items() if row["tipo"] == "banco"]
assert len(bancos_lidos) == 9, f"Esperava 9 bancos, vieram {len(bancos_lidos)}"

sem_mix = [n for n in bancos_lidos if r[n]["cobertura_esperada_mix"] is None]
assert not sem_mix, f"Bancos sem carteira por modalidade: {sem_mix}"

for n, row in r.items():
    for coluna in ["cobertura_declarada", "cobertura_esperada_mix"]:
        valor = row[coluna]
        assert valor is None or 0 <= valor <= 1, f"{n}: {coluna} fora de 0% a 100% ({valor})"

pouca_ligacao = [n for n in bancos_lidos if r[n]["pct_carteira_ligada"] < 0.95]
assert not pouca_ligacao, (f"Menos de 95% da carteira ligada a uma modalidade do SCR: {pouca_ligacao}. "
                           "Confira os nomes das modalidades no DE_PARA.")

# O ajuste só reparte a cobertura dentro do trecho: na carteira de todas as instituições, a média ponderada
# do ajuste em cada trecho tem de dar 1
conferir_ajuste = (spark.table(MODALIDADE).where(F.col("ano_mes") == trimestre)
                   .join(de_para, ["cliente", "modalidade"]).join(ajuste_risco, ["cliente", "modalidade"])
                   .groupBy("cliente", "trecho")
                   .agg((F.sum(F.col("carteira") * F.col("ajuste_risco")) / F.sum("carteira")).alias("media"))
                   .where(F.abs(F.col("media") - 1) > 1e-6).collect())
assert not conferir_ajuste, f"Ajuste de risco não preserva a média do trecho: {conferir_ajuste}"

projeto_ecl = r["Sistema (ECL do projeto)"]["perda_esperada"]
assert abs(projeto_ecl - ecl.agg(F.sum("ecl_total")).first()[0]) < 1, "Linha do sistema não bate com o notebook 04"

print(f"Conferências OK · IF.data {trimestre} × ECL {data_ecl:%m/%Y} · {len(bancos_lidos)} bancos")
