# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Cálculo do ECL (fase 2) — PySpark
# MAGIC
# MAGIC **ECL = PD × LGD × EAD**, por segmento, no mês mais recente, separando a carteira nos
# MAGIC **3 estágios da Resolução CMN 4.966**:
# MAGIC
# MAGIC | Estágio | Parte da carteira (proxy com o SCR.data) | PD usada |
# MAGIC |---|---|---|
# MAGIC | 1 | em dia (carteira ativa − estágio 2 − estágio 3) | PD 12 meses com ajuste por cenários |
# MAGIC | 2 | vencida de 15 a 90 dias | PD vida toda = 1 − (1 − PD 12m)^(prazo médio em anos) |
# MAGIC | 3 | ativo problemático | 100% |
# MAGIC
# MAGIC **PD de 12 meses.** No notebook 03, nenhum modelo de machine learning superou a referência
# MAGIC "taxa atual" no teste fora do tempo. Por isso a PD parte da **taxa de inadimplência atual do segmento**
# MAGIC e recebe um **ajuste prospectivo (forward-looking)** por 3 cenários, como pedem a CMN 4.966 e o IFRS 9.
# MAGIC Os cenários são **calibrados com a história** (2019–2026): quanto a inadimplência mudou em 12 meses,
# MAGIC separado para PF e PJ.
# MAGIC
# MAGIC **Por que PySpark do começo ao fim?** A primeira versão passava os dados pelo pandas, e isso
# MAGIC **quebrava a linhagem** no Unity Catalog (o Databricks deixava de saber de qual tabela o ECL vinha).
# MAGIC Em PySpark, o caminho bronze → prata → risco → ECL fica rastreável de ponta a ponta, o que é
# MAGIC essencial para auditoria, e o cálculo escala para dados contrato a contrato.
# MAGIC
# MAGIC **Limitações (documentadas de propósito):**
# MAGIC - O SCR.data é agregado: o cálculo é *top-down*, por segmento, e não contrato a contrato.
# MAGIC - A PD parte da taxa de inadimplência, que é um **estoque** (inclui contratos já inadimplentes e ainda não baixados), e não da taxa de entrada em default dos contratos em dia. O SCR não traz baixas para prejuízo.
# MAGIC - Os fatores dos cenários vêm da variação histórica e são iguais todo mês: não dependem de uma projeção da economia.
# MAGIC - A regra presume o estágio 2 a partir de 30 dias de atraso; o SCR só separa a faixa de 15 a 90 dias.
# MAGIC - Contratos com parcela acima de 90 dias também têm parcelas de 15 a 90 dias. Elas são tiradas do estágio 2 por estimativa (mesma divisão a vencer × vencido do segmento), porque o SCR não traz contratos.
# MAGIC - O SCR não traz recuperações: a **LGD** é uma premissa por modalidade, com análise de sensibilidade.
# MAGIC - **EAD** = carteira ativa (o SCR.data não traz limites não utilizados, como limite de cartão).
# MAGIC
# MAGIC Entradas: `workspace.risco.ecl_base` e `workspace.risco.macro_mensal` · Saídas: `workspace.risco.ecl_segmento`,
# MAGIC `workspace.risco.ecl_cenarios`, `workspace.risco.ecl_sensibilidade_lgd` e `workspace.risco.cenarios_controle`

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuração e premissas

# COMMAND ----------

from functools import reduce
from operator import add

from pyspark.sql import Window
from pyspark.sql import functions as F

BASE = "workspace.risco.ecl_base"
SAIDA = "workspace.risco.ecl_segmento"
SAIDA_CENARIOS = "workspace.risco.ecl_cenarios"
SAIDA_SENSIBILIDADE = "workspace.risco.ecl_sensibilidade_lgd"
SAIDA_CONTROLE = "workspace.risco.cenarios_controle"
MACRO = "workspace.risco.macro_mensal"

CATEGORICAS = ["cliente", "modalidade", "porte"]
CARTEIRA_MINIMA_CALIBRACAO = 100e6   # só segmentos relevantes calibram os cenários
PD_MINIMA = 0.0005                   # piso de 0,05%: nenhum crédito tem risco zero

# Cenários: nome → (percentil da variação histórica em 12 meses, peso)
# Por que esses pesos: o cenário base é a mediana da história (metade dos casos fica acima, metade abaixo),
# então recebe metade do peso. Otimista e pessimista ficam no meio de cada metade (percentis 25 e 75)
# e dividem a outra metade igualmente, para o ajuste não pender para nenhum lado sem uma projeção
# da economia que justifique. Os pesos são probabilidades: cada um entre 0 e 1, somando 100%.
CENARIOS = {
    "otimista": (0.25, 0.25),
    "base": (0.50, 0.50),
    "pessimista": (0.75, 0.25),
}
JUSTIFICATIVA_PESOS = ("Base = mediana da variação histórica, com metade do peso; otimista e pessimista "
                       "simétricos (percentis 25 e 75), com 25% cada, sem projeção da economia que justifique "
                       "pender para um lado.")

pesos = [peso for _, peso in CENARIOS.values()]
assert all(0 <= p <= 1 for p in pesos), f"Cada peso de cenário tem de estar entre 0 e 1: {pesos}"
assert abs(sum(pesos) - 1) < 1e-9, f"Os pesos dos cenários têm de somar 100%, somam {sum(pesos):.2%}"

# LGD = quanto se perde quando o cliente entra em default, depois de recuperar garantias.
# Valores de referência para um estudo, NÃO são números oficiais: crédito com garantia real perde menos.
LGD_PADRAO = 0.60
LGD_POR_MODALIDADE = {   # busca por trecho do nome (minúsculas); a ordem importa: vale o primeiro que casar
    "imobili": 0.15,          # financiamentos imobiliários: imóvel como garantia
    "rurais": 0.35,           # crédito rural: garantias e mitigadores
    "arrendamento": 0.40,     # leasing: o bem continua da instituição
    "exporta": 0.40,          # comércio exterior: costuma ter garantias/recebíveis
    "importa": 0.40,
    "infraestrutura": 0.40,   # projetos com garantias estruturadas
    "direitos credit": 0.45,  # desconto de recebíveis
    "financiamentos": 0.45,   # demais financiamentos (veículos, bens): o bem é a garantia
    "empr": 0.65,             # empréstimos (pessoal, cartão, capital de giro): pouca garantia
    "adiantamentos": 0.80,    # adiantamento a depositantes: sem garantia
}

def num(coluna):
    """Lê uma coluna como número decimal comum (double), trocando vazio por 0."""
    return F.coalesce(F.col(coluna).cast("double"), F.lit(0.0))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Calibrar os cenários com a história
# MAGIC Para cada segmento e mês com "futuro" conhecido: **razão = inadimplência 12 meses depois ÷ inadimplência atual**.
# MAGIC Razão 1,2 significa que a inadimplência subiu 20% em 12 meses. Os percentis dessa razão, por tipo de
# MAGIC cliente, viram os fatores dos cenários.
# MAGIC
# MAGIC Os percentis são **ponderados pela carteira**: um segmento de R$ 1 trilhão pesa mais que um de
# MAGIC R$ 100 milhões, igual às taxas da camada ouro.

# COMMAND ----------

historico = (
    spark.table(BASE)
    .where("tem_alvo AND taxa_inadimplencia > 0")
    .where(F.col("carteira_ativa") >= CARTEIRA_MINIMA_CALIBRACAO)
    .withColumn("razao", num("alvo_inadimplencia_12m") / num("taxa_inadimplencia"))
    .withColumn("razao", F.least(F.greatest("razao", F.lit(0.2)), F.lit(5.0)))   # corta extremos
)

# Percentil ponderado: ordena as razões e acumula a carteira; o percentil p é a primeira razão
# em que a carteira acumulada chega a p do total daquele tipo de cliente.
ordem = Window.partitionBy("cliente").orderBy("razao").rowsBetween(Window.unboundedPreceding, Window.currentRow)
historico = historico.withColumn(
    "peso_acumulado",
    F.sum(num("carteira_ativa")).over(ordem) / F.sum(num("carteira_ativa")).over(Window.partitionBy("cliente")),
)

fatores = (
    historico.groupBy("cliente")
    .agg(*[F.min(F.when(F.col("peso_acumulado") >= percentil, F.col("razao"))).alias(nome)
           for nome, (percentil, _) in CENARIOS.items()])
    .withColumn("ponderado", reduce(add, [F.col(nome) * F.lit(peso)
                                          for nome, (_, peso) in CENARIOS.items()]))
)
display(fatores)

# Formato longo: uma linha por (cliente, cenário), útil para calcular todos os cenários de uma vez
fatores_longo = fatores.select(
    "cliente",
    F.explode(F.array(*[
        F.struct(F.lit(nome).alias("cenario"), F.col(nome).alias("fator"))
        for nome in [*CENARIOS, "ponderado"]
    ])).alias("c"),
).select("cliente", "c.cenario", "c.fator")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Carteira do último mês: LGD e exposição por estágio

# COMMAND ----------

ultimo_mes = spark.table(BASE).agg(F.max("data_base")).first()[0]
print(f"Mês de referência do ECL: {ultimo_mes:%m/%Y}")

# LGD: uma cadeia de "quando o nome contém X, então Y". Montada de trás para frente
# para que o primeiro item do dicionário tenha prioridade.
lgd = F.lit(LGD_PADRAO)
for trecho, valor in reversed(list(LGD_POR_MODALIDADE.items())):
    lgd = F.when(F.lower(F.col("modalidade")).contains(trecho), F.lit(valor)).otherwise(lgd)

atual = (
    spark.table(BASE)
    .where(F.col("data_base") == F.lit(ultimo_mes))
    .where(F.col("carteira_ativa") > 0)
    .select(
        "data_base", *CATEGORICAS,
        num("carteira_ativa").alias("carteira_ativa"),
        num("vencido_15_90").alias("vencido_15_90"),
        num("ativo_problematico").alias("ativo_problematico"),
        num("carteira_inadimplente").alias("carteira_inadimplente"),
        num("vencido_90").alias("vencido_90"),
        num("carteira_a_vencer").alias("carteira_a_vencer"),
        num("taxa_inadimplencia").alias("taxa_inadimplencia"),
        F.col("prazo_medio_meses").cast("double").alias("prazo_medio_meses"),
    )
    .withColumn("lgd", lgd)
    # Sobreposição entre os estágios 2 e 3: o contrato com alguma parcela acima de 90 dias entra
    # inteiro na carteira inadimplente e no ativo problemático (estágio 3), mas as parcelas dele
    # com 15 a 90 dias de atraso também aparecem em vencido_15_90. Cada contrato fica num estágio só,
    # então essas parcelas saem do estágio 2.
    # O SCR não diz quanto do resto desses contratos (o que ainda não passou de 90 dias) é parcela
    # de 15 a 90 e quanto é parcela a vencer. Premissa: a mesma divisão do segmento.
    .withColumn("resto_arrastado", F.greatest(F.col("carteira_inadimplente") - F.col("vencido_90"), F.lit(0.0)))
    .withColumn("fracao_15_90", F.coalesce(F.try_divide(F.col("vencido_15_90"), F.col("carteira_a_vencer") + F.col("vencido_15_90")), F.lit(0.0)))
    .withColumn("sobreposicao_2_3", F.least(F.col("vencido_15_90"), F.col("resto_arrastado") * F.col("fracao_15_90")))
    # Estágio 3 limitado à carteira; estágio 2 (já sem a sobreposição) ao que sobra; estágio 1 é o resto
    .withColumn("ead_estagio_3", F.greatest(F.least("ativo_problematico", "carteira_ativa"), F.lit(0.0)))
    .withColumn("ead_estagio_2", F.greatest(F.least(F.col("vencido_15_90") - F.col("sobreposicao_2_3"),
                                                    F.col("carteira_ativa") - F.col("ead_estagio_3")), F.lit(0.0)))
    .withColumn("ead_estagio_1", F.greatest(F.col("carteira_ativa") - F.col("ead_estagio_2")
                                            - F.col("ead_estagio_3"), F.lit(0.0)))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. PD e ECL
# MAGIC A mesma função calcula o ECL para qualquer fator de PD (coluna `fator`):
# MAGIC o oficial usa o fator **ponderado**; a seção 6 usa cada cenário.

# COMMAND ----------

def calcular_ecl(df):
    """Recebe a carteira com a coluna 'fator' e devolve PD, PD vida toda e ECL por estágio."""
    anos = F.greatest(F.coalesce(F.col("prazo_medio_meses"), F.lit(12.0)) / 12, F.lit(1.0))  # mínimo 1 ano
    return (
        df.withColumn("pd_12m", F.least(F.greatest(F.col("taxa_inadimplencia") * F.col("fator"),
                                                    F.lit(PD_MINIMA)), F.lit(1.0)))
          .withColumn("pd_vida_toda", 1 - F.pow(1 - F.col("pd_12m"), anos))
          .withColumn("ecl_estagio_1", F.col("ead_estagio_1") * F.col("pd_12m") * F.col("lgd"))
          .withColumn("ecl_estagio_2", F.col("ead_estagio_2") * F.col("pd_vida_toda") * F.col("lgd"))
          .withColumn("ecl_estagio_3", F.col("ead_estagio_3") * F.col("lgd"))   # PD = 100%
          .withColumn("ecl_total", F.col("ecl_estagio_1") + F.col("ecl_estagio_2") + F.col("ecl_estagio_3"))
          .withColumn("cobertura", F.try_divide("ecl_total", "carteira_ativa"))
    )

ecl = calcular_ecl(atual.join(fatores.select("cliente", F.col("ponderado").alias("fator")), "cliente"))

(ecl.select("data_base", *CATEGORICAS, "carteira_ativa", "taxa_inadimplencia", "pd_12m", "pd_vida_toda",
            "lgd", "prazo_medio_meses", "ead_estagio_1", "ead_estagio_2", "ead_estagio_3",
            "ecl_estagio_1", "ecl_estagio_2", "ecl_estagio_3", "ecl_total", "cobertura")
    .write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(SAIDA))

spark.sql(f"""COMMENT ON TABLE {SAIDA} IS
  'Perda esperada (ECL, CMN 4.966) por segmento (cliente x modalidade x porte) no mês mais recente:
   exposição e ECL por estágio, PD 12 meses (taxa atual com ajuste ponderado por cenários), PD vida toda,
   LGD premissa e cobertura (ECL / carteira).'""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Resumo

# COMMAND ----------

display(spark.sql(f"""
    SELECT cliente,
           round(sum(carteira_ativa) / 1e9, 1)                    AS carteira_bi,
           round(sum(ead_estagio_1) / sum(carteira_ativa), 4)     AS pct_estagio_1,
           round(sum(ead_estagio_2) / sum(carteira_ativa), 4)     AS pct_estagio_2,
           round(sum(ead_estagio_3) / sum(carteira_ativa), 4)     AS pct_estagio_3,
           round(sum(ecl_total) / 1e9, 1)                         AS ecl_bi,
           round(sum(ecl_total) / sum(carteira_ativa), 4)         AS cobertura
    FROM {SAIDA}
    GROUP BY ROLLUP(cliente)
    ORDER BY cliente NULLS LAST
"""))

# COMMAND ----------

display(spark.sql(f"""
    SELECT cliente, modalidade,
           round(sum(carteira_ativa) / 1e9, 1)             AS carteira_bi,
           round(sum(ecl_total) / 1e9, 1)                  AS ecl_bi,
           round(sum(ecl_total) / sum(carteira_ativa), 4)  AS cobertura
    FROM {SAIDA}
    GROUP BY cliente, modalidade
    ORDER BY ecl_bi DESC
    LIMIT 15
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. ECL por cenário
# MAGIC Quanto seria a provisão se o futuro fosse só o cenário otimista, só o base ou só o pessimista.
# MAGIC O join com `fatores_longo` repete a carteira uma vez por cenário, e um único `groupBy` resume tudo.

# COMMAND ----------

(calcular_ecl(atual.join(fatores_longo, "cliente"))
    .groupBy("cenario", "cliente")
    .agg((F.sum("ecl_total") / 1e9).alias("ecl_bi"),
         (F.sum("ecl_total") / F.sum("carteira_ativa")).alias("cobertura"))
    .write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(SAIDA_CENARIOS))

display(spark.table(SAIDA_CENARIOS).orderBy("cliente", "ecl_bi"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Sensibilidade à LGD
# MAGIC A LGD é premissa, então mostramos quanto o ECL muda se ela for 20% menor ou 20% maior.
# MAGIC Como o ECL é proporcional à LGD, cada cenário é só uma multiplicação.

# COMMAND ----------

choques = spark.createDataFrame(
    [("LGD -20%", 0.8), ("Premissa base", 1.0), ("LGD +20%", 1.2)], ["cenario", "fator_lgd"]
)

(spark.table(SAIDA)
    .groupBy("cliente")
    .agg(F.sum("ecl_total").alias("ecl"), F.sum("carteira_ativa").alias("carteira"))
    .crossJoin(choques)
    .select("cenario", "fator_lgd", "cliente",
            (F.col("ecl") * F.col("fator_lgd") / 1e9).alias("ecl_bi"),
            (F.col("ecl") * F.col("fator_lgd") / F.col("carteira")).alias("cobertura"))
    .write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(SAIDA_SENSIBILIDADE))

display(spark.table(SAIDA_SENSIBILIDADE).orderBy("cliente", "fator_lgd"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Tabela de controle dos cenários
# MAGIC Uma linha por mês de referência, tipo de cliente e cenário, com o que foi usado no cálculo:
# MAGIC percentil, **peso (probabilidade)**, fator, período da calibração, a economia do mês e a projeção usada.
# MAGIC Guarda o histórico: rodar de novo o mesmo mês substitui só as linhas daquele mês.
# MAGIC O notebook 05 confere que os pesos somam 100% e que o ECL oficial bate com a média ponderada dos cenários.

# COMMAND ----------

periodo = historico.agg(F.min("data_base").alias("inicio"), F.max("data_base").alias("fim"),
                        F.count("*").alias("observacoes")).first()

# Economia do mês: o último mês da macro_mensal até o mês de referência. Se a tabela não existir,
# não tiver a coluna ou não tiver o mês, o campo fica vazio, mas a tabela de controle é gravada igual.
COLUNAS_MACRO = ["selic", "ipca_12m", "desemprego", "atividade_var_12m", "comprometimento_renda"]
linha_macro = None
if spark.catalog.tableExists(MACRO):
    tabela_macro = spark.table(MACRO)
    linha_macro = (tabela_macro.where(F.col("data_base") <= F.lit(ultimo_mes))
                   .orderBy(F.col("data_base").desc()).limit(1).collect())
    linha_macro = linha_macro[0].asDict() if linha_macro else None
valores_macro = [float(linha_macro[c]) if linha_macro and linha_macro.get(c) is not None else None
                 for c in COLUNAS_MACRO]
macro = spark.createDataFrame([tuple(valores_macro)], ", ".join(f"{c} double" for c in COLUNAS_MACRO))

definicao = spark.createDataFrame(
    [(nome, float(percentil), float(peso)) for nome, (percentil, peso) in CENARIOS.items()],
    "cenario string, percentil double, peso double",
)

controle = (
    fatores_longo.join(definicao, "cenario")          # só os 3 cenários (o ponderado é o resultado)
    .crossJoin(macro)
    .select(
        F.lit(ultimo_mes).cast("date").alias("data_referencia"),
        "cliente", "cenario", "percentil", "peso", "fator",
        F.lit("percentil, ponderado pela carteira, da razão inadimplência em 12 meses / inadimplência atual")
         .alias("metodo"),
        F.lit(periodo["inicio"]).cast("date").alias("calibracao_inicio"),
        F.lit(periodo["fim"]).cast("date").alias("calibracao_fim"),
        F.lit(periodo["observacoes"]).cast("bigint").alias("observacoes_calibracao"),
        *COLUNAS_MACRO,
        F.lit("nenhuma: fator histórico, sem projeção da economia (ex.: Focus)").alias("projecao_usada"),
        F.lit(JUSTIFICATIVA_PESOS).alias("justificativa_peso"),
        F.current_timestamp().alias("data_calculo"),
    )
)

if spark.catalog.tableExists(SAIDA_CONTROLE):
    (controle.write.mode("overwrite")
        .option("replaceWhere", f"data_referencia = DATE'{ultimo_mes:%Y-%m-%d}'")
        .saveAsTable(SAIDA_CONTROLE))
else:
    controle.write.saveAsTable(SAIDA_CONTROLE)
    spark.sql(f"""COMMENT ON TABLE {SAIDA_CONTROLE} IS
      'Controle dos cenários do ECL: por mês de referência, tipo de cliente e cenário, o percentil, o peso
       (probabilidade, soma 100%), o fator de PD, o período da calibração, a economia do mês e a projeção usada.'""")

display(spark.table(SAIDA_CONTROLE).where(F.col("data_referencia") == F.lit(ultimo_mes))
        .orderBy("cliente", "percentil"))
