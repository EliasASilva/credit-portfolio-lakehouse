# =============================================================================
# Prata: SCR.data limpo, tipado e validado
# Lê a bronze de forma incremental (streaming) e aplica regras de qualidade.
# =============================================================================

from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Colunas de valor (R$): na fonte vêm como texto com vírgula decimal ("160045,81")
COLUNAS_VALOR = [
    "a_vencer_ate_90_dias", "a_vencer_de_91_ate_360_dias", "a_vencer_de_361_ate_1080_dias",
    "a_vencer_de_1081_ate_1800_dias", "a_vencer_de_1801_ate_5400_dias", "a_vencer_acima_de_5400_dias",
    "carteira_a_vencer", "vencido_de_15_ate_90_dias", "vencido_acima_de_90_dias", "carteira_vencida",
    "carteira_ativa", "carteira_inadimplencia", "ativo_problematico",
]
COLUNAS_TEXTO = ["uf", "segmento", "cliente", "cnae_ocupacao", "porte", "modalidade",
                 "submodalidade", "origem", "indexador"]


@dp.table(
    name="workspace.prata.scr_operacoes",
    comment="Operações de crédito do SCR.data (Banco Central), tipadas e validadas. Uma linha por recorte e mês.",
)
@dp.expect_or_drop("data_base_preenchida", "data_base IS NOT NULL")
@dp.expect_or_drop("tipo_de_cliente_valido", "cliente IN ('PF', 'PJ')")
@dp.expect("carteira_nao_negativa", "carteira_ativa >= 0")
@dp.expect("carteira_fecha", "abs(carteira_ativa - (carteira_a_vencer + carteira_vencida)) <= 1")
def scr_operacoes():
    df = spark.readStream.table("workspace.bronze.scr_operacoes")

    # Valores: tira separador de milhar (se houver), troca vírgula por ponto e converte
    for c in COLUNAS_VALOR:
        df = df.withColumn(
            c, F.regexp_replace(F.regexp_replace(F.col(c), r"\.", ""), ",", ".").cast("decimal(20,2)")
        )

    for c in COLUNAS_TEXTO:
        df = df.withColumn(c, F.trim(F.col(c)))

    operacoes = F.col("numero_de_operacoes").cast("bigint")
    return (
        df.withColumn("data_base", F.to_date("data_base"))
          # -1 é um código da fonte, sem explicação na metodologia: vira "não informado"
          .withColumn("operacoes_nao_informadas", operacoes == -1)
          .withColumn("numero_de_operacoes", F.when(operacoes == -1, None).otherwise(operacoes))
          .withColumnRenamed("_arquivo", "arquivo_origem")
          .withColumnRenamed("_data_ingestao", "data_ingestao")
    )
