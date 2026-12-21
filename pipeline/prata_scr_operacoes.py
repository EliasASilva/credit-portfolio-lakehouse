# =============================================================================
# Prata: SCR.data limpo, tipado e validado
# Lê a bronze de forma incremental (streaming) e aplica regras de qualidade.
# Toda linha que falha em alguma regra também vai para a quarentena, com o nome
# das regras que falharam, para a qualidade ficar auditável linha a linha.
# =============================================================================

from functools import reduce

from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE = "workspace.bronze.scr_operacoes"

# Colunas de valor (R$): na fonte vêm como texto com vírgula decimal ("160045,81")
COLUNAS_VALOR = [
    "a_vencer_ate_90_dias", "a_vencer_de_91_ate_360_dias", "a_vencer_de_361_ate_1080_dias",
    "a_vencer_de_1081_ate_1800_dias", "a_vencer_de_1801_ate_5400_dias", "a_vencer_acima_de_5400_dias",
    "carteira_a_vencer", "vencido_de_15_ate_90_dias", "vencido_acima_de_90_dias", "carteira_vencida",
    "carteira_ativa", "carteira_inadimplencia", "ativo_problematico",
]
COLUNAS_TEXTO = ["uf", "segmento", "cliente", "cnae_ocupacao", "porte", "modalidade",
                 "submodalidade", "origem", "indexador"]

# Regras de qualidade: nome → condição SQL que a linha precisa cumprir.
# Bloqueantes: a linha NÃO entra na prata (fica só na quarentena, marcada como descartada).
REGRAS_BLOQUEANTES = {
    "data_base_preenchida": "data_base IS NOT NULL",                                 # completude
    "tipo_de_cliente_valido": "cliente IS NOT NULL AND cliente IN ('PF', 'PJ')",     # domínio
}
# Alerta: a linha entra na prata (é assim que a fonte publicou) e uma cópia vai para a quarentena.
REGRAS_ALERTA = {
    "carteira_nao_negativa": "carteira_ativa >= 0",                                             # consistência
    "carteira_fecha": "abs(carteira_ativa - (carteira_a_vencer + carteira_vencida)) <= 1",     # consistência
    "data_base_no_periodo": "data_base BETWEEN DATE'2019-01-01' AND current_date()",            # temporalidade
}


def tipar(df):
    """Converte a bronze (tudo texto) nos tipos certos. Usada pela prata e pela quarentena."""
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


def cumpre(condicao):
    """Verdadeiro só quando a regra é cumprida. Valor vazio (NULL) conta como falha."""
    return F.coalesce(F.expr(condicao), F.lit(False))


@dp.table(
    name="workspace.prata.scr_operacoes",
    comment="Operações de crédito do SCR.data (Banco Central), tipadas e validadas. Uma linha por recorte e mês.",
)
@dp.expect_all_or_drop(REGRAS_BLOQUEANTES)
@dp.expect_all(REGRAS_ALERTA)
def scr_operacoes():
    return tipar(spark.readStream.table(BRONZE))


@dp.table(
    name="workspace.prata.scr_operacoes_quarentena",
    comment="Quarentena da prata: linhas da bronze que falharam em alguma regra de qualidade, com as regras "
            "que falharam (regras_violadas). descartada = true: a linha não entrou na prata (regra bloqueante); "
            "false: entrou na prata com alerta. Bronze = prata + linhas descartadas.",
)
def scr_operacoes_quarentena():
    regras = {**REGRAS_BLOQUEANTES, **REGRAS_ALERTA}
    falhas = [F.when(~cumpre(condicao), F.lit(nome)) for nome, condicao in regras.items()]
    passa_bloqueantes = reduce(lambda a, b: a & b, [cumpre(c) for c in REGRAS_BLOQUEANTES.values()])
    return (
        tipar(spark.readStream.table(BRONZE))
        .withColumn("regras_violadas", F.array_compact(F.array(*falhas)))
        .where(F.size("regras_violadas") > 0)
        .withColumn("descartada", ~passa_bloqueantes)
        .withColumn("data_quarentena", F.current_timestamp())
    )
