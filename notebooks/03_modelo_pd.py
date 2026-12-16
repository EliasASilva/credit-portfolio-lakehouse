# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Modelo de PD com MLflow (fase 2: ECL) — versão 2
# MAGIC
# MAGIC Objetivo: prever a **taxa de inadimplência 12 meses à frente** de cada segmento
# MAGIC (proxy da **PD de 12 meses**, usada no estágio 1 do ECL).
# MAGIC
# MAGIC **O que mudou da versão 1 para a 2** (e por quê):
# MAGIC - Na v1, nenhum modelo bateu a referência ingênua ("daqui a 12 meses vai estar igual a hoje"), e todos
# MAGIC   **erraram para baixo** (~ −1,1 ponto percentual): a inadimplência subiu em 2025–2026 e os modelos só
# MAGIC   olhavam para a própria carteira.
# MAGIC - **Variáveis da economia** (Selic, IPCA, desemprego, atividade, comprometimento de renda), do notebook 02a.
# MAGIC - **Alvo = variação**: o modelo prevê quanto a inadimplência vai **mudar** em 12 meses. A previsão final é
# MAGIC   *taxa de hoje + variação prevista*. O modelo parte da referência ingênua e só aprende os ajustes.
# MAGIC - **Interações com PF**: a economia afeta pessoas e empresas de forma diferente (ex.: desemprego pesa mais no PF).
# MAGIC
# MAGIC Roteiro: base → treino/teste fora do tempo → referência → 3 candidatos no MLflow → campeão no Unity Catalog → backtest.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuração

# COMMAND ----------

import mlflow
import numpy as np
import pandas as pd
from mlflow import MlflowClient
from mlflow.models import infer_signature
from pyspark.sql import functions as F
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.impute import SimpleImputer
from sklearn.inspection import permutation_importance
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_absolute_error, mean_squared_error
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, OrdinalEncoder, StandardScaler

BASE = "workspace.risco.ecl_base"
MACRO = "workspace.risco.macro_mensal"
MODELO_UC = "workspace.risco.modelo_pd"
BACKTEST = "workspace.risco.pd_backtest"

CARTEIRA_MINIMA = 100e6
CATEGORICAS = ["cliente", "modalidade", "porte"]
NUMERICAS = [
    "taxa_inadimplencia", "taxa_atraso_curto", "taxa_ativo_problematico",
    "crescimento_12m", "variacao_inadimplencia_6m", "prazo_medio_meses", "log_carteira",
]
ALVO = "alvo_inadimplencia_12m"

MACRO_COLS = [c for c in spark.table(MACRO).columns if c != "data_base"]
MACRO_PF = [f"{c}_x_pf" for c in MACRO_COLS]     # interações: variável macro × (cliente é PF)
print("Variáveis macro:", MACRO_COLS)

usuario = spark.sql("SELECT current_user()").first()[0]
mlflow.set_experiment(f"/Users/{usuario}/ecl_modelo_pd")
mlflow.set_registry_uri("databricks-uc")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Carregar a base e juntar a economia do mesmo mês

# COMMAND ----------

def preparar(d):
    """Ajustes feitos igualmente no treino e no cálculo do ECL (notebook 04)."""
    d = d.copy()
    d["crescimento_12m"] = d["crescimento_12m"].clip(-1, 5)
    eh_pf = (d["cliente"] == "PF").astype(float)
    for c in MACRO_COLS:
        d[f"{c}_x_pf"] = d[c] * eh_pf
    return d

df = (
    spark.table(BASE)
    .where("tem_alvo AND crescimento_12m IS NOT NULL")
    .where(F.col("carteira_ativa") >= CARTEIRA_MINIMA)
    .join(spark.table(MACRO), "data_base", "left")
    .select(
        "data_base", *CATEGORICAS,
        *[F.col(c).cast("double").alias(c) for c in NUMERICAS + MACRO_COLS],
        F.col(ALVO).cast("double").alias(ALVO),
        F.col("carteira_ativa").cast("double").alias("carteira_ativa"),
    )
    .toPandas()
)
df["data_base"] = pd.to_datetime(df["data_base"])
df[ALVO] = df[ALVO].clip(0, 1)
df = preparar(df)
df["alvo_variacao"] = df[ALVO] - df["taxa_inadimplencia"]   # o que o modelo aprende

print(f"{len(df):,} linhas · {df[CATEGORICAS].drop_duplicates().shape[0]} segmentos · "
      f"{df.data_base.min():%m/%Y} a {df.data_base.max():%m/%Y}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Treino e teste **fora do tempo**
# MAGIC - **Teste:** os últimos 12 meses com alvo disponível.
# MAGIC - **Treino:** só meses cujo alvo (t + 12) já era conhecido antes do início do teste
# MAGIC   ("quarentena" de 12 meses, para o modelo não enxergar o período avaliado).

# COMMAND ----------

inicio_teste = df.data_base.max() - pd.DateOffset(months=11)
fim_treino = inicio_teste - pd.DateOffset(months=12)

treino = df[df.data_base < fim_treino].copy()
teste = df[df.data_base >= inicio_teste].copy()

peso_treino = np.sqrt(treino["carteira_ativa"])   # segmentos grandes pesam mais, sem dominar
peso_teste = teste["carteira_ativa"]              # na avaliação, o que importa é o R$

print(f"Treino: {treino.data_base.min():%m/%Y} a {treino.data_base.max():%m/%Y} ({len(treino):,} linhas)")
print(f"Teste:  {teste.data_base.min():%m/%Y} a {teste.data_base.max():%m/%Y} ({len(teste):,} linhas)")

# COMMAND ----------

def metricas(y, previsto, peso):
    """Erros medidos na TAXA (nível), não na variação, para comparar com a referência."""
    return {
        "mae": mean_absolute_error(y, previsto),
        "mae_ponderado": mean_absolute_error(y, previsto, sample_weight=peso),
        "rmse": mean_squared_error(y, previsto) ** 0.5,
        "vies_carteira_pp": (np.average(previsto, weights=peso) - np.average(y, weights=peso)) * 100,
    }

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Referência ingênua ("igual a hoje")

# COMMAND ----------

resultados = {}
previsoes_teste = teste[["data_base", *CATEGORICAS, "carteira_ativa", ALVO]].copy()

with mlflow.start_run(run_name="referencia_persistencia"):
    previsto = teste["taxa_inadimplencia"].clip(0, 1)
    m = metricas(teste[ALVO], previsto, peso_teste)
    mlflow.log_params({"modelo": "persistencia", "inicio_teste": f"{inicio_teste:%Y-%m}"})
    mlflow.log_metrics(m)
    resultados["referencia_persistencia"] = m
    previsoes_teste["previsto_referencia_persistencia"] = previsto.values

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Candidatos
# MAGIC | Candidato | Variáveis | Para quê |
# MAGIC |---|---|---|
# MAGIC | `ridge_sem_macro` | só a carteira | mostra o efeito de prever a variação, sem a economia |
# MAGIC | `ridge_com_macro` | carteira + economia + interações PF | linear, fácil de explicar |
# MAGIC | `gradient_boosting_com_macro` | carteira + economia | captura relações não lineares |
# MAGIC
# MAGIC Comparar `ridge_sem_macro` com `ridge_com_macro` mostra **quanto a economia ajuda**.

# COMMAND ----------

def ridge(numericas):
    return Pipeline([
        ("preparo", ColumnTransformer([
            ("categoricas", OneHotEncoder(handle_unknown="ignore"), CATEGORICAS),
            ("numericas", Pipeline([("vazios", SimpleImputer(strategy="median")),
                                    ("escala", StandardScaler())]), numericas),
        ])),
        ("modelo", Ridge(alpha=10.0)),
    ])

def gradient_boosting(numericas):
    return Pipeline([
        ("preparo", ColumnTransformer([
            ("categoricas", OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=-1,
                                           encoded_missing_value=-1), CATEGORICAS),
            ("numericas", "passthrough", numericas),
        ])),
        ("modelo", HistGradientBoostingRegressor(
            categorical_features=[0, 1, 2],
            learning_rate=0.03, max_iter=200, max_depth=3,
            min_samples_leaf=50, l2_regularization=5.0, random_state=42,
        )),
    ])

candidatos = {
    "ridge_sem_macro": (ridge(NUMERICAS), NUMERICAS),
    "ridge_com_macro": (ridge(NUMERICAS + MACRO_COLS + MACRO_PF), NUMERICAS + MACRO_COLS + MACRO_PF),
    "gradient_boosting_com_macro": (gradient_boosting(NUMERICAS + MACRO_COLS), NUMERICAS + MACRO_COLS),
}

# COMMAND ----------

for nome, (modelo, numericas) in candidatos.items():
    colunas = CATEGORICAS + numericas
    with mlflow.start_run(run_name=nome):
        modelo.fit(treino[colunas], treino["alvo_variacao"], modelo__sample_weight=peso_treino)
        previsto = np.clip(teste["taxa_inadimplencia"] + modelo.predict(teste[colunas]), 0, 1)
        m = metricas(teste[ALVO], previsto, peso_teste)

        mlflow.log_params({
            "modelo": nome, "alvo": "variacao_12m", "inicio_teste": f"{inicio_teste:%Y-%m}",
            "linhas_treino": len(treino), "n_variaveis": len(colunas), "carteira_minima": CARTEIRA_MINIMA,
            **{k: v for k, v in modelo.named_steps["modelo"].get_params().items()
               if isinstance(v, (int, float, str))},
        })
        mlflow.log_metrics(m)
        mlflow.sklearn.log_model(
            modelo, name="modelo",
            signature=infer_signature(teste[colunas], modelo.predict(teste[colunas])),
            input_example=teste[colunas].head(5),
        )
        resultados[nome] = m
        previsoes_teste[f"previsto_{nome}"] = previsto.values

comparacao = pd.DataFrame(resultados).T.sort_values("mae_ponderado")
display(comparacao.round(5).reset_index(names="modelo"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. O que o modelo mais usa? (importância por permutação)

# COMMAND ----------

melhor = comparacao.index[0]
print(f"Melhor no teste: {melhor}")

if melhor in candidatos:
    modelo, numericas = candidatos[melhor]
    colunas = CATEGORICAS + numericas
    imp = permutation_importance(modelo, teste[colunas], teste["alvo_variacao"], sample_weight=peso_teste,
                                 scoring="neg_mean_absolute_error", n_repeats=5, random_state=42)
    display(pd.DataFrame({"variavel": colunas, "piora_no_erro": imp.importances_mean})
              .sort_values("piora_no_erro", ascending=False).head(15))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Decisão: o modelo entra em produção?
# MAGIC **Regra:** um modelo só é registrado no Unity Catalog (alias **champion**) se bater a referência ingênua
# MAGIC no teste fora do tempo. Se nenhum bater, nada é registrado: os candidatos ficam no MLflow como
# MAGIC **desafiantes** documentados, e o ECL (notebook 04) usa a **taxa atual com ajuste por cenários**.
# MAGIC
# MAGIC Registrar o champion **não** troca a PD do ECL sozinho: passar a usá-lo no notebook 04 é uma decisão
# MAGIC separada, com revisão (como num comitê de modelos). Até lá, o ECL continua com a referência.
# MAGIC
# MAGIC **Resultado obtido (dez/2026):** nenhum candidato superou a persistência, nem com variáveis
# MAGIC macroeconômicas. Hipótese principal: em 2020–2021 a relação entre economia e inadimplência foi distorcida
# MAGIC por renegociações e programas emergenciais, e a janela de treino é curta para separar esse efeito.
# MAGIC Não foram feitas novas tentativas no mesmo período de teste, para não "viciar" a avaliação.

# COMMAND ----------

if melhor not in candidatos:
    print("Nenhum candidato superou a referência ingênua → nenhum modelo registrado.")
    print("O notebook 04 usa a taxa atual com ajuste prospectivo por cenários.")
    melhor_desafiante = comparacao.drop(index="referencia_persistencia").index[0]
    print(f"Melhor desafiante: {melhor_desafiante}")
else:
    melhor_desafiante = melhor
    final, numericas = candidatos[melhor]
    colunas = CATEGORICAS + numericas
    with mlflow.start_run(run_name=f"final_{melhor}"):
        final.fit(df[colunas], df["alvo_variacao"], modelo__sample_weight=np.sqrt(df["carteira_ativa"]))
        mlflow.log_params({"modelo": melhor, "alvo": "variacao_12m", "linhas_treino": len(df),
                           "treino_ate": f"{df.data_base.max():%Y-%m}"})
        mlflow.log_metrics({f"teste_{k}": v for k, v in resultados[melhor].items()})
        info = mlflow.sklearn.log_model(
            final, name="modelo",
            signature=infer_signature(df[colunas], final.predict(df[colunas])),
            input_example=df[colunas].head(5),
            registered_model_name=MODELO_UC,
        )
    MlflowClient().set_registered_model_alias(MODELO_UC, "champion", info.registered_model_version)
    print(f"Registrado {MODELO_UC} versão {info.registered_model_version} com alias 'champion'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Backtest para o dashboard

# COMMAND ----------

(spark.createDataFrame(previsoes_teste)
     .withColumn("data_base", F.to_date("data_base"))
     .write.mode("overwrite").option("overwriteSchema", "true")
     .saveAsTable(BACKTEST))

spark.sql(f"""COMMENT ON TABLE {BACKTEST} IS
  'Backtest do modelo de PD: taxa de inadimplência realizada 12 meses depois (alvo_inadimplencia_12m)
   versus o previsto por cada candidato, no período de teste fora do tempo.'""")

display(spark.sql(f"""
    SELECT data_base,
           round(sum(alvo_inadimplencia_12m * carteira_ativa) / sum(carteira_ativa), 4)            AS realizado,
           round(sum(previsto_referencia_persistencia * carteira_ativa) / sum(carteira_ativa), 4)  AS referencia,
           round(sum(previsto_{melhor_desafiante} * carteira_ativa) / sum(carteira_ativa), 4)      AS melhor_modelo
    FROM {BACKTEST}
    GROUP BY data_base ORDER BY data_base
"""))
