# Databricks notebook source
# MAGIC %md
# MAGIC # 02a · Variáveis da economia (Banco Central – SGS)
# MAGIC
# MAGIC A versão 1 do modelo de PD olhava só para a própria carteira e **errou para baixo** quando a
# MAGIC inadimplência subiu em 2025–2026. O que muda o rumo da inadimplência é, em boa parte, a **economia**:
# MAGIC juros, emprego, inflação, endividamento das famílias.
# MAGIC
# MAGIC Este notebook baixa essas séries da API pública do Banco Central (SGS) e monta uma tabela mensal.
# MAGIC
# MAGIC **Cuidado com o "olhar para o futuro":** algumas séries são divulgadas com atraso (o desemprego de
# MAGIC março só sai no fim de abril). Para o modelo não usar uma informação que ainda não existia na data,
# MAGIC cada série é **defasada** pelo seu atraso de divulgação.
# MAGIC
# MAGIC **Limite de 10 anos da API:** o SGS recusa consultas de mais de 10 anos. Na primeira execução a série é
# MAGIC baixada desde 2017 e guardada em `macro_sgs_historico`; nas seguintes, a API só fornece os últimos 9 anos
# MAGIC e os anos mais antigos vêm do histórico guardado.
# MAGIC
# MAGIC **Se uma série falhar**, o notebook termina com erro antes de gravar: a `macro_mensal` anterior fica
# MAGIC como estava e o job avisa por e-mail. Assim o modelo de PD nunca treina, sem saber, com menos variáveis.
# MAGIC
# MAGIC Saídas: `workspace.risco.macro_mensal` e `workspace.risco.macro_sgs_historico`

# COMMAND ----------

from datetime import date

import pandas as pd
import requests

DESTINO = "workspace.risco.macro_mensal"
HISTORICO = "workspace.risco.macro_sgs_historico"   # valores já coletados, guardados como vieram da API
INICIO = date(2017, 1, 1)
JANELA_ANOS = 9   # a API recusa consultas de mais de 10 anos: pedimos só os últimos 9 e o resto vem do histórico

# nome: (código SGS, meses de defasagem até a divulgação, descrição)
SERIES = {
    "selic": (432, 0, "Meta Selic definida pelo Copom (% a.a.)"),
    "ipca_12m": (13522, 1, "IPCA acumulado em 12 meses (%)"),
    "desemprego": (24369, 2, "Taxa de desocupação – PNAD Contínua (%)"),
    "ibc_br": (24363, 2, "IBC-Br, prévia mensal do PIB (índice)"),
    "comprometimento_renda": (29034, 2, "Comprometimento de renda das famílias com o serviço de dívidas (%)"),
}

# COMMAND ----------

def baixar_serie(nome, codigo):
    """Baixa uma série do SGS e devolve o último valor de cada mês (índice = último dia do mês).

    A API recusa consultas de mais de 10 anos. Por isso:
    - na primeira vez (série ainda sem histórico), busca desde 2017, como sempre;
    - depois, busca só os últimos 9 anos e completa os anos mais antigos com o histórico guardado.
    """
    guardado = (spark.table(HISTORICO).where(f"serie = '{nome}'").select("data", "valor").toPandas()
                if spark.catalog.tableExists(HISTORICO) else pd.DataFrame(columns=["data", "valor"]))
    inicio = INICIO if guardado.empty else (pd.Timestamp.today() - pd.DateOffset(years=JANELA_ANOS)).date()

    url = (f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados"
           f"?formato=json&dataInicial={inicio:%d/%m/%Y}&dataFinal={date.today():%d/%m/%Y}")
    resposta = requests.get(url, timeout=60)
    resposta.raise_for_status()
    s = pd.DataFrame(resposta.json())
    s["data"] = pd.to_datetime(s["data"], dayfirst=True)
    s["valor"] = pd.to_numeric(s["valor"], errors="coerce")

    # Junta os anos antigos guardados (antes do início da consulta) com o que acabou de chegar da API
    antigos = guardado.assign(data=pd.to_datetime(guardado["data"]))
    antigos = antigos[antigos["data"] < pd.Timestamp(inicio)]
    s = s[["data", "valor"]]
    if not antigos.empty:
        s = pd.concat([antigos, s])
    s = s.sort_values("data")

    # Guarda a série completa para a próxima execução (troca só as linhas desta série)
    completa = spark.createDataFrame(s.assign(serie=nome, data=s["data"].dt.date)[["serie", "data", "valor"]],
                                     "serie string, data date, valor double")
    if spark.catalog.tableExists(HISTORICO):
        completa.write.mode("overwrite").option("replaceWhere", f"serie = '{nome}'").saveAsTable(HISTORICO)
    else:
        completa.write.saveAsTable(HISTORICO)

    s["mes"] = s["data"] + pd.offsets.MonthEnd(0)
    return s.groupby("mes")["valor"].last()

meses = pd.date_range("2017-01-01", pd.Timestamp.today(), freq="MS") + pd.offsets.MonthEnd(0)
macro = pd.DataFrame(index=meses)

falhas = []
for nome, (codigo, defasagem, descricao) in SERIES.items():
    try:
        serie = baixar_serie(nome, codigo).reindex(meses).ffill()
        ultimo = serie.dropna().iloc[-1]
        macro[nome] = serie.shift(defasagem)   # valor que já era conhecido no mês t
        print(f"✓ {nome:<24} SGS {codigo:<6} defasagem {defasagem}m · último valor {ultimo:.2f} · {descricao}")
    except Exception as erro:
        print(f"✗ {nome:<24} SGS {codigo:<6} NÃO baixada ({erro})")
        falhas.append(nome)

# Sem todas as séries, não grava nada: a tabela anterior continua valendo e a tarefa fica vermelha.
if falhas:
    raise RuntimeError(f"Séries do SGS não baixadas: {', '.join(falhas)}. macro_mensal não foi atualizada.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Variáveis derivadas
# MAGIC O que importa para a inadimplência futura costuma ser a **mudança** (os juros subiram muito?
# MAGIC a economia desacelerou?), e não só o nível.

# COMMAND ----------

if "selic" in macro:
    macro["selic_var_12m"] = macro["selic"] - macro["selic"].shift(12)
if "desemprego" in macro:
    macro["desemprego_var_12m"] = macro["desemprego"] - macro["desemprego"].shift(12)
if "ibc_br" in macro:
    macro["atividade_var_12m"] = macro["ibc_br"].pct_change(12, fill_method=None) * 100
    macro = macro.drop(columns="ibc_br")   # o índice em nível só cresce com o tempo; a variação é o que informa
if "comprometimento_renda" in macro:
    macro["comprometimento_renda_var_12m"] = macro["comprometimento_renda"] - macro["comprometimento_renda"].shift(12)

macro = macro.loc["2018-01-31":].round(4)
macro.index.name = "data_base"

(spark.createDataFrame(macro.reset_index())
     .selectExpr("to_date(data_base) AS data_base", *[f"`{c}`" for c in macro.columns])
     .write.mode("overwrite").option("overwriteSchema", "true")
     .saveAsTable(DESTINO))

spark.sql(f"""COMMENT ON TABLE {DESTINO} IS
  'Variáveis macroeconômicas mensais do Banco Central (SGS), já defasadas pelo atraso de divulgação:
   Selic, IPCA 12m, desemprego, atividade (IBC-Br) e comprometimento de renda das famílias, com variações de 12 meses.'""")

display(spark.table(DESTINO).orderBy("data_base", ascending=False).limit(15))
