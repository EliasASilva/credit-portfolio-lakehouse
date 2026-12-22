# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Testes de dados e reconciliação
# MAGIC
# MAGIC Roda no **final do job mensal** e confere se os números fecham de ponta a ponta.
# MAGIC Cada teste é uma consulta SQL que conta **quantas violações** existem: **0 = passou**.
# MAGIC
# MAGIC - Os testes são organizados por **categoria**: ingestão, qualidade, temporal, financeira, modelagem, ECL,
# MAGIC   cenários, reforma e comparação com os bancos (IF.data).
# MAGIC - Todo resultado é gravado em `workspace.risco.testes_dados_log` (**auditoria histórica**): uma linha por teste
# MAGIC   e execução, com a tabela de origem e a de destino e, nas reconciliações, os dois valores comparados.
# MAGIC - A visão `workspace.risco.auditoria_reconciliacao` mostra a situação de cada teste e, se ele está falhando,
# MAGIC   **desde quando** (a primeira execução com falha depois da última que passou).
# MAGIC - Se **qualquer** teste falhar, o notebook termina com erro → a tarefa fica vermelha → o job avisa por e-mail.
# MAGIC
# MAGIC Por que isso importa: os *expectations* do pipeline olham **linha a linha** (uma data vazia, um valor
# MAGIC negativo). Os testes daqui olham **entre tabelas e camadas**: se a ouro soma o mesmo que a prata,
# MAGIC se os estágios do ECL somam a carteira, se os dados estão atualizados. Em banco, isso é **reconciliação**.

# COMMAND ----------

from datetime import datetime, timezone

from pyspark.sql import functions as F

LOG = "workspace.risco.testes_dados_log"
AUDITORIA = "workspace.risco.auditoria_reconciliacao"
TOLERANCIA = 1.0          # R$ 1 de diferença aceita em somas (arredondamentos)
DIAS_MAXIMOS_SEM_DADO = 120   # o SCR.data sai com ~1 a 2 meses de atraso; mais que 4 meses é sinal de problema
LIMITE_QUARENTENA = 0.001     # até 0,1% das linhas da bronze na quarentena; mais que isso é queda de qualidade
SALTO_MAXIMO_CARTEIRA = 0.10  # a carteira total muda ~1% ao mês; mais de 10% de um mês para o outro é suspeito
TOLERANCIA_CENARIOS = 0.005   # ECL oficial a menos de 0,5% da média ponderada dos ECLs por cenário
DIAS_MAXIMOS_IFDATA = 240     # o IF.data sai ~3 meses depois do fim do trimestre; mais de 8 meses é atraso anormal
MINIMO_CARTEIRA_LIGADA = 0.95 # parte da carteira de cada banco que precisa achar uma modalidade do SCR

# COMMAND ----------

# MAGIC %md
# MAGIC ## Os testes
# MAGIC Cada teste: categoria, tabela de origem, tabela de destino, descrição e um SQL.
# MAGIC O SQL devolve **o número de violações** na 1ª coluna. Nas reconciliações, devolve também
# MAGIC o valor da origem e o do destino (2ª e 3ª colunas), que ficam gravados na auditoria.

# COMMAND ----------

def pct(valor, casas=1):
    """0.001 → '0,1%' (vírgula decimal, como no resto do projeto)."""
    return f"{valor:.{casas}%}".replace(".", ",")

def teste(categoria, origem, destino, descricao, sql):
    return {"categoria": categoria, "origem": origem, "destino": destino, "descricao": descricao, "sql": sql}

BRONZE = "workspace.bronze.scr_operacoes"
PRATA = "workspace.prata.scr_operacoes"
QUARENTENA = "workspace.prata.scr_operacoes_quarentena"
IFDATA_CREDITO = "workspace.prata.ifdata_credito_instituicao"
IFDATA_BANCOS = "workspace.prata.ifdata_bancos_comparacao"
COMPARACAO = "workspace.risco.comparacao_bancos"
COMPARACAO_MODALIDADE = "workspace.risco.comparacao_bancos_modalidade"

TESTES = {
    # ---------- Ingestão: o que entrou na bronze chegou inteiro ----------
    "prata_tem_todas_as_linhas_da_bronze": teste("ingestao", BRONZE, PRATA,
        "Toda linha da bronze está na prata ou na quarentena como descartada (bronze = prata + descartadas)",
        f"""SELECT abs(b.n - (p.n + q.n)), b.n, p.n + q.n
            FROM (SELECT count(*) AS n FROM {BRONZE}) b
            CROSS JOIN (SELECT count(*) AS n FROM {PRATA}) p
            CROSS JOIN (SELECT count(*) AS n FROM {QUARENTENA} WHERE descartada) q"""),

    "prata_tem_todos_os_meses_da_bronze": teste("ingestao", BRONZE, PRATA,
        "Todo arquivo mensal da bronze chegou à prata",
        f"""SELECT count(*) FROM (
             SELECT DISTINCT _arquivo FROM {BRONZE}
             EXCEPT
             SELECT DISTINCT arquivo_origem FROM {PRATA})"""),

    "bronze_um_arquivo_por_mes": teste("ingestao", BRONZE, BRONZE,
        "Nenhum mês foi carregado duas vezes na bronze (cada mês vem de um único arquivo)",
        f"""SELECT count(*) FROM (
              SELECT data_base FROM {BRONZE}
              GROUP BY data_base HAVING count(DISTINCT _arquivo) > 1)"""),

    # ---------- Qualidade: regras e unicidade ----------
    "quarentena_dentro_do_limite": teste("qualidade", BRONZE, QUARENTENA,
        f"No máximo {pct(LIMITE_QUARENTENA)} das linhas da bronze falham nas regras de qualidade (queda de qualidade)",
        f"""SELECT CASE WHEN q.n > b.n * {LIMITE_QUARENTENA} THEN 1 ELSE 0 END, b.n, q.n
            FROM (SELECT count(*) AS n FROM {BRONZE}) b
            CROSS JOIN (SELECT count(*) AS n FROM {QUARENTENA}) q"""),

    "ouro_sem_linhas_duplicadas": teste("qualidade", PRATA, "workspace.ouro.indicadores_modalidade",
        "Uma linha por mês, cliente e modalidade em indicadores_modalidade",
        """SELECT count(*) FROM (
              SELECT data_base, cliente, modalidade FROM workspace.ouro.indicadores_modalidade
              GROUP BY ALL HAVING count(*) > 1)"""),

    # ---------- Temporal: períodos e atualização ----------
    "prata_sem_meses_faltando": teste("temporal", PRATA, PRATA,
        "Não falta nenhum mês entre o primeiro e o último da prata (ex.: nov/dez que não foram baixados)",
        f"""SELECT CAST(months_between(max(mes), min(mes)) AS INT) + 1 - count(*)
            FROM (SELECT DISTINCT trunc(data_base, 'MM') AS mes FROM {PRATA})"""),

    "dados_atualizados": teste("temporal", PRATA, PRATA,
        f"O mês mais recente tem no máximo {DIAS_MAXIMOS_SEM_DADO} dias",
        f"""SELECT CASE WHEN datediff(current_date(), max(data_base)) > {DIAS_MAXIMOS_SEM_DADO}
                        THEN 1 ELSE 0 END
            FROM {PRATA}"""),

    "macro_atualizada": teste("temporal", PRATA, "workspace.risco.macro_mensal",
        "A tabela de economia tem Selic preenchida no mês mais recente da carteira",
        f"""SELECT CASE WHEN count(*) = 1 THEN 0 ELSE 1 END
            FROM workspace.risco.macro_mensal
            WHERE data_base = (SELECT max(data_base) FROM {PRATA})
              AND selic IS NOT NULL"""),

    # ---------- Financeira: saldos e exposição ----------
    "ouro_soma_igual_a_prata": teste("financeira", PRATA, "workspace.ouro.portfolio_mensal",
        "Em cada mês, a carteira da ouro (portfolio_mensal) soma o mesmo que a prata",
        f"""SELECT count_if(p.prata IS NULL OR o.ouro IS NULL OR abs(p.prata - o.ouro) > {TOLERANCIA}),
                   sum(p.prata), sum(o.ouro)
            FROM (SELECT data_base, sum(carteira_ativa) AS prata FROM {PRATA} GROUP BY data_base) p
            FULL JOIN (
              SELECT data_base, sum(carteira_ativa) AS ouro FROM workspace.ouro.portfolio_mensal GROUP BY data_base) o
            USING (data_base)"""),

    "ouro_taxas_entre_0_e_1": teste("financeira", PRATA, "workspace.ouro.indicadores_modalidade",
        "Taxas de inadimplência e ativo problemático ficam entre 0% e 100%",
        """SELECT count(*) FROM workspace.ouro.indicadores_modalidade
            WHERE taxa_inadimplencia NOT BETWEEN 0 AND 1
               OR taxa_ativo_problematico NOT BETWEEN 0 AND 1"""),

    "carteira_sem_salto_no_mes": teste("financeira", "workspace.ouro.portfolio_mensal",
        "workspace.ouro.portfolio_mensal",
        f"A carteira total do último mês muda no máximo {pct(SALTO_MAXIMO_CARTEIRA, 0)} em relação ao mês anterior "
        "(mudança inesperada na distribuição dos dados)",
        f"""WITH m AS (SELECT data_base, sum(carteira_ativa) AS carteira
                       FROM workspace.ouro.portfolio_mensal GROUP BY data_base),
                 u AS (SELECT data_base, carteira FROM m ORDER BY data_base DESC LIMIT 1)
            SELECT CASE WHEN a.carteira IS NULL OR abs(u.carteira / a.carteira - 1) > {SALTO_MAXIMO_CARTEIRA}
                        THEN 1 ELSE 0 END,
                   a.carteira, u.carteira
            FROM u LEFT JOIN m a ON a.data_base = last_day(add_months(u.data_base, -1))"""),

    # ---------- Modelagem: resultados do modelo de PD ----------
    "pd_dentro_dos_limites": teste("modelagem", "workspace.risco.ecl_base", "workspace.risco.ecl_segmento",
        "PD de 12 meses entre o piso (0,05%) e 100%, e PD vida toda ≥ PD de 12 meses",
        """SELECT count(*) FROM workspace.risco.ecl_segmento
            WHERE pd_12m < 0.0005 OR pd_12m > 1 OR pd_vida_toda < pd_12m - 1e-9"""),

    # ---------- ECL: componentes e valores ----------
    "ecl_usa_o_ultimo_mes": teste("ecl", "workspace.risco.ecl_base", "workspace.risco.ecl_segmento",
        "O ECL foi calculado para o mês mais recente da base de risco",
        """SELECT CASE WHEN (SELECT max(data_base) FROM workspace.risco.ecl_segmento)
                          = (SELECT max(data_base) FROM workspace.risco.ecl_base) THEN 0 ELSE 1 END"""),

    "ecl_estagios_somam_a_carteira": teste("ecl", "workspace.risco.ecl_segmento", "workspace.risco.ecl_segmento",
        "Estágio 1 + 2 + 3 = carteira ativa, em cada segmento",
        f"""SELECT count_if(abs(ead_estagio_1 + ead_estagio_2 + ead_estagio_3 - carteira_ativa) > {TOLERANCIA}),
                   sum(carteira_ativa), sum(ead_estagio_1 + ead_estagio_2 + ead_estagio_3)
            FROM workspace.risco.ecl_segmento"""),

    "ecl_carteira_igual_a_base": teste("ecl", "workspace.risco.ecl_base", "workspace.risco.ecl_segmento",
        "A carteira do ECL soma o mesmo que a base de risco no último mês",
        f"""SELECT CASE WHEN abs(b.carteira - e.carteira) > {TOLERANCIA} THEN 1 ELSE 0 END, b.carteira, e.carteira
            FROM (SELECT sum(carteira_ativa) AS carteira FROM workspace.risco.ecl_base
                  WHERE data_base = (SELECT max(data_base) FROM workspace.risco.ecl_base) AND carteira_ativa > 0) b
            CROSS JOIN (SELECT sum(carteira_ativa) AS carteira FROM workspace.risco.ecl_segmento) e"""),

    "ecl_nunca_maior_que_a_carteira": teste("ecl", "workspace.risco.ecl_segmento", "workspace.risco.ecl_segmento",
        "A perda esperada nunca passa do valor emprestado (cobertura entre 0% e 100%)",
        """SELECT count(*) FROM workspace.risco.ecl_segmento
            WHERE ecl_total < 0 OR ecl_total > carteira_ativa + 1"""),

    # ---------- Cenários: ponderações e resultados ----------
    "cenarios_em_ordem": teste("cenarios", "workspace.risco.ecl_cenarios", "workspace.risco.ecl_cenarios",
        "Para PF e PJ: otimista ≤ base ≤ pessimista, e o ponderado fica entre otimista e pessimista",
        """SELECT count(*) FROM (
              SELECT cliente,
                     max(CASE WHEN cenario = 'otimista'   THEN ecl_bi END) AS otimista,
                     max(CASE WHEN cenario = 'base'       THEN ecl_bi END) AS base,
                     max(CASE WHEN cenario = 'pessimista' THEN ecl_bi END) AS pessimista,
                     max(CASE WHEN cenario = 'ponderado'  THEN ecl_bi END) AS ponderado
              FROM workspace.risco.ecl_cenarios GROUP BY cliente)
            WHERE NOT (otimista <= base AND base <= pessimista
                       AND ponderado BETWEEN otimista AND pessimista)"""),

    "cenarios_pesos_somam_100": teste("cenarios", "workspace.risco.cenarios_controle",
        "workspace.risco.cenarios_controle",
        "No mês do ECL, PF e PJ têm os 3 cenários, cada peso entre 0 e 1 e os pesos somam 100%",
        """SELECT CASE WHEN count(*) < 2 THEN 1
                       ELSE count_if(n <> 3 OR abs(soma - 1) > 1e-9 OR menor < 0 OR maior > 1) END,
                   2, count(*)
            FROM (SELECT cliente, count(*) AS n, sum(peso) AS soma, min(peso) AS menor, max(peso) AS maior
                  FROM workspace.risco.cenarios_controle
                  WHERE data_referencia = (SELECT max(data_base) FROM workspace.risco.ecl_segmento)
                  GROUP BY cliente)"""),

    "ecl_ponderado_perto_da_media_dos_cenarios": teste("cenarios", "workspace.risco.ecl_cenarios",
        "workspace.risco.ecl_cenarios",
        f"O ECL oficial (PD com o fator ponderado) fica a menos de {pct(TOLERANCIA_CENARIOS)} da média dos ECLs "
        "de cada cenário ponderada pelos pesos",
        f"""SELECT count_if(abs(o.ecl_bi / m.ecl_bi - 1) > {TOLERANCIA_CENARIOS}) + CASE WHEN count(*) < 2 THEN 1 ELSE 0 END,
                   sum(m.ecl_bi), sum(o.ecl_bi)
            FROM (SELECT c.cliente, sum(c.ecl_bi * k.peso) AS ecl_bi
                  FROM workspace.risco.ecl_cenarios c
                  JOIN workspace.risco.cenarios_controle k
                    ON k.cliente = c.cliente AND k.cenario = c.cenario
                   AND k.data_referencia = (SELECT max(data_base) FROM workspace.risco.ecl_segmento)
                  GROUP BY c.cliente) m
            JOIN (SELECT cliente, ecl_bi FROM workspace.risco.ecl_cenarios WHERE cenario = 'ponderado') o
              USING (cliente)"""),

    # ---------- Reforma tributária: camada separada, que não mexe no ECL oficial ----------
    "reforma_premissas_documentadas": teste("reforma", "workspace.risco.premissas_reforma",
        "workspace.risco.premissas_reforma",
        "Toda premissa da reforma tem fonte e status válido (aprovado, proposta ou hipotese)",
        """SELECT count(*) FROM workspace.risco.premissas_reforma
            WHERE fonte IS NULL OR trim(fonte) = '' OR status NOT IN ('aprovado', 'proposta', 'hipotese')"""),

    "reforma_pf_sem_repasse_igual_ao_oficial": teste("reforma", "workspace.risco.ecl_segmento",
        "workspace.risco.reforma_ecl",
        "Sem repasse do imposto ao juro, o ECL da PF no cenário da reforma é igual ao oficial",
        """SELECT count(*) FROM workspace.risco.reforma_ecl
            WHERE cliente = 'PF' AND cenario_repasse = 'repasse_zero' AND abs(diferenca_bi) > 1e-6"""),

    "reforma_setores_fecham_com_ecl_pj": teste("reforma", "workspace.risco.ecl_segmento",
        "workspace.risco.reforma_ecl_setor",
        "O ECL PJ reconstruído por setor fica a menos de 1% do ECL PJ oficial",
        """SELECT CASE WHEN abs(s.ecl / o.ecl - 1) < 0.01 THEN 0 ELSE 1 END, o.ecl, s.ecl
            FROM (SELECT sum(ecl_base_bi) AS ecl FROM workspace.risco.reforma_ecl_setor
                  WHERE cenario = 'base') s
            CROSS JOIN (SELECT sum(ecl_total) / 1e9 AS ecl FROM workspace.risco.ecl_segmento
                        WHERE cliente = 'PJ') o"""),
    # ---------- Comparação com os bancos: IF.data × ECL do projeto (notebooks 10 e 11) ----------
    "ifdata_atualizado": teste("comparacao", IFDATA_CREDITO, IFDATA_CREDITO,
        f"O trimestre mais recente do IF.data terminou há no máximo {DIAS_MAXIMOS_IFDATA} dias",
        f"""SELECT CASE WHEN datediff(current_date(), last_day(to_date(max(ano_mes), 'yyyyMM')))
                        > {DIAS_MAXIMOS_IFDATA} THEN 1 ELSE 0 END
            FROM {IFDATA_CREDITO}"""),

    "comparacao_usa_o_ultimo_trimestre": teste("comparacao", IFDATA_CREDITO, COMPARACAO,
        "A comparação usa o trimestre mais recente do IF.data que já está na prata",
        f"""SELECT CASE WHEN (SELECT max(trimestre_ifdata) FROM {COMPARACAO})
                          = (SELECT max(ano_mes) FROM {IFDATA_CREDITO}) THEN 0 ELSE 1 END"""),

    "comparacao_usa_o_ecl_recente": teste("comparacao", "workspace.risco.ecl_segmento", COMPARACAO,
        "A comparação usa o ECL do mês mais recente ou do mês anterior (ela roda alguns dias depois do job mensal)",
        f"""SELECT CASE WHEN months_between((SELECT max(data_base) FROM workspace.risco.ecl_segmento),
                                         (SELECT max(mes_ecl) FROM {COMPARACAO})) BETWEEN 0 AND 1.5
                        THEN 0 ELSE 1 END"""),

    "comparacao_tem_todos_os_bancos": teste("comparacao", IFDATA_BANCOS, COMPARACAO,
        "Todo banco escolhido no IF.data aparece na comparação com provisão e cobertura esperada",
        f"""SELECT abs(b.n - c.n), b.n, c.n
            FROM (SELECT count(DISTINCT banco) AS n FROM {IFDATA_BANCOS}
                  WHERE ano_mes = (SELECT max(trimestre_ifdata) FROM {COMPARACAO})) b
            CROSS JOIN (SELECT count(*) AS n FROM {COMPARACAO}
                        WHERE tipo = 'banco' AND perda_esperada IS NOT NULL
                          AND cobertura_esperada_mix IS NOT NULL) c"""),

    "comparacao_provisao_igual_ao_ifdata": teste("comparacao", IFDATA_CREDITO, COMPARACAO,
        "A provisão de todas as instituições na comparação soma o mesmo que o IF.data na prata, no mesmo trimestre",
        f"""SELECT CASE WHEN p.provisao IS NULL OR abs(p.provisao - c.provisao) > {TOLERANCIA} THEN 1 ELSE 0 END,
                   p.provisao, c.provisao
            FROM (SELECT perda_esperada AS provisao FROM {COMPARACAO}
                  WHERE nome = 'Todas as instituições (IF.data)') c
            CROSS JOIN (SELECT sum(perda_esperada) AS provisao FROM {IFDATA_CREDITO}
                        WHERE ano_mes = (SELECT max(trimestre_ifdata) FROM {COMPARACAO})) p"""),

    "comparacao_mix_igual_as_modalidades": teste("comparacao", COMPARACAO_MODALIDADE, COMPARACAO,
        "A cobertura esperada de cada banco é a perda esperada das modalidades ÷ a carteira delas",
        f"""SELECT count_if(c.cobertura_esperada_mix IS NULL OR m.carteira IS NULL
                            OR abs(m.perda / m.carteira - c.cobertura_esperada_mix) > 1e-9),
                   sum(m.perda / m.carteira), sum(c.cobertura_esperada_mix)
            FROM (SELECT banco, sum(perda_esperada_pelo_mix) AS perda, sum(carteira) AS carteira
                  FROM {COMPARACAO_MODALIDADE} GROUP BY banco) m
            FULL JOIN (SELECT nome AS banco, cobertura_esperada_mix FROM {COMPARACAO} WHERE tipo = 'banco') c
            USING (banco)"""),

    "comparacao_coberturas_validas": teste("comparacao", COMPARACAO, COMPARACAO,
        f"Coberturas entre 0% e 100% e pelo menos {pct(MINIMO_CARTEIRA_LIGADA, 0)} da carteira de cada banco "
        "ligada a uma modalidade do SCR",
        f"""SELECT count(*) FROM {COMPARACAO}
            WHERE cobertura_declarada NOT BETWEEN 0 AND 1
               OR cobertura_esperada_mix NOT BETWEEN 0 AND 1
               OR (tipo = 'banco' AND (pct_carteira_ligada IS NULL
                                       OR pct_carteira_ligada < {MINIMO_CARTEIRA_LIGADA}))"""),
}
print(f"{len(TESTES)} testes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rodar, mostrar e gravar na auditoria

# COMMAND ----------

def numero(valor):
    return None if valor is None else float(valor)

execucao = datetime.now(timezone.utc)
resultados = []

for nome, t in TESTES.items():
    origem = destino = None
    try:
        linha = spark.sql(t["sql"]).first()
        violacoes = int(linha[0] or 0)
        if len(linha) >= 3:
            origem, destino = numero(linha[1]), numero(linha[2])
        erro = None
    except Exception as e:          # um teste que nem consegue rodar também é falha
        violacoes, erro = -1, str(e)[:500]
    diferenca = None if origem is None or destino is None else destino - origem
    resultados.append((execucao, t["categoria"], t["destino"].split(".")[1], nome, t["descricao"],
                       t["origem"], t["destino"], violacoes, origem, destino, diferenca, violacoes == 0, erro))

log = spark.createDataFrame(
    resultados,
    "execucao timestamp, categoria string, camada string, teste string, descricao string, "
    "tabela_origem string, tabela_destino string, violacoes long, valor_origem double, valor_destino double, "
    "diferenca double, passou boolean, erro string",
)
# mergeSchema: as colunas novas (categoria, origem, destino, valores) entram sem apagar o histórico antigo
log.write.mode("append").option("mergeSchema", "true").saveAsTable(LOG)

display(log.select("categoria", "teste", "violacoes", "passou", "valor_origem", "valor_destino",
                   "descricao", "erro")
           .orderBy(F.col("passou"), "categoria"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Visão de auditoria: situação de cada teste e desde quando falha

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {AUDITORIA}
COMMENT 'Auditoria dos testes de reconciliação: situação de cada teste na última execução, a última vez que passou
 e, se está falhando, desde quando (primeira execução com falha depois da última que passou). Fonte: {LOG}.'
AS
WITH resumo AS (
  SELECT teste,
         max(execucao)                              AS ultima_execucao,
         max(CASE WHEN passou THEN execucao END)    AS ultima_vez_que_passou,
         count(*)                                   AS execucoes,
         count_if(NOT passou)                       AS execucoes_com_falha
  FROM {LOG}
  GROUP BY teste
),
falhas AS (
  SELECT l.teste, min(l.execucao) AS falhando_desde
  FROM {LOG} l JOIN resumo r ON r.teste = l.teste
  WHERE NOT l.passou AND l.execucao > coalesce(r.ultima_vez_que_passou, TIMESTAMP'1900-01-01')
  GROUP BY l.teste
)
SELECT u.categoria, r.teste, u.descricao, u.tabela_origem, u.tabela_destino,
       u.passou AS passou_na_ultima, u.violacoes, u.valor_origem, u.valor_destino, u.diferenca,
       r.ultima_execucao, r.ultima_vez_que_passou, f.falhando_desde,
       r.execucoes, r.execucoes_com_falha
FROM resumo r
JOIN {LOG} u ON u.teste = r.teste AND u.execucao = r.ultima_execucao
LEFT JOIN falhas f ON f.teste = r.teste
""")

display(spark.table(AUDITORIA).orderBy(F.col("passou_na_ultima"), "categoria", "teste"))

# COMMAND ----------

falhas = [r[3] for r in resultados if not r[11]]
print(f"{len(resultados) - len(falhas)} de {len(resultados)} testes passaram.")

if falhas:
    raise AssertionError(f"Testes de dados falharam: {', '.join(falhas)}")
