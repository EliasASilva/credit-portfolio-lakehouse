# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Testes de dados e reconciliação
# MAGIC
# MAGIC Roda no **final do job mensal** e confere se os números fecham de ponta a ponta.
# MAGIC Cada teste é uma consulta SQL que conta **quantas violações** existem: **0 = passou**.
# MAGIC
# MAGIC - Todos os resultados são gravados em `workspace.risco.testes_dados_log` (histórico de execuções).
# MAGIC - Se **qualquer** teste falhar, o notebook termina com erro → a tarefa fica vermelha → o job avisa por e-mail.
# MAGIC
# MAGIC Por que isso importa: os *expectations* do pipeline olham **linha a linha** (uma data vazia, um valor
# MAGIC negativo). Os testes daqui olham **entre tabelas e camadas**: se a ouro soma o mesmo que a prata,
# MAGIC se os estágios do ECL somam a carteira, se os dados estão atualizados. Em banco, isso é **reconciliação**.

# COMMAND ----------

from datetime import datetime, timezone

from pyspark.sql import functions as F

LOG = "workspace.risco.testes_dados_log"
TOLERANCIA = 1.0          # R$ 1 de diferença aceita em somas (arredondamentos)
DIAS_MAXIMOS_SEM_DADO = 120   # o SCR.data sai com ~1 a 2 meses de atraso; mais que 4 meses é sinal de problema

# COMMAND ----------

# MAGIC %md
# MAGIC ## Os testes
# MAGIC Cada item: nome → (camada, descrição, SQL que devolve o número de violações).

# COMMAND ----------

TESTES = {
    # ---------- Ingestão e prata ----------
    "prata_tem_todas_as_linhas_da_bronze": ("prata",
        "Nenhuma linha da bronze se perdeu na prata (o pipeline só descarta datas vazias ou cliente inválido)",
        """SELECT abs((SELECT count(*) FROM workspace.bronze.scr_operacoes)
                    - (SELECT count(*) FROM workspace.prata.scr_operacoes))"""),

    "prata_tem_todos_os_meses_da_bronze": ("prata",
        "Todo arquivo mensal da bronze chegou à prata",
        """SELECT count(*) FROM (
             SELECT DISTINCT _arquivo FROM workspace.bronze.scr_operacoes
             EXCEPT
             SELECT DISTINCT arquivo_origem FROM workspace.prata.scr_operacoes)"""),

    "prata_sem_meses_faltando": ("prata",
        "Não falta nenhum mês entre o primeiro e o último da prata (ex.: nov/dez que não foram baixados)",
        """SELECT CAST(months_between(max(mes), min(mes)) AS INT) + 1 - count(*)
            FROM (SELECT DISTINCT trunc(data_base, 'MM') AS mes FROM workspace.prata.scr_operacoes)"""),

    "bronze_um_arquivo_por_mes": ("prata",
        "Nenhum mês foi carregado duas vezes na bronze (cada mês vem de um único arquivo)",
        """SELECT count(*) FROM (
              SELECT data_base FROM workspace.bronze.scr_operacoes
              GROUP BY data_base HAVING count(DISTINCT _arquivo) > 1)"""),

    "dados_atualizados": ("prata",
        f"O mês mais recente tem no máximo {DIAS_MAXIMOS_SEM_DADO} dias",
        f"""SELECT CASE WHEN datediff(current_date(), max(data_base)) > {DIAS_MAXIMOS_SEM_DADO}
                        THEN 1 ELSE 0 END
            FROM workspace.prata.scr_operacoes"""),

    # ---------- Ouro ----------
    "ouro_soma_igual_a_prata": ("ouro",
        "Em cada mês, a carteira da ouro (portfolio_mensal) soma o mesmo que a prata",
        f"""SELECT count(*) FROM (
              SELECT data_base, sum(carteira_ativa) AS prata FROM workspace.prata.scr_operacoes GROUP BY data_base) p
            FULL JOIN (
              SELECT data_base, sum(carteira_ativa) AS ouro FROM workspace.ouro.portfolio_mensal GROUP BY data_base) o
            USING (data_base)
            WHERE p.prata IS NULL OR o.ouro IS NULL OR abs(p.prata - o.ouro) > {TOLERANCIA}"""),

    "ouro_taxas_entre_0_e_1": ("ouro",
        "Taxas de inadimplência e ativo problemático ficam entre 0% e 100%",
        """SELECT count(*) FROM workspace.ouro.indicadores_modalidade
            WHERE taxa_inadimplencia NOT BETWEEN 0 AND 1
               OR taxa_ativo_problematico NOT BETWEEN 0 AND 1"""),

    "ouro_sem_linhas_duplicadas": ("ouro",
        "Uma linha por mês, cliente e modalidade em indicadores_modalidade",
        """SELECT count(*) FROM (
              SELECT data_base, cliente, modalidade FROM workspace.ouro.indicadores_modalidade
              GROUP BY ALL HAVING count(*) > 1)"""),

    # ---------- Risco / ECL ----------
    "ecl_usa_o_ultimo_mes": ("risco",
        "O ECL foi calculado para o mês mais recente da base de risco",
        """SELECT CASE WHEN (SELECT max(data_base) FROM workspace.risco.ecl_segmento)
                          = (SELECT max(data_base) FROM workspace.risco.ecl_base) THEN 0 ELSE 1 END"""),

    "ecl_estagios_somam_a_carteira": ("risco",
        "Estágio 1 + 2 + 3 = carteira ativa, em cada segmento",
        f"""SELECT count(*) FROM workspace.risco.ecl_segmento
            WHERE abs(ead_estagio_1 + ead_estagio_2 + ead_estagio_3 - carteira_ativa) > {TOLERANCIA}"""),

    "ecl_carteira_igual_a_base": ("risco",
        "A carteira do ECL soma o mesmo que a base de risco no último mês",
        f"""SELECT CASE WHEN abs(
              (SELECT sum(carteira_ativa) FROM workspace.risco.ecl_segmento)
            - (SELECT sum(carteira_ativa) FROM workspace.risco.ecl_base
                WHERE data_base = (SELECT max(data_base) FROM workspace.risco.ecl_base) AND carteira_ativa > 0)
            ) > {TOLERANCIA} THEN 1 ELSE 0 END"""),

    "ecl_nunca_maior_que_a_carteira": ("risco",
        "A perda esperada nunca passa do valor emprestado (cobertura entre 0% e 100%)",
        """SELECT count(*) FROM workspace.risco.ecl_segmento
            WHERE ecl_total < 0 OR ecl_total > carteira_ativa + 1"""),

    "pd_dentro_dos_limites": ("risco",
        "PD de 12 meses entre o piso (0,05%) e 100%, e PD vida toda ≥ PD de 12 meses",
        """SELECT count(*) FROM workspace.risco.ecl_segmento
            WHERE pd_12m < 0.0005 OR pd_12m > 1 OR pd_vida_toda < pd_12m - 1e-9"""),

    "cenarios_em_ordem": ("risco",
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

    "macro_atualizada": ("risco",
        "A tabela de economia tem Selic preenchida no mês mais recente da carteira",
        """SELECT CASE WHEN count(*) = 1 THEN 0 ELSE 1 END
            FROM workspace.risco.macro_mensal
            WHERE data_base = (SELECT max(data_base) FROM workspace.prata.scr_operacoes)
              AND selic IS NOT NULL"""),

    "reforma_premissas_documentadas": ("reforma",
        "Toda premissa da reforma tem fonte e status válido (aprovado, proposta ou hipotese)",
        """SELECT count(*) FROM workspace.risco.premissas_reforma
            WHERE fonte IS NULL OR trim(fonte) = '' OR status NOT IN ('aprovado', 'proposta', 'hipotese')"""),

    "reforma_pf_sem_repasse_igual_ao_oficial": ("reforma",
        "Sem repasse do imposto ao juro, o ECL da PF no cenário da reforma é igual ao oficial",
        """SELECT count(*) FROM workspace.risco.reforma_ecl
            WHERE cliente = 'PF' AND cenario_repasse = 'repasse_zero' AND abs(diferenca_bi) > 1e-6"""),

    "reforma_setores_fecham_com_ecl_pj": ("reforma",
        "O ECL PJ reconstruído por setor fica a menos de 1% do ECL PJ oficial",
        """SELECT CASE WHEN abs(s.ecl / o.ecl - 1) < 0.01 THEN 0 ELSE 1 END
            FROM (SELECT sum(ecl_base_bi) AS ecl FROM workspace.risco.reforma_ecl_setor
                  WHERE cenario = 'base') s
            CROSS JOIN (SELECT sum(ecl_total) / 1e9 AS ecl FROM workspace.risco.ecl_segmento
                        WHERE cliente = 'PJ') o"""),
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rodar, mostrar e gravar

# COMMAND ----------

execucao = datetime.now(timezone.utc)
resultados = []

for nome, (camada, descricao, sql) in TESTES.items():
    try:
        violacoes = int(spark.sql(sql).first()[0] or 0)
        erro = None
    except Exception as e:          # um teste que nem consegue rodar também é falha
        violacoes, erro = -1, str(e)[:500]
    resultados.append((execucao, camada, nome, descricao, violacoes, violacoes == 0, erro))

log = spark.createDataFrame(
    resultados,
    "execucao timestamp, camada string, teste string, descricao string, violacoes long, passou boolean, erro string",
)
log.write.mode("append").saveAsTable(LOG)

display(log.select("camada", "teste", "violacoes", "passou", "descricao", "erro")
           .orderBy(F.col("passou"), "camada"))

# COMMAND ----------

falhas = [r[2] for r in resultados if not r[5]]
print(f"{len(resultados) - len(falhas)} de {len(resultados)} testes passaram.")

if falhas:
    raise AssertionError(f"Testes de dados falharam: {', '.join(falhas)}")
