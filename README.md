# Credit Portfolio Lakehouse: carteira de crédito do SFN e perda esperada (CMN 4.966) no Databricks

> Lakehouse no Databricks com os dados públicos de crédito do Banco Central (SCR.data):
> ingestão automatizada, pipeline declarativo com regras de qualidade, indicadores de portfólio,
> cálculo da perda esperada (ECL) nos 3 estágios da Resolução CMN 4.966, modelos de PD no MLflow,
> dashboard e um agente de IA (Genie) que responde perguntas em português.

![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD4?logo=delta&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-336791?logo=postgresql&logoColor=white)
![MLflow](https://img.shields.io/badge/MLflow-0194E2?logo=mlflow&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-1B3139)
![Genie](https://img.shields.io/badge/AI%2FBI_Genie-7B3FE4)

## Resumo

| | |
|---|---|
| **Problema** | Bancos precisam acompanhar a carteira de crédito todo mês, entender onde o risco está crescendo e provisionar a perda esperada pela Resolução CMN 4.966 (o IFRS 9 brasileiro, em vigor desde 2025). |
| **Dados** | [SCR.data](https://dadosabertos.bcb.gov.br/dataset/scr_data) (Banco Central): carteira de crédito de todo o Sistema Financeiro Nacional por mês, tipo de cliente, modalidade, porte, UF e segmento da instituição, desde jan/2019. Mais variáveis da economia pela API SGS (Selic, IPCA, desemprego, IBC-Br, comprometimento de renda). |
| **Engenharia** | Arquitetura medalhão em Delta Lake e Unity Catalog. Ingestão incremental, pipeline declarativo (Lakeflow) com *expectations*, 13 testes de reconciliação entre camadas, orquestração mensal com 6 tarefas e configuração como código (Asset Bundles). |
| **Risco** | ECL = PD × LGD × EAD por segmento, nos 3 estágios, com ajuste prospectivo por cenários calibrados na história e análise de sensibilidade. Modelos de PD testados fora do tempo e registrados no MLflow. |
| **Entrega** | Dashboard AI/BI, agente Genie com regras de negócio e tabelas documentadas no Unity Catalog, com linhagem de ponta a ponta. |

## Resultados

### Perda esperada (out/2026)

| | Carteira | Estágio 1 | Estágio 2 | Estágio 3 | **ECL** | **Cobertura** |
|---|---|---|---|---|---|---|
| **PF** | R$ 4.774 bi | 89,0% | 1,3% | 9,7% | **R$ 378,7 bi** | **7,9%** |
| **PJ** | R$ 2.984 bi | 92,6% | 0,6% | 6,8% | **R$ 166,0 bi** | **5,6%** |
| **Total** | R$ 7.758 bi | 90,4% | 1,0% | 8,6% | **R$ 544,6 bi** | **7,0%** |

- **Empréstimos PF** concentram metade do ECL do sistema (R$ 275 bi, cobertura de 17,8%).
- **Crédito imobiliário PF** tem R$ 1.467 bi de carteira e só 1% de cobertura: a garantia do imóvel reduz a perda.
- O **estágio 3** é só 8,6% da carteira, mas responde pela maior parte do ECL, porque ali a PD é 100%.

| Cenário | ECL PF | ECL PJ |
|---|---|---|
| Otimista (25%) | R$ 344,2 bi | R$ 139,5 bi |
| Base (50%) | R$ 377,5 bi | R$ 166,2 bi |
| Pessimista (25%) | R$ 415,3 bi | R$ 191,9 bi |
| **Ponderado (oficial)** | **R$ 378,7 bi** | **R$ 166,0 bi** |

### O que a carteira mostra

- A **inadimplência PF** ficou estável perto de 3,7% em 2024 e subiu de forma contínua a partir de 2025, chegando a cerca de 6,4% em out/2026. No mesmo período, o **comprometimento de renda das famílias** com dívidas subiu de 27,6% para 29% e a Selic chegou a 15%.
- Por segmento, as **fintechs** têm a maior inadimplência PF (acima de 20%), seguidas pelas financeiras; os bancos ficam perto de 6%.
- Entre as modalidades relevantes, a maior alta em 12 meses foi em **financiamentos rurais PF** (+3,0 p.p., para 8,75%).

### Modelo de PD: a referência venceu

O alvo é a inadimplência do segmento 12 meses à frente (proxy da PD de 12 meses). Teste **fora do tempo** (últimos 12 meses com alvo conhecido), com 12 meses de quarentena entre treino e teste:

| Modelo | MAE ponderado | RMSE | Viés na carteira |
|---|---|---|---|
| **Referência: "igual a hoje"** | **0,01266** | 0,04684 | −1,14 p.p. |
| Ridge, sem economia | 0,01269 | 0,04654 | −1,05 p.p. |
| Ridge, com economia | 0,01295 | 0,04643 | −1,07 p.p. |
| Gradient Boosting, com economia | 0,01334 | 0,04962 | −1,21 p.p. |

Nenhum modelo superou a persistência, nem com variáveis macroeconômicas. Pela regra de governança do projeto, **nenhum foi promovido a produção**: eles ficam no MLflow como desafiantes, e um job trimestral os reavalia. A PD do ECL usa a taxa atual com ajuste por cenários. Não foram feitas novas tentativas no mesmo período de teste, para não "viciar" a avaliação.

## Arquitetura

```mermaid
flowchart LR
    S[Banco Central<br>SCR.data ZIPs] -->|01 · incremental| B[(BRONZE<br>texto, como veio)]
    B -->|Lakeflow · Python<br>expectations| P[(PRATA<br>tipada e validada)]
    P -->|Lakeflow · SQL| O[(OURO<br>indicadores)]
    M[Banco Central<br>API SGS] -->|02a| MA[(macro_mensal)]
    P -->|02 · PySpark| RB[(ecl_base<br>segmento × mês)]
    RB --> MD[03 · modelos de PD<br>MLflow]
    MA --> MD
    RB -->|04 · PySpark| E[(ECL por estágio<br>e cenário)]
    E --> T{05 · 13 testes<br>de reconciliação}
    O --> D[Dashboard AI/BI]
    O --> G[Genie]
    E --> G
```

| Job | Quando | Tarefas |
|---|---|---|
| `scr_credito_mensal` | dia 10, 6h | bronze → pipeline prata/ouro → base de risco → ECL → testes (economia em paralelo) |
| `pd_retreino_trimestral` | dia 15 de jan/abr/jul/out | reavalia os modelos de PD e promove um *champion* só se ele vencer a referência |

## Decisões técnicas

- **Bronze sem transformação.** O dado entra como texto, exatamente como veio, com o nome do arquivo de origem. A carga é incremental (meses já carregados são pulados) e o ano corrente é baixado de novo a cada execução, porque o Banco Central acrescenta um mês ao ZIP a cada publicação.
- **Pipeline declarativo com regras de qualidade.** Linhas sem data ou com tipo de cliente inválido são descartadas; carteira negativa e carteira que não fecha (a vencer + vencida) são registradas sem descartar. Na primeira carga, 1 linha em 10,6 milhões falhou na regra de fechamento: uma inconsistência da própria fonte, que ficou visível em vez de escondida.
- **Comparação de 12 meses por data, não pela "linha anterior".** Se faltar um mês, o valor fica vazio em vez de comparar com o mês errado.
- **Taxas sempre ponderadas pela carteira.** Somar ou tirar média simples de taxas de grupos de tamanhos diferentes dá números errados; todas as agregações usam soma do numerador ÷ soma da carteira.
- **Validação fora do tempo com quarentena.** Em risco de crédito não se sorteia treino e teste: o modelo precisa provar que prevê o futuro. O treino só usa meses cujo alvo já era conhecido antes do início do teste.
- **Economia sem "olhar para o futuro".** Cada série macroeconômica é defasada pelo seu atraso de divulgação (o desemprego de março só sai no fim de abril).
- **Cenários calibrados na história.** Os fatores otimista, base e pessimista são os percentis 25, 50 e 75 da variação da inadimplência em 12 meses (2019–2026), separados para PF e PJ, com pesos 25/50/25.
- **PySpark de ponta a ponta no ECL.** A primeira versão usava pandas no meio do cálculo e isso quebrava a linhagem no Unity Catalog. Reescrito em PySpark, com resultado idêntico (teste de regressão), o caminho bronze → ECL ficou rastreável, o que é essencial para auditoria.
- **Reconciliação automática.** Os *expectations* olham linha a linha; os 13 testes do notebook 05 olham entre camadas (a ouro soma o mesmo que a prata, os estágios somam a carteira, o ECL nunca passa da carteira, os cenários estão em ordem, os dados estão atualizados). Se algum falhar, o job falha e avisa por e-mail.
- **IA com regra de negócio.** O agente Genie recebeu instruções com as definições de risco. Uma resposta distorcida por uma carteira de R$ 3,9 milhões virou a regra da carteira mínima ([caso completo](genie/instrucoes.md)).

## Limitações

- O SCR.data é **agregado**: o ECL é *top-down*, por segmento, e não contrato a contrato como nos bancos.
- A regra presume o estágio 2 a partir de 30 dias de atraso; o SCR só separa a faixa de **15 a 90 dias**.
- O SCR não traz recuperações: a **LGD é premissa** por modalidade (de 15% no imobiliário a 80% no adiantamento a depositantes), com sensibilidade de ±20%.
- **EAD = carteira ativa**: o SCR.data não traz limites não utilizados (como limite de cartão).
- Os modelos de PD foram testados em um único ciclo de alta da inadimplência; a pandemia (2020–2021) distorce a relação entre economia e inadimplência no treino.

## Como reproduzir

Funciona no **Databricks Free Edition** (gratuito, serverless).

1. Crie os schemas `bronze`, `prata`, `ouro` no catálogo `workspace` e o volume `workspace.bronze.arquivos_scr`.
2. Importe os notebooks da pasta [`notebooks/`](notebooks) e rode o `01_bronze_ingestao`.
3. Crie um pipeline ETL com os arquivos da pasta [`pipeline/`](pipeline) e rode.
4. Rode, em ordem: `02a_macro_bcb`, `02_ecl_base`, `03_modelo_pd`, `04_calculo_ecl` e `05_testes_dados`.

Ou, com a [CLI do Databricks](https://docs.databricks.com/dev-tools/cli/), crie o pipeline e os jobs a partir do bundle:

```bash
databricks bundle validate
databricks bundle deploy
databricks bundle run scr_credito_mensal
```

O dashboard usa os SQLs de [`dashboard/datasets.sql`](dashboard/datasets.sql), e o agente Genie, as instruções de [`genie/instrucoes.md`](genie/instrucoes.md).

## Estrutura

```
credit-portfolio-lakehouse/
├── notebooks/
│   ├── 01_bronze_ingestao.py         # download do SCR.data e carga incremental na bronze
│   ├── 02a_macro_bcb.py              # Selic, IPCA, desemprego, IBC-Br e endividamento (API SGS)
│   ├── 02_ecl_base.py                # base de risco: segmento × mês, variáveis e alvo
│   ├── 03_modelo_pd.py               # modelos de PD no MLflow e regra de champion
│   ├── 04_calculo_ecl.py             # ECL por estágio e cenário, sensibilidade à LGD
│   └── 05_testes_dados.py            # 13 testes de reconciliação
├── pipeline/
│   ├── prata_scr_operacoes.py        # prata: tipagem e expectations (Lakeflow, Python)
│   └── ouro_indicadores.sql          # ouro: 4 visões de indicadores (Lakeflow, SQL)
├── resources/                        # pipeline e jobs como código (Asset Bundles)
├── dashboard/datasets.sql            # consultas do dashboard AI/BI
├── genie/instrucoes.md               # instruções, perguntas de exemplo e o caso da carteira mínima
└── databricks.yml                    # configuração do bundle
```

## Autor

**Elias Silva**: [LinkedIn](https://www.linkedin.com/in/eliasasilva) · [GitHub](https://github.com/EliasASilva)
