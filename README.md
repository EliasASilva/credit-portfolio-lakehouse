# Credit Portfolio Lakehouse: carteira de crédito do SFN e perda esperada (CMN 4.966) no Databricks

> Lakehouse no Databricks com os dados públicos de crédito do Banco Central (SCR.data):
> ingestão automatizada, pipeline declarativo com regras de qualidade, indicadores de portfólio,
> cálculo da perda esperada (ECL) nos 3 estágios da Resolução CMN 4.966, modelos de PD no MLflow,
> dashboard e um agente de IA (Genie) que responde perguntas em português.
> Inclui cenários da **reforma tributária** (IBS/CBS e CSLL) sobre juros, provisão e setores.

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
| **Engenharia** | Arquitetura medalhão em Delta Lake e Unity Catalog. Ingestão incremental, pipeline declarativo (Lakeflow) com *expectations*, 18 testes de reconciliação entre camadas, orquestração mensal com 10 tarefas e configuração como código (Asset Bundles). |
| **Risco** | ECL = PD × LGD × EAD por segmento, nos 3 estágios, com ajuste prospectivo por cenários calibrados na história e análise de sensibilidade. Modelos de PD testados fora do tempo e registrados no MLflow. |
| **Reforma tributária** | Cenários de 2027 a 2033 em três camadas: o IBS/CBS sobre o spread no juro de PF e PJ, o crédito tributário das provisões diante da proposta de CSLL de 25% e um estresse por setor no crédito PJ. Todas as premissas ficam numa tabela com fonte e status. |
| **Entrega** | Dashboard AI/BI, agente Genie com regras de negócio e tabelas documentadas no Unity Catalog, com linhagem de ponta a ponta. |

## Resultados

### Perda esperada (out/2026)

| | Carteira | Estágio 1 | Estágio 2 | Estágio 3 | **ECL** | **Cobertura** |
|---|---|---|---|---|---|---|
| **PF** | R$ 4.774 bi | 89,0% | 1,2% | 9,7% | **R$ 378,4 bi** | **7,9%** |
| **PJ** | R$ 2.984 bi | 92,6% | 0,6% | 6,8% | **R$ 165,9 bi** | **5,6%** |
| **Total** | R$ 7.758 bi | 90,4% | 1,0% | 8,6% | **R$ 544,4 bi** | **7,0%** |

- **Empréstimos PF** concentram metade do ECL do sistema (R$ 275 bi, cobertura de 17,8%).
- **Crédito imobiliário PF** tem R$ 1.467 bi de carteira e só 1% de cobertura: a garantia do imóvel reduz a perda.
- O **estágio 3** é só 8,6% da carteira, mas responde pela maior parte do ECL, porque ali a PD é 100%.

| Cenário | ECL PF | ECL PJ |
|---|---|---|
| Otimista (25%) | R$ 344,0 bi | R$ 139,5 bi |
| Base (50%) | R$ 377,3 bi | R$ 166,2 bi |
| Pessimista (25%) | R$ 415,0 bi | R$ 191,9 bi |
| **Ponderado (oficial)** | **R$ 378,4 bi** | **R$ 165,9 bi** |

### O que a carteira mostra

- A **inadimplência PF** ficou estável perto de 3,7% em 2024 e subiu de forma contínua a partir de 2025, chegando a cerca de 6,4% em out/2026. No mesmo período, o **comprometimento de renda das famílias** com dívidas subiu de 26,4% para 28,9% e a Selic chegou a 15%.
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

Pelo critério definido antes do teste, o **MAE ponderado pela carteira** (cada segmento pesa pelo tamanho da sua carteira), nenhum modelo superou a persistência, nem com variáveis macroeconômicas. No RMSE sem ponderação, os dois Ridge ficaram ligeiramente melhores, mas a diferença é pequena e não muda a decisão. Pela regra de governança do projeto, **nenhum foi promovido a produção**: eles ficam no MLflow como desafiantes, e um job trimestral os reavalia. A PD do ECL usa a taxa atual com ajuste por cenários. Não foram feitas novas tentativas no mesmo período de teste, para não "viciar" a avaliação. Se um modelo vencer num trimestre, ele é registrado como *champion* no Unity Catalog; passar a usá-lo no ECL é uma decisão separada, com revisão, e até lá o notebook 04 continua com a referência.

### Reforma tributária: o que muda para o crédito (cenários 2027–2033)

A partir de 2027, os bancos pagam IBS/CBS sobre o spread, com alíquota de 10,85% subindo até 12,5% em 2033. A empresa pode abater esse imposto como crédito; a pessoa física, não. Tudo abaixo são **cenários com premissas documentadas** (`premissas_reforma`), não previsões.

**Camada 1: o imposto no juro e na inadimplência**

| 2033, repasse total ao cliente | Juro efetivo | ECL |
|---|---|---|
| **PF** | +0,52 p.p. ao ano | +R$ 1,5 bi (+0,4%) |
| **PJ** | −0,58 p.p. ao ano | −R$ 0,6 bi (−0,4%) |

A alíquota de 2027 foi calibrada para manter a carga atual, então a PF só sente a alta gradual até 2033. A PJ fica mais barata **já em 2027** (cerca de −0,64 p.p.), porque passa a ter um crédito que hoje não existe. A reforma distancia o custo do crédito PF e PJ, mas o efeito no risco é pequeno: cerca de R$ 1 bi, contra +R$ 37 bi do cenário macro pessimista só na PF.

**Camada 2: crédito tributário das provisões e a CSLL**

A provisão gera crédito tributário (imposto a pagar a menos no futuro). Se a CSLL dos bancos passar de 20% para os 25% propostos, esse crédito é reavaliado:

| Visão do ECL | ECL | Crédito tributário (CSLL 20% → 25%) | Ganho de reavaliação |
|---|---|---|---|
| Otimista | R$ 483,6 bi | R$ 217,6 bi → R$ 241,8 bi | R$ 24,2 bi |
| **Oficial** | **R$ 544,4 bi** | **R$ 245,0 bi → R$ 272,2 bi** | **R$ 27,2 bi** |
| Pessimista | R$ 606,9 bi | R$ 273,1 bi → R$ 303,5 bi | R$ 30,3 bi |

Quanto maior a provisão, mais a alta da CSLL é compensada pela reavaliação do crédito tributário. É uma aproximação de limite superior (todo o ECL tratado como diferença temporária).

**Camada 3: estresse por setor no crédito PJ**

As 21 seções do CNAE (mais os créditos sem setor informado) foram classificadas com base em estudos de impacto: indústria e energia ganham, comércio e telecom ganham menos, serviços perdem, e setores com estudos divergentes ou reduções da LC 214 (agro, construção, saúde, educação) ficam neutros.

| Intensidade | Setores que perdem | Setores que ganham | Efeito líquido |
|---|---|---|---|
| Brando | +R$ 0,24 bi | −R$ 0,83 bi | −R$ 0,59 bi |
| **Base** | **+R$ 0,48 bi** | **−R$ 1,66 bi** | **−R$ 1,18 bi** |
| Severo | +R$ 0,97 bi | −R$ 3,33 bi | −R$ 2,36 bi |

O efeito líquido é de **queda** porque o crédito PJ está concentrado em quem ganha: comércio (R$ 602 bi), indústria (R$ 565 bi) e energia (R$ 212 bi) somam quase metade da carteira, contra R$ 166 bi em serviços.

## Arquitetura

```mermaid
flowchart LR
    S[Banco Central<br>SCR.data ZIPs] -->|01 · incremental| B[(BRONZE<br>texto, como veio)]
    B -->|Lakeflow · Python<br>expectations| P[(PRATA<br>tipada e validada)]
    P -->|Lakeflow · SQL| O[(OURO<br>indicadores)]
    M[Banco Central<br>API SGS] -->|02a · histórico guardado| MA[(macro_mensal)]
    P -->|02 · PySpark| RB[(ecl_base<br>segmento × mês)]
    RB --> MD[03 · modelos de PD<br>MLflow]
    MA --> MD
    RB -->|04 · PySpark| E[(ECL por estágio<br>e cenário)]
    E -->|06–09| R[(reforma tributária<br>juros · CSLL · setores)]
    E --> T{05 · 18 testes<br>de reconciliação}
    R --> T
    O --> D[Dashboard AI/BI]
    O --> G[Genie]
    E --> G
    R --> G
```

| Job | Quando | Tarefas |
|---|---|---|
| `scr_credito_mensal` | dia 10, 6h | bronze → pipeline prata/ouro → base de risco → ECL → reforma tributária → testes (economia e premissas em paralelo) |
| `pd_retreino_trimestral` | dia 15 de jan/abr/jul/out | reavalia os modelos de PD e registra um *champion* no Unity Catalog só se ele vencer a referência |

## Decisões técnicas

- **Bronze sem transformação.** O dado entra como texto, exatamente como veio, com o nome do arquivo de origem. A carga é incremental (meses já carregados são pulados). Todo ano com menos de 12 meses na bronze tem o ZIP baixado de novo, porque o Banco Central acrescenta um mês ao ZIP a cada publicação e novembro e dezembro só saem no ano seguinte. Em janeiro e fevereiro, quando o ZIP do ano novo ainda não existe, o job segue normalmente.
- **Pipeline declarativo com regras de qualidade.** Linhas sem data ou com tipo de cliente inválido são descartadas; carteira negativa e carteira que não fecha (a vencer + vencida) são registradas sem descartar. Hoje, 1 linha em 27,2 milhões falha na regra de fechamento: uma inconsistência da própria fonte, que fica visível em vez de escondida.
- **Comparação de 12 meses por data, não pela "linha anterior".** Se faltar um mês, o valor fica vazio em vez de comparar com o mês errado.
- **Taxas sempre ponderadas pela carteira.** Somar ou tirar média simples de taxas de grupos de tamanhos diferentes dá números errados; todas as agregações usam soma do numerador ÷ soma da carteira.
- **Validação fora do tempo com quarentena.** Em risco de crédito não se sorteia treino e teste: o modelo precisa provar que prevê o futuro. O treino só usa meses cujo alvo já era conhecido antes do início do teste.
- **Economia sem "olhar para o futuro".** Cada série macroeconômica é defasada pelo seu atraso de divulgação (o desemprego de março só sai no fim de abril).
- **Histórico guardado da API do Banco Central.** A API do SGS recusa consultas de mais de 10 anos. As séries ficam guardadas em `macro_sgs_historico`: a API fornece os últimos 9 anos e os anos mais antigos vêm do histórico, sem mudar o resto do cálculo.
- **Cenários calibrados na história.** Os fatores otimista, base e pessimista são os percentis 25, 50 e 75 da variação da inadimplência em 12 meses (2019–2026), separados para PF e PJ, com pesos 25/50/25.
- **PySpark de ponta a ponta no ECL.** A primeira versão usava pandas no meio do cálculo e isso quebrava a linhagem no Unity Catalog. Reescrito em PySpark, com resultado idêntico (teste de regressão), o caminho bronze → ECL ficou rastreável, o que é essencial para auditoria.
- **Reconciliação automática.** Os *expectations* olham linha a linha; os 18 testes do notebook 05 olham entre camadas (nenhum mês faltando ou repetido, a ouro soma o mesmo que a prata, os estágios somam a carteira, o ECL nunca passa da carteira, os cenários estão em ordem, os dados estão atualizados, as premissas da reforma têm fonte). Se algum falhar, o job falha e avisa por e-mail.
- **Premissas como dado, não como código.** Alíquotas, repasse, elasticidade e CSLL ficam numa tabela com fonte e status (`aprovado`, `proposta` ou `hipotese`). Quando a lei mudar, troca-se uma linha e o job recalcula tudo.
- **Conferências dentro de cada cenário.** Sem repasse, o ECL da PF tem de ser igual ao oficial; em 2027 a alíquota é igual à carga atual; setores neutros não mudam; o ECL por setor fecha com o ECL PJ oficial. Uma dessas conferências pegou um cenário contado em dobro antes da publicação.
- **IA com regra de negócio.** O agente Genie recebeu instruções com as definições de risco. Uma resposta distorcida por uma carteira de R$ 3,9 milhões virou a regra da carteira mínima ([caso completo](genie/instrucoes.md)).

## Limitações

- O SCR.data é **agregado**: o ECL é *top-down*, por segmento, e não contrato a contrato como nos bancos.
- A regra presume o estágio 2 a partir de 30 dias de atraso; o SCR só separa a faixa de **15 a 90 dias**.
- Um contrato com parcela acima de 90 dias vai inteiro para o estágio 3, mas as parcelas dele de 15 a 90 dias também aparecem na faixa do estágio 2. Como o SCR não traz contratos, essa sobreposição é **estimada** (mesma divisão a vencer × vencido do segmento) e tirada do estágio 2. Sensibilidade: sem nenhum ajuste, o ECL seria R$ 544,6 bi; no limite, tirando todo o resto desses contratos do estágio 2, seria R$ 539,5 bi. A cobertura fica entre 6,95% e 7,02% nos três casos.
- No **estágio 2**, a PD vida toda parte da taxa média do segmento (23%, em média ponderada), embora esses clientes já estejam atrasados e costumem ter PD maior. O SCR não traz a taxa de cura para calibrar isso. Sensibilidade: com PD de 50% no estágio 2, o ECL iria de R$ 544,4 bi para R$ 555,7 bi (cobertura de 7,2%); no limite de 100%, para R$ 576,6 bi (7,4%).
- O SCR não traz recuperações: a **LGD é premissa** por modalidade (de 15% no imobiliário a 80% no adiantamento a depositantes), com sensibilidade de ±20%.
- **EAD = carteira ativa**: o SCR.data não traz limites não utilizados (como limite de cartão).
- Na reforma, a **elasticidade** da inadimplência ao juro, a parte da carteira PJ que aproveita crédito e a direção de cada setor são **hipóteses** (os estudos setoriais divergem). A CSLL de 25% é proposta. O SCR mistura bancos, cooperativas e financeiras, que têm alíquotas de CSLL diferentes.
- O SCR.data traz o código −1 no **número de operações** em 28% das linhas (sem explicação na metodologia). Essas linhas ficam como "não informado", então a soma do número de operações subestima o total; os valores em reais não são afetados.
- A **PD de 12 meses é uma taxa de estoque**: parte da inadimplência do segmento (carteira inadimplente ÷ carteira ativa), que inclui contratos que já estavam inadimplentes e ainda não foram baixados para prejuízo. A PD do estágio 1 deveria ser a chance de um contrato **em dia** entrar em default em 12 meses (taxa de entrada). O SCR não traz as baixas para prejuízo, então não dá para separar as duas; a direção do erro depende de quanto tempo o contrato fica na carteira antes da baixa.
- Os **cenários não dependem da economia projetada**: os fatores otimista, base e pessimista são percentis da variação histórica e ficam iguais todo mês, sem ligação com projeções como o Focus. Na calibração, cada segmento pesa igual, seja a carteira de R$ 100 milhões ou de R$ 1 trilhão.
- Os modelos de PD foram testados em **um único período de 12 meses**, com alvos sobrepostos (cada mês de teste olha 12 meses à frente), e num único ciclo de alta da inadimplência; a pandemia (2020–2021) distorce a relação entre economia e inadimplência no treino. A diferença para a referência é pequena e não passou por teste de significância.
- As séries da economia usam os **valores revisados de hoje**, e não os que existiam na época (o IBC-Br, por exemplo, é revisado). A defasagem cobre o atraso de divulgação, mas não as revisões.
- A bronze **não recarrega um mês já carregado**: se o Banco Central revisar um mês publicado, a correção só entra apagando esse mês da bronze e refazendo a prata (*full refresh* do pipeline).

## Como reproduzir

Funciona no **Databricks Free Edition** (gratuito, serverless).

1. Crie os schemas `bronze`, `prata`, `ouro` e `risco` no catálogo `workspace` e o volume `workspace.bronze.arquivos_scr`.
2. Importe os notebooks da pasta [`notebooks/`](notebooks) e rode o `01_bronze_ingestao`.
3. Crie um pipeline ETL com os arquivos da pasta [`pipeline/`](pipeline) e rode.
4. Rode, em ordem: `02a_macro_bcb`, `02_ecl_base`, `03_modelo_pd`, `04_calculo_ecl`, `06_premissas_reforma`, `07` a `09` (reforma) e `05_testes_dados`.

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
│   ├── 05_testes_dados.py            # 18 testes de reconciliação
│   ├── 06_premissas_reforma.py       # premissas da reforma com fonte e status
│   ├── 07_reforma_camada1_juros.py   # IBS/CBS no juro PF × PJ e efeito no ECL
│   ├── 08_reforma_camada2_credito_tributario.py  # crédito tributário do ECL × CSLL
│   └── 09_reforma_camada3_setores.py # estresse por setor (CNAE) no crédito PJ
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
