# Credit Portfolio Lakehouse: carteira de crédito do SFN e perda esperada (CMN 4.966) no Databricks

> Lakehouse no Databricks com os dados públicos de crédito do Banco Central (SCR.data):
> ingestão automatizada, pipeline declarativo com regras de qualidade, indicadores de portfólio,
> cálculo da perda esperada (ECL) nos 3 estágios da Resolução CMN 4.966, modelos de PD no MLflow,
> dashboard e um agente de IA (Genie) que responde perguntas em português.
> Inclui cenários da **reforma tributária** (IBS/CBS e CSLL) sobre juros, provisão e setores
> e uma **comparação com a provisão declarada por 9 grandes bancos** (IF.data).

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
| **Engenharia** | Arquitetura medalhão em Delta Lake e Unity Catalog. Ingestão incremental, pipeline declarativo (Lakeflow) com *expectations* e quarentena, 29 testes de reconciliação entre camadas com auditoria histórica, orquestração mensal com 10 tarefas, um segundo job para os dados dos bancos e configuração como código (Asset Bundles). |
| **Risco** | ECL = PD × LGD × EAD por segmento, nos 3 estágios, com ajuste prospectivo por cenários calibrados na história (pesos que somam 100%, numa tabela de controle) e análise de sensibilidade. Modelos de PD testados fora do tempo e registrados no MLflow. |
| **Reforma tributária** | Cenários de 2027 a 2033 em três camadas: o IBS/CBS sobre o spread no juro de PF e PJ, o crédito tributário das provisões diante da proposta de CSLL de 25% e um estresse por setor no crédito PJ. Todas as premissas ficam numa tabela com fonte e status. |
| **Comparação com bancos** | Provisão declarada por Itaú, Bradesco, Banco do Brasil, Caixa, Santander, BTG, Nubank, Inter e C6 Bank no IF.data (Banco Central) comparada com a cobertura que o ECL do projeto daria ao mix de produtos de cada banco. |
| **Entrega** | Dashboard AI/BI, agente Genie com regras de negócio e tabelas documentadas no Unity Catalog, com linhagem de ponta a ponta. |

## Resultados

### Perda esperada (out/2026)

| | Carteira | Estágio 1 | Estágio 2 | Estágio 3 | **ECL** | **Cobertura** |
|---|---|---|---|---|---|---|
| **PF** | R$ 4.774 bi | 89,0% | 1,2% | 9,7% | **R$ 382,8 bi** | **8,0%** |
| **PJ** | R$ 2.984 bi | 92,6% | 0,6% | 6,8% | **R$ 169,6 bi** | **5,7%** |
| **Total** | R$ 7.758 bi | 90,4% | 1,0% | 8,6% | **R$ 552,4 bi** | **7,1%** |

- **Empréstimos PF** concentram metade do ECL do sistema (R$ 278 bi, cobertura de 18,0%).
- **Crédito imobiliário PF** tem R$ 1.467 bi de carteira e só 1% de cobertura: a garantia do imóvel reduz a perda.
- O **estágio 3** é só 8,6% da carteira, mas responde pela maior parte do ECL, porque ali a PD é 100%.

| Cenário | ECL PF | ECL PJ |
|---|---|---|
| Otimista (25%) | R$ 356,6 bi | R$ 146,3 bi |
| Base (50%) | R$ 382,3 bi | R$ 171,5 bi |
| Pessimista (25%) | R$ 409,8 bi | R$ 188,9 bi |
| **Ponderado (oficial)** | **R$ 382,8 bi** | **R$ 169,6 bi** |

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
| **PF** | +0,52 p.p. ao ano | +R$ 1,6 bi (+0,4%) |
| **PJ** | −0,58 p.p. ao ano | −R$ 0,6 bi (−0,4%) |

A alíquota de 2027 foi calibrada para manter a carga atual, então a PF só sente a alta gradual até 2033. A PJ fica mais barata **já em 2027** (cerca de −0,64 p.p.), porque passa a ter um crédito que hoje não existe. A reforma distancia o custo do crédito PF e PJ, mas o efeito no risco é pequeno: cerca de R$ 1 bi, contra +R$ 27 bi do cenário macro pessimista só na PF.

**Camada 2: crédito tributário das provisões e a CSLL**

A provisão gera crédito tributário (imposto a pagar a menos no futuro). Se a CSLL dos bancos passar de 20% para os 25% propostos, esse crédito é reavaliado:

| Visão do ECL | ECL | Crédito tributário (CSLL 20% → 25%) | Ganho de reavaliação |
|---|---|---|---|
| Otimista | R$ 502,9 bi | R$ 226,3 bi → R$ 251,4 bi | R$ 25,1 bi |
| Base | R$ 553,9 bi | R$ 249,2 bi → R$ 276,9 bi | R$ 27,7 bi |
| **Oficial** | **R$ 552,4 bi** | **R$ 248,6 bi → R$ 276,2 bi** | **R$ 27,6 bi** |
| Pessimista | R$ 598,7 bi | R$ 269,4 bi → R$ 299,4 bi | R$ 29,9 bi |

O oficial usa a média dos fatores dos três cenários, com pesos 25/50/25, e fica praticamente igual à média ponderada dos três ECLs: 0,25 × 502,9 + 0,50 × 553,9 + 0,25 × 598,7 = R$ 552,4 bi.

Quanto maior a provisão, mais a alta da CSLL é compensada pela reavaliação do crédito tributário. É uma aproximação de limite superior (todo o ECL tratado como diferença temporária).

**Camada 3: estresse por setor no crédito PJ**

As 21 seções do CNAE (mais os créditos sem setor informado) foram classificadas com base em estudos de impacto: indústria e energia ganham, comércio e telecom ganham menos, serviços perdem, e setores com estudos divergentes ou reduções da LC 214 (agro, construção, saúde, educação) ficam neutros.

| Intensidade | Setores que perdem | Setores que ganham | Efeito líquido |
|---|---|---|---|
| Brando | +R$ 0,26 bi | −R$ 0,89 bi | −R$ 0,63 bi |
| **Base** | **+R$ 0,52 bi** | **−R$ 1,78 bi** | **−R$ 1,26 bi** |
| Severo | +R$ 1,04 bi | −R$ 3,57 bi | −R$ 2,53 bi |

O efeito líquido é de **queda** porque o crédito PJ está concentrado em quem ganha: comércio (R$ 602 bi), indústria (R$ 565 bi) e energia (R$ 212 bi) somam quase metade da carteira, contra R$ 166 bi em serviços.

### Comparação com os bancos (IF.data, set/2026)

O ECL do projeto foi comparado com a provisão que os bancos declaram ao Banco Central no IF.data. A **cobertura esperada pelo mix** aplica a cobertura do ECL do projeto em cada modalidade à carteira daquele banco, ajustada pelo atraso de cada produto em todo o sistema. A diferença mostra se o banco provisiona mais ou menos que o sistema provisionaria para o mesmo mix de produtos.

| Banco | Carteira | Provisão | Cobertura declarada | Esperada pelo mix | Diferença | Inadimplência |
|---|---|---|---|---|---|---|
| Caixa | R$ 1.482 bi | R$ 70,0 bi | 4,7% | 2,6% | +2,1 p.p. | 4,0% |
| Itaú | R$ 1.313 bi | R$ 52,1 bi | 4,0% | 9,3% | −5,3 p.p. | 3,5% |
| Banco do Brasil | R$ 1.223 bi | R$ 103,4 bi | 8,5% | 7,0% | +1,4 p.p. | 6,6% |
| Bradesco | R$ 1.001 bi | R$ 58,1 bi | 5,8% | 7,6% | −1,8 p.p. | 4,8% |
| Santander | R$ 594 bi | R$ 41,9 bi | 7,1% | 8,8% | −1,8 p.p. | 4,9% |
| BTG Pactual | R$ 247 bi | R$ 17,4 bi | 7,0% | 7,2% | −0,1 p.p. | 10,5% |
| Nubank | R$ 204 bi | R$ 44,3 bi | 21,7% | 18,3% | +3,4 p.p. | 10,1% |
| C6 Bank | R$ 112 bi | R$ 6,7 bi | 6,0% | 7,6% | −1,6 p.p. | 4,3% |
| Inter | R$ 53 bi | R$ 3,7 bi | 7,0% | 11,1% | −4,0 p.p. | 5,4% |
| **Todas as instituições** | R$ 8.815 bi | R$ 580,3 bi | 6,6% | | | 5,2% |
| **ECL do projeto** | R$ 7.758 bi | R$ 552,4 bi | 7,1% | | | |

- O ECL do projeto equivale a **95% da provisão** que todas as instituições declararam no mesmo trimestre (cobertura de 7,1% contra 6,6%), mesmo sem dados contrato a contrato.
- A diferença acompanha a qualidade da carteira de cada banco: o método usa o **risco médio do sistema** em cada produto, então quem tem clientes melhores que a média, como o Itaú, aparece abaixo do mix, e quem tem clientes de mais risco, como o Nubank, aparece acima. Não é uma avaliação de que algum banco provisiona errado.
- No cartão de crédito, o IF.data junta o rotativo e o parcelado (de alto risco) com o pagamento à vista (de baixo risco). Por isso cartão, consignado, empréstimo sem consignação e outros créditos da PF usam juntos as modalidades Empréstimos e Outros créditos do SCR, repartidas pelo atraso de cada produto.

## Arquitetura

```mermaid
flowchart LR
    S[Banco Central<br>SCR.data ZIPs] -->|01 · incremental| B[(BRONZE<br>texto, como veio)]
    B -->|Lakeflow · Python<br>expectations| P[(PRATA<br>tipada e validada)]
    B -->|regras que falharam| Q[(quarentena)]
    P -->|Lakeflow · SQL| O[(OURO<br>indicadores)]
    M[Banco Central<br>API SGS] -->|02a · histórico guardado| MA[(macro_mensal)]
    P -->|02 · PySpark| RB[(ecl_base<br>segmento × mês)]
    RB --> MD[03 · modelos de PD<br>MLflow]
    MA --> MD
    RB -->|04 · PySpark| E[(ECL por estágio<br>e cenário)]
    E -->|06–09| R[(reforma tributária<br>juros · CSLL · setores)]
    IF[Banco Central<br>IF.data · API OData] -->|10 · trimestral| IB[(bronze e prata<br>ifdata · 9 bancos)]
    IB -->|11 · PySpark| CB[(comparação<br>com os bancos)]
    E --> CB
    Q --> T
    E --> T{05 · 29 testes<br>de reconciliação}
    R --> T
    CB --> T
    O --> D[Dashboard AI/BI]
    CB --> D
    O --> G[Genie]
    E --> G
    R --> G
    CB --> G
    T --> AU[(auditoria dos testes)]
```

| Job | Quando | Tarefas |
|---|---|---|
| `scr_credito_mensal` | dia 10, 6h | bronze → pipeline prata/ouro → base de risco → ECL → reforma tributária → testes (economia e premissas em paralelo) |
| `ifdata_comparacao_bancos` | dia 12, 8h | baixa o IF.data (10) → refaz a comparação com os bancos (11); trimestres já baixados são pulados e, se o próximo ainda não saiu, o 10 para sem erro |
| `pd_retreino_trimestral` | dia 15 de jan/abr/jul/out | reavalia os modelos de PD e registra um *champion* no Unity Catalog só se ele vencer a referência |

## Decisões técnicas

- **Bronze sem transformação.** O dado entra como texto, exatamente como veio, com o nome do arquivo de origem. A carga é incremental (meses já carregados são pulados). Todo ano com menos de 12 meses na bronze tem o ZIP baixado de novo, porque o Banco Central acrescenta um mês ao ZIP a cada publicação e novembro e dezembro só saem no ano seguinte. Em janeiro e fevereiro, quando o ZIP do ano novo ainda não existe, o job segue normalmente.
- **Pipeline declarativo com regras de qualidade e quarentena.** As regras ficam explícitas no código, em dois grupos. As **bloqueantes** (data preenchida, tipo de cliente PF ou PJ) tiram a linha da prata. As de **alerta** (carteira negativa, carteira que não fecha a vencer + vencida, data fora do período) deixam a linha na prata, como a fonte publicou. Toda linha que falha em alguma regra vai também para `scr_operacoes_quarentena`, com o nome das regras que falharam e se foi descartada, e a reconciliação confere que **bronze = prata + descartadas**. Hoje, 1 linha em 27,2 milhões falha na regra de fechamento: uma inconsistência da própria fonte, que fica visível em vez de escondida.
- **Comparação de 12 meses por data, não pela "linha anterior".** Se faltar um mês, o valor fica vazio em vez de comparar com o mês errado.
- **Taxas sempre ponderadas pela carteira.** Somar ou tirar média simples de taxas de grupos de tamanhos diferentes dá números errados; todas as agregações usam soma do numerador ÷ soma da carteira.
- **Validação fora do tempo com quarentena.** Em risco de crédito não se sorteia treino e teste: o modelo precisa provar que prevê o futuro. O treino só usa meses cujo alvo já era conhecido antes do início do teste.
- **Economia sem "olhar para o futuro".** Cada série macroeconômica é defasada pelo seu atraso de divulgação (o desemprego de março só sai no fim de abril).
- **Histórico guardado da API do Banco Central.** A API do SGS recusa consultas de mais de 10 anos. As séries ficam guardadas em `macro_sgs_historico`: a API fornece os últimos 9 anos e os anos mais antigos vêm do histórico, sem mudar o resto do cálculo.
- **Cenários calibrados na história, com pesos controlados.** Os fatores otimista, base e pessimista são os percentis 25, 50 e 75 da variação da inadimplência em 12 meses (2019–2026), **ponderados pela carteira** (um segmento de R$ 1 trilhão pesa mais que um de R$ 100 milhões), separados para PF e PJ. Os pesos 25/50/25 são probabilidades: o base é a mediana e leva metade; otimista e pessimista são simétricos. O notebook 04 para com erro se eles não somarem 100%, e a tabela `cenarios_controle` guarda, a cada mês, o percentil, o peso, o fator, o período da calibração, a economia do mês e a projeção usada.
- **PySpark de ponta a ponta no ECL.** A primeira versão usava pandas no meio do cálculo e isso quebrava a linhagem no Unity Catalog. Reescrito em PySpark, com resultado idêntico (teste de regressão), o caminho bronze → ECL ficou rastreável, o que é essencial para auditoria.
- **Reconciliação automática com auditoria.** Os *expectations* olham linha a linha; os 29 testes do notebook 05 olham entre camadas, em 9 categorias: ingestão (bronze = prata + quarentena, nenhum mês faltando ou repetido), qualidade (no máximo 0,1% das linhas na quarentena), temporal (dados e economia atualizados), financeira (a ouro soma o mesmo que a prata, a carteira não salta mais de 10% num mês), modelagem (PD dentro dos limites), ECL (os estágios somam a carteira, o ECL nunca passa da carteira), cenários (em ordem, pesos somando 100%, ECL oficial perto da média ponderada dos cenários), reforma e comparação com os bancos (IF.data atualizado, todos os bancos presentes, provisão igual à do IF.data, cobertura esperada igual à soma das modalidades). Cada execução fica gravada em `testes_dados_log`, com as tabelas de origem e destino e os dois valores comparados, e a visão `auditoria_reconciliacao` mostra desde quando um teste está falhando. Se algum falhar, o job falha e avisa por e-mail.
- **Premissas como dado, não como código.** Alíquotas, repasse, elasticidade e CSLL ficam numa tabela com fonte e status (`aprovado`, `proposta` ou `hipotese`). Quando a lei mudar, troca-se uma linha e o job recalcula tudo.
- **Conferências dentro de cada cenário.** Sem repasse, o ECL da PF tem de ser igual ao oficial; em 2027 a alíquota é igual à carga atual; setores neutros não mudam; o ECL por setor fecha com o ECL PJ oficial. Uma dessas conferências pegou um cenário contado em dobro antes da publicação.
- **IA com regra de negócio.** O agente Genie recebeu instruções com as definições de risco. Uma resposta distorcida por uma carteira de R$ 3,9 milhões virou a regra da carteira mínima ([caso completo](genie/instrucoes.md)).

## Limitações

- O SCR.data é **agregado**: o ECL é *top-down*, por segmento, e não contrato a contrato como nos bancos.
- A regra presume o estágio 2 a partir de 30 dias de atraso; o SCR só separa a faixa de **15 a 90 dias**.
- Um contrato com parcela acima de 90 dias vai inteiro para o estágio 3, mas as parcelas dele de 15 a 90 dias também aparecem na faixa do estágio 2. Como o SCR não traz contratos, essa sobreposição é **estimada** (mesma divisão a vencer × vencido do segmento) e tirada do estágio 2. Sensibilidade: sem nenhum ajuste, o ECL seria R$ 552,6 bi; no limite, tirando todo o resto desses contratos do estágio 2, seria R$ 547,3 bi. A cobertura fica entre 7,05% e 7,12% nos três casos.
- No **estágio 2**, a PD vida toda parte da taxa média do segmento (23%, em média ponderada), embora esses clientes já estejam atrasados e costumem ter PD maior. O SCR não traz a taxa de cura para calibrar isso. Sensibilidade: com PD de 50% no estágio 2, o ECL iria de R$ 552,4 bi para R$ 563,3 bi (cobertura de 7,3%); no limite de 100%, para R$ 584,2 bi (7,5%).
- O SCR não traz recuperações: a **LGD é premissa** por modalidade (de 15% no imobiliário a 80% no adiantamento a depositantes), com sensibilidade de ±20%.
- **EAD = carteira ativa**: o SCR.data não traz limites não utilizados (como limite de cartão).
- Na reforma, a **elasticidade** da inadimplência ao juro, a parte da carteira PJ que aproveita crédito e a direção de cada setor são **hipóteses** (os estudos setoriais divergem). A CSLL de 25% é proposta. O SCR mistura bancos, cooperativas e financeiras, que têm alíquotas de CSLL diferentes.
- O SCR.data traz o código −1 no **número de operações** em 28% das linhas (sem explicação na metodologia). Essas linhas ficam como "não informado", então a soma do número de operações subestima o total; os valores em reais não são afetados.
- A **PD de 12 meses é uma taxa de estoque**: parte da inadimplência do segmento (carteira inadimplente ÷ carteira ativa), que inclui contratos que já estavam inadimplentes e ainda não foram baixados para prejuízo. A PD do estágio 1 deveria ser a chance de um contrato **em dia** entrar em default em 12 meses (taxa de entrada). O SCR não traz as baixas para prejuízo, então não dá para separar as duas; a direção do erro depende de quanto tempo o contrato fica na carteira antes da baixa.
- O **ECL oficial** aplica à carteira um fator só, a média ponderada dos três fatores, e não é a média ponderada dos três ECLs. Como a PD tem piso e teto por segmento, os dois podem diferir um pouco; hoje a diferença é de R$ 0,01 bi na PF, e um teste do notebook 05 avisa se passar de 0,5%.
- Os **cenários não dependem da economia projetada**: os fatores otimista, base e pessimista são percentis da variação histórica e ficam iguais todo mês, sem ligação com projeções como o Focus.
- Os modelos de PD foram testados em **um único período de 12 meses**, com alvos sobrepostos (cada mês de teste olha 12 meses à frente), e num único ciclo de alta da inadimplência; a pandemia (2020–2021) distorce a relação entre economia e inadimplência no treino. A diferença para a referência é pequena e não passou por teste de significância.
- As séries da economia usam os **valores revisados de hoje**, e não os que existiam na época (o IBC-Br, por exemplo, é revisado). A defasagem cobre o atraso de divulgação, mas não as revisões.
- Na **comparação com os bancos**, a cobertura esperada usa o risco médio do sistema em cada produto, e não o risco do próprio banco; a carteira bruta do IF.data inclui operações no exterior (relevante no Itaú), enquanto as modalidades são só Brasil; e a ligação entre os nomes de modalidade do IF.data e do SCR é um de-para manual.
- A bronze **não recarrega um mês já carregado**: se o Banco Central revisar um mês publicado, a correção só entra apagando esse mês da bronze e refazendo a prata (*full refresh* do pipeline).

## Como reproduzir

Funciona no **Databricks Free Edition** (gratuito, serverless).

1. Crie os schemas `bronze`, `prata`, `ouro` e `risco` no catálogo `workspace` e o volume `workspace.bronze.arquivos_scr`.
2. Importe os notebooks da pasta [`notebooks/`](notebooks) e rode o `01_bronze_ingestao`.
3. Crie um pipeline ETL com os arquivos da pasta [`pipeline/`](pipeline) e rode.
4. Rode, em ordem: `02a_macro_bcb`, `02_ecl_base`, `03_modelo_pd`, `04_calculo_ecl`, `06_premissas_reforma`, `07` a `09` (reforma), `10_ifdata_bancos` e `11_comparacao_bancos` (comparação com os bancos) e `05_testes_dados`.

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
│   ├── 05_testes_dados.py            # 29 testes de reconciliação e auditoria
│   ├── 06_premissas_reforma.py       # premissas da reforma com fonte e status
│   ├── 07_reforma_camada1_juros.py   # IBS/CBS no juro PF × PJ e efeito no ECL
│   ├── 08_reforma_camada2_credito_tributario.py  # crédito tributário do ECL × CSLL
│   ├── 09_reforma_camada3_setores.py # estresse por setor (CNAE) no crédito PJ
│   ├── 10_ifdata_bancos.py           # download do IF.data (Banco Central) e carteira dos 9 bancos
│   └── 11_comparacao_bancos.py       # provisão declarada × cobertura esperada pelo mix
├── pipeline/
│   ├── prata_scr_operacoes.py        # prata: tipagem, regras de qualidade e quarentena (Lakeflow, Python)
│   └── ouro_indicadores.sql          # ouro: 4 visões de indicadores (Lakeflow, SQL)
├── resources/                        # pipeline e jobs como código (Asset Bundles)
├── dashboard/datasets.sql            # consultas do dashboard AI/BI
├── genie/instrucoes.md               # instruções, perguntas de exemplo e o caso da carteira mínima
└── databricks.yml                    # configuração do bundle
```

## Autor

**Elias Silva**: [LinkedIn](https://www.linkedin.com/in/eliasasilva) · [GitHub](https://github.com/EliasASilva)
