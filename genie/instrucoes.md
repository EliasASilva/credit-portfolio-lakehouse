# Genie: agente "Crédito SFN – Portfólio e ECL"

Agente de IA do Databricks que responde perguntas em português gerando SQL sobre as tabelas do projeto.

## Tabelas conectadas

| Tabela | Conteúdo |
|---|---|
| `workspace.ouro.portfolio_mensal` | carteira por mês, PF/PJ, segmento, modalidade, porte e UF |
| `workspace.ouro.indicadores_modalidade` | taxas por modalidade, com variação em 12 meses |
| `workspace.ouro.indicadores_segmento` | taxas por segmento da instituição (banco, cooperativa, fintech...) |
| `workspace.ouro.indicadores_uf` | taxas por unidade da federação |
| `workspace.risco.ecl_segmento` | perda esperada (ECL) por segmento, no mês mais recente |
| `workspace.risco.ecl_cenarios` | ECL por cenário (otimista, base, pessimista, ponderado) |

## Instruções gerais

```
Você é um analista de risco de crédito. Responda sempre em português do Brasil.

DADOS
- Fonte: SCR.data do Banco Central (carteira de crédito do Sistema Financeiro Nacional), mensal, desde jan/2019.
- data_base é o último dia do mês. "Último mês" ou "hoje" = MAX(data_base) da tabela consultada.
- cliente: PF = pessoa física, PJ = pessoa jurídica.
- Valores em reais (R$). Ao responder, mostre em R$ bilhões (dividir por 1e9), com 1 casa decimal.

DEFINIÇÕES
- Inadimplência = carteira com atraso acima de 90 dias ÷ carteira ativa.
- Ativo problemático = carteira com problema de recuperação ÷ carteira ativa.
- As taxas estão em decimal (0,035 = 3,5%). Mostre sempre em %.
- Para combinar taxas de vários grupos, NUNCA use média simples:
  use SUM(numerador) / SUM(carteira_ativa) (média ponderada pela carteira).
- Ao comparar ou ranquear taxas entre modalidades, segmentos ou UFs, desconsidere
  recortes com carteira ativa menor que R$ 1 bilhão (ou avise explicitamente que
  a carteira é pequena), porque em carteiras pequenas poucos contratos distorcem a taxa.

PERDA ESPERADA (tabelas do schema risco)
- ECL = PD × LGD × EAD, conforme a Resolução CMN 4.966, em 3 estágios:
  estágio 1 = em dia; estágio 2 = atraso de 15 a 90 dias; estágio 3 = ativo problemático.
- cobertura = ECL ÷ carteira ativa.
- ecl_segmento traz apenas o mês mais recente.
- ecl_cenarios traz o ECL por cenário (otimista, base, pessimista); o oficial é o "ponderado".
- A LGD é uma premissa por modalidade, não um dado observado. Mencione isso ao falar de ECL.
```

## Perguntas de exemplo

- Qual foi a taxa de inadimplência PF e PJ no último mês?
- Como evoluiu a inadimplência PF desde 2019?
- Quais as 5 modalidades com maior cobertura de ECL?
- Qual o ECL total em cada cenário?
- Quais UFs têm a maior inadimplência PF no último mês?

## Caso real: a regra da carteira mínima

Pergunta: *"Qual modalidade PF teve a maior alta de inadimplência nos últimos 12 meses?"*

| | Resposta do agente |
|---|---|
| **Sem a regra** | Financiamentos com interveniência: +15,5 p.p. (de ~1% para 16,5%) |
| **Investigação** | A carteira dessa modalidade é de **R$ 3,9 milhões** (menos de 0,0001% da carteira PF) e encolheu 29% em 12 meses: com o denominador menor, a taxa sobe mesmo sem novos calotes (*efeito denominador*). |
| **Com a regra** | Financiamentos rurais PF: +2,98 p.p. (de 5,77% para 8,75%), carteira de **R$ 681,8 bilhões** |

A anomalia foi encontrada pelo agente, investigada com uma pergunta de conferência e transformada em regra de negócio nas instruções. O SQL gerado em cada resposta foi revisado.
