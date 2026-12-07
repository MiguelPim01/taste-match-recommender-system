# Trabalho 2 - Kafka Streams e CEP

Esta pasta contém a especificação de implementação da segunda etapa do TasteMatch para a disciplina de Sistemas Orientados a Eventos. O objetivo é permitir que a dupla implemente, revise e apresente a mesma solução sem depender de decisões mantidas apenas em conversa.

O plano preserva o sistema da etapa 1 e acrescenta uma aplicação Kafka Streams responsável por quatro detecções: o evento composto de retreinamento que já existia no domínio e três novas situações de interesse. O escopo foi deliberadamente reduzido ao necessário para cumprir o enunciado com baixo risco de integração.

## Situação do planejamento

| Item | Valor |
| --- | --- |
| Estado | Fases 1 a 5 implementadas e testadas; falta validar o Compose em execução |
| Data de referência | 06/12/2026 |
| Entrega prevista no enunciado | 07/12/2026 |
| Domínio | Recomendação e monitoramento de interações com restaurantes |
| Aplicação nova | `cep-processor`, em Java com Kafka Streams DSL |
| Tópico novo | `detected-situations` |
| Estimativa | 11 a 15 horas de implementação, integração e preparação |
| Testes | 44 testes Java e 54 testes do backend, todos verdes |

## Índice

1. [Requisitos e escopo](01_requisitos_e_escopo.md)
2. [Arquitetura e fluxos](02_arquitetura_e_fluxos.md)
3. [Situações de interesse e topologias](03_situacoes_e_topologias.md)
4. [Contratos e configuração](04_contratos_e_configuracao.md)
5. [Plano de implementação](05_plano_de_implementacao.md)
6. [Testes e critérios de aceite](06_testes_e_criterios_de_aceite.md)
7. [Apresentação e demonstração](07_apresentacao_e_demo.md)
8. [Divisão do trabalho e decisões](08_divisao_e_decisoes.md)

Material de apoio: [`topologia.txt`](topologia.txt), a saída de `Topology#describe()` da aplicação, pedida pelo plano de contingência da apresentação.

## Resumo da solução

Os tópicos `view-restaurant`, `comment-restaurant` e `review-restaurant` continuarão sendo a fonte dos eventos primitivos. A aplicação `cep-processor` consumirá os três fluxos, aplicará operações stateless e stateful da DSL e publicará:

- pedidos de retreinamento no tópico existente `recommender-retrain`;
- situações de interesse no novo tópico `detected-situations`.

O backend projetará as situações detectadas no SQLite e as enviará ao frontend por SSE. O painel existente ganhará somente uma seção com as situações recentes. Os consumidores de matrizes, o treinamento RecBole, o MLflow, o publicador de recomendações e as páginas principais do produto permanecem inalterados.

## Andamento da implementação

Atualizado em 06/12/2026:

- [x] módulo Maven `streams/cep-processor` e aplicação executável;
- [x] desserialização segura dos três eventos primitivos;
- [x] situação `critical-review` com operações stateless;
- [x] situação `trending-restaurant` com janela e contagem;
- [x] situação `interest-converted` com `join` e relação de Allen `Before`;
- [x] evento composto de retreinamento com agregação persistente;
- [x] testes de topologia com `TopologyTestDriver`, cobrindo os casos de [06](06_testes_e_criterios_de_aceite.md);
- [x] JAR, tópico `detected-situations` e serviço `cep-processor` adicionados ao Compose;
- [x] monitor Python antigo movido para o profile `legacy-monitor`;
- [x] projeção idempotente de `detected-situations` no backend, com SSE e `recent_situations`;
- [x] seção "Situações detectadas" no dashboard;
- [ ] validar o Compose completo com os três brokers;
- [ ] executar o roteiro final de demonstração.

Os dois últimos itens dependem de uma máquina com o Docker em execução; o restante foi verificado pelos testes automatizados e pela execução do JAR, que imprimiu a topologia registrada em [`topologia.txt`](topologia.txt).

Duas correções de integração surgiram na revisão e estão registradas em [08](08_divisao_e_decisoes.md) como D17 e D19: a leitura em `latest` na primeira subida e o pedido único de treino publicado pela carga inicial.

### Validação executada

| Comando | Resultado |
| --- | --- |
| `cd kafka && mvn -B test` | 44 testes: 10 do módulo `common` e 34 do `cep-processor` |
| `cd backend && uv run pytest -q` | 54 testes |
| `cd frontend && npm run build` | `tsc --noEmit` e build do Vite sem erros |

A validação estática do `compose.yaml` conferiu o grafo de dependências, as redes, os volumes, as variáveis que o `CepSettings` lê e o valor único de `RETRAIN_MIN_EVENTS` entre processador, worker e backend.

## Regra de atualização da documentação

Uma decisão que altere contrato, topologia, limiar, janela, divisão de responsabilidade ou roteiro de demonstração deve ser registrada em [Divisão do trabalho e decisões](08_divisao_e_decisoes.md). Uma tarefa só pode ser marcada como concluída quando seu critério correspondente em [Testes e critérios de aceite](06_testes_e_criterios_de_aceite.md) estiver atendido.
