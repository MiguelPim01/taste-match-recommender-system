# 01 - Requisitos e escopo

## Objetivo

Evoluir o TasteMatch para que a análise de eventos seja executada pela Kafka Streams DSL. A entrega deve demonstrar processamento de eventos complexos, operações sem estado e com estado, álgebra temporal de Allen e visualização Web das situações detectadas.

## Requisitos do enunciado

| Requisito | Como será atendido |
| --- | --- |
| Continuar o domínio da etapa 1 | Manter o recomendador de restaurantes e os três tipos de interação existentes |
| Arquitetura Kafka | Consumir e produzir exclusivamente por tópicos Kafka |
| Backend e frontend Web | Reutilizar FastAPI, React e o dashboard atual |
| Evento composto da etapa 1 em Kafka Streams | Detectar um lote de interações e publicar `recommender.retrain.requested` |
| Outras três situações de interesse | Avaliação crítica, restaurante em alta e interesse convertido |
| Álgebra de Allen em ao menos uma situação | Usar a relação `Before` entre visualização e avaliação positiva |
| Operações stateless | Usar `filter`, `map`/`mapValues` e troca de chave |
| Operações stateful | Usar agregação, contagem, state store, join e janela temporal |
| Visualização amigável | Mostrar as situações no painel e atualizá-las por SSE |
| Apresentação | Demonstrar entradas, topologia, tópicos e resultados em execução |

## Escopo funcional

O Trabalho 2 entregará:

1. Uma aplicação Java Kafka Streams chamada `cep-processor`.
2. Uma topologia com quatro ramos de detecção.
3. Publicação do evento composto de retreinamento no contrato já usado pelo worker.
4. Um tópico comum para as três novas situações.
5. Projeção idempotente das situações no backend.
6. Atualização em tempo real por SSE.
7. Uma seção de situações recentes no dashboard.
8. Testes unitários das topologias e testes de contrato no backend.
9. Documentação e roteiro de demonstração.

## Fora do escopo

Para manter a entrega pequena e previsível, não serão feitos:

- novos modelos de recomendação ou alterações no RecBole;
- análise de sentimento de comentários;
- autenticação real ou mudança no modelo de usuários;
- um microsserviço por situação;
- um tópico por situação;
- uma nova página frontend exclusiva para CEP;
- outro banco de dados;
- consultas interativas às state stores;
- implementação dos quatro tipos de janela estudados;
- garantia de exatamente uma vez de ponta a ponta além da idempotência por `event_id`;
- reescrita dos produtores, consumidores de matrizes ou publicador de recomendações.

## Premissas

- Os três tópicos primitivos mantêm três partições e usam `user_id` como chave na origem.
- Os eventos seguem o [contrato v1 já documentado](../../kafka/docs/02_contratos_de_eventos.md).
- O cluster Kafka, backend, frontend e worker continuam sendo executados pelo Compose da raiz.
- O backend continuará usando SQLite como read model.
- Os limiares serão configuráveis por ambiente para facilitar a demonstração.
- IDs de eventos derivados serão determinísticos e permitirão deduplicação.

## Definição de pronto do trabalho

O trabalho estará pronto quando uma execução limpa do Compose permitir observar, no dashboard e no Kafka UI:

1. uma avaliação de 1 ou 2 estrelas gerando uma situação crítica;
2. um restaurante ultrapassando o limiar de visualizações em uma janela;
3. uma visualização seguida de avaliação positiva gerando uma conversão com relação `Before`;
4. o limiar global de interações gerando um pedido em `recommender-retrain`;
5. o worker aceitando o pedido produzido pelo Kafka Streams sem depender do monitor SQLite antigo.

## Fontes usadas no planejamento

| Material da disciplina | Uso no planejamento |
| --- | --- |
| `Projeto2.pdf` | Requisitos obrigatórios, entrega e apresentação |
| [`docs/trabalho_1/enunciado.pdf`](../trabalho_1/enunciado.pdf) | Papel dos eventos primitivos e do evento composto |
| `Aula5CEP .pdf` | CEP, topologias, janelas e álgebra de Allen |
| `Aula6(KafkaStreams)-parte1.pdf` | Kafka Streams DSL, KStream, operações stateless e stateful |
| `KafkaStreams_parte2.pdf` | State stores, joins, particionamento e noção de tempo |
| `KafkaStreams_parte3.pdf` | Tumbling, hopping, sliding e session windows |
| `jpalmeida-prog-oo-aula-functional-interfaces.pdf` | Lambdas e interfaces funcionais usadas pela DSL Java |

Os slides orientam a escolha técnica, mas não ampliam o escopo obrigatório além do enunciado. O projeto implementará apenas as construções necessárias para demonstrar cada requisito.
