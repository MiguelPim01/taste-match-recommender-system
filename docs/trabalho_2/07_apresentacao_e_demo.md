# 07 - Apresentação e demonstração

## Objetivo da apresentação

Mostrar que o TasteMatch evoluiu de consumidores Kafka convencionais para uma aplicação de processamento de streams capaz de detectar situações simples e compostas em tempo real.

## Estrutura sugerida dos slides

1. Problema e domínio do TasteMatch.
2. O que já existia na etapa 1.
3. Requisitos adicionais da etapa 2.
4. Arquitetura com o novo `cep-processor`.
5. As quatro situações de interesse.
6. Operações stateless e stateful usadas.
7. Relação `Before` da álgebra de Allen.
8. Demonstração ao vivo.
9. Testes, limitações e próximos passos.

## Pontos que precisam ser explicados

- `KStream` representa o fluxo de registros imutáveis.
- `filter` e `map` não precisam consultar eventos anteriores.
- agregações, joins e janelas precisam de state stores.
- o join requer a mesma chave nos dois lados;
- a janela do join limita candidatos, mas a relação de Allen decide a ordem válida;
- os eventos derivados voltam ao Kafka e podem causar novas ações;
- o backend é uma projeção para leitura, não a origem da detecção.

## Roteiro principal de demonstração

### Preparação

Antes da aula:

1. Executar uma subida limpa do ambiente.
2. Confirmar todos os containers com `docker compose ps`.
3. Abrir previamente frontend, Kafka UI e, opcionalmente, logs do `cep-processor`.
4. Confirmar que `detected-situations` está vazio: na primeira subida o processador lê de `latest` e ignora a carga histórica do Yelp.
5. Entrar com um perfil Yelp.

### Etapa 1 - Avaliação crítica

1. Abrir um restaurante.
2. Dar nota 2.
3. Mostrar `critical-review` aparecendo no dashboard.
4. Mostrar a mensagem no tópico `detected-situations`.
5. Explicar que esse ramo usa somente `filter` e `map`.

### Etapa 2 - Interesse convertido e Allen

1. Abrir outro restaurante, gerando uma visualização.
2. Alguns segundos depois, dar nota 5.
3. Mostrar `interest-converted` no dashboard.
4. Mostrar `interval_start`, `interval_end` e `allen_relation=before`.
5. Explicar a chave `user_id|restaurant_id` e a janela do join.

### Etapa 3 - Restaurante em alta

1. Ligar o gerador de carga do dashboard.
2. Aguardar um restaurante atingir três visualizações em uma janela.
3. Mostrar `trending-restaurant` e sua contagem.
4. Explicar tumbling window, `groupByKey` e `count`.

### Etapa 4 - Evento composto de retreinamento

1. Manter o gerador de carga ligado.
2. Mostrar o contador do painel se aproximando do limiar configurado. Ele conta os eventos projetados desde o modelo em uso; o lote fica na state store do processador, então os dois números são próximos, mas não idênticos.
3. Mostrar `recommender.retrain.requested` com `source=kafka-streams`.
4. Mostrar o pedido de treino no painel.
5. Se o treino terminar a tempo, mostrar `model.ready`; caso contrário, encerrar após provar que o worker aceitou o pedido.

## Duração sugerida

| Parte | Tempo |
| --- | --- |
| Contexto e arquitetura | 3 minutos |
| Topologias e Allen | 4 minutos |
| Demonstração | 6 a 8 minutos |
| Testes e conclusão | 2 minutos |

## Plano de contingência

Uma apresentação não deve depender exclusivamente da rede ou de um treinamento demorado.

Preparar antes da aula:

- capturas do Kafka UI com uma mensagem de cada situação;
- captura do dashboard com as três situações;
- saída de `Topology#describe()`, já versionada em [`topologia.txt`](topologia.txt);
- resultado dos testes da topologia;
- uma execução de retreinamento já concluída no MLflow;
- logs curtos do `cep-processor` e do worker.

Se o treino demorar, explicar que a responsabilidade do Kafka Streams termina ao publicar o pedido válido. O treinamento é assíncrono e já pertence ao fluxo comprovado da etapa anterior.

## Perguntas prováveis

### Por que um único tópico para as situações?

Porque os três eventos têm o mesmo consumidor e envelope. O campo `situation` permite separar os tipos sem criar infraestrutura adicional.

### Onde está o estado?

Nas state stores gerenciadas pelo Kafka Streams, com changelog topics internos para recuperação.

### Por que usar `Before` além da janela?

A janela diz que dois eventos estão próximos. Ela não garante que a visualização aconteceu antes da avaliação. Essa ordem é a condição temporal de Allen.

### Por que o monitor SQLite foi desativado?

Porque a etapa 2 exige que o evento composto seja detectado pelo Kafka Streams. Manter o monitor como produtor ativo duplicaria a regra.

### Por que não usar `occurred_at` como timestamp de toda a janela?

O projeto reproduz eventos Yelp históricos. Usar esses horários diretamente prejudicaria a demonstração ao vivo. A janela usa o timestamp Kafka; a regra de Allen continua usando `occurred_at`.

### Por que o processador não lê os tópicos desde o início?

A carga do Yelp publica milhares de eventos antes de o serviço subir. Lendo de `earliest`, ele publicaria um pedido de treino a cada 300 eventos históricos e uma detecção por cada avaliação antiga de 1 ou 2 estrelas, todas com o horário do processamento. Como `auto.offset.reset` só é consultado quando o grupo ainda não tem offset confirmado, ler de `latest` não muda a recuperação do estado depois de um reinício.

### A solução é exatamente uma vez?

A topologia pode reentregar eventos, mas os IDs derivados são determinísticos e o backend é idempotente. Isso é suficiente para o escopo da entrega.
