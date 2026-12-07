# 05 - Plano de implementação

## Estratégia

A implementação será incremental. Cada fase deve terminar com testes executáveis e sem quebrar o Compose existente. O frontend só começa depois que o contrato produzido pelo Kafka Streams estiver estável.

## Fase 1 - Esqueleto Java e contratos

### Alterações

- Adicionar `org.apache.kafka:kafka-streams` ao dependency management do `kafka/pom.xml`.
- Adicionar o módulo `streams/cep-processor` ao reactor Maven.
- Criar POM com shade plugin e dependência de `common`.
- Criar classe principal, leitura de ambiente e encerramento controlado.
- Criar records para estado de retreinamento e situações detectadas.
- Reutilizar Jackson e o padrão de contratos do módulo `common`.

### Resultado esperado

O módulo compila, imprime a descrição da topologia e encerra corretamente ao receber sinal.

## Fase 2 - Topologias e testes unitários

### Ordem

1. avaliação crítica;
2. restaurante em alta;
3. interesse convertido;
4. lote de retreinamento.

Essa ordem começa pelo ramo stateless, passa para janela e join e deixa o estado customizado por último.

### Alterações

- Criar uma função `buildTopology(StreamsBuilder, Settings)` testável.
- Criar desserialização segura por tópico.
- Implementar os quatro ramos descritos em `03_situacoes_e_topologias.md`.
- Adicionar `kafka-streams-test-utils` no escopo de teste.
- Usar `TopologyTestDriver` e timestamps fixos.

### Resultado esperado

Todos os comportamentos funcionais são comprovados sem subir Docker ou brokers reais.

## Fase 3 - Docker, tópicos e Compose

### Alterações

- Copiar `streams/cep-processor/target/app.jar` no `kafka/Dockerfile`.
- Criar `detected-situations` no inicializador de tópicos da raiz.
- Adicionar o serviço `cep-processor` ao Compose da raiz.
- Iniciar o serviço após a carga inicial do Yelp e com `auto.offset.reset=latest`, para que a carga histórica não gere detecções nem pedidos de treino na primeira subida.
- Retirar `recommender-monitor` do fluxo padrão ou colocá-lo em um profile `legacy-monitor`.
- Passar os mesmos valores de `RETRAIN_MIN_EVENTS` ao Streams, worker e backend.

### Resultado esperado

O Kafka UI mostra o novo tópico, os tópicos internos da aplicação Streams e eventos derivados produzidos pelo serviço.

## Fase 4 - Projeção no backend

### Alterações

- Adicionar `SITUATIONS_TOPIC` e `SituationDetectedEvent` em `contracts.py`.
- Adicionar `DetectedSituation` em `store.py`.
- Adicionar o tópico ao mapa `FEEDS` do projetor.
- Implementar persistência idempotente.
- Incluir o evento no tipo união `ProjectedEvent`.
- Fazer o Hub transmitir `situation.detected` a todas as abas.
- Incluir `recent_situations` no contrato do dashboard.
- Atualizar testes de projeção, dashboard e SSE.

### Resultado esperado

Um evento inserido artificialmente em `detected-situations` aparece uma única vez no banco, na API e no SSE.

## Fase 5 - Interface

### Alterações

- Adicionar os tipos de situação em `frontend/src/api.ts`.
- Adicionar `situation.detected` a `LiveEvents`.
- Criar um componente simples de lista ou tabela.
- Inserir a seção “Situações detectadas” no dashboard.
- Mostrar tipo legível, horário, restaurante, usuário quando houver e métricas principais.
- Atualizar o texto que ainda chama o produtor do retreinamento de “monitor”.

### Resultado esperado

As três situações aparecem de forma compreensível, sem exigir inspeção do JSON ou do Kafka UI.

## Fase 6 - Integração e acabamento

### Alterações

- Atualizar README da raiz e documentação Kafka.
- Executar todos os testes e builds.
- Subir o ambiente do zero.
- Exercitar o roteiro de demonstração.
- Conferir logs, tópicos e dashboard.
- Preparar slides e capturas de contingência.

### Resultado esperado

Uma pessoa que só tenha o repositório e os dados Yelp consegue subir o projeto pelo comando documentado e repetir a demonstração.

## Arquivos previstos

### Novos

```text
kafka/streams/cep-processor/pom.xml
kafka/streams/cep-processor/src/main/java/.../CepProcessorApplication.java
kafka/streams/cep-processor/src/main/java/.../CepTopology.java
kafka/streams/cep-processor/src/main/java/.../CepSettings.java
kafka/streams/cep-processor/src/main/java/.../SituationDetectedEvent.java
kafka/streams/cep-processor/src/main/java/.../RetrainState.java
kafka/streams/cep-processor/src/test/java/.../CepTopologyTest.java
```

Os nomes internos podem ser ajustados, mas a separação entre configuração, construção da topologia, contratos e estado deve ser preservada.

### Modificados

```text
kafka/pom.xml
kafka/Dockerfile
compose.yaml
backend/src/tastematch_api/contracts.py
backend/src/tastematch_api/store.py
backend/src/tastematch_api/kafka/projector.py
backend/src/tastematch_api/realtime/hub.py
backend/src/tastematch_api/routes/dashboard.py
backend/tests/test_projection.py
backend/tests/test_dashboard.py
backend/tests/test_stream.py
frontend/src/api.ts
frontend/src/live.tsx
frontend/src/pages/Dashboard.tsx
frontend/src/styles.css
README.md
```

## Sequência de commits sugerida

1. `feat: adiciona modulo base do processador CEP`
2. `feat: detecta situacoes com Kafka Streams`
3. `test: cobre topologias CEP com timestamps controlados`
4. `chore: integra processador CEP ao compose`
5. `feat: projeta situacoes detectadas no backend`
6. `feat: exibe situacoes detectadas no painel`
7. `docs: documenta trabalho 2 e roteiro de demonstracao`

Commits pequenos facilitam revisão pela dupla e permitem retornar à última fase estável sem descartar o restante do projeto.
