# 02 - Arquitetura e fluxos

## Visão geral

```mermaid
flowchart LR
    UI[Frontend React] --> API[Backend FastAPI]
    API --> V[view-restaurant]
    API --> C[comment-restaurant]
    API --> R[review-restaurant]

    V --> CEP["cep-processor<br/>Kafka Streams"]
    C --> CEP
    R --> CEP

    V --> VM[Consumidor de visualizações]
    C --> CM[Consumidor de comentários]
    R --> RM[Consumidor de avaliações]

    CEP --> RR[recommender-retrain]
    CEP --> DS[detected-situations]

    RR --> W[Worker de treinamento]
    W --> READY[recommender-ready]

    DS --> P[Projetor do backend]
    RR --> P
    READY --> P
    P --> DB[(backend.db)]
    P --> SSE[SSE]
    SSE --> UI
```

Os fluxos existentes de matrizes e treinamento continuam funcionando. O `cep-processor` é um consumidor adicional dos tópicos primitivos e não interfere nos consumer groups atuais.

## Componente novo

O módulo Maven ficará em `kafka/streams/cep-processor` e produzirá um único JAR executável. O mesmo Dockerfile das aplicações Java copiará o JAR para `/app/cep-processor.jar`.

Responsabilidades do componente:

- configurar a aplicação Kafka Streams;
- desserializar e validar os três contratos primitivos;
- construir as quatro ramificações da topologia;
- manter os estados exigidos por agregações, janelas e joins;
- gerar eventos derivados com IDs determinísticos;
- publicar em `recommender-retrain` e `detected-situations`;
- registrar no log o início, o encerramento e cada situação emitida.

O componente não treina modelos, não acessa SQLite e não atende HTTP.

## Fluxo do evento composto de retreinamento

```mermaid
sequenceDiagram
    participant T as Três tópicos primitivos
    participant S as cep-processor
    participant R as recommender-retrain
    participant W as worker
    participant M as MLflow/modelo

    loop cada evento válido
        T->>S: visualização, comentário ou avaliação
        S->>S: agrega contagens cumulativas e do lote
    end
    Note over S: lote alcança RETRAIN_MIN_EVENTS
    S->>R: recommender.retrain.requested
    R->>W: pedido
    W->>W: confere contagens das matrizes
    W->>M: treina e publica model.ready
```

O monitor atual que consulta os SQLite não ficará ativo no fluxo padrão. Manter os dois detectores ativos criaria pedidos concorrentes para a mesma condição.

## Fluxo das situações de interesse

```mermaid
sequenceDiagram
    participant T as Tópicos primitivos
    participant S as cep-processor
    participant D as detected-situations
    participant P as Projetor FastAPI
    participant B as backend.db
    participant F as Frontend

    T->>S: evento primitivo
    S->>S: filtro, agregação ou join
    S->>D: situation.detected
    D->>P: evento derivado
    P->>B: INSERT se event_id ainda não existe
    P-->>F: SSE situation.detected
    F->>P: GET /api/dashboard para reconciliar estado
```

## Tempo e ordenação

As janelas do Kafka Streams usarão o timestamp do registro Kafka, que representa o momento em que o evento foi publicado. Essa escolha evita que o replay do Yelp, cujos campos `occurred_at` pertencem ao passado, feche ou avance janelas de maneira pouco demonstrável.

A relação de Allen será verificada separadamente com o campo `occurred_at` dos dois eventos envolvidos. Portanto:

- a janela limita quais registros podem ser combinados operacionalmente;
- `occurred_at` define a relação temporal de domínio;
- eventos fora de ordem só geram conversão quando a relação `Before` for verdadeira;
- o grace period absorve uma pequena quantidade de atraso no Kafka.

## Particionamento

- Os tópicos primitivos já possuem três partições.
- Agregações por restaurante usarão `selectKey` e criarão reparticionamento interno.
- O join de visualizações e avaliações usará a chave `user_id|restaurant_id` nos dois lados.
- Os dois lados do join terão o mesmo número de partições e a mesma estratégia de serialização da chave.
- `detected-situations` terá três partições e usará `restaurant_id` como chave de saída.
- `recommender-retrain` continuará usando a chave constante `ensemble`.

## Recuperação e idempotência

State stores persistentes e os changelog topics internos permitem restaurar agregações após reinício. A aplicação terá `application.id=taste-match-cep-v1`; esse identificador não deve ser trocado sem uma migração consciente, pois determina offsets e nomes dos tópicos internos.

Eventos derivados podem ser reentregues. O backend fará `INSERT ... ON CONFLICT DO NOTHING` por `event_id`, como já faz para os demais eventos. O worker continuará conferindo se existem interações novas suficientes antes de treinar, protegendo contra pedidos repetidos.
