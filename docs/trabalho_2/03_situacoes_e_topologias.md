# 03 - Situações de interesse e topologias

## Convenções comuns

Cada tópico será lido inicialmente como `KStream<String, String>`. A preparação comum será:

1. `mapValues` para desserializar JSON no tipo correto;
2. `filter` para retirar mensagens inválidas ou nulas;
3. `map` ou `selectKey` quando a situação exigir outra chave;
4. operação específica da situação;
5. mapeamento para `SituationDetectedEvent` ou `RetrainRequestedEvent`;
6. publicação no tópico de saída.

Uma mensagem inválida será registrada e descartada, sem bloquear a partição.

## S0 - Lote de interações para retreinamento

### Finalidade

Reimplementar em Kafka Streams o evento composto da etapa 1. A cada lote de `RETRAIN_MIN_EVENTS` eventos primitivos válidos, a aplicação publica um pedido de retreinamento.

### Entrada

- `view-restaurant`
- `comment-restaurant`
- `review-restaurant`

### Regra

Os três fluxos são convertidos para um evento canônico que contém o tipo da interação. Em seguida são unidos, recebem a chave `ensemble` e alimentam uma agregação persistente.

O estado conterá:

- contagens cumulativas de visualizações, comentários e avaliações;
- quantidade de eventos no lote atual;
- número do lote emitido;
- indicador de que o limite acabou de ser alcançado.

Ao atingir o limite, o estado registra uma emissão e zera somente a contagem do lote. As contagens cumulativas permanecem disponíveis para `observed_counts`.

### DSL esperada

```text
views.merge(comments).merge(reviews)
  -> map/selectKey("ensemble")
  -> groupByKey
  -> aggregate(RetrainState)
  -> toStream
  -> filter(state.due)
  -> map(RetrainRequestedEvent)
  -> recommender-retrain
```

### Saída

- Tópico: `recommender-retrain`
- Chave: `ensemble`
- Tipo: `recommender.retrain.requested`
- Origem: `kafka-streams`

### Observação de cache

O estado `due=true` é transitório. O cache das state stores deve ser desabilitado para evitar que essa atualização seja combinada com a atualização seguinte antes de chegar ao downstream. A configuração planejada é `statestore.cache.max.bytes=0`.

## S1 - Avaliação crítica

### Finalidade

Detectar imediatamente uma experiência explicitamente negativa. Essa situação comprova o uso de operações stateless sem inventar processamento desnecessário.

### Entrada

- `review-restaurant`

### Regra

Uma avaliação é crítica quando `stars <= CRITICAL_REVIEW_MAX_STARS`. O padrão será 2.

### DSL esperada

```text
reviews
  -> mapValues(JSON para ReviewEvent)
  -> filter(evento válido)
  -> filter(stars <= 2)
  -> map(SituationDetectedEvent)
  -> detected-situations
```

### Saída

- Situação: `critical-review`
- Severidade: `warning`
- Chave de saída: `restaurant_id`
- ID: `situation:critical-review:<event_id-da-avaliacao>`
- Fontes: um evento de avaliação

## S2 - Restaurante em alta

### Finalidade

Detectar concentração recente de interesse em um restaurante. Essa situação comprova agrupamento, janela temporal, state store e agregação.

### Entrada

- `view-restaurant`

### Regra

Um restaurante entra em alta quando recebe ao menos `TRENDING_VIEW_THRESHOLD` visualizações em uma tumbling window de `TRENDING_WINDOW_SECONDS`.

Valores iniciais planejados:

- limiar: 3 visualizações;
- janela: 60 segundos;
- grace period: 10 segundos.

O limiar baixo é intencional para a demonstração. Como é configurável, uma execução real pode usar um valor maior.

### DSL esperada

```text
views
  -> selectKey(restaurant_id)
  -> groupByKey
  -> windowedBy(TimeWindows de 60 s e grace de 10 s)
  -> count
  -> toStream
  -> filter(count == threshold)
  -> map(SituationDetectedEvent)
  -> detected-situations
```

Filtrar `count == threshold` produz uma única situação quando a janela cruza o limiar. O `event_id` determinístico também protege o backend contra reentrega.

### Saída

- Situação: `trending-restaurant`
- Severidade: `info`
- Chave de saída: `restaurant_id`
- ID: `situation:trending:<restaurant_id>:<window-start-epoch-ms>`
- Intervalo: início e fim da janela
- Métricas: `view_count` e `threshold`

## S3 - Interesse convertido

### Finalidade

Detectar quando a visualização de um restaurante é seguida por uma avaliação positiva do mesmo usuário. Essa situação comprova join entre streams, janela e álgebra de Allen.

### Entradas

- `view-restaurant`
- `review-restaurant`, filtrado para `stars >= POSITIVE_REVIEW_MIN_STARS`

### Chave do join

Os dois fluxos serão reagrupados por:

```text
<user_id>|<restaurant_id>
```

### Regra de janela

O join aceitará pares encontrados dentro de `CONVERSION_WINDOW_MINUTES`, inicialmente 10 minutos, com pequeno grace period.

### Relação de Allen

Cada evento primitivo será tratado como um intervalo pontual:

```text
View   = [view.occurred_at, view.occurred_at]
Rating = [rating.occurred_at, rating.occurred_at]
```

A conversão só existe quando:

```text
View BEFORE Rating
view.occurred_at < rating.occurred_at
```

O intervalo do evento derivado será:

```text
[view.occurred_at, rating.occurred_at]
```

Avaliações com o mesmo timestamp, anteriores à visualização, negativas ou pertencentes a outro par usuário-restaurante não satisfazem a situação.

### DSL esperada

```text
views
  -> selectKey(user_id|restaurant_id)
  -> join(
       reviews.filter(stars >= 4).selectKey(user_id|restaurant_id),
       JoinWindows de 10 min
     )
  -> filter(view.occurred_at < rating.occurred_at)
  -> map(SituationDetectedEvent)
  -> detected-situations
```

### Saída

- Situação: `interest-converted`
- Severidade: `info`
- Chave de saída: `restaurant_id`
- ID: `situation:converted:<view-event-id>:<review-event-id>`
- Relação temporal: `before`
- Fontes: IDs da visualização e da avaliação
- Métricas: `stars`

## Cobertura das operações pedidas

| Operação | Onde aparece |
| --- | --- |
| `filter` | Validação, avaliação crítica, nota positiva, Allen e limiares |
| `map` / `mapValues` | Desserialização e construção dos eventos derivados |
| `selectKey` / `groupByKey` | Lote global, restaurante em alta e chave composta do join |
| `aggregate` | Estado e contagens do retreinamento |
| `count` | Visualizações por restaurante e janela |
| `join` | Visualização com avaliação positiva |
| Janela temporal | Restaurante em alta e interesse convertido |
| State store | Agregações, contagem em janela e join |
| Stateless | Avaliação crítica e transformações iniciais |
| Stateful | Retreinamento, restaurante em alta e conversão |
