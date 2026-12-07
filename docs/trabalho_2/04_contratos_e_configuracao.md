# 04 - Contratos e configuração

## Tópicos

| Tópico | Papel no Trabalho 2 | Chave | Partições |
| --- | --- | --- | --- |
| `view-restaurant` | Entrada primitiva | `user_id` na origem | 3 |
| `comment-restaurant` | Entrada primitiva | `user_id` na origem | 3 |
| `review-restaurant` | Entrada primitiva | `user_id` na origem | 3 |
| `recommender-retrain` | Saída do evento composto | `ensemble` | 3 |
| `detected-situations` | Saída das três novas situações | `restaurant_id` | 3 |

`detected-situations` usará retenção normal. Não será compactado, porque o histórico de detecções é relevante para a apresentação e para o dashboard.

## Contrato do pedido de retreinamento

O contrato já consumido pelo worker será preservado:

```json
{
  "schema_version": 1,
  "event_id": "retrain:streams:<hash-das-contagens>",
  "type": "recommender.retrain.requested",
  "requested_at": "2026-12-05T20:00:00Z",
  "source": "kafka-streams",
  "observed_counts": {
    "views": 180,
    "comments": 60,
    "reviews": 60
  },
  "force": false
}
```

O hash será derivado das contagens cumulativas. Assim, a restauração e reemissão do mesmo estado produz o mesmo `event_id`.

## Contrato das situações detectadas

Todos os tipos usarão um único envelope:

```json
{
  "schema_version": 1,
  "event_id": "situation:converted:view-123:review-456",
  "type": "situation.detected",
  "situation": "interest-converted",
  "severity": "info",
  "detected_at": "2026-12-05T20:00:05Z",
  "user_id": "user-1",
  "restaurant_id": "restaurant-1",
  "interval_start": "2026-12-05T19:59:10Z",
  "interval_end": "2026-12-05T20:00:04Z",
  "allen_relation": "before",
  "source_event_ids": ["view-123", "review-456"],
  "details": {
    "stars": 5
  }
}
```

### Campos

| Campo | Obrigatório | Descrição |
| --- | --- | --- |
| `schema_version` | Sim | Sempre 1 nesta entrega |
| `event_id` | Sim | Identificador determinístico e único |
| `type` | Sim | Sempre `situation.detected` |
| `situation` | Sim | `critical-review`, `trending-restaurant` ou `interest-converted` |
| `severity` | Sim | `info` ou `warning` |
| `detected_at` | Sim | Instante de publicação da situação |
| `user_id` | Não | Presente quando a situação envolve um usuário |
| `restaurant_id` | Sim | Restaurante relacionado à situação |
| `interval_start` | Não | Início da janela ou do intervalo derivado |
| `interval_end` | Não | Fim da janela ou do intervalo derivado |
| `allen_relation` | Não | `before` na conversão |
| `source_event_ids` | Sim | Eventos primitivos usados na detecção; pode ser vazio na situação agregada para não guardar todos os IDs da janela |
| `details` | Sim | Métricas pequenas específicas da situação |

Campos desconhecidos serão ignorados pelo backend para permitir evolução compatível.

## Persistência no backend

A tabela `detected_situations` terá no mínimo:

| Coluna | Tipo | Observação |
| --- | --- | --- |
| `event_id` | texto, PK | Deduplicação |
| `situation` | texto | Tipo da situação |
| `severity` | texto | `info` ou `warning` |
| `detected_at` | texto | ISO 8601 original |
| `detected_ts` | real | Ordenação e consulta |
| `user_id` | texto nulo | Perfil envolvido |
| `restaurant_id` | texto | Restaurante envolvido |
| `interval_start` | texto nulo | Início do intervalo |
| `interval_end` | texto nulo | Fim do intervalo |
| `allen_relation` | texto nulo | Relação usada |
| `source_event_ids` | texto JSON | IDs das fontes |
| `details` | texto JSON | Métricas adicionais |

O endpoint `/api/dashboard` retornará `recent_situations`, limitado às 20 mais recentes.

## Evento SSE

O backend transmitirá:

```text
event: situation.detected
data: <mesmo resumo incluído no dashboard>
```

O frontend usará o SSE para atualizar rapidamente a lista, mas continuará recarregando `/api/dashboard` para reconciliar o estado após desconexões.

## Configuração do `cep-processor`

| Variável | Padrão | Finalidade |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | brokers internos do Compose | Cluster Kafka |
| `STREAMS_APPLICATION_ID` | `taste-match-cep-v1` | Identidade, offsets e state stores |
| `STREAMS_AUTO_OFFSET_RESET` | `latest` | De onde ler na primeira subida, quando ainda não há offset confirmado |
| `RETRAIN_MIN_EVENTS` | `300` | Tamanho do lote de retreinamento |
| `CRITICAL_REVIEW_MAX_STARS` | `2` | Limite da avaliação crítica |
| `POSITIVE_REVIEW_MIN_STARS` | `4` | Nota mínima para conversão |
| `TRENDING_VIEW_THRESHOLD` | `3` | Visualizações para entrar em alta |
| `TRENDING_WINDOW_SECONDS` | `60` | Tamanho da janela de alta |
| `WINDOW_GRACE_SECONDS` | `10` | Atraso tolerado nas janelas |
| `CONVERSION_WINDOW_MINUTES` | `10` | Diferença máxima usada pelo join |

O `RETRAIN_MIN_EVENTS` deve ter o mesmo valor no `cep-processor`, no worker e no backend. Valores divergentes fariam o painel, o detector e a validação do worker discordarem. Mesmo com o valor igual, o painel e a state store contam a partir de marcos diferentes; a diferença está registrada em [08](08_divisao_e_decisoes.md).

## Propriedades Kafka Streams

Configuração inicial planejada:

```text
application.id=taste-match-cep-v1
bootstrap.servers=<KAFKA_BOOTSTRAP_SERVERS>
default.key.serde=org.apache.kafka.common.serialization.Serdes$StringSerde
default.value.serde=org.apache.kafka.common.serialization.Serdes$StringSerde
auto.offset.reset=<STREAMS_AUTO_OFFSET_RESET>
statestore.cache.max.bytes=0
commit.interval.ms=1000
```

`auto.offset.reset` só é consultado quando o grupo da aplicação ainda não tem offset confirmado, ou seja, na primeira subida. O padrão `latest` deixa a carga histórica do Yelp fora das detecções; depois disso a aplicação retoma os offsets confirmados e restaura o estado das state stores, qualquer que seja o valor. Uma execução que precise reprocessar os tópicos desde o início usa `earliest` e um `STREAMS_APPLICATION_ID` novo.

O processamento pode permanecer `at_least_once` nesta entrega. IDs determinísticos e projeções idempotentes tornam reentregas seguras para os efeitos observáveis do projeto.
