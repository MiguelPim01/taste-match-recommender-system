# 06 - Testes e critérios de aceite

## Estratégia de testes

As topologias serão testadas prioritariamente com `TopologyTestDriver`. O teste controla entradas, timestamps e saídas sem depender de rede, Docker ou temporização real. A integração com backend e frontend será coberta pelos mecanismos já usados nesses componentes.

## Testes do Kafka Streams

### Preparação e validação

- JSON válido é convertido para o record esperado.
- JSON malformado é descartado sem interromper o processamento seguinte.
- Evento com `schema_version`, `type` ou campos obrigatórios inválidos é descartado.
- A chave original não é usada por engano depois de `selectKey`.

Os testes usam limiares reduzidos: lote de três eventos e três visualizações na janela. A regra é a mesma dos valores de produção e o limiar vem da configuração, então o comportamento verificado vale para 300 eventos.

### S0 - Retreinamento

- Eventos abaixo do lote não produzem pedido.
- O evento que fecha o lote produz exatamente um pedido.
- As contagens de `views`, `comments` e `reviews` são corretas.
- O lote seguinte produz um novo pedido.
- O ID é estável quando o mesmo estado é reprocessado.
- O pedido usa a chave `ensemble` e `source=kafka-streams`.

### S1 - Avaliação crítica

- Nota 1 produz situação.
- Nota 2 produz situação.
- Notas 3, 4 e 5 não produzem situação.
- O evento derivado referencia o `event_id` da avaliação.
- A reentrega gera o mesmo ID derivado.

### S2 - Restaurante em alta

- Duas visualizações não cruzam o limiar padrão 3.
- A terceira visualização na mesma janela produz uma situação.
- A quarta visualização não produz uma segunda situação para a janela.
- Visualizações de restaurantes diferentes são contadas separadamente.
- Visualizações em janelas consecutivas produzem situações diferentes.
- Evento dentro do grace period é aceito; evento posterior ao grace é ignorado pela janela fechada.

### S3 - Interesse convertido

- Visualização seguida de nota 4 para o mesmo par produz situação.
- Visualização seguida de nota 5 produz situação.
- Nota 3 não entra no join.
- Avaliação anterior à visualização falha na relação `Before`.
- Timestamps iguais não satisfazem `Before`.
- Usuário diferente não combina.
- Restaurante diferente não combina.
- Eventos fora da janela não combinam.
- O intervalo derivado começa na visualização e termina na avaliação.

## Testes do backend

- Contrato válido de cada situação é aceito.
- Situação inválida é descartada sem bloquear o lote.
- O mesmo `event_id` é persistido uma única vez.
- As situações são ordenadas da mais recente para a mais antiga.
- `/api/dashboard` limita `recent_situations` a 20 itens.
- SSE `situation.detected` chega a todas as abas.
- Reconexão não depende do SSE perdido: o GET restaura a lista.

## Testes do frontend

- TypeScript compila com os novos contratos.
- O dashboard renderiza lista vazia sem erro.
- Cada tipo recebe rótulo em português.
- Campos opcionais não produzem `undefined` visível.
- Um SSE novo atualiza a tela ou dispara a recarga do dashboard.
- A seção continua utilizável em largura móvel.

## Comandos de validação

Os testes Java precisam de JDK 21 e Maven. Sem eles na máquina, o alvo `app-build` do Compose executa o mesmo `mvn -B clean package` dentro da imagem `maven:3.9.11-eclipse-temurin-21`.

```bash
cd kafka
mvn -B test

cd ../backend
uv run pytest -q

cd ../frontend
npm run build

cd ..
docker compose config
docker compose up --build -d
docker compose ps
```

## Smoke test integrado

Com `STREAMS_AUTO_OFFSET_RESET=latest`, o padrão, `detected-situations` começa vazio e cada passo abaixo gera a sua própria detecção.

1. Abrir `http://localhost:3000` e entrar com um perfil.
2. Abrir um restaurante; a visualização deve chegar a `view-restaurant`.
3. Dar nota 2; `critical-review` deve aparecer no tópico e no painel.
4. Abrir outro restaurante e depois dar nota 5; `interest-converted` deve aparecer.
5. Ligar o gerador de carga; `trending-restaurant` deve aparecer.
6. Aguardar 300 novas interações; deve surgir um evento com `source=kafka-streams` em `recommender-retrain`.
7. Confirmar que o worker aceita o pedido e que o monitor SQLite não está em execução.
8. Conferir que o primeiro pedido do tópico tem `source=seed-replay` e é único: ele existe só para iniciar o primeiro modelo depois da carga.
9. Reiniciar `cep-processor` e confirmar que o serviço restaura o estado sem perder a capacidade de detectar novos lotes.

## Critérios de aceite por requisito

| Requisito | Evidência de aceite |
| --- | --- |
| Evento composto em Kafka Streams | Teste do 300º evento e mensagem em `recommender-retrain` |
| Três novas situações | Três tipos presentes em `detected-situations` e no dashboard |
| Álgebra de Allen | Testes `Before`, inverso e igualdade, mais intervalo exibido |
| Stateless | Avaliação crítica implementada por filtro e mapa |
| Stateful | Agregação de lote, count em janela e stream-stream join |
| Filtros e maps | Visíveis na topologia descrita e cobertos por teste |
| Join | Conversão combina view e rating por chave composta |
| Agregação | Estado de retreinamento e contagem de visualizações |
| Janela | Alta e conversão usam janelas configuradas |
| Frontend amigável | Situações legíveis no dashboard, sem consultar JSON |
| Arquitetura Kafka | Entradas e saídas passam por tópicos e aparecem no Kafka UI |

## Bloqueadores de entrega

Os seguintes problemas impedem considerar a entrega pronta:

- dois detectores publicando pedidos de retreinamento;
- topologia sem testes de tempo e janela;
- join feito apenas por `user_id`, combinando restaurantes diferentes;
- situação de Allen apenas descrita, mas não verificada no código;
- alertas visíveis somente nos logs ou Kafka UI;
- demonstração que depende de eventos aleatórios sem limiares ajustáveis;
- divergência de `RETRAIN_MIN_EVENTS` entre os serviços;
- ambiente que sobe do zero e nunca treina o primeiro modelo.
