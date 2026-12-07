# CEP processor

Aplicação Kafka Streams do Trabalho 2. Ela consome os três tópicos de interação do TasteMatch e produz:

- pedidos de retreinamento em `recommender-retrain` a cada lote configurado;
- avaliações críticas, restaurantes em alta e conversões de interesse em `detected-situations`.

## Testes

Na pasta `kafka`:

```bash
mvn -pl streams/cep-processor -am test
```

Os testes usam `TopologyTestDriver` com timestamps controlados; não é necessário iniciar Kafka ou Docker. Eles aplicam limiares reduzidos — lote de três eventos e três visualizações na janela — para que cada regra seja verificada sem milhares de mensagens.

## Execução local

O serviço faz parte do Compose da raiz:

```bash
docker compose up --build cep-processor
```

O monitor Python antigo não inicia mais por padrão. Ele continua disponível somente para comparação:

```bash
docker compose --profile legacy-monitor up recommender-monitor
```

Na primeira subida o serviço lê os tópicos de `latest`, deixando a carga histórica do Yelp fora das detecções. Para reprocessar os tópicos desde o início, use `STREAMS_AUTO_OFFSET_RESET=earliest` com um `STREAMS_APPLICATION_ID` novo.

As variáveis e os valores padrão estão documentados em `docs/trabalho_2/04_contratos_e_configuracao.md`.
