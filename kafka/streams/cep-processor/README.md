# CEP processor

Aplicação Kafka Streams do Trabalho 2. Ela consome os três tópicos de interação do TasteMatch e produz:

- pedidos de retreinamento em `recommender-retrain` a cada lote configurado;
- avaliações críticas, restaurantes em alta e conversões de interesse em `detected-situations`.

## Testes

Na pasta `kafka`:

```bash
mvn -pl streams/cep-processor -am test
```

Os testes usam `TopologyTestDriver`; não é necessário iniciar Kafka ou Docker.

## Execução local

O serviço faz parte do Compose da raiz:

```bash
docker compose up --build cep-processor
```

O monitor Python antigo não inicia mais por padrão. Ele continua disponível somente para comparação:

```bash
docker compose --profile legacy-monitor up recommender-monitor
```

As variáveis e os valores padrão estão documentados em `docs/trabalho_2/04_contratos_e_configuracao.md`.
