# 08 - Divisão do trabalho e decisões

## Divisão sugerida para a dupla

Os nomes devem substituir “Pessoa A” e “Pessoa B” quando a dupla escolher as responsabilidades. A divisão evita que ambos alterem simultaneamente os mesmos arquivos, mas mantém revisão cruzada.

| Tarefa | Responsável principal | Revisor | Dependência | Estimativa |
| --- | --- | --- | --- | --- |
| Confirmar contratos e parâmetros | Ambos | Ambos | Nenhuma | 30 min |
| Criar módulo Maven e configuração | Pessoa A | Pessoa B | Contratos | 1 h |
| Implementar avaliação crítica | Pessoa A | Pessoa B | Módulo | 30 min |
| Implementar restaurante em alta | Pessoa A | Pessoa B | Módulo | 1 h |
| Implementar join e Allen | Pessoa A | Pessoa B | Módulo | 1,5 h |
| Implementar estado de retreinamento | Pessoa A | Pessoa B | Módulo | 1,5 h |
| Testes `TopologyTestDriver` | Pessoa A | Pessoa B | Topologias | 1,5 h |
| Integrar Docker, tópicos e Compose | Pessoa A | Pessoa B | JAR funcional | 1 h |
| Contrato e tabela no backend | Pessoa B | Pessoa A | Contrato final | 1 h |
| Projeção, dashboard e SSE | Pessoa B | Pessoa A | Backend base | 1,5 h |
| Seção no frontend | Pessoa B | Pessoa A | API pronta | 1,5 h |
| Testes backend e build frontend | Pessoa B | Pessoa A | Integração | 1 h |
| Smoke test completo | Ambos | Ambos | Todas as fases | 1,5 h |
| Slides e ensaio | Ambos | Ambos | Smoke test | 1,5 h |

Se uma das pessoas tiver mais experiência com Java/Kafka, ela deve assumir a Pessoa A. Se não houver essa diferença, a Pessoa A fica com Streams e a Pessoa B com integração Web.

## Pontos de sincronização

1. Antes de codificar: aprovar contratos, nomes e limiares.
2. Depois das topologias: revisar `Topology#describe()` e testes juntos.
3. Antes do frontend: congelar o JSON de `situation.detected`.
4. Depois do Compose: executar uma situação de cada tipo.
5. Antes da apresentação: cada pessoa deve conseguir explicar a parte da outra.

## Política de revisão

- O responsável principal implementa e executa os testes de sua parte.
- O revisor confere contrato, critérios de aceite e possíveis efeitos nos componentes existentes.
- Mudanças em contrato ou decisão arquitetural exigem atualização deste arquivo.
- Não misturar refatorações não relacionadas com commits do Trabalho 2.
- A integração deve ser feita com o worktree limpo e commits pequenos.

## Registro de decisões

| ID | Decisão | Motivo | Estado |
| --- | --- | --- | --- |
| D01 | Continuar no domínio TasteMatch | Toda a infraestrutura Web e Kafka já está pronta | Aceita |
| D02 | Criar uma única aplicação Streams | Menos serviços, build e configuração | Aceita |
| D03 | Usar uma topologia com quatro ramos | Compartilha leitura e configuração sem perder clareza | Aceita |
| D04 | Manter o evento composto como pedido após lote de interações | É o evento complexo documentado na etapa 1 | Aceita |
| D05 | Desativar o monitor SQLite no fluxo padrão | Evita duplicidade e atende ao requisito de Kafka Streams | Aceita |
| D06 | Usar um único tópico `detected-situations` | Mesmo envelope e mesmo consumidor | Aceita |
| D07 | Usar `Before` na conversão | Relação simples, demonstrável e coerente com o domínio | Aceita |
| D08 | Usar tumbling window no restaurante em alta | Menor complexidade e fácil explicação | Aceita |
| D09 | Usar timestamp Kafka para janelas | O replay possui `occurred_at` histórico | Aceita |
| D10 | Usar `occurred_at` para Allen | A ordem de domínio deve vir do conteúdo do evento | Aceita |
| D11 | Usar IDs determinísticos | Permite projeção idempotente após reentrega | Aceita |
| D12 | Manter processamento `at_least_once` | Suficiente com efeitos idempotentes e menor risco | Aceita |
| D13 | Tornar limiares configuráveis | Demonstração rápida sem recompilar | Aceita |
| D14 | Não alterar treinamento e MLflow | Não são requisitos novos e já funcionam | Aceita |
| D15 | Exibir situações no dashboard existente | Menor trabalho e contexto já adequado | Aceita |
| D16 | Não criar deduplicação semântica própria nos fluxos de entrada | Produtores idempotentes e IDs derivados determinísticos bastam para a entrega; uma state store adicional aumentaria o escopo | Aceita |
| D17 | Ler de `latest` na primeira subida, não de `earliest` | A carga do Yelp tem milhares de eventos: em `earliest` o processador publicaria dezenas de pedidos de treino de uma vez e encheria o painel com detecções históricas antes da apresentação. Como `auto.offset.reset` só vale sem offset confirmado, a restauração do estado após reinício não muda | Aceita |
| D18 | Emitir `detected_at` e `requested_at` com precisão de milissegundos | É a precisão que os produtores do backend já usam; a de nanossegundos do `Instant` apenas polui o painel e o Kafka UI | Aceita |
| D19 | A carga inicial publica um pedido de treino único, com `source=seed-replay` | Lendo de `latest`, o processador não vê a carga histórica e não fecharia um lote a partir dela; sem o primeiro modelo o `replay live` espera pelo campeão para sempre. É um pedido de inicialização, não um detector: a regra recorrente continua só em Kafka Streams | Aceita |

## Questões que podem exigir revisão

### Volume de alertas da carga inicial

Resolvido por D17. A carga do Yelp publica milhares de eventos antes de o `cep-processor` subir. Em `earliest` isso produziria uma detecção por avaliação histórica de 1 ou 2 estrelas e um pedido de treino a cada 300 eventos, dezenas deles em sequência, com `detected_at` igual ao horário do processamento e não ao do evento. O serviço passou a ler de `latest`: o tópico `detected-situations` começa vazio e cada detecção vista na apresentação é a da ação demonstrada. A consulta limitada às 20 mais recentes continua valendo como proteção do painel.

Uma execução que queira analisar o histórico do Yelp define `STREAMS_AUTO_OFFSET_RESET=earliest` e um `STREAMS_APPLICATION_ID` novo, para que o grupo não tenha offsets confirmados.

### Primeiro treino com a leitura em `latest`

O monitor da etapa 1 pedia o primeiro treino assim que a carga entrava nas matrizes, porque a regra dele era "não há campeão **ou** há 300 eventos novos". O `cep-processor` só conhece a segunda metade dessa regra e, por D17, não lê a carga histórica. Por isso o `replay seed` passou a publicar um pedido único com `source=seed-replay` depois de `_wait_for_seed`, com `event_id` derivado das contagens das matrizes para não duplicar na projeção. Em subidas seguintes o replay nem executa, e a verificação do campeão deixa o pedido de fora caso execute.

### O contador do painel e o lote do processador não compartilham a origem

O painel calcula "eventos novos" como o total projetado menos o retrato do modelo em uso, enquanto o `cep-processor` conta as interações que ele consumiu desde o último lote fechado. Os dois usam `RETRAIN_MIN_EVENTS=300`, mas partem de marcos diferentes: depois de um treino o painel volta a zero e o lote do processador fica onde estava. O número grande do painel é, portanto, a distância até o próximo treino pela contagem do backend, e não o estado da state store.

Durante a demonstração com o gerador de carga a diferença é pequena, porque os dois contam o mesmo fluxo. Expor o lote exato exigiria consultas interativas à state store, que estão fora do escopo (ver [01](01_requisitos_e_escopo.md)). Se a divergência incomodar, a alternativa menor é o painel contar os eventos projetados desde o último pedido de treino em vez do último modelo.

### Cache das state stores

O estado transitório do retreinamento e o filtro `count == threshold` dependem da propagação de atualizações intermediárias. O cache ficará desabilitado nesta entrega. Uma versão posterior poderia modelar a emissão com outra estratégia e reativar o cache.

### Limiar de restaurante em alta

O padrão 3 prioriza uma demonstração confiável. Caso gere alertas demais, aumentar por variável de ambiente sem alterar a regra ou os testes parametrizados.

### Janela de conversão

Dez minutos é suficiente para o fluxo de apresentação. A janela limita o custo do join; a condição `Before` continua obrigatória independentemente do tamanho escolhido.

### Eventos primitivos com o mesmo `event_id`

O processador contará registros recebidos pelo Kafka. Uma publicação intencionalmente repetida com o mesmo `event_id` pode, portanto, entrar novamente em uma agregação. Os produtores já usam idempotência e esse caso não faz parte da demonstração. Se a paridade exata com a deduplicação das matrizes se tornar obrigatória, será necessário acrescentar uma state store de IDs processados com expiração.

## Checklist compartilhado

- [ ] Nomes da dupla atribuídos na tabela de tarefas.
- [ ] Contratos aprovados pelos dois integrantes.
- [ ] Topologias implementadas e revisadas.
- [ ] Testes Kafka Streams verdes.
- [ ] Monitor SQLite fora do fluxo padrão.
- [ ] Backend e frontend integrados.
- [ ] Testes completos e build verde.
- [ ] Smoke test executado do zero.
- [ ] Slides concluídos.
- [ ] Demonstração ensaiada pelas duas pessoas.
- [ ] Plano de contingência disponível offline.
