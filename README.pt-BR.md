# payments-cluster

[English](README.md)

Uma plataforma de pagamentos que roda numa aba do navegador. Os serviços são programas reais: Go compilado para WebAssembly, o servidor
oficial do NATS, PostgreSQL, um modelo antifraude em Python, um data lake em Apache Iceberg e o DuckDB para consultá-lo. Cada um roda no
próprio processo, e eles conversam por uma rede.

Um pagamento entra por uma API HTTP, recebe uma nota de risco, move dinheiro entre contas e termina num arquivo Parquet. Um único trace o
acompanha do começo ao fim.

```mermaid
flowchart LR
  client([cliente HTTP]) -->|POST /v1/payments| api[payments-api]
  api -->|SQL| pg[(PostgreSQL)]
  pg --> relay[outbox-relay]
  relay --> nats{{NATS JetStream}}
  nats <--> antifraud[antifraud]
  nats <--> processor[processor]
  nats <--> ledger[ledger]
  processor -->|SQL| pg
  ledger -->|SQL| pg
  pg --> cdc[cdc]
  cdc --> nats
  nats --> writer[lake-writer]
  writer -->|Parquet, Iceberg| store[(object-store)]
  query[query, DuckDB] --> store
```

## O que tem aqui

| Parte | Quem faz | Onde |
|---|---|---|
| Serviços | Go 1.27, pgx, nats.go | [`internal/`](internal) |
| Fila | o `nats-server` 2.15 oficial com JetStream, num disco que sobrevive a uma queda (uma falta de energia pode perder o último quarto de segundo) | [`cmd/broker`](cmd/broker) |
| Fila em vários aparelhos | o mesmo servidor, com uma cópia de cada mensagem por página, por qualquer canal que a página traga | [`cmd/broker/cluster.go`](cmd/broker/cluster.go), [`docs/members.md`](docs/members.md) |
| Banco | o PostgreSQL 19 compilado pelo PGlite, atrás de um pooler que fala o protocolo do Postgres | [`images/postgres`](images/postgres) |
| Antifraude | CPython 3.14 (Pyodide) e nats-py | [`services/antifraud`](services/antifraud) |
| Captura de mudanças (CDC) | triggers que gravam cada mudança na mesma transação | [`internal/cdc`](internal/cdc) |
| Lake | tabelas Iceberg v2, arquivos Parquet, bronze, silver e gold, compactação e expiração de snapshots antigos | [`internal/lake`](internal/lake), [`lake/models`](lake/models) |
| SQL sobre o lake | DuckDB 1.5 com a extensão de Iceberg | [`images/query`](images/query) |
| Traces, métricas e logs | o SDK do OpenTelemetry, o motor de consulta do Prometheus | [`internal/otelx`](internal/otelx), [`internal/telemetry`](internal/telemetry) |
| Orquestração | um plano de controle que lê manifestos do Kubernetes | [`internal/controlplane`](internal/controlplane), [`deploy/base`](deploy/base) |
| Runtime do navegador | processos, rede e discos dos pods | [`runtime/`](runtime/src) |

## O que muda num navegador

Nada no cluster é simulado, e algumas peças precisaram ser escritas porque as de sempre não cabem numa página.

- **Kubernetes.** Os manifestos são `Deployment`, `Service`, `ConfigMap`, `PersistentVolumeClaim` e `HorizontalPodAutoscaler`. Quem os cumpre é
  um plano de controle feito para este projeto, com rollout, sondas, escala e escala a zero. Um campo que ele não atende é um erro, nunca ignorado.
- **Processos.** Um pod é um Web Worker com memória própria. O limite de memória de um pod em WebAssembly vale: quem passa dele sai como
  `OOMKilled`. Não há limite de CPU, porque uma página não consegue impor um.
- **Rede.** Os bytes vão de pod a pod por canais de mensagem, com controle de fluxo e queda de conexão. Por cima correm os protocolos comuns:
  HTTP, NATS e Postgres. Matar um pod corta as conexões dele.
- **Nós.** O cluster começa com um nó, a aba. Outro navegador pode entrar como segundo nó e rodar alguns dos serviços. Quando ele morre, os serviços
  sobem de novo no primeiro. Veja [docs/nodes.md](docs/nodes.md) (em inglês).
- **Disco.** Os volumes são pastas no armazenamento privado do navegador, e sobrevivem a reinícios e recargas.
- **Object store e gravador de Iceberg.** Os dois foram escritos aqui, em Go. Os testes leem as tabelas de volta com o PyIceberg.
- **O Postgres** tem uma sessão só no navegador, e as transações esperam umas pelas outras. A decodificação lógica não funciona ali, por isso o
  registro de mudanças usa triggers.

## Quebre de propósito

[docs/concurrency.md](docs/concurrency.md) (em inglês) tira uma proteção por vez e diz o que quebra, como ver e o que conserta: atualizações
perdidas, deadlocks, cobrança em dobro, entregas repetidas e um evento que nunca sai. Dá para comparar cinco jeitos de mudar um saldo sob a mesma
carga.

[docs/multiverse.md](docs/multiverse.md) (em inglês) roda o mesmo dia milhares de vezes, cada uma com outro azar, que sai de uma semente: pods que
caem, respostas que se perdem. Ele acha o dia em que o cliente pagou duas vezes, encolhe esse dia e o repete passo a passo. Aqui o Postgres e a
fila são dublês, e um Postgres de verdade confere as respostas do primeiro.

[docs/nodes.md](docs/nodes.md) (em inglês) põe um serviço em outro aparelho, como um celular, e o desliga no meio dos pagamentos.

## Uma fila, vários aparelhos

[docs/members.md](docs/members.md) (em inglês) põe a mesma fila em três páginas, cada uma com uma cópia de tudo. Feche a que lidera, e as outras duas
escolhem um novo líder em cerca de três segundos, sem perder nada. Feche a segunda, e a última se recusa a confirmar.

## Como rodar

É preciso ter Go 1.27 e Node 22.18 ou mais novo.

```sh
npm ci
npm run build      # escreve dist/
```

O [README em inglês](README.md#run-it) tem uma página mínima, em HTML, que liga o cluster e manda um pagamento. Leia ou cancele o corpo de toda
resposta do `cluster.fetch`: uma resposta grande segura o serviço que a envia até lá. As rotas, os assuntos da fila, os esquemas e o lake estão em
[docs/contracts.md](docs/contracts.md), e o `dist/client.d.ts` tem os tipos para TypeScript.

## Testes

```sh
go test -race ./...        # serviços, plano de controle, lake e telemetria, no Linux
npm run test:runtime       # o runtime do navegador, no Node
npm run test:wasm          # a camada de rede, o host e o multiverso, compilados para WebAssembly
npm run test:members       # três filas em WebAssembly, cada uma num processo, com os líderes derrubados
npm run test:images        # depois do npm run build: Postgres, DuckDB e o modelo de fraude, no Node e no Chromium
npm run test:browser       # depois do npm run build: pods, quedas, volumes, um pagamento e um segundo aparelho que morre, no Chromium

cd services/antifraud      # o serviço de fraude, com Python 3.14
pip install --require-hashes -r requirements.txt
python -m unittest
```

Os testes em Go do caminho do pagamento sobem um NATS e um Postgres reais, derrubam serviços no meio do trabalho e conferem se o dinheiro ainda
fecha. Eles precisam dos programas do Postgres instalados e são pulados sem eles.

## O que falta

Os manifestos foram escritos para valer também num Kubernetes comum, com `kubectl apply -k deploy`, num namespace só dele.
As imagens de contêiner para isso ainda não foram publicadas.

As APIs HTTP não têm autenticação. No navegador só a página chega até elas. Numa rede, elas precisam ficar atrás de um gateway: veja
[docs/contracts.md](docs/contracts.md#payments-api-payments-api8080).

## Como contribuir

O [CONTRIBUTING.md](CONTRIBUTING.md) (em inglês) tem as regras e as verificações, e o [SECURITY.md](SECURITY.md) diz como relatar uma
vulnerabilidade em particular.

## Licença

[Apache-2.0](LICENSE). A compilação escreve o `LICENSES.txt` com cada programa das imagens, a versão e a licença dele.
