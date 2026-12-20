# Roadmap

## Entregue

- **1.0.0:** o `RedisStreamsTransport` (o gancho de saída: um stream por nome de mensagem, a ordem global das escritas, o teto aproximado, uma mensagem recusada falhando sozinha e uma conexão perdida fazendo falhar o lote) e o `RedisStreamsSource` (o gancho de entrada: um grupo de consumidores por consumidor, a junção dos streams na ordem escrita, uma entrega devolvida antes das posteriores da sua chave, o stream da fila morta, a recuperação de um processo morto, entregas inválidas nunca descartadas), com a `RedisStreamsTopology`, para o gancho de mensageria da ASpecification 2.14.0.
- **1.0.1:** o contrato do gancho é testado pela bateria pública da ASpecification 2.15.0 (`MessagingContractTestCase`, ver [Escrevendo um satélite](https://github.com/antevemus-it/Antevemus.ASpecification/blob/main/docs/pt-BR/messaging/writing-a-satellite.md)) rodada contra o Redis, em vez de uma cópia privada dela; a API não muda e o núcleo passa a ser exigido em `^2.15`.
- **1.0.2:** exige o predis 3.8.1, porque toda versão 2 do predis tem avisos de segurança e o Composer as recusa; o motivo de uma conexão que não abre cita `StreamInitException`, como o predis 3 a informa.
- **1.0.3:** a CI também roda o PHP 8.5 e o 8.6; a suíte passa nos dois sem mudança.

## Sob demanda

Não planejado; cada item vem quando um consumidor precisar:

- [ ] Redis Cluster testado na CI (hoje as chaves de um prefixo com hash tag ficam num único slot, sem teste).
- [ ] Uma ferramenta de linha de comando para a fila morta: listar, publicar de novo, apagar.
- [ ] Um grupo de consumidores novo criado a partir de um id de entrada dado, além do fim e do começo dos streams.
- [ ] Uma poda pronta do stream da fila morta por idade.

A visão por marcos está no [ROADMAP.md](https://github.com/antevemus-it/Antevemus.ASpecificationRedisStreams/blob/main/ROADMAP.md).
