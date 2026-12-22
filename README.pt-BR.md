# opencode-session-messages

Plugin do OpenCode V2 que permite que sessões de agente raiz troquem mensagens
de texto entre si, em uma máquina ou entre duas máquinas.

Status: experimental (0.2). O protocolo da ponte e o layout do estado podem
mudar.

- `session_list` lista as outras sessões raiz vivas (locais e remotas).
- `session_send` enfileira uma mensagem para uma delas.
- A entrega usa sempre `session.synthetic`, nunca um prompt do usuário. O texto
  entregue começa com `[session-messages] ` e avisa que a mensagem vem de outra
  sessão de agente, não do usuário, e não aprova nada.

## Instalação

Adicione o pacote à configuração do OpenCode (`opencode.json` ou
`opencode.jsonc`):

```json
{
  "$schema": "https://opencode.ai/config.json",
  "plugins": ["github:bortolidiego/opencode-session-messages"]
}
```

Ou pela CLI do OpenCode:

```sh
opencode plugin add github:bortolidiego/opencode-session-messages
```

O pacote exporta uma parte de servidor (`"."`) e uma parte de TUI (`"./tui"`).
Segundo a documentação de plugins do OpenCode, uma entrada carrega todas as
partes do pacote: a parte de TUI é carregada automaticamente junto com a de
servidor a partir da entrada em `plugins` no `opencode.json(c)`, então não é
preciso adicionar o mesmo pacote ao `cli.json`. Um pacote só de TUI vai no
`cli.json`. Veja <https://opencode.ai/docs/plugins>,
<https://opencode.ai/docs/build/plugins> e
<https://opencode.ai/docs/build/plugins/cli>.

A parte de TUI publica a sessão visível no terminal a cada 2 segundos em
`open/<pid>.json` dentro do diretório de estado, e apaga o arquivo ao sair. O
servidor (filho da TUI) lê o sinal fresco do processo pai e adota essa sessão,
registrando-a e permitindo que receba mensagens sem nenhuma chamada de
ferramenta. Uma sessão filha adota a sessão pai, e trocar a sessão visível
descarta o registro adotado anteriormente. Quando o sinal fica nulo ou o
arquivo é removido (a TUI saiu), a sessão adotada pela tela para de ser listada
e atendida: o plugin remove só o próprio registro dessa sessão. Uma sessão
registrada por ferramenta ou evento permanece, e um registro de outra instância
viva nunca é apagado. Uma janela aberta antes de o plugin carregar naquela
location só aparece pelo sinal da TUI; um sinal velho (mais de 2 minutos) não
muda nada.

O comando da ponte também é instalado pelo pacote como
`opencode-session-messages-bridge`:

```sh
npm i -g github:bortolidiego/opencode-session-messages
```

## Configuração

Passe opções ao plugin com a forma de objeto no `opencode.json(c)` (a mesma
forma funciona no `cli.json` para plugins só de TUI):

```json
{
  "$schema": "https://opencode.ai/config.json",
  "plugins": [
    {
      "package": "github:bortolidiego/opencode-session-messages",
      "options": {
        "stateDir": "/home/voce/.local/state/opencode-session-messages",
        "machine": "notebook"
      }
    }
  ]
}
```

Todas as opções são opcionais. Variáveis de ambiente servem de fallback; uma
opção sempre vence a variável de ambiente, que vence o padrão:

| Opção | Variável de ambiente | Padrão | Significado |
| --- | --- | --- | --- |
| `stateDir` | `SESSION_MESSAGES_STATE_DIR` | `~/.local/state/opencode-session-messages` | Raiz do estado (pastas 0700, arquivos 0600) |
| `machine` | `SESSION_MESSAGES_MACHINE` | `local` | Rótulo enviado à máquina remota |
| `remote` | `SESSION_MESSAGES_REMOTE` | nenhum | `{ "name": "...", "command": ["..."] }`; a variável guarda o mesmo objeto JSON como texto. A opção vence; JSON inválido ou de formato errado significa só local e nunca derruba. Sem ele o plugin é só local e nunca cria processo |
| `remoteTimeoutMs` | - | `10000` | Prazo de uma chamada a `remote.command`; ao estourar, o filho é morto e a fila de saída fica para a volta seguinte |
| `intervalMs` | - | `15000` | Período da vigilância em milissegundos; atualiza registros, entrega pendências e faz uma volta da ponte |
| `argv` | - | `process.argv` | Usado só para detectar `serve` / `serve --service`; hosts e testes podem injetar |

O comando da ponte (`opencode-session-messages-bridge`) tem prazo próprio de
stdin: `SESSION_MESSAGES_BRIDGE_TIMEOUT_MS` (milissegundos positivos, padrão
`8000`). Se o stdin nunca termina, a ponte sai com código diferente de zero e
stdout vazio; o padrão fica abaixo do prazo do transporte.

**Modo serviço (`serve --service`):** um processo atende várias sessões. Toda
sessão raiz vista pelos eventos do servidor (`session.created`,
`session.execution.started`, `session.inbox.enqueued`) ou por chamada de
ferramenta é anunciada e atendida; `session.list` nunca é fonte e subagente
nunca é anunciado. Sessão sem atividade por 12 horas sai da lista (renovar o
registro não é atividade; eventos e uso de ferramenta são). Sem `--service` o
comportamento sozinho continua: uma sessão por processo. Num processo de
servidor, um setup novo substitui a vigilância anterior e herda as sessões
aprendidas; um encerramento de location da própria pasta do plugin seguido do
cleanup é uma evicção, então a vigilância continua renovando e entregando até
um setup posterior assumir.

**Trava da ponte:** `<stateDir>/bridge/lock.json` guarda o processo dono da
volta da ponte. Só o dono da trava roda uma volta por vez; trava fresca de outro
processo vivo pula a volta e fica intacta, enquanto trava de processo morto é
recuperada na volta seguinte. A trava fica entre voltas e é removida no dispose.

**`stateDir` personalizado:** o OpenCode não repassa as opções do
`opencode.json(c)` para a parte de TUI. Defina `SESSION_MESSAGES_STATE_DIR` no
ambiente (as duas partes leem) ou repita a mesma entrada em objeto, com
`options`, no `cli.json`. Sem isso a TUI grava no diretório padrão e uma janela
recém-aberta só aparece depois de usar uma ferramenta ou gerar um evento.

## Exemplo local

Duas sessões do OpenCode na mesma máquina compartilham o `stateDir`. Em uma
sessão o agente chama:

```json
{ "name": "session_list", "arguments": {} }
```

Ele vê os ids das outras sessões vivas (título e diretório) e envia:

```json
{
  "name": "session_send",
  "arguments": { "to": "ses_other", "text": "Os testes passaram na minha branch." }
}
```

Só sessões raiz vivas são listadas: processo morto, registro velho (mais de 2
minutos) ou sessão subagente nunca são janela. Subagente não envia mensagens;
use a sessão raiz.

## Exemplo remoto

Configure um comando `remote` para rodar `opencode-session-messages-bridge` na
outra máquina. `remote.command` é uma lista argv (o plugin não interpola
shell). Por exemplo, via SSH:

```json
{
  "plugins": [
    {
      "package": "github:bortolidiego/opencode-session-messages",
      "options": {
        "machine": "notebook",
        "remote": {
          "name": "server",
          "command": ["ssh", "my-server", "opencode-session-messages-bridge"]
        }
      }
    }
  ]
}
```

Ou via Docker:

```json
{
  "remote": {
    "name": "server",
    "command": ["docker", "exec", "-i", "my-container", "opencode-session-messages-bridge"]
  }
}
```

A ponte fala JSON por stdin/stdout:

- Entrada: `{ "machine": "...", "windows": [...], "messages": [...], "acks": [...] }`
- Saída: `{ "windows": [...], "messages": [...], "confirmed": [...] }`

Sessões remotas aparecem como `<remote.name>:<sessionID>` no `session_list` e
são endereçadas do mesmo jeito no `session_send`. O lado remoto precisa de
Node.js e do pacote instalado (`npm i -g github:bortolidiego/opencode-session-messages`),
que fornece o comando `opencode-session-messages-bridge`. A ponte usa
`SESSION_MESSAGES_STATE_DIR` ou o diretório de estado padrão daquela máquina.

A ponte funciona nos dois sentidos. Cada troca também guarda no lado remoto as
`input.windows` enviadas pelo iniciador, rotuladas com `input.machine`. Assim
uma máquina remota sem `remote` configurado consegue listar essas sessões com
prefixo de máquina e responder; a resposta entra em `bridge/out` ali e é
apanhada pelo iniciador na troca seguinte. A fila de saída é por par de
destino: cada troca devolve e confirma só as mensagens enfileiradas destinadas
à máquina que está trocando, então um ack nunca apaga mensagens de outro par.
As janelas guardadas expiram quando o iniciador para de renová-las (`updatedAt`
velho sai da listagem), e a entrada da ponte continua validada.

## Notas de segurança

- `remote.command` roda com as suas credenciais (por exemplo agente SSH e
  chaves). Só configure comandos em que você confia. Quem consegue executar o
  comando da ponte é confiável como o SSH (ou outro transporte) que o executa:
  o rótulo `machine` do payload da ponte não é autenticado.
- Uma mensagem recebida é texto não confiável de outra sessão de agente. Não é
  o usuário e não aprova nada: ações irreversíveis, mudanças em produção e
  merges continuam exigindo a aprovação explícita do usuário.
- Pastas de estado são 0700 e arquivos são 0600; a gravação de JSON é atômica
  (arquivo temporário e depois rename).
- Ids de sessão são validados antes de virar caminho de arquivo. A entrega usa
  claim por rename atômico; claim deixado por processo morto é recuperado uma
  vez, e o claim de um dono vivo nunca é tomado.
- A entrada da ponte é validada; entrada malformada sai com código diferente de
  zero, e entradas inválidas de mensagem são ignoradas sem derrubar a sessão.
  Erros do plugin são registrados e engolidos.
- A entrega é pelo menos uma vez (at-least-once), não exatamente uma vez. Se o
  processo cair no meio — por exemplo depois de um `session.synthetic` bem
  sucedido, mas antes do marcador durável de processado ou da limpeza do claim
  — a mensagem fica reivindicada ou é reenviada com o mesmo id sintético
  estável. A deduplicação por id do OpenCode normalmente evita uma segunda
  entrega aceita, mas uma duplicata ainda é possível se o servidor não
  deduplicar esse id ou se a queda acontecer fora dessa janela. Mensagens na
  fila remota só são removidas depois que o par confirma ou dá o ack; mensagens
  sem ack são reenviadas.

## Requisitos

- OpenCode V2 com o pacote `@opencode/plugin` (declarado como dependência do
  pacote).
- Node.js 22.18 ou mais novo (os arquivos `.ts` do plugin rodam com a remoção
  de tipos nativa do Node, sem build e sem flags). A ponte e seus auxiliares
  são `.js` puros para também rodarem com `node` simples dentro de
  `node_modules`.
- Os testes usam só o runner nativo do Node e diretórios temporários; não
  precisam de rede, SSH, Docker nem OpenCode rodando:

```sh
node --test
```
