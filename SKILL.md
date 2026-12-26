---
name: preparar-publicacao-otterquest
description: Use quando o dono pedir para preparar o servidor para publicar no Render. Copia backend para publicar-no-github, confere e testa. Nunca envia ao GitHub.
---

# Preparar a publicação do servidor

Explique em português simples e curto.

## Regras que nunca mudam
- **NUNCA** rodar `ENVIAR-PARA-GITHUB.bat`, `git push` nem `git commit` na pasta de publicação. Quem publica é o dono.
- Não mexer no endereço do Render (`callapp-ncwb.onrender.com`), no nome do serviço (`callapp`) nem no nome do banco (`callapp.db`).
- Não mudar código do servidor: só copiar.

## 1. Copiar `backend` → `publicar-no-github`
O que o servidor precisa (confira com o `Dockerfile`): `server.js`, `backup.js`, `totp.js`, `package.json`, `package-lock.json`, `render.yaml`, `Dockerfile` e a pasta `shared/`.
- **Não copiar:** `*.db`, `node_modules`, testes, `.git`. Não apagar nem mudar o `.gitignore` da pasta de destino.
- Compare **por conteúdo**, não por data: `Get-FileHash` (SHA256) de cada arquivo nos dois lados (em `shared/`, arquivo por arquivo). Copie só os que diferem ou faltam.
- Se o `Dockerfile` do backend passar a copiar algum arquivo novo, inclua-o também.
- Arquivo que existe só no destino: não apague; avise.

## 2. Conferir
- `Get-FileHash backend\server.js` e `publicar-no-github\server.js` têm de dar o mesmo valor. Se não, copie de novo e diga.
- Confira que `render.yaml` e `package.json` continuam com o mesmo nome de serviço e banco de antes (compare com o que havia; não troque).

## 3. Subir para ver se dá erro
- Escolha uma porta livre (ex.: 19500 a 19999; confira com `Get-NetTCPConnection`).
- Na pasta `publicar-no-github` **não rode `npm install`** (não criar `node_modules` lá). Use as dependências do backend: `NODE_PATH=<raiz>\backend\node_modules`.
- Variáveis: `PORT=<porta>`, `DB_PATH=<pasta temporária>\publicar-teste.db`, `TURSO_DATABASE_URL=` (vazio), `CALLAPP_NO_DAILY=1`. Comando: `node server.js` em segundo plano.
- Veja se aparece "porta" na saída e se `http://localhost:<porta>/saude` responde. Leia a saída em busca de erro.
- Feche só o servidor que você abriu (pelo PID) e **apague o banco de teste** que ele criou (e os `-wal`/`-shm`). Confirme que não sobrou `.db` em `publicar-no-github`.

## 4. Resposta final: 3 linhas
1. O que foi copiado (nomes) e o que já estava igual.
2. Resultado da conferência do `server.js` e do teste de subir (porta, erro ou não).
3. Lembrete: "Nada foi enviado. Para publicar, rode `ENVIAR-PARA-GITHUB.bat` você mesmo." (só registre como publicado no PROGRESSO.md depois que `/saude` responder no Render).
