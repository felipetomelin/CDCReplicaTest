# Contorno quando `docker compose pull` falha (rede/proxy)

Se aparecer erro de conexão com `docker-images-prod.*.r2.cloudflarestorage.com` ao rodar `docker compose up -d`, use uma das opções abaixo.

---

## 1. Ajustar proxy no Docker Desktop

O erro costuma aparecer quando a rede bloqueia o acesso direto ao Docker Hub.

- Abra **Docker Desktop** → **Settings** (engrenagem) → **Resources** → **Proxies**.
- Se você **não usa proxy**: deixe em "No proxy" / desmarque "Manual proxy" e salve.
- Se você **usa proxy** (empresa/VPN): marque "Manual proxy", preencha **Web Server (HTTP)** e **Secure Web Server (HTTPS)** com o mesmo endereço (ex: `http://proxy.empresa:3128`). Salve e reinicie o Docker.
- Depois: **Apply & Restart** e tente de novo:
  ```bash
  docker compose pull
  docker compose up -d
  ```

---

## 2. Usar outra rede

- Teste em **outra rede** (ex.: celular como hotspot).
- Se funcionar, o bloqueio provavelmente é da rede atual (firewall, proxy, ISP). Ajuste proxy (item 1) ou use VPN.

---

## 3. Baixar em outro PC e trazer as imagens (save/load)

Se em **outro computador** (ou outra rede) o `docker compose pull` funcionar, você pode trazer as imagens para este PC.

**No PC com internet que consegue fazer pull:**

```bash
cd C:\Users\tomel\Desktop\Prog\CDCReplicaTest
docker compose pull
docker save -o mongodb.tar mongo:7.0
docker save -o kafka.tar apache/kafka:3.7.0
docker save -o ravendb.tar ravendb/ravendb:6.0-ubuntu-latest
docker save -o kafka-ui.tar provectuslabs/kafka-ui:latest
```

Copie os arquivos `*.tar` para o PC com problema (pendrive, rede, etc.).

**No PC com problema (onde o pull falha):**

```bash
cd C:\Users\tomel\Desktop\Prog\CDCReplicaTest
docker load -i mongodb.tar
docker load -i kafka.tar
docker load -i ravendb.tar
docker load -i kafka-ui.tar
docker compose up -d
```

O serviço `mongo-init-replica` usa a mesma imagem `mongo:7.0`, então não precisa de outro tar.

---

## 4. Conferir firewall e antivírus

- Antivírus ou firewall podem bloquear o Docker acessar a internet.
- Teste desativar temporariamente ou liberar o Docker (e `*.cloudflarestorage.com` / porta 443) nas regras.

---

## 5. Testar conectividade

No PowerShell:

```powershell
Test-NetConnection -ComputerName docker-images-prod.6aa30f8b08e16409b46e0173d6de2f56.r2.cloudflarestorage.com -Port 443
```

Se falhar, a rede está bloqueando o acesso ao CDN do Docker Hub; use outra rede, proxy ou o método do save/load (item 3).
