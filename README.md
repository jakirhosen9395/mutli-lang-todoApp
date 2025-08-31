
# A1 Micro‑Service Stack — **Auth**, **Todo**, **Report**, **Admin**, **Frontend**

এক কথায়: এটি একটি **JWT (RS256)** ভিত্তিক **micro‑service** সিস্টেম। Services: 
- **auth** (FastAPI, Python) → user register/login, token issue/refresh
- **todo** (Fastify, Node.js) → টুডু CRUD
- **report-user** (Go + chi) → user‑wise রিপোর্ট/aggregation
- **admin** (Fastify, Node.js) → read‑only admin APIs
- **frontend** (React + Vite + Nginx) → single‑page UI
- **mongo** (MongoDB 7) → database

---

## 🧭 Architecture (Mermaid)

```mermaid
flowchart LR
  subgraph Client
    Browser[React/Vite Frontend]
  end

  subgraph Services
    AUTH[auth (FastAPI)]:::svc
    TODO[todo (Fastify)]:::svc
    REPORT[report-user (Go)]:::svc
    ADMIN[admin (Fastify)]:::svc
  end

  DB[(MongoDB 7)]:::db

  Browser -- HTTP/HTTPS --> AUTH
  Browser -- HTTP/HTTPS --> TODO
  Browser -- HTTP/HTTPS --> REPORT
  Browser -- HTTP/HTTPS --> ADMIN

  AUTH <-- JWT RS256 verify --> TODO
  AUTH <-- JWT RS256 verify --> REPORT
  AUTH <-- JWT RS256 verify --> ADMIN

  AUTH --- DB
  TODO --- DB
  REPORT --- DB
  ADMIN --- DB

classDef svc fill:#eef,stroke:#88a,stroke-width:1px;
classDef db fill:#efe,stroke:#7a7,stroke-width:1px;
```

---

## 📦 Repo Layout (সংক্ষেপ)

```
a1/
├─ docker-compose.yml
├─ .env                            # sample env
├─ secrets/                        # jwt keys (dev only)
├─ database/mongo-init.js          # users/todos indexes, seed helper
├─ auth/ {main.py, Dockerfile, requirements.txt}
├─ todo/ {todo.js, Dockerfile, package.json}
├─ report-user/ {main.go, go.mod, Dockerfile}
├─ admin/ {admin.js, Dockerfile, package.json}
└─ frontend/ {src/, Dockerfile, docker/, vite config...}
```

---

## 🔌 Default Ports & Health

| Service       | Port | Health path      | Notes |
|---------------|-----:|------------------|-------|
| mongo         | 27017| n/a              | `mongo-init.js` indexes |
| auth          | 8001 | `/health`        | JWT issue/refresh |
| todo          | 8002 | `/health`        | CRUD + checklists |
| report-user   | 8003 | `/health`        | user report `/api/report/me` |
| admin         | 8004 | `/healthz`       | read‑only aggregates |
| frontend      | 5173 | `/`              | served via Nginx |

---

## 🔐 Environment Variables (মূল)

**Common:**

- `MONGO_URI` → `mongodb://appuser:appsecret@mongo:27017/app?authSource=app`
- `JWT_ISSUER`, `JWT_AUDIENCE`
- `JWT_RS256_PRIVATE_PATH` (only `auth`), `JWT_RS256_PUBLIC_PATH` / `JWT_PUBLIC_KEY_PATH` (verifiers)
- `CORS_ALLOWED_ORIGINS` → `http://localhost:5173` (comma separated)
- `LOG_LEVEL` → `info|debug`
- `SERVICE_VERSION` → `1.0.0`

**Per service ports (override):**
- `PORT_AUTH` `PORT_TODO` `PORT_REPORT` `PORT_ADMIN`

**Frontend runtime (Nginx entrypoint থেকে inject):**
- `AUTH_URL` `TODO_URL` `REPORT_URL` `ADMIN_URL`
- `BACKEND_VERSION_PREFIX` → উদাহরণ: `1.`

> ⚠️ **Known mismatch:** `frontend/src/lib/config.js` ফাইলে `window.__APP_CONFIG__` পড়ছে, কিন্তু Nginx `config.js` তে লেখা হচ্ছে `window.__RUNTIME_CONFIG__`. দুটোকে **একই নাম** দিন। Quick‑fix: `config.js`‑এ `window.__APP_CONFIG__ = {...}` ব্যবহার করুন।

---

## 🚀 Installation — Local (Docker Compose)

### Prereq
- `Docker` + `Docker Compose`
- `make` optional

### Steps
```bash
cd a1
cp .env .env.local   # চাইলে এডিট করুন
docker compose up -d --build

# verify
docker compose ps
curl -f http://localhost:8001/health
curl -f http://localhost:8002/health
curl -f http://localhost:8003/health
curl -f http://localhost:8004/healthz
```

UI: `http://localhost:5173`

**First‑run**
1. UI → **Register** → login
2. **Todo** পেজে item add/update/delete
3. **Reports** পেজে summary দেখুন

**Logs (debugging)**
```bash
docker compose logs -f mongo
docker compose logs -f auth
docker compose logs -f todo
docker compose logs -f report-user
docker compose logs -f admin
docker compose logs -f frontend
```

---

## 🧪 Local without Docker (optional, dev‑only)

Mongo চালু রাখুন, এরপর আলাদা shell এ:

**auth (Python/FastAPI)**
```bash
cd a1/auth
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export MONGO_URI="mongodb://localhost:27017/app"
export JWT_RS256_PRIVATE_PATH="../secrets/jwt_rs256_private.pem"
export JWT_RS256_PUBLIC_PATH="../secrets/jwt_rs256_public.pem"
uvicorn main:app --host 0.0.0.0 --port 8001
```

**todo (Node/Fastify)**
```bash
cd a1/todo
npm i
export MONGO_URI="mongodb://localhost:27017/app"
export JWT_PUBLIC_KEY_PATH="../secrets/jwt_rs256_public.pem"
node todo.js
```

**report-user (Go)**
```bash
cd a1/report-user
go mod download
export MONGO_URI="mongodb://localhost:27017/app"
export JWT_PUBLIC_KEY_PATH="../secrets/jwt_rs256_public.pem"
go run main.go
```

**admin (Node/Fastify)**
```bash
cd a1/admin
npm i
export MONGO_URI="mongodb://localhost:27017/app"
export JWT_PUBLIC_KEY_PATH="../secrets/jwt_rs256_public.pem"
node admin.js
```

**frontend (Vite)**
```bash
cd a1/frontend
npm i
# Vite vars
export VITE_AUTH_URL="http://localhost:8001"
export VITE_TODO_URL="http://localhost:8002"
export VITE_REPORT_URL="http://localhost:8003"
export VITE_ADMIN_URL="http://localhost:8004"
npm run dev  # http://localhost:5173
```

---

## 🖧 Deployment — Multiple VMs (on‑prem/private cloud)

### Topology (minimum)
- VM‑A: **mongo**
- VM‑B: **auth**
- VM‑C: **todo**
- VM‑D: **report-user**
- VM‑E: **admin + frontend** (বা আলাদা VM)

সব VM একই private network/Subnet এ।

### Security
- Mongo (27017) খুলুন শুধুমাত্র app VMs থেকে
- Services (8001–8004) খুলুন শুধুমাত্র Frontend VM থেকে
- Public expose: শুধু **frontend** (80/443)

### Steps (উদাহরণ: auth VM)
```bash
# copy only its subdir + .env (edited)
scp -r a1/auth a1/secrets a1/.env vm-b:/opt/a1/
ssh vm-b

cd /opt/a1/auth
docker build -t a1-auth:1 .
docker run -d --name auth --restart unless-stopped \
  --env-file ../.env \
  -e MONGO_URI="mongodb://appuser:appsecret@<mongo-private-ip>:27017/app?authSource=app" \
  -e CORS_ALLOWED_ORIGINS="https://frontend.example.com" \
  -v /opt/a1/secrets:/secrets:ro \
  -p 8001:8001 a1-auth:1
```

**todo/report-user/admin** একই প্যাটার্নে চালান; কেবল `-p`/env গুলো সার্ভিস অনুযায়ী দিন।

**frontend VM**
```bash
cd /opt/a1/frontend
docker build -t a1-frontend:1 .
docker run -d --name frontend --restart unless-stopped \
  -e AUTH_URL="https://api.example.com/auth" \
  -e TODO_URL="https://api.example.com/todo" \
  -e REPORT_URL="https://api.example.com/report" \
  -e ADMIN_URL="https://api.example.com/admin" \
  -e BACKEND_VERSION_PREFIX="1." \
  -p 80:80 a1-frontend:1
```
> নোট: উপরের URL‑গুলো reverse‑proxy (Nginx/Traefik) বা AWS ALB path‑routing ধরেই দেয়া।

---

## ☁️ Deployment — AWS (multiple EC2)

### Reference design
- **VPC**: 2× public subnets (ALB/CloudFront), 2× private subnets (EC2)
- **EC2**: 
  - `ec2-mongo` (gp3 EBS with backups)
  - `ec2-auth`, `ec2-todo`, `ec2-report`, `ec2-admin`
  - `ec2-frontend` (optional; better: S3+CloudFront)
- **ALB (HTTPS)**: `api.example.com`
  - Rules (path‑based):
    - `/auth/*` → target group: auth:8001
    - `/todo/*` → target group: todo:8002
    - `/report/*` → target group: report-user:8003
    - `/admin/*` → target group: admin:8004
- **ACM cert** for `api.example.com` + `app.example.com`
- **Security Groups**:
  - ALB: 443 from Internet
  - API EC2: allow 8001–8004 from ALB only
  - Mongo: allow 27017 from API EC2 SG only
- **Secrets**: AWS **Secrets Manager** or **SSM Parameter Store**. EC2 **User Data** বা **ssm-agent** দিয়ে env files লিখুন।

### Bootstrap (example: Amazon Linux 2023)
```bash
# on each EC2
sudo dnf install -y docker
sudo systemctl enable --now docker

# pull from ECR (recommended) or build on box
docker run --version
```

**Mongo EC2**
```bash
docker run -d --name mongo --restart unless-stopped \
  -p 27017:27017 \
  -e MONGO_INITDB_ROOT_USERNAME=${MONGO_INITDB_ROOT_USERNAME} \
  -e MONGO_INITDB_ROOT_PASSWORD=${MONGO_INITDB_ROOT_PASSWORD} \
  -v /data/mongo:/data/db \
  -v $(pwd)/database/mongo-init.js:/docker-entrypoint-initdb.d/mongo-init.js:ro \
  mongo:7.0
```

**Auth EC2 (behind ALB, path `/auth`)**
```bash
docker run -d --name auth --restart unless-stopped \
  --env-file /etc/a1/auth.env \
  -e MONGO_URI="mongodb://appuser:appsecret@<mongo-priv-ip>:27017/app?authSource=app" \
  -v /etc/a1/secrets:/secrets:ro \
  -p 8001:8001 <ECR>/a1-auth:1
```

**Todo / Report / Admin** অনুরূপভাবে চালান।

**Frontend (best: S3+CloudFront)**
- `npm run build` → `dist/` S3 bucket এ upload
- CloudFront + ACM cert + `app.example.com`
- Runtime config: `AUTH_URL=https://api.example.com/auth` ইত্যাদি

> Minimal বিকল্প: `ec2-frontend` এ Nginx container (উপরে VM উদাহরণ মত)।

---

## 🔑 JWT Keys (RS256)

Dev keys আছে `a1/secrets/` এ। Production‑এ নিজস্ব keypair ব্যবহার করুন:

```bash
mkdir -p /etc/a1/secrets && cd /etc/a1/secrets
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:4096 -out jwt_rs256_private.pem
openssl rsa -in jwt_rs256_private.pem -pubout -out jwt_rs256_public.pem
chmod 600 jwt_rs256_private.pem jwt_rs256_public.pem
```

**auth** service‑এ private+public, অন্য services‑এ শুধু public key mount করুন:
- `JWT_RS256_PRIVATE_PATH=/secrets/jwt_rs256_private.pem`
- `JWT_RS256_PUBLIC_PATH=/secrets/jwt_rs256_public.pem` (auth)
- `JWT_PUBLIC_KEY_PATH=/secrets/jwt_rs256_public.pem` (todo/admin/report-user)

---

## 🗄️ Mongo: Users/Indexes/Seed

`database/mongo-init.js` প্রথমবার container run‑এ:
- `users`, `todos`, `refresh_tokens` collections‑এ প্রয়োজনীয় indexes তৈরি করে
- ঐচ্ছিক admin seeding section কমেন্ট আউট করা আছে। Admin দরকার হলে সেকশন ঠিক করে enable করে চালান বা Mongo shell দিয়ে role elevate করুন।

Backup:
```bash
mongodump --uri="mongodb://appuser:appsecret@mongo:27017/app?authSource=app" -o ./dump-$(date +%F)
```

---

## 🧪 API Quick‑check (local)

```bash
# register
curl -s -XPOST http://localhost:8001/api/auth/register \
 -H 'Content-Type: application/json' \
 -d '{"email":"u1@example.com","password":"secret123","name":"U1"}' | jq .

# login
TOK=$(curl -s -XPOST http://localhost:8001/api/auth/login \
 -H 'Content-Type: application/json' \
 -d '{"email":"u1@example.com","password":"secret123"}' | jq -r .access_token)

# create todo
curl -s -XPOST http://localhost:8002/api/todos \
 -H "Authorization: Bearer $TOK" \
 -H 'Content-Type: application/json' \
 -d '{"title":"read docs","due":"2025-12-31"}' | jq .
```

---

## 🔍 Troubleshooting

- **Frontend API base URL ভুল/খালি** → Nginx `config.js` vs `CONFIG` mismatch ঠিক করুন (উপরে উল্লেখ করা fix)।
- **401 from todo/report/admin** → `JWT_PUBLIC_KEY_PATH` path ঠিক আছে? public key mismatch?
- **CORS** → `CORS_ALLOWED_ORIGINS` ঠিক domain দিন, multiple হলে comma separated।
- **Mongo auth failure** → `MONGO_URI`‑এর `authSource=app` আছে তো?
- **Ports already in use** → `.env` এ `PORT_*` override করুন বা `-p` mapping বদলান।
- **Health failing** → `docker logs` দেখে error trace ধরুন; Mongo up না হলে auth/todo উঠবে না।

---

## 🛡️ Security Checklist (prod)

- Secrets → **AWS Secrets Manager/SSM**, never bake keys in image
- TLS everywhere → ALB/CloudFront + ACM
- Limited SG rules → only what’s needed
- Proper CORS → only your domains
- Mongo backups + PITR policy
- Least‑privilege IAM for EC2/ECR
- Turn on structured logs shipping (CloudWatch/ELK)
- Rotate JWT keys if compromised; revoke refresh tokens

---

## 📈 Observability

- All services log JSON/plain with levels (`LOG_LEVEL`)
- Health endpoints: `/health` or `/healthz`
- Add liveness/readiness in orchestrators (ECS/K8s) if you adopt them

---

## 📌 What to change per environment

| Context     | Must change                                 |
|-------------|----------------------------------------------|
| Local       | `CORS_ALLOWED_ORIGINS=http://localhost:5173` |
| Multi‑VM    | `MONGO_URI` host → Mongo VM IP, CORS → FE URL, mount `/secrets` |
| AWS EC2     | All public URLs → ALB paths, secrets → SSM/Secrets Manager, SG rules |

---

## ✅ Done

Local compose, multi‑VM, AWS EC2 তিনভাবে deploy করার **end‑to‑end** নির্দেশনা এখানে আছে। কোড already production‑leaning (health checks, structured logs, env‑driven). আপনি Kubernetes/ECS এ নিলে একই env‑vars + health কনসেপ্ট 그대로 প্রযোজ্য।
