import os
import sys
import uuid
import json
from datetime import datetime, timedelta, timezone
from typing import Optional, Dict, Any
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import urlparse

from fastapi import FastAPI, HTTPException, Depends, status
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, EmailStr, Field
from passlib.context import CryptContext
from jose import JWTError, jwt
from motor.motor_asyncio import AsyncIOMotorClient
from bson import ObjectId
from loguru import logger
from aiokafka import AIOKafkaProducer  # Kafka producer (async)

# ---------- .env load (supports parent folder) ----------
try:
    from dotenv import load_dotenv, find_dotenv
    loaded = load_dotenv(find_dotenv(usecwd=True))
    if not loaded:
        parent_env = Path(__file__).resolve().parents[1] / ".env"
        if parent_env.exists():
            load_dotenv(parent_env)
            logger.info(f"Loaded .env from parent: {parent_env}")
        else:
            logger.info("No .env found; using process env only")
except Exception as e:
    logger.warning(f"dotenv load failed: {e}")

# ---------- Config ----------
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/app")
JWT_ISSUER = os.getenv("JWT_ISSUER", "app.local")
JWT_AUDIENCE = os.getenv("JWT_AUDIENCE", "app.clients")
JWT_RS256_PRIVATE_PATH = os.getenv("JWT_RS256_PRIVATE_PATH", "./secrets/jwt_rs256_private.pem")
JWT_RS256_PUBLIC_PATH  = os.getenv("JWT_RS256_PUBLIC_PATH",  "./secrets/jwt_rs256_public.pem")
ACCESS_TOKEN_TTL = int(os.getenv("ACCESS_TOKEN_TTL", "900"))
REFRESH_TOKEN_TTL = int(os.getenv("REFRESH_TOKEN_TTL", "604800"))
LOG_LEVEL = os.getenv("LOG_LEVEL", "info").upper()
SERVICE_VERSION = os.getenv("SERVICE_VERSION", "1.0.0")
CORS_ORIGINS = [o.strip() for o in os.getenv("CORS_ALLOWED_ORIGINS", "http://localhost:5173").split(",") if o.strip()]

# ---------- Kafka Config (optional; if KAFKA_BROKERS is empty, producer stays disabled) ----------
KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "")  # e.g. "kafka:9092" or "b1:9092,b2:9092,b3:9092"
TOPIC_AUTH_EVENTS = os.getenv("KAFKA_TOPIC_AUTH_EVENTS", "auth.events")
TOPIC_AUTH_AUDIT  = os.getenv("KAFKA_TOPIC_AUTH_AUDIT",  "auth.audit")
KAFKA_CLIENT_ID   = os.getenv("KAFKA_CLIENT_ID", "auth-service")
# SASL/SCRAM (prod)
KAFKA_SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL", "")  # PLAINTEXT | SASL_PLAINTEXT | SASL_SSL
KAFKA_SASL_MECHANISM    = os.getenv("KAFKA_SASL_MECHANISM", "")     # SCRAM-SHA-512 | PLAIN | OAUTHBEARER
KAFKA_SASL_USERNAME     = os.getenv("KAFKA_SASL_USERNAME", "")
KAFKA_SASL_PASSWORD     = os.getenv("KAFKA_SASL_PASSWORD", "")

# ---------- Logging ----------
logger.remove()
logger.add(sys.stdout, level=LOG_LEVEL, format="{time} | {level} | {name}:{function}:{line} | {message}")

# ---------- Security helpers ----------
pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
private_key: Optional[str] = None
public_key: Optional[str] = None
mongo_client: Optional[AsyncIOMotorClient] = None
_db = None
security = HTTPBearer()
producer: Optional[AIOKafkaProducer] = None  # Kafka producer handle

# ---------- Models ----------
class RegisterRequest(BaseModel):
    email: EmailStr
    password: str = Field(..., min_length=6)
    role: Optional[str] = Field(default="user", pattern="^(user|admin)$")

class LoginRequest(BaseModel):
    email: EmailStr
    password: str

class RefreshRequest(BaseModel):
    refresh_token: str

class LogoutRequest(BaseModel):
    refresh_token: str

class TokenResponse(BaseModel):
    access_token: str
    refresh_token: str
    token_type: str = "Bearer"
    expires_in: int

class UserResponse(BaseModel):
    user_id: str
    email: str
    role: str

class HealthResponse(BaseModel):
    status: str
    service: str
    version: str

# ---------- Utilities ----------
def load_jwt_keys():
    global private_key, public_key
    try:
        with open(JWT_RS256_PRIVATE_PATH, "r") as f:
            private_key = f.read()
        with open(JWT_RS256_PUBLIC_PATH, "r") as f:
            public_key = f.read()
        logger.info("JWT keys loaded successfully")
    except Exception as e:
        logger.error(f"Failed to load JWT keys: {e}")
        raise RuntimeError("JWT key loading failed") from e

def verify_password(plain_password: str, hashed_password: str) -> bool:
    return pwd_context.verify(plain_password, hashed_password)

def hash_password(password: str) -> str:
    return pwd_context.hash(password)

def _db_name_from_uri(uri: str) -> str:
    try:
        path_db = (urlparse(uri).path or "").strip("/")
        return path_db or "app"
    except Exception:
        return "app"

def _new_jti() -> str:
    return uuid.uuid4().hex

def create_token(data: Dict[str, Any], expires_delta: timedelta) -> str:
    if not private_key:
        raise RuntimeError("Private key not loaded")
    to_encode = data.copy()
    now = datetime.now(timezone.utc)
    to_encode.update({
        "exp": now + expires_delta,
        "iat": now,
        "iss": JWT_ISSUER,
        "aud": JWT_AUDIENCE,
    })
    return jwt.encode(to_encode, private_key, algorithm="RS256")

def verify_token(token: str) -> Dict[str, Any]:
    try:
        if not public_key:
            raise RuntimeError("Public key not loaded")
        payload = jwt.decode(
            token,
            public_key,
            algorithms=["RS256"],
            audience=JWT_AUDIENCE,
            issuer=JWT_ISSUER,
        )
        return payload
    except JWTError as e:
        logger.warning(f"Token verify failed: {e}")
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={"error": {"code": "invalid_token", "message": "Invalid token"}},
        )

async def get_current_user(credentials: HTTPAuthorizationCredentials = Depends(security)) -> Dict[str, Any]:
    token = credentials.credentials
    payload = verify_token(token)
    user_id = payload.get("sub")
    if not user_id:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={"error": {"code": "invalid_token", "message": "Token missing user ID"}},
        )
    return payload

# ---------- Kafka helpers ----------
def _kafka_kwargs() -> Dict[str, Any]:
    """Build kwargs for AIOKafkaProducer from env. Empty dict if brokers not set."""
    if not KAFKA_BROKERS.strip():
        return {}
    kwargs: Dict[str, Any] = {
        "bootstrap_servers": [b.strip() for b in KAFKA_BROKERS.split(",") if b.strip()],
        "client_id": KAFKA_CLIENT_ID or "auth-service",
    }
    if KAFKA_SECURITY_PROTOCOL:
        kwargs["security_protocol"] = KAFKA_SECURITY_PROTOCOL
    if KAFKA_SASL_MECHANISM:
        kwargs["sasl_mechanism"] = KAFKA_SASL_MECHANISM
    if KAFKA_SASL_USERNAME:
        kwargs["sasl_plain_username"] = KAFKA_SASL_USERNAME
    if KAFKA_SASL_PASSWORD:
        kwargs["sasl_plain_password"] = KAFKA_SASL_PASSWORD
    return kwargs

async def _send_event(event_type: str, *, key: str, data: Dict[str, Any], audit: bool = False, meta: Optional[Dict[str, Any]] = None):
    """Non-blocking-ish publish. If producer disabled, silently skip."""
    if not producer:
        return
    try:
        envelope = {
            "event_id": uuid.uuid4().hex,
            "event_type": event_type,
            "event_version": 1,
            "occurred_at": datetime.now(timezone.utc).isoformat(),
            "producer": "auth-service",
            "key": key,
            "data": data,
            "meta": meta or {},
        }
        topic = TOPIC_AUTH_AUDIT if audit else TOPIC_AUTH_EVENTS
        await producer.send_and_wait(
            topic,
            json.dumps(envelope, default=str).encode("utf-8"),
            key=key.encode("utf-8"),
        )
    except Exception as e:
        # Do not fail request path due to Kafka issues
        logger.warning(f"kafka publish failed: {e}")

# ---------- Lifespan ----------
@asynccontextmanager
async def lifespan(app: FastAPI):
    global mongo_client, _db, producer
    load_jwt_keys()
    mongo_client = AsyncIOMotorClient(MONGO_URI)
    db_name = _db_name_from_uri(MONGO_URI)
    _db = mongo_client[db_name]

    # Indexes (idempotent)
    await _db.users.create_index("email", unique=True)
    await _db.users.create_index("role")
    await _db.todos.create_index([("user_id", 1), ("created_at", -1)])
    await _db.todos.create_index([("user_id", 1), ("due_at", 1)])
    await _db.events.create_index([("user_id", 1), ("ts", -1)])
    await _db.events.create_index([("type", 1), ("ts", -1)])
    # Refresh tokens store (revoke + TTL)   [NO TTL HERE to avoid conflict]
    await _db.refresh_tokens.create_index("jti", unique=True)
    await _db.refresh_tokens.create_index([("user_id", 1), ("revoked", 1)])
    # TTL index on exp is created in mongo-init.js with expireAfterSeconds: 0

    # Kafka producer start (best-effort)
    kwargs = _kafka_kwargs()
    if kwargs:
        try:
            producer = AIOKafkaProducer(**kwargs)
            await producer.start()
            logger.info("Kafka producer started for auth-service")
        except Exception as e:
            logger.warning(f"Kafka producer start failed: {e}")
            producer = None
    else:
        logger.info("KAFKA_BROKERS not set; Kafka producer disabled")

    logger.info(f"Auth service started with DB='{db_name}'")
    try:
        yield
    finally:
        if mongo_client:
            mongo_client.close()
        if producer:
            try:
                await producer.stop()
            except Exception:
                pass
        logger.info("Auth service stopped")

# ---------- App ----------
app = FastAPI(title="Auth Service", version=SERVICE_VERSION, lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS or ["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ---------- Routes ----------
@app.post("/api/auth/register", status_code=201)
async def register(request: RegisterRequest):
    try:
        existing_user = await _db.users.find_one({"email": request.email})
        if existing_user:
            raise HTTPException(status_code=409, detail={"error": {"code": "email_exists", "message": "Email already registered"}})
        password_hash = hash_password(request.password)
        user_doc = {
            "email": request.email,
            "password_hash": password_hash,
            "role": request.role or "user",
            "created_at": datetime.now(timezone.utc),
        }
        result = await _db.users.insert_one(user_doc)
        logger.info(f"User registered: {request.email}")

        uid = str(result.inserted_id)
        # Emit event (non-blocking)
        await _send_event(
            "user.registered",
            key=uid,
            data={"user_id": uid, "email": request.email, "role": user_doc["role"], "created_at": user_doc["created_at"].isoformat()},
        )
        return {"user_id": uid}
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Registration error: {e}")
        raise HTTPException(status_code=400, detail={"error": {"code": "invalid_input", "message": "Invalid input data"}})

@app.post("/api/auth/login", response_model=TokenResponse)
async def login(request: LoginRequest):
    try:
        user = await _db.users.find_one({"email": request.email})
        if not user or not verify_password(request.password, user["password_hash"]):
            # audit failed login
            try:
                await _send_event(
                    "user.login.failed",
                    key=request.email,
                    data={"email_hash": request.email, "reason": "invalid_credentials"},
                    audit=True,
                )
            except Exception:
                pass
            raise HTTPException(status_code=401, detail={"error": {"code": "invalid_credentials", "message": "Invalid email or password"}})

        # include role in access token
        user_data = {"sub": str(user["_id"]), "email": user["email"], "role": user.get("role", "user")}
        access_token = create_token(user_data, timedelta(seconds=ACCESS_TOKEN_TTL))

        # refresh token with jti + persist metadata for revoke
        jti = _new_jti()
        refresh_exp = datetime.now(timezone.utc) + timedelta(seconds=REFRESH_TOKEN_TTL)
        refresh_token = create_token({"sub": str(user["_id"]), "jti": jti}, timedelta(seconds=REFRESH_TOKEN_TTL))
        await _db.refresh_tokens.insert_one({
            "user_id": user["_id"],
            "jti": jti,
            "exp": refresh_exp,
            "revoked": False,
            "created_at": datetime.now(timezone.utc),
        })

        await _db.events.insert_one({
            "user_id": user["_id"],
            "type": "login",
            "metadata": {"email": user["email"]},
            "ts": datetime.now(timezone.utc),
        })
        logger.info(f"User logged in: {request.email}")

        # Emit success login
        await _send_event(
            "user.login.succeeded",
            key=str(user["_id"]),
            data={"user_id": str(user["_id"]), "email": user["email"], "jti": jti, "issued_at": datetime.now(timezone.utc).isoformat()},
        )
        return TokenResponse(access_token=access_token, refresh_token=refresh_token, expires_in=ACCESS_TOKEN_TTL)
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Login error: {e}")
        raise HTTPException(status_code=401, detail={"error": {"code": "invalid_credentials", "message": "Authentication failed"}})

@app.post("/api/auth/refresh")
async def refresh_token(request: RefreshRequest):
    try:
        payload = verify_token(request.refresh_token)  # validates iss/aud/exp
        user_id = payload.get("sub")
        jti = payload.get("jti")
        if not user_id or not jti:
            raise HTTPException(status_code=401, detail={"error": {"code": "invalid_refresh", "message": "Invalid refresh token"}})

        doc = await _db.refresh_tokens.find_one({"jti": jti, "user_id": ObjectId(user_id)})
        if not doc or doc.get("revoked"):
            raise HTTPException(status_code=401, detail={"error": {"code": "invalid_refresh", "message": "Refresh token revoked or not found"}})

        # rotate refresh: revoke old, issue new
        await _db.refresh_tokens.update_one({"_id": doc["_id"]}, {"$set": {"revoked": True}})
        new_jti = _new_jti()
        new_exp = datetime.now(timezone.utc) + timedelta(seconds=REFRESH_TOKEN_TTL)
        new_refresh = create_token({"sub": user_id, "jti": new_jti}, timedelta(seconds=REFRESH_TOKEN_TTL))
        await _db.refresh_tokens.insert_one({
            "user_id": ObjectId(user_id),
            "jti": new_jti,
            "exp": new_exp,
            "revoked": False,
            "created_at": datetime.now(timezone.utc),
        })

        user = await _db.users.find_one({"_id": ObjectId(user_id)})
        if not user:
            raise HTTPException(status_code=401, detail={"error": {"code": "invalid_refresh", "message": "User not found"}})

        user_data = {"sub": str(user["_id"]), "email": user["email"], "role": user.get("role", "user")}
        access_token = create_token(user_data, timedelta(seconds=ACCESS_TOKEN_TTL))

        # Emit rotation event
        await _send_event(
            "token.refresh.rotated",
            key=user_id,
            data={"user_id": user_id, "old_jti": jti, "new_jti": new_jti, "exp": new_exp.isoformat()},
        )
        return {"access_token": access_token, "refresh_token": new_refresh, "token_type": "Bearer", "expires_in": ACCESS_TOKEN_TTL}

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Token refresh error: {e}")
        raise HTTPException(status_code=401, detail={"error": {"code": "invalid_refresh", "message": "Token refresh failed"}})

@app.post("/api/auth/logout")
async def logout(request: LogoutRequest, current_user: Dict[str, Any] = Depends(get_current_user)):
    """Revoke the provided refresh token for the current user."""
    try:
        payload = verify_token(request.refresh_token)
        jti = payload.get("jti")
        sub = payload.get("sub")
        if not jti or not sub or sub != current_user["sub"]:
            raise HTTPException(status_code=401, detail={"error": {"code": "invalid_refresh", "message": "Token-sub mismatch"}})

        res = await _db.refresh_tokens.update_one(
            {"jti": jti, "user_id": ObjectId(current_user["sub"]), "revoked": False},
            {"$set": {"revoked": True}}
        )
        ok = res.modified_count == 1
        if ok:
            await _send_event("token.revoked", key=current_user["sub"], data={"user_id": current_user["sub"], "jti": jti})
        return {"status": "ok", "revoked": ok}
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Logout error: {e}")
        raise HTTPException(status_code=400, detail={"error": {"code": "logout_failed", "message": "Unable to logout"}})

@app.post("/api/auth/logout_all")
async def logout_all(current_user: Dict[str, Any] = Depends(get_current_user)):
    """Revoke all active refresh tokens for the current user (all devices)."""
    try:
        res = await _db.refresh_tokens.update_many(
            {"user_id": ObjectId(current_user["sub"]), "revoked": False},
            {"$set": {"revoked": True}}
        )
        count = res.modified_count
        if count > 0:
            await _send_event("tokens.revoked.batch", key=current_user["sub"], data={"user_id": current_user["sub"], "count": int(count)})
        return {"status": "ok", "revoked_count": count}
    except Exception as e:
        logger.error(f"Logout-all error: {e}")
        raise HTTPException(status_code=400, detail={"error": {"code": "logout_all_failed", "message": "Unable to revoke sessions"}})

@app.get("/api/auth/me", response_model=UserResponse)
async def get_me(current_user: Dict[str, Any] = Depends(get_current_user)):
    return UserResponse(user_id=current_user["sub"], email=current_user["email"], role=current_user.get("role", "user"))

@app.get("/health", response_model=HealthResponse)
async def health_check():
    return HealthResponse(status="ok", service="auth", version=SERVICE_VERSION)

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=int(os.getenv("PORT_AUTH", "8001")), reload=False)
