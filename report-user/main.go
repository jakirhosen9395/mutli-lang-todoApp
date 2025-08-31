package main

import (
	"context"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"
	"github.com/golang-jwt/jwt/v5"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/segmentio/kafka-go"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// ----------------------------- env helpers -----------------------------
func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
func mustAtoi(v string, d int) int {
	n, err := strconv.Atoi(v)
	if err != nil {
		return d
	}
	return n
}
func dbNameFromURI(uri string) string {
	u, err := url.Parse(uri)
	if err != nil {
		return "app"
	}
	name := strings.TrimPrefix(u.Path, "/")
	if name == "" {
		return "app"
	}
	return strings.Split(name, "/")[0]
}
func loadRSAPublicKey(path string) (*rsa.PublicKey, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	block, _ := pem.Decode(b)
	if block == nil {
		return nil, errors.New("invalid PEM")
	}
	if pubAny, err := x509.ParsePKIXPublicKey(block.Bytes); err == nil {
		if pub, ok := pubAny.(*rsa.PublicKey); ok {
			return pub, nil
		}
	}
	if pub, err := x509.ParsePKCS1PublicKey(block.Bytes); err == nil {
		return pub, nil
	}
	return nil, errors.New("unsupported RSA public key format")
}

// ----------------------------- types -----------------------------
type ctxKey string

const (
	ctxUserID               ctxKey = "uid"
	consumerName                   = "report-user-v1"
	defaultGroupID                = "report-user-v1"
)

type Envelope struct {
	EventID      string          `json:"event_id"`
	EventType    string          `json:"event_type"`
	EventVersion int             `json:"event_version"`
	OccurredAt   time.Time       `json:"occurred_at"`
	Producer     string          `json:"producer"`
	Key          string          `json:"key"`
	Data         json.RawMessage `json:"data"`
	Meta         json.RawMessage `json:"meta"`
}

type TodoCreated struct {
	UserID         string     `json:"user_id"`
	TodoID         string     `json:"todo_id"`
	Title          string     `json:"title"`
	Status         string     `json:"status"`
	Completed      bool       `json:"completed"`
	DueAt          *time.Time `json:"due_at"`
	Labels         []string   `json:"labels"`
	ChecklistCount int        `json:"checklist_count"`
}
type TodoUpdated struct {
	UserID       string     `json:"user_id"`
	TodoID       string     `json:"todo_id"`
	Changed      []string   `json:"changed_fields"`
	Status       string     `json:"status"`
	Completed    bool       `json:"completed"`
	DueAt        *time.Time `json:"due_at"`
}
type TodoCompleted struct {
	UserID string `json:"user_id"`
	TodoID string `json:"todo_id"`
	Via    string `json:"via"`
}
type TodoDeleted struct {
	UserID string `json:"user_id"`
	TodoID string `json:"todo_id"`
}
type UserRegistered struct {
	UserID string `json:"user_id"`
	Email  string `json:"email"`
	Role   string `json:"role"`
}
type UserLoginSucceeded struct {
	UserID string    `json:"user_id"`
	Email  string    `json:"email"`
	JTI    string    `json:"jti"`
	Issued time.Time `json:"issued_at"`
}

// ----------------------------- state -----------------------------
type stores struct {
	db                 *mongo.Database
	colTodos           *mongo.Collection // mv_todos (mirror of minimal todo state)
	colCounters        *mongo.Collection // reports_user_counters
	colDaily           *mongo.Collection // reports_user_daily
	colMeta            *mongo.Collection // reports_user_meta
	colEvents          *mongo.Collection // analytics raw events
	colProcessedEvents *mongo.Collection // idempotency
}

func ensureIndexes(ctx context.Context, s *stores) error {
	// mv_todos: unique (user_id, todo_id)
	_, _ = s.colTodos.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "user_id", Value: 1}, {Key: "todo_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "completed", Value: 1}}},
	})
	// counters: unique user
	_, _ = s.colCounters.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "user_id", Value: 1}}, Options: options.Index().SetUnique(true),
	})
	// daily: unique (user_id, date)
	_, _ = s.colDaily.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "user_id", Value: 1}, {Key: "date", Value: 1}}, Options: options.Index().SetUnique(true),
	})
	// meta: unique user
	_, _ = s.colMeta.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "user_id", Value: 1}}, Options: options.Index().SetUnique(true),
	})
	// events: basic
	_, _ = s.colEvents.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "user_id", Value: 1}, {Key: "type", Value: 1}, {Key: "ts", Value: -1}}},
		{Keys: bson.D{{Key: "event_id", Value: 1}}, Options: options.Index().SetUnique(true)},
	})
	// processed_events: unique (consumer, event_id)
	_, _ = s.colProcessedEvents.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "consumer", Value: 1}, {Key: "event_id", Value: 1}}, Options: options.Index().SetUnique(true),
	})
	return nil
}

// ----------------------------- kafka -----------------------------
type kpipe struct {
	readers []*kafka.Reader
	dlq     *kafka.Writer
}

func newKpipe(brokers []string, groupID string, topics []string, dlqSuffix string, startEarliest bool) *kpipe {
	k := &kpipe{}
	for _, t := range topics {
		cfg := kafka.ReaderConfig{
			Brokers:        brokers,
			GroupID:        groupID,
			Topic:          t,
			CommitInterval: time.Second, // manual commit after process
			MaxWait:        500 * time.Millisecond,
		}
		if startEarliest {
			cfg.StartOffset = kafka.FirstOffset
		}
		k.readers = append(k.readers, kafka.NewReader(cfg))
	}
	if dlqSuffix != "" {
		k.dlq = &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Balancer:     &kafka.LeastBytes{},
			RequiredAcks: kafka.RequireAll,
			Async:        false,
		}
	}
	return k
}
func (k *kpipe) close() {
	for _, r := range k.readers {
		_ = r.Close()
	}
	if k.dlq != nil {
		_ = k.dlq.Close()
	}
}

// ----------------------------- consumers -----------------------------
func consumeLoop(ctx context.Context, r *kafka.Reader, s *stores, dlq *kafka.Writer, dlqSuffix string) {
	topic := r.Config().Topic
	log.Info().Str("topic", topic).Msg("consumer loop start")
	for {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return
			}
			log.Warn().Err(err).Str("topic", topic).Msg("fetch failed")
			continue
		}

		if err := handleMessage(ctx, topic, m, s); err != nil {
			log.Error().Err(err).Str("topic", topic).Msg("process failed")
			// send to DLQ and commit to avoid poison-loop
			if dlq != nil && dlqSuffix != "" {
				_ = dlq.WriteMessages(ctx, kafka.Message{
					Topic: topic + dlqSuffix,
					Key:   m.Key,
					Value: m.Value,
					Time:  time.Now(),
					Headers: append(m.Headers, kafka.Header{Key: "error", Value: []byte(err.Error())}),
				})
			}
			// commit anyway to skip this message
			_ = r.CommitMessages(ctx, m)
			continue
		}

		_ = r.CommitMessages(ctx, m)
	}
}

func handleMessage(ctx context.Context, topic string, m kafka.Message, s *stores) error {
	var env Envelope
	if err := json.Unmarshal(m.Value, &env); err != nil {
		return fmt.Errorf("decode envelope: %w", err)
	}
	if env.EventID == "" {
		return fmt.Errorf("missing event_id")
	}
	// idempotency
	_, err := s.colProcessedEvents.InsertOne(ctx, bson.D{
		{Key: "consumer", Value: consumerName},
		{Key: "event_id", Value: env.EventID},
		{Key: "ts", Value: time.Now()},
		{Key: "topic", Value: topic},
	})
	if err != nil {
		// duplicate -> already processed
		var we *mongo.WriteException
		if errors.As(err, &we) && len(we.WriteErrors) > 0 && we.WriteErrors[0].Code == 11000 {
			return nil
		}
		return fmt.Errorf("idempotency insert: %w", err)
	}

	switch {
	case strings.HasPrefix(env.EventType, "todo."):
		return handleTodoEvent(ctx, env, s)
	case strings.HasPrefix(env.EventType, "user.") || strings.HasPrefix(env.EventType, "token."):
		return handleAuthEvent(ctx, env, s)
	default:
		// unknown type -> just store in events table for observability
		return appendRawEvent(ctx, env, s, primitive.NilObjectID, env.EventType)
	}
}

func handleTodoEvent(ctx context.Context, env Envelope, s *stores) error {
	switch env.EventType {
	case "todo.created":
		var p TodoCreated
		if err := json.Unmarshal(env.Data, &p); err != nil {
			return err
		}
		uid, todoOID, err := toIDs(p.UserID, p.TodoID)
		if err != nil {
			return err
		}
		// mirror
		_, err = s.colTodos.UpdateOne(ctx,
			bson.D{{Key: "user_id", Value: uid}, {Key: "todo_id", Value: todoOID}},
			bson.D{{Key: "$setOnInsert", Value: bson.D{
				{Key: "user_id", Value: uid}, {Key: "todo_id", Value: todoOID},
				{Key: "completed", Value: p.Completed}, {Key: "status", Value: p.Status},
				{Key: "due_at", Value: p.DueAt}, {Key: "labels", Value: p.Labels},
			}}},
			options.Update().SetUpsert(true),
		)
		if err != nil {
			return err
		}
		// counters
		incPending := 0
		incCompleted := 0
		if p.Completed {
			incCompleted = 1
		} else {
			incPending = 1
		}
		_, _ = s.colCounters.UpdateOne(ctx,
			bson.D{{Key: "user_id", Value: uid}},
			bson.D{{Key: "$inc", Value: bson.D{
				{Key: "total", Value: 1}, {Key: "completed", Value: incCompleted}, {Key: "pending", Value: incPending},
			}}},
			options.Update().SetUpsert(true),
		)
		// daily created
		day := occurredDay(env.OccurredAt)
		_, _ = s.colDaily.UpdateOne(ctx,
			bson.D{{Key: "user_id", Value: uid}, {Key: "date", Value: day}},
			bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: 1}}}},
			options.Update().SetUpsert(true),
		)
		return appendRawEvent(ctx, env, s, uid, "todo.created")

	case "todo.completed":
		var p TodoCompleted
		if err := json.Unmarshal(env.Data, &p); err != nil {
			return err
		}
		uid, todoOID, err := toIDs(p.UserID, p.TodoID)
		if err != nil {
			return err
		}
		// transition check
		prev := s.colTodos.FindOne(ctx, bson.D{{Key: "user_id", Value: uid}, {Key: "todo_id", Value: todoOID}})
		var prevDoc struct{ Completed bool `bson:"completed"` }
		_ = prev.Decode(&prevDoc)
		if !prevDoc.Completed {
			// set completed
			_, _ = s.colTodos.UpdateOne(ctx,
				bson.D{{Key: "user_id", Value: uid}, {Key: "todo_id", Value: todoOID}},
				bson.D{{Key: "$set", Value: bson.D{{Key: "completed", Value: true}, {Key: "status", Value: "done"}}}},
				options.Update().SetUpsert(true),
			)
			// counters: pending--, completed++
			_, _ = s.colCounters.UpdateOne(ctx,
				bson.D{{Key: "user_id", Value: uid}},
				bson.D{{Key: "$inc", Value: bson.D{{Key: "completed", Value: 1}, {Key: "pending", Value: -1}}}},
				options.Update().SetUpsert(true),
			)
			// daily completed++
			day := occurredDay(env.OccurredAt)
			_, _ = s.colDaily.UpdateOne(ctx,
				bson.D{{Key: "user_id", Value: uid}, {Key: "date", Value: day}},
				bson.D{{Key: "$inc", Value: bson.D{{Key: "completed", Value: 1}}}},
				options.Update().SetUpsert(true),
			)
		}
		return appendRawEvent(ctx, env, s, uid, "todo.completed")

	case "todo.updated":
		var p TodoUpdated
		if err := json.Unmarshal(env.Data, &p); err != nil {
			return err
		}
		uid, todoOID, err := toIDs(p.UserID, p.TodoID)
		if err != nil {
			return err
		}
		// compare completed flip against mirror
		prev := s.colTodos.FindOne(ctx, bson.D{{Key: "user_id", Value: uid}, {Key: "todo_id", Value: todoOID}})
		var prevDoc struct{ Completed bool `bson:"completed"` }
		_ = prev.Decode(&prevDoc)

		_, _ = s.colTodos.UpdateOne(ctx,
			bson.D{{Key: "user_id", Value: uid}, {Key: "todo_id", Value: todoOID}},
			bson.D{{Key: "$set", Value: bson.D{
				{Key: "completed", Value: p.Completed},
				{Key: "status", Value: p.Status},
				{Key: "due_at", Value: p.DueAt},
			}}},
			options.Update().SetUpsert(true),
		)

		if p.Completed && !prevDoc.Completed {
			_, _ = s.colCounters.UpdateOne(ctx,
				bson.D{{Key: "user_id", Value: uid}},
				bson.D{{Key: "$inc", Value: bson.D{{Key: "completed", Value: 1}, {Key: "pending", Value: -1}}}},
				options.Update().SetUpsert(true),
			)
			day := occurredDay(env.OccurredAt)
			_, _ = s.colDaily.UpdateOne(ctx,
				bson.D{{Key: "user_id", Value: uid}, {Key: "date", Value: day}},
				bson.D{{Key: "$inc", Value: bson.D{{Key: "completed", Value: 1}}}},
				options.Update().SetUpsert(true),
			)
		}
		return appendRawEvent(ctx, env, s, uid, "todo.updated")

	case "todo.deleted":
		var p TodoDeleted
		if err := json.Unmarshal(env.Data, &p); err != nil {
			return err
		}
		uid, todoOID, err := toIDs(p.UserID, p.TodoID)
		if err != nil {
			return err
		}
		// read mirror to know bucket
		doc := s.colTodos.FindOne(ctx, bson.D{{Key: "user_id", Value: uid}, {Key: "todo_id", Value: todoOID}})
		var state struct{ Completed bool `bson:"completed"` }
		_ = doc.Decode(&state)
		_, _ = s.colTodos.DeleteOne(ctx, bson.D{{Key: "user_id", Value: uid}, {Key: "todo_id", Value: todoOID}})

		decPending := 0
		decCompleted := 0
		if state.Completed {
			decCompleted = 1
		} else {
			decPending = 1
		}
		_, _ = s.colCounters.UpdateOne(ctx,
			bson.D{{Key: "user_id", Value: uid}},
			bson.D{{Key: "$inc", Value: bson.D{{Key: "total", Value: -1}, {Key: "completed", Value: -decCompleted}, {Key: "pending", Value: -decPending}}}},
			options.Update().SetUpsert(true),
		)
		return appendRawEvent(ctx, env, s, uid, "todo.deleted")
	default:
		// ignore other todo.* noise
		var who struct{ UserID string `json:"user_id"` }
		_ = json.Unmarshal(env.Data, &who)
		uid := toUserOID(who.UserID)
		return appendRawEvent(ctx, env, s, uid, env.EventType)
	}
}

func handleAuthEvent(ctx context.Context, env Envelope, s *stores) error {
	switch env.EventType {
	case "user.registered":
		var p UserRegistered
		if err := json.Unmarshal(env.Data, &p); err != nil {
			return err
		}
		uid := toUserOID(p.UserID)
		// seed meta & counters
		_, _ = s.colMeta.UpdateOne(ctx, bson.D{{Key: "user_id", Value: uid}},
			bson.D{{Key: "$setOnInsert", Value: bson.D{{Key: "user_id", Value: uid}}}, {Key: "$max", Value: bson.D{{Key: "last_activity", Value: env.OccurredAt}}}},
			options.Update().SetUpsert(true),
		)
		_, _ = s.colCounters.UpdateOne(ctx,
			bson.D{{Key: "user_id", Value: uid}},
			bson.D{{Key: "$setOnInsert", Value: bson.D{{Key: "total", Value: 0}, {Key: "completed", Value: 0}, {Key: "pending", Value: 0}}}},
			options.Update().SetUpsert(true),
		)
		return appendRawEvent(ctx, env, s, uid, "user.registered")
	case "user.login.succeeded":
		var p UserLoginSucceeded
		_ = json.Unmarshal(env.Data, &p)
		uid := toUserOID(p.UserID)
		_, _ = s.colMeta.UpdateOne(ctx, bson.D{{Key: "user_id", Value: uid}},
			bson.D{{Key: "$max", Value: bson.D{{Key: "last_activity", Value: env.OccurredAt}}}},
		)
		return appendRawEvent(ctx, env, s, uid, "user.login.succeeded")
	default:
		// other tokens.* events -> bump last_activity only
		var x struct{ UserID string `json:"user_id"` }
		_ = json.Unmarshal(env.Data, &x)
		uid := toUserOID(x.UserID)
		if uid != primitive.NilObjectID {
			_, _ = s.colMeta.UpdateOne(ctx, bson.D{{Key: "user_id", Value: uid}},
				bson.D{{Key: "$max", Value: bson.D{{Key: "last_activity", Value: env.OccurredAt}}}},
				options.Update().SetUpsert(true),
			)
		}
		return appendRawEvent(ctx, env, s, uid, env.EventType)
	}
}

func appendRawEvent(ctx context.Context, env Envelope, s *stores, uid primitive.ObjectID, typ string) error {
	doc := bson.D{
		{Key: "event_id", Value: env.EventID},
		{Key: "type", Value: typ},
		{Key: "producer", Value: env.Producer},
		{Key: "ts", Value: env.OccurredAt},
	}
	if uid != primitive.NilObjectID {
		doc = append(doc, bson.E{Key: "user_id", Value: uid})
	}
	if len(env.Data) > 0 {
		var any map[string]any
		_ = json.Unmarshal(env.Data, &any)
		doc = append(doc, bson.E{Key: "data", Value: any})
	}
	_, err := s.colEvents.InsertOne(ctx, doc)
	return err
}

func toIDs(userID, todoID string) (primitive.ObjectID, primitive.ObjectID, error) {
	uid, err := primitive.ObjectIDFromHex(userID)
	if err != nil {
		return primitive.NilObjectID, primitive.NilObjectID, fmt.Errorf("bad user_id")
	}
	tid, err := primitive.ObjectIDFromHex(todoID)
	if err != nil {
		return primitive.NilObjectID, primitive.NilObjectID, fmt.Errorf("bad todo_id")
	}
	return uid, tid, nil
}
func toUserOID(userID string) primitive.ObjectID {
	uid, err := primitive.ObjectIDFromHex(userID)
	if err != nil {
		return primitive.NilObjectID
	}
	return uid
}
func occurredDay(t time.Time) string { return t.UTC().Format("2006-01-02") }

// ----------------------------- auth middleware -----------------------------
func jwtMiddleware(pub *rsa.PublicKey, iss, aud string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h := r.Header.Get("Authorization")
			if !strings.HasPrefix(h, "Bearer ") {
				http.Error(w, "missing bearer token", http.StatusUnauthorized)
				return
			}
			tok := strings.TrimPrefix(h, "Bearer ")
			parsed, err := jwt.Parse(tok, func(t *jwt.Token) (interface{}, error) {
				if _, ok := t.Method.(*jwt.SigningMethodRSA); !ok {
					return nil, errors.New("unexpected signing method")
				}
				return pub, nil
			}, jwt.WithIssuer(iss), jwt.WithAudience(aud))
			if err != nil || !parsed.Valid {
				http.Error(w, "invalid token", http.StatusUnauthorized)
				return
			}
			claims, ok := parsed.Claims.(jwt.MapClaims)
			if !ok {
				http.Error(w, "invalid claims", http.StatusUnauthorized)
				return
			}
			sub, _ := claims["sub"].(string)
			if sub == "" {
				http.Error(w, "missing sub", http.StatusUnauthorized)
				return
			}
			if _, err := primitive.ObjectIDFromHex(sub); err != nil {
				http.Error(w, "invalid sub", http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ctxUserID, sub)))
		})
	}
}

// ----------------------------- main -----------------------------
func main() {
	// logging
	zerolog.TimeFieldFormat = time.RFC3339
	lvl, _ := zerolog.ParseLevel(env("LOG_LEVEL", "info"))
	zerolog.SetGlobalLevel(lvl)

	// env
	port := env("PORT_REPORT", "8003")
	mongoURI := env("MONGO_URI", "mongodb://localhost:27017/app")
	dbName := dbNameFromURI(mongoURI)
	todosCol := env("COLLECTION_TODOS", "mv_todos")
	eventsCol := env("COLLECTION_EVENTS", "events")
	pubPath := env("JWT_PUBLIC_KEY_PATH", "/secrets/jwt_rs256_public.pem")
	issuer := env("JWT_ISSUER", "app.local")
	audience := env("JWT_AUDIENCE", "app.clients")
	corsAllowed := strings.Split(env("CORS_ALLOWED_ORIGINS", "http://localhost:5173"), ",")

	// Kafka env
	kBrokers := splitNonEmpty(env("KAFKA_BROKERS", "kafka:9092"))
	kGroup := env("KAFKA_GROUP_ID", defaultGroupID)
	topics := splitNonEmpty(env("KAFKA_TOPICS", "auth.events,todo.events"))
	dlqSuffix := env("KAFKA_DLQ_SUFFIX", ".dlq")
	startEarliest := strings.EqualFold(env("KAFKA_START_OFFSET", "latest"), "earliest") // set KAFKA_START_OFFSET=earliest to backfill

	// keys
	pubKey, err := loadRSAPublicKey(pubPath)
	if err != nil {
		log.Fatal().Err(err).Msg("load public key failed")
	}

	// Mongo
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	mc, err := mongo.Connect(ctx, options.Client().ApplyURI(mongoURI))
	if err != nil {
		log.Fatal().Err(err).Msg("mongo connect failed")
	}
	if err := mc.Ping(ctx, nil); err != nil {
		log.Fatal().Err(err).Msg("mongo ping failed")
	}
	db := mc.Database(dbName)
	s := &stores{
		db:                 db,
		colTodos:           db.Collection(todosCol),
		colCounters:        db.Collection("reports_user_counters"),
		colDaily:           db.Collection("reports_user_daily"),
		colMeta:            db.Collection("reports_user_meta"),
		colEvents:          db.Collection(eventsCol),
		colProcessedEvents: db.Collection("processed_events"),
	}
	_ = ensureIndexes(context.Background(), s)

	// Kafka
	var kp *kpipe
	if len(kBrokers) > 0 && len(topics) > 0 {
		kp = newKpipe(kBrokers, kGroup, topics, dlqSuffix, startEarliest)
		for _, r := range kp.readers {
			go consumeLoop(context.Background(), r, s, kp.dlq, dlqSuffix)
		}
		log.Info().Strs("topics", topics).Strs("brokers", kBrokers).Str("group", kGroup).Msg("kafka consumers started")
	} else {
		log.Warn().Msg("KAFKA_BROKERS or KAFKA_TOPICS not set; running API-only (no consumption)")
	}

	// Router
	r := chi.NewRouter()
	r.Use(chimw.RequestID, chimw.RealIP, chimw.Recoverer, chimw.Timeout(30*time.Second))
	// CORS
	r.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			origin := req.Header.Get("Origin")
			ao := "*"
			if len(corsAllowed) == 1 && strings.TrimSpace(corsAllowed[0]) != "" {
				ao = strings.TrimSpace(corsAllowed[0])
			} else if origin != "" {
				ao = origin
			}
			w.Header().Set("Access-Control-Allow-Origin", ao)
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type")
			w.Header().Set("Access-Control-Allow-Methods", "GET, OPTIONS")
			if req.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			next.ServeHTTP(w, req)
		})
	})

	// health
	r.Get("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "ok", "service": "report-user", "version": env("SERVICE_VERSION", "1.0.0"),
		})
	})

	// JWT guard
	r.Group(func(pr chi.Router) {
		pr.Use(jwtMiddleware(pubKey, issuer, audience))

		// GET /api/report/me?since=30d  or since=YYYY-MM-DD
		pr.Get("/api/report/me", func(w http.ResponseWriter, r *http.Request) {
			sub := r.Context().Value(ctxUserID).(string)
			uid, _ := primitive.ObjectIDFromHex(sub)

			sinceQ := r.URL.Query().Get("since")
			var since time.Time
			if sinceQ == "" || strings.HasSuffix(sinceQ, "d") {
				days := 30
				if strings.HasSuffix(sinceQ, "d") {
					num := strings.TrimSuffix(sinceQ, "d")
					if n, err := strconv.Atoi(num); err == nil && n > 0 && n <= 365 {
						days = n
					}
				}
				since = time.Now().AddDate(0, 0, -days)
			} else {
				t, err := time.Parse("2006-01-02", sinceQ)
				if err != nil {
					http.Error(w, "invalid since param", http.StatusBadRequest)
					return
				}
				since = t
			}

			// counters
			var cnt struct {
				Total     int64 `bson:"total" json:"total_todos"`
				Completed int64 `bson:"completed" json:"completed"`
				Pending   int64 `bson:"pending" json:"pending"`
			}
			_ = s.colCounters.FindOne(r.Context(), bson.D{{Key: "user_id", Value: uid}}).Decode(&cnt)

			// daily
			cur, _ := s.colDaily.Find(r.Context(), bson.D{
				{Key: "user_id", Value: uid},
				{Key: "date", Value: bson.D{{Key: "$gte", Value: since.UTC().Format("2006-01-02")}}},
			}, options.Find().SetSort(bson.D{{Key: "date", Value: 1}}))
			type Daily struct {
				Date      string `json:"date" bson:"date"`
				Count     int64  `json:"count" bson:"count"`
				Completed int64  `json:"completed" bson:"completed"`
			}
			days := []Daily{}
			if cur != nil {
				_ = cur.All(r.Context(), &days)
			}

			// last activity
			var meta struct{ Last *time.Time `bson:"last_activity"` }
			_ = s.colMeta.FindOne(r.Context(), bson.D{{Key: "user_id", Value: uid}}).Decode(&meta)

			resp := map[string]any{
				"user_id":       sub,
				"total_todos":   cnt.Total,
				"completed":     cnt.Completed,
				"pending":       cnt.Pending,
				"last_activity": (*string)(nil),
				"daily":         days,
				"meta": map[string]string{
					"range":   func() string { if sinceQ == "" { return "last-30d" } else { return sinceQ } }(),
					"service": "report-user",
					"version": env("SERVICE_VERSION", "1.0.0"),
				},
			}
			if meta.Last != nil {
				s := meta.Last.UTC().Format(time.RFC3339)
				resp["last_activity"] = &s
			}

			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(resp)
		})
	})

	// server
	srv := &http.Server{Addr: ":" + port, Handler: r, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Info().Str("addr", srv.Addr).Str("db", dbName).Msg("report-user up")
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal().Err(err).Msg("server error")
		}
	}()

	// shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	ctxShut, cancelShut := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelShut()
	_ = srv.Shutdown(ctxShut)
	if kp != nil {
		kp.close()
	}
	_ = mc.Disconnect(ctxShut)
	log.Info().Msg("report-user stopped")
}

func splitNonEmpty(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
