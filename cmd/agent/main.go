package main

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	_ "github.com/microsoft/go-mssqldb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	syncv1 "github.com/kutt27/legacy-sync-engine/gen/sync/v1"
	"github.com/kutt27/legacy-sync-engine/internal/config"
	"github.com/kutt27/legacy-sync-engine/internal/legacy"
	"github.com/kutt27/legacy-sync-engine/internal/observability"
	"github.com/kutt27/legacy-sync-engine/internal/semantic"
)

const (
	service = "agent"
	version = "0.1.0"
)

const maxQueuedBatches = 1024

type pipeline struct {
	mu     sync.Mutex
	q      []*syncv1.ChangeBatch
	notify chan struct{}
	room   chan struct{}
}

func newPipeline() *pipeline {
	return &pipeline{
		notify: make(chan struct{}, 1),
		room:   make(chan struct{}, 1),
	}
}

func (p *pipeline) Emit(ctx context.Context, batch *syncv1.ChangeBatch) error {
	for {
		p.mu.Lock()
		if len(p.q) < maxQueuedBatches {
			p.q = append(p.q, batch)
			p.mu.Unlock()
			select {
			case p.notify <- struct{}{}:
			default:
			}
			return nil
		}
		p.mu.Unlock()

		select {
		case <-p.room:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (p *pipeline) peek() (*syncv1.ChangeBatch, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.q) == 0 {
		return nil, false
	}
	return p.q[0], true
}

func (p *pipeline) pop() {
	p.mu.Lock()
	if len(p.q) > 0 {
		p.q[0] = nil
		p.q = p.q[1:]
	}
	p.mu.Unlock()
	select {
	case p.room <- struct{}{}:
	default:
	}
}

type session struct {
	stream  syncv1.SyncGateway_SyncStreamClient
	out     chan *syncv1.ClientMessage
	pipe    *pipeline
	log     *slog.Logger
	lastSeq uint64
	onHello func()
}

func (s *session) run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	errc := make(chan error, 2)

	go func() {
		for {
			msg, err := s.stream.Recv()
			if err != nil {
				errc <- err
				return
			}
			s.handle(ctx, msg)
		}
	}()

	go func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-s.out:
				if err := s.stream.Send(msg); err != nil {
					errc <- err
					return
				}
			case <-s.pipe.notify:
				for {
					batch, ok := s.pipe.peek()
					if !ok {
						break
					}
					msg := &syncv1.ClientMessage{Msg: &syncv1.ClientMessage_Batch{Batch: batch}}
					if err := s.stream.Send(msg); err != nil {
						errc <- err
						return
					}
					s.pipe.pop()
				}
			case <-t.C:
				hb := &syncv1.ClientMessage{Msg: &syncv1.ClientMessage_Heartbeat{Heartbeat: &syncv1.Heartbeat{
					SentAt:     timestamppb.Now(),
					AppliedSeq: s.lastSeq,
				}}}
				if err := s.stream.Send(hb); err != nil {
					errc <- err
					return
				}
			}
		}
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-errc:
		return err
	}
}

func (s *session) handle(ctx context.Context, msg *syncv1.ServerMessage) {
	switch m := msg.Msg.(type) {
	case *syncv1.ServerMessage_HelloAck:
		if s.onHello != nil {
			s.onHello()
		}
		s.log.Info("session established", "session_id", m.HelloAck.SessionId, "server_seq", m.HelloAck.ServerSeq, "max_batch", m.HelloAck.MaxBatch)
	case *syncv1.ServerMessage_Batch:
		s.lastSeq = m.Batch.LastSeq
		observability.ChangesApplied.WithLabelValues(service, "modern").Add(float64(len(m.Batch.Changes)))
		ack := &syncv1.ClientMessage{Msg: &syncv1.ClientMessage_Ack{Ack: &syncv1.Ack{
			ClientSeq: m.Batch.LastSeq,
			ServerSeq: m.Batch.LastSeq,
		}}}
		select {
		case s.out <- ack:
		case <-ctx.Done():
		default:
			s.log.Warn("outbound queue full, dropping ack", "seq", m.Batch.LastSeq)
		}
	case *syncv1.ServerMessage_Heartbeat:
		s.log.Debug("server heartbeat", "applied_seq", m.Heartbeat.AppliedSeq)
	case *syncv1.ServerMessage_Config:
		s.log.Info("config update", "policy_version", m.Config.PolicyVersion)
	case *syncv1.ServerMessage_Nack:
		s.log.Warn("server rejected batch", "seq", m.Nack.ClientSeq, "reason", m.Nack.Reason)
	}
}

func connectOnce(ctx context.Context, log *slog.Logger, addr, agentID string, pipe *pipeline, onHello func()) error {
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return err
	}
	defer conn.Close()

	stream, err := syncv1.NewSyncGatewayClient(conn).SyncStream(ctx)
	if err != nil {
		return err
	}

	hello := &syncv1.ClientMessage{Msg: &syncv1.ClientMessage_Hello{Hello: &syncv1.Hello{
		AgentId:      agentID,
		AgentVersion: version,
		Resume:       &syncv1.Cursor{AgentId: agentID},
	}}}
	if err := stream.Send(hello); err != nil {
		return err
	}

	s := &session{
		stream:  stream,
		out:     make(chan *syncv1.ClientMessage, 64),
		pipe:    pipe,
		log:     log,
		onHello: onHello,
	}
	err = s.run(ctx)
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

func runCapture(ctx context.Context, log *slog.Logger, nodeID string, pipe *pipeline) error {
	dsn := config.Get("MSSQL_DSN", "")
	if dsn == "" {
		log.Warn("MSSQL_DSN is not set, capture is disabled")
		return nil
	}

	glob := config.Get("SEMANTIC_CONFIG", "/config/semantic/*.yaml")
	registry, err := semantic.Load(glob)
	if err != nil {
		return err
	}

	db, err := sql.Open("sqlserver", dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(8)
	db.SetConnMaxLifetime(30 * time.Minute)

	if err := waitForDB(ctx, db, 60*time.Second); err != nil {
		return err
	}

	q := legacy.NewQuerier(db)
	batchSeq := legacy.NewSequencer(0)
	originSeq := legacy.NewSequencer(0)

	for _, entity := range registry.Entities {
		go func(e *semantic.Entity) {
			if err := legacy.Bootstrap(ctx, q, e, nodeID, batchSeq, originSeq, log, pipe.Emit); err != nil && ctx.Err() == nil {
				log.Error("capture stopped", "table", e.LegacyTable, "err", err)
			}
		}(entity)
	}

	journal := legacy.NewJournalDrainer(q, registry, nodeID, batchSeq, originSeq, log)
	go func() {
		if err := journal.Run(ctx, pipe.Emit); err != nil && ctx.Err() == nil {
			log.Error("delete journal stopped", "err", err)
		}
	}()

	log.Info("capture started", "entities", len(registry.Entities))
	<-ctx.Done()
	return nil
}

func waitForDB(ctx context.Context, db *sql.DB, limit time.Duration) error {
	deadline := time.Now().Add(limit)
	for {
		pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := db.PingContext(pingCtx)
		cancel()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(log)

	addr := config.Get("GATEWAY_ADDR", "gateway:9090")
	agentID := config.Get("AGENT_ID", hostname())
	httpAddr := config.Get("HTTP_ADDR", ":8083")

	httpSrv := observability.NewServer(httpAddr, service, version)
	go func() {
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server", "err", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pipe := newPipeline()
	go func() {
		if err := runCapture(ctx, log, agentID, pipe); err != nil && ctx.Err() == nil {
			log.Error("capture failed", "err", err)
		}
	}()

	backoff := time.Second
	const maxBackoff = 30 * time.Second

	for ctx.Err() == nil {
		var connected atomic.Bool
		err := connectOnce(ctx, log, addr, agentID, pipe, func() { connected.Store(true) })

		if ctx.Err() != nil {
			break
		}

		observability.StreamReconnects.WithLabelValues(service, agentID).Inc()
		if connected.Load() {
			backoff = time.Second
		}
		wait := backoff/2 + time.Duration(rand.Int64N(int64(backoff/2)+1))
		log.Warn("stream ended, reconnecting", "err", err, "backoff", wait)

		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}

	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdown)
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil || h == "" {
		return "agent-local"
	}
	return h
}
