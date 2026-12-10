package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	syncv1 "github.com/kutt27/legacy-sync-engine/gen/sync/v1"
	"github.com/kutt27/legacy-sync-engine/internal/config"
	"github.com/kutt27/legacy-sync-engine/internal/observability"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
)

const (
	service = "gateway"
	version = "0.1.0"
)

type gateway struct {
	syncv1.UnimplementedSyncGatewayServer
	log *slog.Logger
}

func (g *gateway) SyncStream(stream syncv1.SyncGateway_SyncStreamServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	hello := first.GetHello()
	if hello == nil {
		return status.Error(codes.InvalidArgument, "first message must be Hello")
	}

	ctx := stream.Context()
	log := g.log.With("agent_id", hello.AgentId, "agent_version", hello.AgentVersion)
	log.Info("stream open", "resume_client_seq", hello.GetResume().GetClientSeq())

	if err := stream.Send(&syncv1.ServerMessage{
		Msg: &syncv1.ServerMessage_HelloAck{HelloAck: &syncv1.HelloAck{
			ServerSeq:       hello.GetResume().GetServerSeq(),
			SessionId:       hello.AgentId + "-" + time.Now().UTC().Format("20060102T150405"),
			MaxBatch:        500,
			ProtocolVersion: 1,
		}},
	}); err != nil {
		return err
	}

	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			log.Info("stream closed by agent")
			return nil
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}

		switch m := msg.Msg.(type) {
		case *syncv1.ClientMessage_Batch:
			observability.ChangesApplied.WithLabelValues(service, "legacy").Add(float64(len(m.Batch.Changes)))
			for _, c := range m.Batch.Changes {
				observability.HopCount.WithLabelValues("legacy").Observe(float64(c.HopCount))
			}
			if err := stream.Send(&syncv1.ServerMessage{
				Msg: &syncv1.ServerMessage_Ack{Ack: &syncv1.Ack{
					ClientSeq: m.Batch.LastSeq,
				}},
			}); err != nil {
				return err
			}
			log.Debug("batch acked", "first_seq", m.Batch.FirstSeq, "last_seq", m.Batch.LastSeq, "changes", len(m.Batch.Changes))
		case *syncv1.ClientMessage_Heartbeat:
			if err := stream.Send(&syncv1.ServerMessage{
				Msg: &syncv1.ServerMessage_Heartbeat{Heartbeat: &syncv1.Heartbeat{
					AppliedSeq: m.Heartbeat.AppliedSeq,
				}},
			}); err != nil {
				return err
			}
		case *syncv1.ClientMessage_Ack:
			log.Debug("downstream ack", "server_seq", m.Ack.ServerSeq)
		case *syncv1.ClientMessage_Nack:
			log.Warn("agent rejected batch", "client_seq", m.Nack.ClientSeq, "reason", m.Nack.Reason)
		}
	}
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(log)

	grpcAddr := config.Get("GRPC_ADDR", ":9090")
	httpAddr := config.Get("HTTP_ADDR", ":8081")

	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Error("listen", "addr", grpcAddr, "err", err)
		os.Exit(1)
	}

	srv := grpc.NewServer(
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionIdle: 0,
			Time:              30 * time.Second,
			Timeout:           10 * time.Second,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
	)
	syncv1.RegisterSyncGatewayServer(srv, &gateway{log: log})

	httpSrv := observability.NewServer(httpAddr, service, version)
	go func() {
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server", "err", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Info("gateway listening", "grpc", grpcAddr, "http", httpAddr)
		if err := srv.Serve(lis); err != nil {
			log.Error("grpc serve", "err", err)
		}
	}()

	<-ctx.Done()
	log.Info("shutting down")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)

	stopped := make(chan struct{})
	go func() { srv.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		srv.Stop()
	}
}
