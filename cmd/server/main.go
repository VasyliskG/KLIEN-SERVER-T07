// Command server запускає gRPC Media Processing Service.
package main

import (
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	"media-service/internal/server"
	mediapb "media-service/proto"
)

func main() {
	addr := flag.String("addr", envOr("MEDIA_ADDR", ":50051"), "TCP address to listen on")
	apiKey := flag.String("api-key", envOr("MEDIA_API_KEY", "secret-media-token"), "service token expected in x-api-key metadata")
	step := flag.Duration("step", 600*time.Millisecond, "simulated duration of each processing stage")
	flag.Parse()

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("[SERVER] failed to listen on %s: %v", *addr, err)
	}

	auth := server.NewAuth(*apiKey)
	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(auth.UnaryInterceptor),
		grpc.StreamInterceptor(auth.StreamInterceptor),
	)
	mediapb.RegisterMediaServiceServer(grpcServer, server.NewMediaServer(server.NewJobStore(), *step))
	// Server Reflection дозволяє grpcurl / Postman працювати без локального .proto.
	reflection.Register(grpcServer)

	// Коректне завершення за Ctrl+C / SIGTERM: дочекатися активних викликів.
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
		<-sig
		log.Println("[SERVER] Shutting down gracefully...")
		grpcServer.GracefulStop()
	}()

	log.Printf("[SERVER] Starting Media Processing gRPC service on %s...", *addr)
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("[SERVER] serve error: %v", err)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
