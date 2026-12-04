package server

import (
	"context"
	"crypto/subtle"
	"log"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// APIKeyHeader — ключ метаданих (HTTP/2-заголовок), у якому клієнт передає сервісний токен.
const APIKeyHeader = "x-api-key"

// Auth перевіряє сервісний токен з gRPC Metadata та логує кожен виклик.
type Auth struct {
	apiKey []byte
}

func NewAuth(apiKey string) *Auth {
	return &Auth{apiKey: []byte(apiKey)}
}

// authorize повертає nil, якщо у вхідних метаданих присутній коректний x-api-key.
func (a *Auth) authorize(ctx context.Context) error {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "Invalid or missing API key")
	}
	keys := md.Get(APIKeyHeader)
	// Порівняння за сталий час, щоб не розкривати токен через timing-атаку.
	if len(keys) == 0 || subtle.ConstantTimeCompare([]byte(keys[0]), a.apiKey) != 1 {
		return status.Error(codes.Unauthenticated, "Invalid or missing API key")
	}
	return nil
}

// UnaryInterceptor: автентифікація + структурований лог із хронометражем.
func (a *Auth) UnaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	start := time.Now()

	if err := a.authorize(ctx); err != nil {
		logCall("Unary", info.FullMethod, ctx, "REJECTED", err, time.Since(start))
		return nil, err
	}

	resp, err := handler(ctx, req)
	logCall("Unary", info.FullMethod, ctx, "SUCCESS", err, time.Since(start))
	return resp, err
}

// StreamInterceptor захищає потокові методи (TrackProgress) тим самим токеном.
// Службу gRPC Server Reflection (для grpcurl/Postman) пропускаємо без перевірки.
func (a *Auth) StreamInterceptor(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	if strings.HasPrefix(info.FullMethod, "/grpc.reflection.") {
		return handler(srv, ss)
	}
	start := time.Now()
	ctx := ss.Context()

	if err := a.authorize(ctx); err != nil {
		logCall("Stream", info.FullMethod, ctx, "REJECTED", err, time.Since(start))
		return err
	}

	err := handler(srv, ss)
	logCall("Stream", info.FullMethod, ctx, "SUCCESS", err, time.Since(start))
	return err
}

func logCall(kind, method string, ctx context.Context, auth string, err error, d time.Duration) {
	client := "unknown"
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		client = p.Addr.String()
	}
	log.Printf("[INTERCEPTOR] %s call Method=%s Client=%s Auth=%s Status=%s Duration=%s",
		kind, method, client, auth, status.Code(err), d)
}
