package server

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	mediapb "media-service/proto"
)

const testKey = "secret-media-token"

// startServer піднімає повноцінний gRPC-сервер (з інтерцепторами) поверх in-memory з'єднання.
func startServer(t *testing.T, step time.Duration) (mediapb.MediaServiceClient, *JobStore) {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	auth := NewAuth(testKey)
	srv := grpc.NewServer(
		grpc.UnaryInterceptor(auth.UnaryInterceptor),
		grpc.StreamInterceptor(auth.StreamInterceptor),
	)
	store := NewJobStore()
	mediapb.RegisterMediaServiceServer(srv, NewMediaServer(store, step))
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return mediapb.NewMediaServiceClient(conn), store
}

func authCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return metadata.NewOutgoingContext(ctx, metadata.Pairs(APIKeyHeader, testKey))
}

func validReq() *mediapb.ProcessMediaRequest {
	return &mediapb.ProcessMediaRequest{
		ClientId: "test", Filename: "in.mov",
		TargetFormat: mediapb.MediaFormat_MEDIA_FORMAT_MP4, QualityLevel: 80,
	}
}

func TestAuthRejectsMissingAndWrongKey(t *testing.T) {
	c, _ := startServer(t, time.Millisecond)

	_, err := c.SubmitJob(context.Background(), validReq())
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("no key: want Unauthenticated, got %v", err)
	}

	bad := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(APIKeyHeader, "nope"))
	if _, err = c.SubmitJob(bad, validReq()); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("wrong key: want Unauthenticated, got %v", err)
	}

	stream, err := c.TrackProgress(context.Background(), &mediapb.GetJobStatusRequest{JobId: "x"})
	if err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("stream without key: want Unauthenticated, got %v", err)
	}
}

func TestSubmitJobValidation(t *testing.T) {
	c, _ := startServer(t, time.Millisecond)
	cases := map[string]func(r *mediapb.ProcessMediaRequest){
		"empty client":   func(r *mediapb.ProcessMediaRequest) { r.ClientId = "" },
		"empty filename": func(r *mediapb.ProcessMediaRequest) { r.Filename = " " },
		"unspecified":    func(r *mediapb.ProcessMediaRequest) { r.TargetFormat = 0 },
		"unknown format": func(r *mediapb.ProcessMediaRequest) { r.TargetFormat = 42 },
		"quality 0":      func(r *mediapb.ProcessMediaRequest) { r.QualityLevel = 0 },
		"quality 101":    func(r *mediapb.ProcessMediaRequest) { r.QualityLevel = 101 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			r := validReq()
			mutate(r)
			if _, err := c.SubmitJob(authCtx(t), r); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("want InvalidArgument, got %v", err)
			}
		})
	}
}

func TestGetJobStatusNotFound(t *testing.T) {
	c, _ := startServer(t, time.Millisecond)
	_, err := c.GetJobStatus(authCtx(t), &mediapb.GetJobStatusRequest{JobId: "missing"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("want NotFound, got %v", err)
	}
}

func TestFullPipeline(t *testing.T) {
	c, _ := startServer(t, 5*time.Millisecond)
	ctx := authCtx(t)

	job, err := c.SubmitJob(ctx, validReq())
	if err != nil {
		t.Fatal(err)
	}
	if job.GetStatus() != StatusQueued || job.GetJobId() == "" || job.GetCreatedAt() == 0 {
		t.Fatalf("unexpected submit response: %v", job)
	}

	stream, err := c.TrackProgress(ctx, &mediapb.GetJobStatusRequest{JobId: job.GetJobId()})
	if err != nil {
		t.Fatal(err)
	}
	var got []int32
	var last *mediapb.ProgressUpdate
	for {
		u, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, u.GetProgressPercent())
		last = u
	}
	if want := []int32{25, 50, 75, 100}; len(got) != 4 || got[0] != want[0] || got[3] != want[3] {
		t.Fatalf("progress = %v, want %v", got, want)
	}
	if !last.GetIsCompleted() {
		t.Fatal("last update must be completed")
	}

	st, err := c.GetJobStatus(ctx, &mediapb.GetJobStatusRequest{JobId: job.GetJobId()})
	if err != nil {
		t.Fatal(err)
	}
	if st.GetStatus() != StatusCompleted || st.GetProgressPercent() != 100 || st.GetCompletedAt() == 0 {
		t.Fatalf("unexpected final status: %v", st)
	}

	// Повторне відстеження завершеного завдання повертає одне фінальне оновлення.
	stream, _ = c.TrackProgress(ctx, &mediapb.GetJobStatusRequest{JobId: job.GetJobId()})
	u, err := stream.Recv()
	if err != nil || !u.GetIsCompleted() {
		t.Fatalf("re-track: %v %v", u, err)
	}
}

func TestTrackProgressCancellationStopsProcessing(t *testing.T) {
	c, store := startServer(t, 50*time.Millisecond)
	job, err := c.SubmitJob(authCtx(t), validReq())
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(authCtx(t))
	stream, err := c.TrackProgress(ctx, &mediapb.GetJobStatusRequest{JobId: job.GetJobId()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil { // отримали 25%
		t.Fatal(err)
	}
	cancel()

	// Сервер має помітити розрив і перевести завдання у CANCELED, не дійшовши до 100%.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if j, _ := store.Get(job.GetJobId()); j.Status == StatusCanceled {
			if j.ProgressPercent >= 100 {
				t.Fatalf("processing continued after cancel: %d%%", j.ProgressPercent)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	j, _ := store.Get(job.GetJobId())
	t.Fatalf("job not canceled, status=%s progress=%d", j.Status, j.ProgressPercent)
}

func TestTrackProgressNotFound(t *testing.T) {
	c, _ := startServer(t, time.Millisecond)
	stream, err := c.TrackProgress(authCtx(t), &mediapb.GetJobStatusRequest{JobId: "missing"})
	if err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.NotFound {
		t.Fatalf("want NotFound, got %v", err)
	}
}
