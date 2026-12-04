// Command client — консольний gRPC-клієнт для Media Processing Service.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	mediapb "media-service/proto"
)

const timeLayout = "2006-01-02 15:04:05"

func main() {
	addr := flag.String("addr", "localhost:50051", "gRPC server address")
	apiKey := flag.String("api-key", "secret-media-token", "service token sent in x-api-key metadata")
	filename := flag.String("file", "input_video.mov", "input file name")
	format := flag.String("format", "MEDIA_FORMAT_MP4", "target format (MEDIA_FORMAT_PNG|JPEG|WEBP|MP4)")
	quality := flag.Int("quality", 85, "quality level 1..100")
	flag.Parse()

	targetFormat, ok := mediapb.MediaFormat_value[*format]
	if !ok {
		fmt.Fprintf(os.Stderr, "unknown format %q\n", *format)
		os.Exit(2)
	}

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Fprintf(os.Stderr, "[FATAL] cannot create client: %v\n", err)
		os.Exit(1)
	}
	defer conn.Close()
	client := mediapb.NewMediaServiceClient(conn)

	req := &mediapb.ProcessMediaRequest{
		ClientId:     "cli-client",
		Filename:     *filename,
		TargetFormat: mediapb.MediaFormat(targetFormat),
		QualityLevel: int32(*quality),
	}

	fmt.Println("=== Media Processing Service CLI Client ===")

	// ---- Step 1: негативні сценарії автентифікації ----
	fmt.Println("\n[Step 1] Attempting RPC call WITHOUT authentication metadata...")
	checkRejected(callSubmit(context.Background(), client, req))

	fmt.Println("\n[Step 1b] Attempting RPC call with WRONG API key...")
	checkRejected(callSubmit(withKey(context.Background(), "wrong-token"), client, req))

	// Подальші виклики — з коректним токеном у метаданих.
	authCtx := withKey(context.Background(), *apiKey)

	// ---- Step 2: SubmitJob ----
	fmt.Printf("\n[Step 2] Sending SubmitJob request with valid metadata (x-api-key: %s)...\n", *apiKey)
	job, err := callSubmit(authCtx, client, req)
	if err != nil {
		fail(err)
	}
	fmt.Println("[SUCCESS] Job created successfully:")
	fmt.Printf("  - Job ID:        %s\n", job.GetJobId())
	fmt.Printf("  - Initial State: %s\n", job.GetStatus())
	fmt.Printf("  - Submitted At:  %s\n", time.Unix(job.GetCreatedAt(), 0).Format(timeLayout))

	// ---- Step 3: Server Streaming TrackProgress ----
	fmt.Println("\n[Step 3] Subscribing to Server Streaming: TrackProgress...")
	streamCtx, cancel := context.WithTimeout(authCtx, 30*time.Second)
	defer cancel()
	stream, err := client.TrackProgress(streamCtx, &mediapb.GetJobStatusRequest{JobId: job.GetJobId()})
	if err != nil {
		fail(err)
	}
	for {
		upd, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break // сервер коректно закрив потік
		}
		if err != nil {
			fail(err)
		}
		suffix := "..."
		if upd.GetIsCompleted() {
			suffix = "!"
		}
		fmt.Printf("  [%d%%] %s%s\n", upd.GetProgressPercent(), upd.GetCurrentStage(), suffix)
	}

	// ---- Step 4: фінальний стан ----
	fmt.Println("\n[Step 4] Checking final job status via GetJobStatus RPC...")
	st, err := client.GetJobStatus(authCtx, &mediapb.GetJobStatusRequest{JobId: job.GetJobId()})
	if err != nil {
		fail(err)
	}
	fmt.Printf("  - Current Status: %s\n", st.GetStatus())
	fmt.Printf("  - Progress:       %d%%\n", st.GetProgressPercent())
	if st.GetCompletedAt() > 0 {
		fmt.Printf("  - Completed At:   %s\n", time.Unix(st.GetCompletedAt(), 0).Format(timeLayout))
	}

	// ---- Step 5: обробка codes.NotFound ----
	fmt.Println("\n[Step 5] Requesting status of a non-existent job...")
	_, err = client.GetJobStatus(authCtx, &mediapb.GetJobStatusRequest{JobId: "00000000-0000-0000-0000-000000000000"})
	if s, _ := status.FromError(err); s.Code() == codes.NotFound {
		fmt.Printf("[INFO] Expected NotFound received: %s\n", s.Message())
	} else {
		fail(fmt.Errorf("expected NotFound, got: %v", err))
	}

	fmt.Println("\n=== Processing pipeline finished successfully ===")
}

func withKey(ctx context.Context, key string) context.Context {
	return metadata.NewOutgoingContext(ctx, metadata.Pairs("x-api-key", key))
}

func callSubmit(ctx context.Context, c mediapb.MediaServiceClient, req *mediapb.ProcessMediaRequest) (*mediapb.JobResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return c.SubmitJob(ctx, req)
}

// checkRejected очікує, що сервер відмовив у доступі з кодом Unauthenticated.
func checkRejected(_ *mediapb.JobResponse, err error) {
	if err == nil {
		fail(errors.New("call without valid credentials unexpectedly succeeded"))
	}
	fmt.Printf("[ERROR] Server responded with gRPC error: %v\n", err)
	if status.Code(err) != codes.Unauthenticated {
		fail(err)
	}
	fmt.Println("[INFO] Access denied as expected. Authentication enforcement verified successfully.")
}

// fail розбирає gRPC-статус і завершує програму з поясненням.
func fail(err error) {
	s, ok := status.FromError(err)
	if !ok {
		fmt.Fprintf(os.Stderr, "[FATAL] non-gRPC error: %v\n", err)
		os.Exit(1)
	}
	switch s.Code() {
	case codes.Unauthenticated:
		fmt.Fprintf(os.Stderr, "[FATAL] Access denied: %s (check --api-key)\n", s.Message())
	case codes.Unavailable:
		fmt.Fprintf(os.Stderr, "[FATAL] Server unavailable: %s (is the server running?)\n", s.Message())
	case codes.NotFound:
		fmt.Fprintf(os.Stderr, "[FATAL] Not found: %s\n", s.Message())
	case codes.InvalidArgument:
		fmt.Fprintf(os.Stderr, "[FATAL] Invalid request: %s\n", s.Message())
	default:
		fmt.Fprintf(os.Stderr, "[FATAL] gRPC error code=%s: %s\n", s.Code(), s.Message())
	}
	os.Exit(1)
}
