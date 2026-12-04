package server

import (
	"context"
	"errors"
	"log"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mediapb "media-service/proto"
)

// Stage — одна технологічна стадія імітованої обробки.
type Stage struct {
	Name    string
	Percent int32
}

var videoStages = []Stage{
	{"Demuxing input stream", 25},
	{"Encoding video frames", 50},
	{"Remuxing audio and headers", 75},
	{"Process completed successfully", 100},
}

var imageStages = []Stage{
	{"Reading file headers", 25},
	{"Decoding and resampling pixels", 50},
	{"Optimizing output size", 75},
	{"Process completed successfully", 100},
}

// StagesFor повертає набір стадій залежно від цільового формату.
func StagesFor(f mediapb.MediaFormat) []Stage {
	if f == mediapb.MediaFormat_MEDIA_FORMAT_MP4 {
		return videoStages
	}
	return imageStages
}

// MediaServer реалізує згенерований інтерфейс mediapb.MediaServiceServer.
type MediaServer struct {
	mediapb.UnimplementedMediaServiceServer

	store     *JobStore
	stepDelay time.Duration // затримка між стадіями імітованої обробки
	now       func() time.Time
}

// NewMediaServer створює сервер; stepDelay задає тривалість кожної стадії.
func NewMediaServer(store *JobStore, stepDelay time.Duration) *MediaServer {
	return &MediaServer{store: store, stepDelay: stepDelay, now: time.Now}
}

// SubmitJob валідує запит, реєструє завдання зі статусом QUEUED і повертає його UUID.
func (s *MediaServer) SubmitJob(_ context.Context, req *mediapb.ProcessMediaRequest) (*mediapb.JobResponse, error) {
	if err := validateSubmit(req); err != nil {
		return nil, err
	}

	job := Job{
		ID:           uuid.NewString(),
		ClientID:     req.GetClientId(),
		Filename:     req.GetFilename(),
		TargetFormat: req.GetTargetFormat(),
		QualityLevel: req.GetQualityLevel(),
		Status:       StatusQueued,
		CreatedAt:    s.now().Unix(),
	}
	s.store.Add(job)

	log.Printf("[STORAGE] Job registered: ID=%s Filename=%s TargetFormat=%s Status=%s",
		job.ID, job.Filename, job.TargetFormat, job.Status)

	return &mediapb.JobResponse{
		JobId:     job.ID,
		Status:    job.Status,
		CreatedAt: job.CreatedAt,
	}, nil
}

func validateSubmit(req *mediapb.ProcessMediaRequest) error {
	switch {
	case strings.TrimSpace(req.GetClientId()) == "":
		return status.Error(codes.InvalidArgument, "client_id is required")
	case strings.TrimSpace(req.GetFilename()) == "":
		return status.Error(codes.InvalidArgument, "filename is required")
	case req.GetTargetFormat() == mediapb.MediaFormat_MEDIA_FORMAT_UNSPECIFIED:
		return status.Error(codes.InvalidArgument, "target_format must be specified")
	case mediapb.MediaFormat_name[int32(req.GetTargetFormat())] == "":
		return status.Errorf(codes.InvalidArgument, "unknown target_format %d", req.GetTargetFormat())
	case req.GetQualityLevel() < 1 || req.GetQualityLevel() > 100:
		return status.Errorf(codes.InvalidArgument, "quality_level must be in range 1..100, got %d", req.GetQualityLevel())
	}
	return nil
}

// GetJobStatus повертає поточний стан завдання або codes.NotFound.
func (s *MediaServer) GetJobStatus(_ context.Context, req *mediapb.GetJobStatusRequest) (*mediapb.JobStatusResponse, error) {
	if req.GetJobId() == "" {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	job, ok := s.store.Get(req.GetJobId())
	if !ok {
		return nil, status.Errorf(codes.NotFound, "job %q not found", req.GetJobId())
	}
	return &mediapb.JobStatusResponse{
		JobId:           job.ID,
		Status:          job.Status,
		ProgressPercent: job.ProgressPercent,
		CompletedAt:     job.CompletedAt,
	}, nil
}

var errAlreadyProcessing = errors.New("already processing")

// TrackProgress запускає імітовану обробку завдання та транслює клієнту
// оновлення прогресу (Server Streaming). Розрив з'єднання клієнта
// (stream.Context().Done()) негайно зупиняє обробку.
func (s *MediaServer) TrackProgress(req *mediapb.GetJobStatusRequest, stream mediapb.MediaService_TrackProgressServer) error {
	jobID := req.GetJobId()
	if jobID == "" {
		return status.Error(codes.InvalidArgument, "job_id is required")
	}

	// Атомарно переводимо завдання у PROCESSING (або виявляємо, що воно вже готове).
	job, err := s.store.Update(jobID, func(j *Job) error {
		switch j.Status {
		case StatusCompleted:
			return nil // нічого не змінюємо, просто повідомимо фінальний стан
		case StatusProcessing:
			return errAlreadyProcessing
		}
		j.Status = StatusProcessing
		j.ProgressPercent = 0
		return nil
	})
	switch {
	case errors.Is(err, ErrJobNotFound):
		return status.Errorf(codes.NotFound, "job %q not found", jobID)
	case errors.Is(err, errAlreadyProcessing):
		return status.Errorf(codes.FailedPrecondition, "job %q is already being processed by another stream", jobID)
	case err != nil:
		return status.Error(codes.Internal, err.Error())
	}

	log.Printf("[STREAM] Client connected to track progress for JobID=%s", jobID)

	if job.Status == StatusCompleted {
		log.Printf("[STREAM] JobID=%s already completed, sending final state", jobID)
		return stream.Send(&mediapb.ProgressUpdate{
			JobId:           jobID,
			CurrentStage:    "Process completed successfully",
			ProgressPercent: 100,
			IsCompleted:     true,
		})
	}

	ctx := stream.Context()
	for _, st := range StagesFor(job.TargetFormat) {
		select {
		case <-ctx.Done():
			s.cancelJob(jobID)
			log.Printf("[STREAM] Client disconnected, processing aborted for JobID=%s (%v)", jobID, ctx.Err())
			return status.Error(codes.Canceled, "client canceled tracking")
		case <-time.After(s.stepDelay):
		}

		completed := st.Percent == 100
		s.store.Update(jobID, func(j *Job) error {
			j.ProgressPercent = st.Percent
			if completed {
				j.Status = StatusCompleted
				j.CompletedAt = s.now().Unix()
			}
			return nil
		})

		if err := stream.Send(&mediapb.ProgressUpdate{
			JobId:           jobID,
			CurrentStage:    st.Name,
			ProgressPercent: st.Percent,
			IsCompleted:     completed,
		}); err != nil {
			if !completed {
				s.cancelJob(jobID)
			}
			log.Printf("[STREAM] Send failed for JobID=%s: %v", jobID, err)
			return err
		}
		log.Printf("[STREAM] JobID=%s -> Sent stage %q (%d%%)", jobID, st.Name, st.Percent)
	}

	log.Printf("[STREAM] Progress tracking finished for JobID=%s", jobID)
	return nil
}

// cancelJob позначає незавершене завдання як CANCELED; його можна перезапустити
// повторним викликом TrackProgress.
func (s *MediaServer) cancelJob(id string) {
	s.store.Update(id, func(j *Job) error {
		if j.Status == StatusProcessing {
			j.Status = StatusCanceled
		}
		return nil
	})
}
