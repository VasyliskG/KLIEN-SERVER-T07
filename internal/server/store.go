package server

import (
	"errors"
	"sync"

	mediapb "media-service/proto"
)

// Статуси життєвого циклу завдання.
const (
	StatusQueued     = "QUEUED"
	StatusProcessing = "PROCESSING"
	StatusCompleted  = "COMPLETED"
	StatusCanceled   = "CANCELED"
)

// Job — стан завдання, що зберігається в пам'яті сервера.
type Job struct {
	ID              string
	ClientID        string
	Filename        string
	TargetFormat    mediapb.MediaFormat
	QualityLevel    int32
	Status          string
	ProgressPercent int32
	CreatedAt       int64
	CompletedAt     int64
}

// JobStore — потокобезпечне сховище завдань у пам'яті.
// Читання (Get) виконуються паралельно під RLock, записи — під ексклюзивним Lock.
type JobStore struct {
	mu   sync.RWMutex
	jobs map[string]*Job
}

func NewJobStore() *JobStore {
	return &JobStore{jobs: make(map[string]*Job)}
}

// Add зберігає нове завдання.
func (s *JobStore) Add(job Job) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := job
	s.jobs[job.ID] = &j
}

// Get повертає копію завдання, щоб виклики поза м'ютексом не мали гонок даних.
func (s *JobStore) Get(id string) (Job, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	j, ok := s.jobs[id]
	if !ok {
		return Job{}, false
	}
	return *j, true
}

// ErrJobNotFound повертається, якщо завдання з указаним ID відсутнє.
var ErrJobNotFound = errors.New("job not found")

// Update атомарно перевіряє та змінює завдання під ексклюзивним блокуванням.
// Якщо fn повертає помилку, зміна вважається відхиленою і помилка
// передається викликачу (fn не повинна частково змінювати j у цьому разі).
func (s *JobStore) Update(id string, fn func(j *Job) error) (Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return Job{}, ErrJobNotFound
	}
	if err := fn(j); err != nil {
		return *j, err
	}
	return *j, nil
}
