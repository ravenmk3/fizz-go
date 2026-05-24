package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	log "github.com/sirupsen/logrus"
	"time"

	"fizz/internal/common"
	"fizz/internal/domain"
	"fizz/internal/engine/runtime"
	"fizz/internal/engine/store"
)

type CreateJobRequest struct {
	TenantID        string         `json:"tenantId"`
	ServiceName     string         `json:"serviceName"`
	JobType         string         `json:"jobType"`
	MutexKey        *string        `json:"mutexKey,omitempty"`
	BizKey          *string        `json:"bizKey,omitempty"`
	TaskConcurrency *int           `json:"taskConcurrency,omitempty"`
	MaxAttempts     *int           `json:"maxAttempts,omitempty"`
	ScheduledAt     *string        `json:"scheduledAt,omitempty"`
	Tasks           []TaskParam    `json:"tasks"`
}

type TaskParam struct {
	Params json.RawMessage `json:"params"`
}

type CreateJobResponse struct {
	ID         string    `json:"id"`
	Status     string    `json:"status"`
	TotalCount int       `json:"totalCount"`
	CreatedAt  time.Time `json:"createdAt"`
	Created    bool      `json:"created"`
}

type GetJobRequest struct {
	ID string `json:"id"`
}

type JobDetailResponse struct {
	ID              string     `json:"id"`
	TenantID        string     `json:"tenantId"`
	ServiceName     string     `json:"serviceName"`
	JobType         string     `json:"jobType"`
	MutexKey        *string    `json:"mutexKey,omitempty"`
	TaskConcurrency int        `json:"taskConcurrency"`
	MaxAttempts     int        `json:"maxAttempts"`
	Status          string     `json:"status"`
	ScheduledAt     *time.Time `json:"scheduledAt,omitempty"`
	TotalCount      int        `json:"totalCount"`
	SucceededCount  int        `json:"succeededCount"`
	FailedCount     int        `json:"failedCount"`
	CancelledCount  int        `json:"cancelledCount"`
	Progress        float64    `json:"progress"`
	CreatedAt       time.Time  `json:"createdAt"`
	UpdatedAt       time.Time  `json:"updatedAt"`
}

type CancelJobRequest struct {
	ID string `json:"id"`
}

type CancelJobResponse struct {
	ID             string `json:"id"`
	Status         string `json:"status"`
	CancelledTasks int    `json:"cancelledTasks"`
}

type ListJobsRequest struct {
	TenantID    *string `json:"tenantId,omitempty"`
	Status      *string `json:"status,omitempty"`
	ServiceName *string `json:"serviceName,omitempty"`
	JobType     *string `json:"jobType,omitempty"`
	Page        *int    `json:"page,omitempty"`
	Size        *int    `json:"size,omitempty"`
}

type ListJobsResponse struct {
	Items []JobDetailResponse `json:"items"`
	Total int64               `json:"total"`
	Page  int                 `json:"page"`
	Size  int                 `json:"size"`
}

type JobService struct {
	scheduler          *runtime.Coordinator
	serviceRepo        *domain.ServiceRepository
	jobTypeRepo        *domain.JobTypeRepository
	jobRepo            *domain.JobRepository
	taskRepo           *domain.TaskRepository
	activeJobRepo      *domain.ActiveJobRepository
	jobStore           *store.JobStore
}

func NewJobService(scheduler *runtime.Coordinator,
	serviceRepo *domain.ServiceRepository,
	jobTypeRepo *domain.JobTypeRepository,
	jobRepo *domain.JobRepository,
	taskRepo *domain.TaskRepository,
	activeJobRepo *domain.ActiveJobRepository,
	jobStore *store.JobStore) *JobService {
	return &JobService{
		scheduler:     scheduler,
		serviceRepo:   serviceRepo,
		jobTypeRepo:   jobTypeRepo,
		jobRepo:       jobRepo,
		taskRepo:      taskRepo,
		activeJobRepo: activeJobRepo,
		jobStore:      jobStore,
	}
}

func (s *JobService) Create(ctx context.Context, req CreateJobRequest) (*CreateJobResponse, error) {
	_, err := s.serviceRepo.FindByServiceName(req.ServiceName)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, common.NewBusinessError(404, "Service not found: "+req.ServiceName)
		}
		return nil, err
	}

	jobType, err := s.jobTypeRepo.FindByJobType(req.JobType)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, common.NewBusinessError(404, "Job type not found: "+req.JobType)
		}
		return nil, err
	}

	if jobType.ServiceName != req.ServiceName {
		return nil, common.NewBusinessError(400,
			fmt.Sprintf("Job type '%s' does not belong to service '%s'", req.JobType, req.ServiceName))
	}

	if req.BizKey != nil && *req.BizKey != "" {
		existing, err := s.jobRepo.FindByJobTypeAndBizKey(req.JobType, *req.BizKey)
		if err == nil && existing != nil {
			return &CreateJobResponse{
				ID:         existing.ID,
				Status:     string(existing.Status),
				TotalCount: existing.TotalCount,
				CreatedAt:  existing.CreatedAt,
				Created:    false,
			}, nil
		}
	}

	jobID := common.Uuid7Hex()
	var scheduledAt *time.Time
	if req.ScheduledAt != nil && *req.ScheduledAt != "" {
		t, err := time.Parse(time.RFC3339, *req.ScheduledAt)
		if err == nil {
			scheduledAt = &t
		}
	}

	taskConcurrency := jobType.TaskConcurrency
	if req.TaskConcurrency != nil && *req.TaskConcurrency > 0 {
		taskConcurrency = *req.TaskConcurrency
	}

	maxAttempts := -1
	if req.MaxAttempts != nil {
		maxAttempts = *req.MaxAttempts
	}

	now := time.Now()
	job := &domain.JobEntity{
		ID:              jobID,
		TenantID:        req.TenantID,
		ServiceName:     req.ServiceName,
		JobType:         req.JobType,
		MutexKey:        req.MutexKey,
		BizKey:          req.BizKey,
		TaskConcurrency: taskConcurrency,
		MaxAttempts:     maxAttempts,
		Status:          domain.JobStatusPending,
		ScheduledAt:     scheduledAt,
		TotalCount:      len(req.Tasks),
		SucceededCount:  0,
		FailedCount:     0,
		CancelledCount:  0,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	if err := s.jobRepo.Save(job); err != nil {
		return nil, err
	}

	activeJob := &domain.ActiveJobEntity{
		ID:          jobID,
		TenantID:    req.TenantID,
		ServiceName: req.ServiceName,
		JobType:     req.JobType,
		MutexKey:    req.MutexKey,
		Status:      domain.JobStatusPending,
		ScheduledAt: scheduledAt,
	}
	if err := s.activeJobRepo.Save(activeJob); err != nil {
		return nil, err
	}

	tasks := make([]domain.TaskEntity, 0, len(req.Tasks))
	for i := range req.Tasks {
		task := domain.TaskEntity{
			ID:          common.Uuid7Hex(),
			JobID:       jobID,
			Params:      string(req.Tasks[i].Params),
			Status:      domain.TaskStatusPending,
			Attempts:    0,
			AvailableAt: now,
			CreatedAt:   now,
			UpdatedAt:   now,
		}
		if err := s.taskRepo.Save(&task); err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}

	s.scheduler.Wake()

	log.WithFields(log.Fields{"id": jobID, "jobType": req.JobType, "tasks": len(tasks)}).Info("Job created")
	return &CreateJobResponse{
		ID:         jobID,
		Status:     string(domain.JobStatusPending),
		TotalCount: len(req.Tasks),
		CreatedAt:  job.CreatedAt,
		Created:    true,
	}, nil
}

func (s *JobService) Get(ctx context.Context, id string) (*JobDetailResponse, error) {
	job, err := s.jobRepo.FindByID(id)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, common.NewBusinessError(404, "Job not found: "+id)
		}
		return nil, err
	}
	return toDetail(job), nil
}

func (s *JobService) List(ctx context.Context, req ListJobsRequest) (*ListJobsResponse, error) {
	page := 1
	size := 20
	if req.Page != nil {
		page = *req.Page
	}
	if req.Size != nil {
		size = *req.Size
	}

	filter := domain.JobListFilter{
		TenantID:    req.TenantID,
		Status:      req.Status,
		ServiceName: req.ServiceName,
		JobType:     req.JobType,
		Page:        page,
		Size:        size,
	}

	result, err := s.jobRepo.FindAllWithFilter(filter)
	if err != nil {
		return nil, err
	}

	items := make([]JobDetailResponse, 0, len(result.Items))
	for i := range result.Items {
		items = append(items, *toDetail(&result.Items[i]))
	}

	return &ListJobsResponse{
		Items: items,
		Total: result.Total,
		Page:  page,
		Size:  size,
	}, nil
}

func (s *JobService) Cancel(ctx context.Context, id string) (*CancelJobResponse, error) {
	job, err := s.jobRepo.FindByID(id)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, common.NewBusinessError(404, "Job not found: "+id)
		}
		return nil, err
	}

	if job.Status.IsTerminal() {
		return nil, common.NewBusinessError(409,
			"Job is already in terminal status: "+string(job.Status))
	}

	if job.Status == domain.JobStatusPending {
		cancelled, err := s.taskRepo.CancelTasks(id,
			[]domain.TaskStatus{domain.TaskStatusPending}, domain.TaskStatusCancelled)
		if err != nil {
			return nil, err
		}
		job.CancelledCount = int(cancelled)
		job.Status = domain.JobStatusCancelled
		if err := s.jobRepo.Save(job); err != nil {
			return nil, err
		}
		if err := s.activeJobRepo.DeleteByID(id); err != nil {
			return nil, err
		}
		log.WithFields(log.Fields{"id": id, "tasks": cancelled}).Info("Job cancelled directly (PENDING)")
		return &CancelJobResponse{
			ID:             id,
			Status:         string(domain.JobStatusCancelled),
			CancelledTasks: int(cancelled),
		}, nil
	}

	errChan := s.scheduler.Cancel(id)
	if err := <-errChan; err != nil {
		log.WithFields(log.Fields{"id": id, "error": err}).Error("Cancel job failed")
		return nil, common.NewBusinessError(500, "Cancel failed: "+err.Error())
	}

	updated, err := s.jobRepo.FindByID(id)
	if err != nil {
		return nil, common.NewBusinessError(500, "Job disappeared after cancel")
	}

	return &CancelJobResponse{
		ID:             id,
		Status:         string(updated.Status),
		CancelledTasks: updated.CancelledCount,
	}, nil
}

func toDetail(job *domain.JobEntity) *JobDetailResponse {
	detail := &JobDetailResponse{
		ID:              job.ID,
		TenantID:        job.TenantID,
		ServiceName:     job.ServiceName,
		JobType:         job.JobType,
		MutexKey:        job.MutexKey,
		TaskConcurrency: job.TaskConcurrency,
		MaxAttempts:     job.MaxAttempts,
		Status:          string(job.Status),
		ScheduledAt:     job.ScheduledAt,
		TotalCount:      job.TotalCount,
		SucceededCount:  job.SucceededCount,
		FailedCount:     job.FailedCount,
		CancelledCount:  job.CancelledCount,
		Progress:        calcProgress(job),
		CreatedAt:       job.CreatedAt,
		UpdatedAt:       job.UpdatedAt,
	}
	return detail
}

func calcProgress(job *domain.JobEntity) float64 {
	if job.TotalCount == 0 {
		return 0
	}
	terminal := job.SucceededCount + job.FailedCount + job.CancelledCount
	return float64(terminal) * 100.0 / float64(job.TotalCount)
}
