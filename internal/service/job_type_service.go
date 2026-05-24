package service

import (
	"database/sql"
	"fmt"
	log "github.com/sirupsen/logrus"
	"strings"
	"time"

	"fizz/internal/common"
	"fizz/internal/domain"
)

type SaveJobTypeRequest struct {
	ServiceName      string  `json:"serviceName"`
	JobType          string  `json:"jobType"`
	TaskPath         string  `json:"taskPath"`
	HTTPMethod       *string `json:"httpMethod,omitempty"`
	TimeoutMs        *int    `json:"timeoutMs,omitempty"`
	BackoffStrategy  *string `json:"backoffStrategy,omitempty"`
	BackoffInitialMs *int    `json:"backoffInitialMs,omitempty"`
	BackoffMaxMs     *int    `json:"backoffMaxMs,omitempty"`
	JobConcurrency   *int    `json:"jobConcurrency,omitempty"`
	TaskConcurrency  *int    `json:"taskConcurrency,omitempty"`
	NotifyPath       *string `json:"notifyPath,omitempty"`
}

type UpdateJobTypeRequest struct {
	JobType          string  `json:"jobType"`
	TaskPath         *string `json:"taskPath,omitempty"`
	HTTPMethod       *string `json:"httpMethod,omitempty"`
	TimeoutMs        *int    `json:"timeoutMs,omitempty"`
	BackoffStrategy  *string `json:"backoffStrategy,omitempty"`
	BackoffInitialMs *int    `json:"backoffInitialMs,omitempty"`
	BackoffMaxMs     *int    `json:"backoffMaxMs,omitempty"`
	JobConcurrency   *int    `json:"jobConcurrency,omitempty"`
	TaskConcurrency  *int    `json:"taskConcurrency,omitempty"`
	NotifyPath       *string `json:"notifyPath,omitempty"`
}

type JobTypeService struct {
	serviceRepo *domain.ServiceRepository
	jobTypeRepo *domain.JobTypeRepository
	jobRepo     *domain.JobRepository
}

func NewJobTypeService(serviceRepo *domain.ServiceRepository,
	jobTypeRepo *domain.JobTypeRepository,
	jobRepo *domain.JobRepository) *JobTypeService {
	return &JobTypeService{
		serviceRepo: serviceRepo,
		jobTypeRepo: jobTypeRepo,
		jobRepo:     jobRepo,
	}
}

func (s *JobTypeService) Save(req SaveJobTypeRequest) (*domain.JobTypeEntity, error) {
	_, err := s.serviceRepo.FindByServiceName(req.ServiceName)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, common.NewBusinessError(404, "Service not found: "+req.ServiceName)
		}
		return nil, err
	}

	backoffStrategy := domain.BackoffFixed
	if req.BackoffStrategy != nil {
		switch strings.ToUpper(*req.BackoffStrategy) {
		case "FIXED":
			backoffStrategy = domain.BackoffFixed
		case "EXPONENTIAL":
			backoffStrategy = domain.BackoffExponential
		default:
			return nil, common.NewBusinessError(400, "Invalid backoffStrategy: "+*req.BackoffStrategy)
		}
	}

	existing, err := s.jobTypeRepo.FindByJobType(req.JobType)
	var entity *domain.JobTypeEntity
	if err == nil && existing != nil {
		entity = existing
	} else {
		entity = &domain.JobTypeEntity{
			ID:      common.Uuid7Hex(),
			JobType: req.JobType,
		}
	}

	httpMethod := "POST"
	if req.HTTPMethod != nil && *req.HTTPMethod != "" {
		httpMethod = *req.HTTPMethod
	}

	timeoutMs := 30000
	if req.TimeoutMs != nil {
		timeoutMs = *req.TimeoutMs
	}

	backoffInitialMs := 10000
	if req.BackoffInitialMs != nil {
		backoffInitialMs = *req.BackoffInitialMs
	}

	backoffMaxMs := 300000
	if req.BackoffMaxMs != nil {
		backoffMaxMs = *req.BackoffMaxMs
	}

	jobConcurrency := 10
	if req.JobConcurrency != nil {
		jobConcurrency = *req.JobConcurrency
	}

	taskConcurrency := 1
	if req.TaskConcurrency != nil {
		taskConcurrency = *req.TaskConcurrency
	}

	now := time.Now()
	entity.ServiceName = req.ServiceName
	entity.TaskPath = req.TaskPath
	entity.NotifyPath = req.NotifyPath
	entity.HTTPMethod = httpMethod
	entity.TimeoutMs = timeoutMs
	entity.BackoffStrategy = backoffStrategy
	entity.BackoffInitialMs = backoffInitialMs
	entity.BackoffMaxMs = backoffMaxMs
	entity.JobConcurrency = jobConcurrency
	entity.TaskConcurrency = taskConcurrency
	if entity.CreatedAt.IsZero() {
		entity.CreatedAt = now
	}
	entity.UpdatedAt = now

	if err := s.jobTypeRepo.Save(entity); err != nil {
		return nil, err
	}

	log.WithFields(log.Fields{"jobType": entity.JobType, "serviceName": entity.ServiceName}).Info("Job type saved")
	return entity, nil
}

func (s *JobTypeService) Update(req UpdateJobTypeRequest) (*domain.JobTypeEntity, error) {
	entity, err := s.jobTypeRepo.FindByJobType(req.JobType)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, common.NewBusinessError(404, "Job type not found: "+req.JobType)
		}
		return nil, err
	}

	if req.TaskPath != nil {
		entity.TaskPath = *req.TaskPath
	}
	if req.HTTPMethod != nil {
		entity.HTTPMethod = *req.HTTPMethod
	}
	if req.TimeoutMs != nil {
		entity.TimeoutMs = *req.TimeoutMs
	}
	if req.BackoffStrategy != nil {
		switch strings.ToUpper(*req.BackoffStrategy) {
		case "FIXED":
			entity.BackoffStrategy = domain.BackoffFixed
		case "EXPONENTIAL":
			entity.BackoffStrategy = domain.BackoffExponential
		default:
			return nil, common.NewBusinessError(400, "Invalid backoffStrategy: "+*req.BackoffStrategy)
		}
	}
	if req.BackoffInitialMs != nil {
		entity.BackoffInitialMs = *req.BackoffInitialMs
	}
	if req.BackoffMaxMs != nil {
		entity.BackoffMaxMs = *req.BackoffMaxMs
	}
	if req.JobConcurrency != nil {
		entity.JobConcurrency = *req.JobConcurrency
	}
	if req.TaskConcurrency != nil {
		entity.TaskConcurrency = *req.TaskConcurrency
	}
	if req.NotifyPath != nil {
		entity.NotifyPath = req.NotifyPath
	}

	entity.UpdatedAt = time.Now()
	if err := s.jobTypeRepo.Save(entity); err != nil {
		return nil, err
	}

	log.WithField("jobType", entity.JobType).Info("Job type updated")
	return entity, nil
}

func (s *JobTypeService) List(serviceName *string) ([]domain.JobTypeEntity, error) {
	if serviceName != nil && *serviceName != "" {
		return s.jobTypeRepo.FindAllByServiceName(*serviceName)
	}
	return s.jobTypeRepo.FindAll()
}

func (s *JobTypeService) Delete(jobType string) error {
	_, err := s.jobTypeRepo.FindByJobType(jobType)
	if err != nil {
		if err == sql.ErrNoRows {
			return common.NewBusinessError(404, "Job type not found: "+jobType)
		}
		return err
	}

	count, err := s.jobRepo.CountByJobTypeAndStatusIn(jobType,
		[]string{string(domain.JobStatusPending), string(domain.JobStatusRunning)})
	if err != nil {
		return err
	}
	if count > 0 {
		return common.NewBusinessError(409,
			"Cannot delete job type '"+jobType+"': "+itoa(count)+" active job(s) exist")
	}

	if err := s.jobTypeRepo.DeleteByJobType(jobType); err != nil {
		return err
	}

	log.WithField("jobType", jobType).Info("Job type deleted")
	return nil
}

func itoa(n int64) string {
	return fmt.Sprintf("%d", n)
}
