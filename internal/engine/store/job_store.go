package store

import (
	"context"
	"database/sql"
	"fmt"
	log "github.com/sirupsen/logrus"
	"strings"
	"time"

	"fizz/internal/common"
	"fizz/internal/domain"

	"github.com/jmoiron/sqlx"
)

type JobStore struct {
	db             *sqlx.DB
	activeJobRepo  *domain.ActiveJobRepository
	jobRepo        *domain.JobRepository
	taskRepo       *domain.TaskRepository
}

func NewJobStore(db *sqlx.DB,
	activeJobRepo *domain.ActiveJobRepository,
	jobRepo *domain.JobRepository,
	taskRepo *domain.TaskRepository) *JobStore {
	return &JobStore{
		db:            db,
		activeJobRepo: activeJobRepo,
		jobRepo:       jobRepo,
		taskRepo:      taskRepo,
	}
}

type taskCounts struct {
	succeeded int
	failed    int
	cancelled int
}

func (s *JobStore) AllocatePendingJobs(ctx context.Context, now time.Time, limit int) []domain.JobEntity {
	pendingActives, err := s.activeJobRepo.FindPendingReady(domain.JobStatusPending, now)
	if err != nil {
		log.WithField("error", err).Error("Failed to find pending active jobs")
		return nil
	}
	if len(pendingActives) == 0 {
		return nil
	}

	var allocated []domain.JobEntity
	for i, active := range pendingActives {
		if i >= limit {
			break
		}
		job, err := s.allocateOne(ctx, active.ID)
		if err != nil {
			if strings.Contains(err.Error(), "duplicate") || strings.Contains(err.Error(), "already allocated") {
			log.WithField("jobId", active.ID).Debug("Job was allocated by another instance")
			} else {
			log.WithFields(log.Fields{"jobId": active.ID, "error": err}).Error("Failed to allocate job")
			}
			continue
		}
		if job != nil {
			allocated = append(allocated, *job)
		}
	}

	log.WithFields(log.Fields{"allocated": len(allocated), "pending": len(pendingActives)}).Info("Allocated jobs")
	return allocated
}

func (s *JobStore) allocateOne(ctx context.Context, jobID string) (*domain.JobEntity, error) {
	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	active, err := s.findActiveJobTx(tx, jobID)
	if err != nil || active == nil || active.Status != domain.JobStatusPending {
		return nil, fmt.Errorf("job not pending")
	}

	job, err := s.findJobTx(tx, jobID)
	if err != nil || job == nil || job.Status != domain.JobStatusPending {
		return nil, fmt.Errorf("job not pending")
	}

	active.Status = domain.JobStatusAllocated
	if err := s.activeJobRepo.SaveTx(tx, active); err != nil {
		return nil, err
	}

	job.Status = domain.JobStatusAllocated
	if err := s.saveJobTx(tx, job); err != nil {
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return job, nil
}

func (s *JobStore) FindActiveJob(jobID string) *domain.ActiveJobEntity {
	active, err := s.activeJobRepo.FindByID(jobID)
	if err != nil {
		if err != sql.ErrNoRows {
		log.WithFields(log.Fields{"jobId": jobID, "error": err}).Error("Failed to find active job")
		}
		return nil
	}
	return active
}

func (s *JobStore) FindJob(ctx context.Context, jobID string) *domain.JobEntity {
	job, err := s.jobRepo.FindByID(jobID)
	if err != nil {
		if err != sql.ErrNoRows {
		log.WithFields(log.Fields{"jobId": jobID, "error": err}).Error("Failed to find job")
		}
		return nil
	}
	return job
}

func (s *JobStore) RecoverActiveJobs(ctx context.Context) []domain.JobEntity {
	jobs, err := s.jobRepo.FindActiveJobsNotInStatus(domain.JobStatusPending)
	if err != nil {
		log.WithField("error", err).Error("Recovery: failed to find active jobs")
		return nil
	}
	if len(jobs) == 0 {
	log.Info("Recovery: no active jobs to recover")
		return nil
	}

	recovered := 0
	terminated := 0

	for i := range jobs {
		job := &jobs[i]
		jobTerminated := false

		err := s.withTx(ctx, func(tx *sqlx.Tx) error {
			counts, err := s.countTasksTx(tx, job.ID)
			if err != nil {
				return err
			}
			s.updateJobCountsTx(tx, job, counts)
			terminal := counts.succeeded + counts.failed + counts.cancelled

			if terminal == job.TotalCount {
				finalStatus := resolveFinalStatus(counts)
				if err := s.completeRecoveryTerminationTx(tx, job, finalStatus); err != nil {
					return err
				}
			log.WithFields(log.Fields{"jobId": job.ID, "status": finalStatus}).Info("Recovery: job terminated")
				jobTerminated = true
			} else {
				if err := s.resetRunningTasksTx(tx, job.ID); err != nil {
					return err
				}
				if err := s.resetJobToPendingRecoveryTx(tx, job); err != nil {
					return err
				}
			log.WithFields(log.Fields{"jobId": job.ID,
					"terminal": terminal, "total": job.TotalCount}).Info("Recovery: job reset to PENDING")
			}
			return nil
		})

		if err != nil {
		log.WithFields(log.Fields{"jobId": job.ID, "error": err}).Error("Recovery error for job")
			continue
		}

		if jobTerminated {
			terminated++
		} else {
			recovered++
		}
	}

	log.WithFields(log.Fields{"recovered": recovered, "terminated": terminated}).Info("Recovery complete")
	return jobs
}

func (s *JobStore) LoadNonTerminalTasks(ctx context.Context, jobID string) []domain.TaskEntity {
	tasks, err := s.taskRepo.FindByJobIDAndStatusIn(jobID,
		[]domain.TaskStatus{domain.TaskStatusPending, domain.TaskStatusRunning, domain.TaskStatusWaiting})
	if err != nil {
		log.WithFields(log.Fields{"jobId": jobID, "error": err}).Error("Failed to load tasks")
		return nil
	}
	return tasks
}

func (s *JobStore) AllocateTask(ctx context.Context, taskID string) {
	err := s.withTx(ctx, func(tx *sqlx.Tx) error {
		task, err := s.findTaskTx(tx, taskID)
		if err != nil || task == nil {
			return nil
		}
		if task.Status != domain.TaskStatusPending && task.Status != domain.TaskStatusWaiting {
			return nil
		}
		task.Status = domain.TaskStatusRunning
		task.Attempts++
		iid := common.InstanceID()
		task.InstanceID = &iid
		return s.saveTaskTx(tx, task)
	})
	if err != nil {
		log.WithFields(log.Fields{"taskId": taskID, "error": err}).Error("Failed to allocate task")
	}
}

func (s *JobStore) MarkTaskSucceeded(ctx context.Context, taskID, jobID string) {
	err := s.withTx(ctx, func(tx *sqlx.Tx) error {
		task, err := s.findTaskTx(tx, taskID)
		if err != nil || task == nil {
			return nil
		}
		task.Status = domain.TaskStatusSucceeded
		task.LastResult = ptr(domain.TaskResultStatusSucceeded)
		task.InstanceID = nil
		if err := s.saveTaskTx(tx, task); err != nil {
			return err
		}

		job, err := s.findJobTx(tx, jobID)
		if err != nil || job == nil {
			return nil
		}
		job.SucceededCount++
		return s.saveJobTx(tx, job)
	})
	if err != nil {
		log.WithFields(log.Fields{"taskId": taskID, "error": err}).Error("Failed to mark task succeeded")
	}
}

func (s *JobStore) MarkTaskRetry(ctx context.Context, taskID string, nextAvailable time.Time,
	lastResult domain.TaskResultStatus, lastMessage string) {
	err := s.withTx(ctx, func(tx *sqlx.Tx) error {
		task, err := s.findTaskTx(tx, taskID)
		if err != nil || task == nil {
			return nil
		}
		task.Status = domain.TaskStatusWaiting
		task.AvailableAt = nextAvailable
		task.LastResult = &lastResult
		task.LastMessage = truncate(lastMessage)
		task.InstanceID = nil
		return s.saveTaskTx(tx, task)
	})
	if err != nil {
		log.WithFields(log.Fields{"taskId": taskID, "error": err}).Error("Failed to mark task retry")
	}
}

func (s *JobStore) MarkTaskFailed(ctx context.Context, taskID, jobID, lastMessage string) {
	err := s.withTx(ctx, func(tx *sqlx.Tx) error {
		task, err := s.findTaskTx(tx, taskID)
		if err != nil || task == nil {
			return nil
		}
		task.Status = domain.TaskStatusFailed
		task.LastResult = ptr(domain.TaskResultStatusFailed)
		task.LastMessage = truncate(lastMessage)
		task.InstanceID = nil
		if err := s.saveTaskTx(tx, task); err != nil {
			return err
		}

		job, err := s.findJobTx(tx, jobID)
		if err != nil || job == nil {
			return nil
		}
		job.FailedCount++
		return s.saveJobTx(tx, job)
	})
	if err != nil {
		log.WithFields(log.Fields{"taskId": taskID, "error": err}).Error("Failed to mark task failed")
	}
}

func (s *JobStore) TransitionJobToRunning(ctx context.Context, job *domain.JobEntity) {
	err := s.withTx(ctx, func(tx *sqlx.Tx) error {
		job.Status = domain.JobStatusRunning
		iid := common.InstanceID()
		job.InstanceID = &iid
		if err := s.saveJobTx(tx, job); err != nil {
			return err
		}

		active, err := s.findActiveJobTx(tx, job.ID)
		if err != nil || active == nil {
			return nil
		}
		active.Status = domain.JobStatusRunning
		return s.activeJobRepo.SaveTx(tx, active)
	})
	if err != nil {
		log.WithFields(log.Fields{"jobId": job.ID, "error": err}).Error("Failed to transition job to running")
	}
}

func (s *JobStore) CompleteJob(ctx context.Context, jobID string, finalStatus domain.JobStatus) {
	err := s.withTx(ctx, func(tx *sqlx.Tx) error {
		job, err := s.findJobTx(tx, jobID)
		if err != nil || job == nil {
			return nil
		}
		job.Status = finalStatus
		if err := s.saveJobTx(tx, job); err != nil {
			return err
		}
		return s.activeJobRepo.DeleteByIDTx(tx, jobID)
	})
	if err != nil {
		log.WithFields(log.Fields{"jobId": jobID, "error": err}).Error("Failed to complete job")
	}
}

func (s *JobStore) CancelJob(ctx context.Context, jobID string) {
	err := s.withTx(ctx, func(tx *sqlx.Tx) error {
		cancelled, err := s.cancelTasksTx(tx, jobID)
		if err != nil {
			return err
		}

		job, err := s.findJobTx(tx, jobID)
		if err != nil || job == nil {
			return nil
		}
		job.CancelledCount += int(cancelled)
		job.Status = domain.JobStatusCancelled
		if err := s.saveJobTx(tx, job); err != nil {
			return err
		}

		return s.activeJobRepo.DeleteByIDTx(tx, jobID)
	})
	if err != nil {
		log.WithFields(log.Fields{"jobId": jobID, "error": err}).Error("Failed to cancel job")
	}
}

func (s *JobStore) withTx(ctx context.Context, fn func(tx *sqlx.Tx) error) error {
	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (s *JobStore) findActiveJobTx(tx *sqlx.Tx, jobID string) (*domain.ActiveJobEntity, error) {
	var e domain.ActiveJobEntity
	err := tx.Get(&e, "SELECT * FROM fizz_active_job WHERE id = ? FOR UPDATE", jobID)
	if err != nil {
		return nil, err
	}
	return &e, nil
}

func (s *JobStore) findJobTx(tx *sqlx.Tx, jobID string) (*domain.JobEntity, error) {
	var e domain.JobEntity
	err := tx.Get(&e, "SELECT * FROM fizz_job WHERE id = ? FOR UPDATE", jobID)
	if err != nil {
		return nil, err
	}
	return &e, nil
}

func (s *JobStore) saveJobTx(tx *sqlx.Tx, e *domain.JobEntity) error {
	query := `INSERT INTO fizz_job
		(id, tenant_id, service_name, job_type, mutex_key, biz_key, task_concurrency, max_attempts,
		 status, scheduled_at, total_count, succeeded_count, failed_count, cancelled_count,
		 instance_id, version, created_at, updated_at)
		VALUES (:id, :tenant_id, :service_name, :job_type, :mutex_key, :biz_key, :task_concurrency, :max_attempts,
		 :status, :scheduled_at, :total_count, :succeeded_count, :failed_count, :cancelled_count,
		 :instance_id, :version, :created_at, :updated_at)
		ON DUPLICATE KEY UPDATE
			status = VALUES(status),
			succeeded_count = VALUES(succeeded_count),
			failed_count = VALUES(failed_count),
			cancelled_count = VALUES(cancelled_count),
			instance_id = VALUES(instance_id),
			version = version + 1,
			updated_at = VALUES(updated_at)`
	_, err := tx.NamedExec(query, e)
	return err
}

func (s *JobStore) findTaskTx(tx *sqlx.Tx, taskID string) (*domain.TaskEntity, error) {
	var e domain.TaskEntity
	err := tx.Get(&e, "SELECT * FROM fizz_task WHERE id = ? FOR UPDATE", taskID)
	if err != nil {
		return nil, err
	}
	return &e, nil
}

func (s *JobStore) saveTaskTx(tx *sqlx.Tx, e *domain.TaskEntity) error {
	query := `INSERT INTO fizz_task
		(id, job_id, status, attempts, available_at, last_result, last_message,
		 instance_id, params, version, created_at, updated_at)
		VALUES (:id, :job_id, :status, :attempts, :available_at, :last_result, :last_message,
		 :instance_id, :params, :version, :created_at, :updated_at)
		ON DUPLICATE KEY UPDATE
			status = VALUES(status),
			attempts = VALUES(attempts),
			available_at = VALUES(available_at),
			last_result = VALUES(last_result),
			last_message = VALUES(last_message),
			instance_id = VALUES(instance_id),
			version = version + 1,
			updated_at = VALUES(updated_at)`
	_, err := tx.NamedExec(query, e)
	return err
}

func (s *JobStore) countTasksTx(tx *sqlx.Tx, jobID string) (taskCounts, error) {
	var counts taskCounts
	if err := tx.Get(&counts.succeeded,
		"SELECT COUNT(*) FROM fizz_task WHERE job_id = ? AND status = ?", jobID, domain.TaskStatusSucceeded); err != nil {
		return counts, err
	}
	if err := tx.Get(&counts.failed,
		"SELECT COUNT(*) FROM fizz_task WHERE job_id = ? AND status = ?", jobID, domain.TaskStatusFailed); err != nil {
		return counts, err
	}
	if err := tx.Get(&counts.cancelled,
		"SELECT COUNT(*) FROM fizz_task WHERE job_id = ? AND status = ?", jobID, domain.TaskStatusCancelled); err != nil {
		return counts, err
	}
	return counts, nil
}

func (s *JobStore) updateJobCountsTx(tx *sqlx.Tx, job *domain.JobEntity, counts taskCounts) {
	if job.SucceededCount == counts.succeeded &&
		job.FailedCount == counts.failed &&
		job.CancelledCount == counts.cancelled {
		return
	}
	job.SucceededCount = counts.succeeded
	job.FailedCount = counts.failed
	job.CancelledCount = counts.cancelled
	s.saveJobTx(tx, job)
}

func (s *JobStore) resetRunningTasksTx(tx *sqlx.Tx, jobID string) error {
	_, err := tx.Exec(`UPDATE fizz_task SET status = ?, instance_id = NULL
		WHERE job_id = ? AND status IN (?, ?)`,
		domain.TaskStatusPending, jobID, domain.TaskStatusRunning, domain.TaskStatusWaiting)
	return err
}

func (s *JobStore) completeRecoveryTerminationTx(tx *sqlx.Tx, job *domain.JobEntity, status domain.JobStatus) error {
	job.Status = status
	if err := s.saveJobTx(tx, job); err != nil {
		return err
	}
	return s.activeJobRepo.DeleteByIDTx(tx, job.ID)
}

func (s *JobStore) resetJobToPendingRecoveryTx(tx *sqlx.Tx, job *domain.JobEntity) error {
	job.Status = domain.JobStatusPending
	if err := s.saveJobTx(tx, job); err != nil {
		return err
	}
	active, err := s.findActiveJobTx(tx, job.ID)
	if err != nil || active == nil {
		return nil
	}
	active.Status = domain.JobStatusPending
	return s.activeJobRepo.SaveTx(tx, active)
}

func (s *JobStore) cancelTasksTx(tx *sqlx.Tx, jobID string) (int64, error) {
	result, err := tx.Exec(`UPDATE fizz_task SET status = ?
		WHERE job_id = ? AND status IN (?, ?, ?)`,
		domain.TaskStatusCancelled, jobID,
		domain.TaskStatusPending, domain.TaskStatusRunning, domain.TaskStatusWaiting)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

func resolveFinalStatus(counts taskCounts) domain.JobStatus {
	if counts.cancelled > 0 {
		return domain.JobStatusCancelled
	}
	if counts.failed > 0 {
		return domain.JobStatusFailed
	}
	return domain.JobStatusSucceeded
}

func truncate(message string) *string {
	if message == "" {
		return nil
	}
	if len(message) > 512 {
		truncated := message[:512]
		return &truncated
	}
	return &message
}

func ptr[T any](v T) *T {
	return &v
}
