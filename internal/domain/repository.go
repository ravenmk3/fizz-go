package domain

import (
	"context"
	"time"

	"github.com/jmoiron/sqlx"
)

const (
	maxPageSize = 100
)

type SchedulerLockRepository struct {
	db *sqlx.DB
}

func NewSchedulerLockRepository(db *sqlx.DB) *SchedulerLockRepository {
	return &SchedulerLockRepository{db: db}
}

func (r *SchedulerLockRepository) FindByID(id int) (*SchedulerLockEntity, error) {
	var e SchedulerLockEntity
	err := r.db.Get(&e, "SELECT * FROM fizz_scheduler_lock WHERE id = ?", id)
	if err != nil {
		return nil, err
	}
	return &e, nil
}

func (r *SchedulerLockRepository) Save(e *SchedulerLockEntity) error {
	query := `INSERT INTO fizz_scheduler_lock (id, instance_id, acquired_at, heartbeat_at)
		VALUES (:id, :instance_id, :acquired_at, :heartbeat_at)
		ON DUPLICATE KEY UPDATE instance_id = VALUES(instance_id),
			acquired_at = VALUES(acquired_at), heartbeat_at = VALUES(heartbeat_at)`
	_, err := r.db.NamedExec(query, e)
	return err
}

func (r *SchedulerLockRepository) RenewHeartbeat(instanceID string, now time.Time) (int64, error) {
	result, err := r.db.Exec(
		"UPDATE fizz_scheduler_lock SET heartbeat_at = ? WHERE instance_id = ?",
		now, instanceID)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

func (r *SchedulerLockRepository) ReleaseLock(instanceID string) error {
	_, err := r.db.Exec(
		"UPDATE fizz_scheduler_lock SET instance_id = '', heartbeat_at = NULL WHERE instance_id = ?",
		instanceID)
	return err
}

type ServiceRepository struct {
	db *sqlx.DB
}

func NewServiceRepository(db *sqlx.DB) *ServiceRepository {
	return &ServiceRepository{db: db}
}

func (r *ServiceRepository) FindByServiceName(name string) (*ServiceEntity, error) {
	var e ServiceEntity
	err := r.db.Get(&e, "SELECT * FROM fizz_service WHERE service_name = ?", name)
	if err != nil {
		return nil, err
	}
	return &e, nil
}

func (r *ServiceRepository) FindAll() ([]ServiceEntity, error) {
	var entities []ServiceEntity
	err := r.db.Select(&entities, "SELECT * FROM fizz_service ORDER BY service_name")
	return entities, err
}

func (r *ServiceRepository) Save(e *ServiceEntity) error {
	query := `INSERT INTO fizz_service (id, service_name, version, created_at, updated_at)
		VALUES (:id, :service_name, :version, :created_at, :updated_at)
		ON DUPLICATE KEY UPDATE version = version + 1, updated_at = VALUES(updated_at)`
	_, err := r.db.NamedExec(query, e)
	return err
}

func (r *ServiceRepository) Delete(e *ServiceEntity) error {
	_, err := r.db.Exec("DELETE FROM fizz_service WHERE id = ? AND version = ?", e.ID, e.Version)
	return err
}

func (r *ServiceRepository) DeleteByServiceName(name string) error {
	_, err := r.db.Exec("DELETE FROM fizz_service WHERE service_name = ?", name)
	return err
}

type ServiceInstanceRepository struct {
	db *sqlx.DB
}

func NewServiceInstanceRepository(db *sqlx.DB) *ServiceInstanceRepository {
	return &ServiceInstanceRepository{db: db}
}

func (r *ServiceInstanceRepository) FindAllByServiceName(serviceName string) ([]ServiceInstanceEntity, error) {
	var entities []ServiceInstanceEntity
	err := r.db.Select(&entities,
		"SELECT * FROM fizz_service_instance WHERE service_name = ? ORDER BY host, port", serviceName)
	return entities, err
}

func (r *ServiceInstanceRepository) FindAll() ([]ServiceInstanceEntity, error) {
	var entities []ServiceInstanceEntity
	err := r.db.Select(&entities, "SELECT * FROM fizz_service_instance ORDER BY service_name, host, port")
	return entities, err
}

func (r *ServiceInstanceRepository) Save(e *ServiceInstanceEntity) error {
	query := `INSERT INTO fizz_service_instance (id, service_name, scheme, host, port, version, created_at, updated_at)
		VALUES (:id, :service_name, :scheme, :host, :port, :version, :created_at, :updated_at)
		ON DUPLICATE KEY UPDATE scheme = VALUES(scheme), port = VALUES(port), version = version + 1, updated_at = VALUES(updated_at)`
	_, err := r.db.NamedExec(query, e)
	return err
}

func (r *ServiceInstanceRepository) FindByID(id string) (*ServiceInstanceEntity, error) {
	var e ServiceInstanceEntity
	err := r.db.Get(&e, "SELECT * FROM fizz_service_instance WHERE id = ?", id)
	if err != nil {
		return nil, err
	}
	return &e, nil
}

func (r *ServiceInstanceRepository) DeleteByID(id string) error {
	_, err := r.db.Exec("DELETE FROM fizz_service_instance WHERE id = ?", id)
	return err
}

type JobTypeRepository struct {
	db *sqlx.DB
}

func NewJobTypeRepository(db *sqlx.DB) *JobTypeRepository {
	return &JobTypeRepository{db: db}
}

func (r *JobTypeRepository) FindByJobType(jobType string) (*JobTypeEntity, error) {
	var e JobTypeEntity
	err := r.db.Get(&e, "SELECT * FROM fizz_job_type WHERE job_type = ?", jobType)
	if err != nil {
		return nil, err
	}
	return &e, nil
}

func (r *JobTypeRepository) FindAllByServiceName(serviceName string) ([]JobTypeEntity, error) {
	var entities []JobTypeEntity
	err := r.db.Select(&entities,
		"SELECT * FROM fizz_job_type WHERE service_name = ? ORDER BY job_type", serviceName)
	return entities, err
}

func (r *JobTypeRepository) FindAll() ([]JobTypeEntity, error) {
	var entities []JobTypeEntity
	err := r.db.Select(&entities, "SELECT * FROM fizz_job_type ORDER BY job_type")
	return entities, err
}

func (r *JobTypeRepository) Save(e *JobTypeEntity) error {
	query := `INSERT INTO fizz_job_type
		(id, job_type, service_name, task_path, notify_path, http_method, timeout_ms,
		 backoff_strategy, backoff_initial_ms, backoff_max_ms, job_concurrency, task_concurrency,
		 version, created_at, updated_at)
		VALUES (:id, :job_type, :service_name, :task_path, :notify_path, :http_method, :timeout_ms,
		 :backoff_strategy, :backoff_initial_ms, :backoff_max_ms, :job_concurrency, :task_concurrency,
		 :version, :created_at, :updated_at)
		ON DUPLICATE KEY UPDATE
			service_name = VALUES(service_name),
			task_path = VALUES(task_path),
			notify_path = VALUES(notify_path),
			http_method = VALUES(http_method),
			timeout_ms = VALUES(timeout_ms),
			backoff_strategy = VALUES(backoff_strategy),
			backoff_initial_ms = VALUES(backoff_initial_ms),
			backoff_max_ms = VALUES(backoff_max_ms),
			job_concurrency = VALUES(job_concurrency),
			task_concurrency = VALUES(task_concurrency),
			version = version + 1,
			updated_at = VALUES(updated_at)`
	_, err := r.db.NamedExec(query, e)
	return err
}

func (r *JobTypeRepository) DeleteByJobType(jobType string) error {
	_, err := r.db.Exec("DELETE FROM fizz_job_type WHERE job_type = ?", jobType)
	return err
}

type JobRepository struct {
	db *sqlx.DB
}

func NewJobRepository(db *sqlx.DB) *JobRepository {
	return &JobRepository{db: db}
}

func (r *JobRepository) FindByID(id string) (*JobEntity, error) {
	var e JobEntity
	err := r.db.Get(&e, "SELECT * FROM fizz_job WHERE id = ?", id)
	if err != nil {
		return nil, err
	}
	return &e, nil
}

func (r *JobRepository) FindByJobTypeAndBizKey(jobType, bizKey string) (*JobEntity, error) {
	var e JobEntity
	err := r.db.Get(&e,
		"SELECT * FROM fizz_job WHERE job_type = ? AND biz_key = ?", jobType, bizKey)
	if err != nil {
		return nil, err
	}
	return &e, nil
}

func (r *JobRepository) Save(e *JobEntity) error {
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
	_, err := r.db.NamedExec(query, e)
	return err
}

func (r *JobRepository) CountByJobTypeAndStatusIn(jobType string, statuses []string) (int64, error) {
	query, args, err := sqlx.In(
		"SELECT COUNT(*) FROM fizz_job WHERE job_type = ? AND status IN (?)", jobType, statuses)
	if err != nil {
		return 0, err
	}
	var count int64
	err = r.db.Get(&count, r.db.Rebind(query), args...)
	return count, err
}

func (r *JobRepository) FindActiveJobsNotInStatus(status JobStatus) ([]JobEntity, error) {
	var entities []JobEntity
	err := r.db.Select(&entities,
		"SELECT * FROM fizz_job WHERE status != ? AND status != 'PENDING'", status)
	return entities, err
}

type JobListFilter struct {
	TenantID    *string
	Status      *string
	ServiceName *string
	JobType     *string
	Page        int
	Size        int
}

type JobListResult struct {
	Items []JobEntity
	Total int64
}

func (r *JobRepository) FindAllWithFilter(filter JobListFilter) (*JobListResult, error) {
	if filter.Page < 1 {
		filter.Page = 1
	}
	if filter.Size < 1 || filter.Size > maxPageSize {
		if filter.Size > maxPageSize {
			filter.Size = maxPageSize
		} else {
			filter.Size = 20
		}
	}

	where := "WHERE 1=1"
	args := []interface{}{}

	if filter.TenantID != nil && *filter.TenantID != "" {
		where += " AND tenant_id = ?"
		args = append(args, *filter.TenantID)
	}
	if filter.Status != nil && *filter.Status != "" {
		where += " AND status = ?"
		args = append(args, *filter.Status)
	}
	if filter.ServiceName != nil && *filter.ServiceName != "" {
		where += " AND service_name = ?"
		args = append(args, *filter.ServiceName)
	}
	if filter.JobType != nil && *filter.JobType != "" {
		where += " AND job_type = ?"
		args = append(args, *filter.JobType)
	}

	var total int64
	countQuery := "SELECT COUNT(*) FROM fizz_job " + where
	if err := r.db.Get(&total, countQuery, args...); err != nil {
		return nil, err
	}

	offset := (filter.Page - 1) * filter.Size
	query := "SELECT * FROM fizz_job " + where + " ORDER BY created_at DESC LIMIT ? OFFSET ?"
	args = append(args, filter.Size, offset)

	var items []JobEntity
	if err := r.db.Select(&items, query, args...); err != nil {
		return nil, err
	}

	return &JobListResult{Items: items, Total: total}, nil
}

type TaskRepository struct {
	db *sqlx.DB
}

func NewTaskRepository(db *sqlx.DB) *TaskRepository {
	return &TaskRepository{db: db}
}

func (r *TaskRepository) FindByID(taskID string) (*TaskEntity, error) {
	var e TaskEntity
	err := r.db.Get(&e, "SELECT * FROM fizz_task WHERE id = ?", taskID)
	if err != nil {
		return nil, err
	}
	return &e, nil
}

func (r *TaskRepository) Save(e *TaskEntity) error {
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
	_, err := r.db.NamedExec(query, e)
	return err
}

func (r *TaskRepository) SaveBatchTx(tx *sqlx.Tx, entities []TaskEntity) error {
	query := `INSERT INTO fizz_task
		(id, job_id, status, attempts, available_at, last_result, last_message,
		 instance_id, params, version, created_at, updated_at)
		VALUES (:id, :job_id, :status, :attempts, :available_at, :last_result, :last_message,
		 :instance_id, :params, :version, :created_at, :updated_at)`
	for i := range entities {
		if _, err := tx.NamedExec(query, &entities[i]); err != nil {
			return err
		}
	}
	return nil
}

func (r *TaskRepository) FindByJobIDAndStatusIn(jobID string, statuses []TaskStatus) ([]TaskEntity, error) {
	query, args, err := sqlx.In(
		"SELECT * FROM fizz_task WHERE job_id = ? AND status IN (?) ORDER BY available_at", jobID, statuses)
	if err != nil {
		return nil, err
	}
	var entities []TaskEntity
	err = r.db.Select(&entities, r.db.Rebind(query), args...)
	return entities, err
}

func (r *TaskRepository) FindPendingReady(ctx context.Context, jobID string, now time.Time, limit int) ([]TaskEntity, error) {
	query, args, err := sqlx.In(`SELECT * FROM fizz_task WHERE job_id = ? AND status IN (?)
		AND available_at <= ? ORDER BY available_at LIMIT ?`,
		jobID, []TaskStatus{TaskStatusPending, TaskStatusWaiting}, now, limit)
	if err != nil {
		return nil, err
	}
	var entities []TaskEntity
	err = r.db.SelectContext(ctx, &entities, r.db.Rebind(query), args...)
	return entities, err
}

func (r *TaskRepository) CountByJobIDAndStatus(jobID string, status TaskStatus) (int64, error) {
	var count int64
	err := r.db.Get(&count,
		"SELECT COUNT(*) FROM fizz_task WHERE job_id = ? AND status = ?", jobID, status)
	return count, err
}

func (r *TaskRepository) CancelTasks(jobID string, fromStatuses []TaskStatus, toStatus TaskStatus) (int64, error) {
	query, args, err := sqlx.In(
		"UPDATE fizz_task SET status = ? WHERE job_id = ? AND status IN (?)",
		toStatus, jobID, fromStatuses)
	if err != nil {
		return 0, err
	}
	result, err := r.db.Exec(r.db.Rebind(query), args...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

func (r *TaskRepository) ResetRunningTasks(jobID string, fromStatuses []TaskStatus, toStatus TaskStatus) (int64, error) {
	query, args, err := sqlx.In(
		"UPDATE fizz_task SET status = ?, instance_id = NULL WHERE job_id = ? AND status IN (?)",
		toStatus, jobID, fromStatuses)
	if err != nil {
		return 0, err
	}
	result, err := r.db.Exec(r.db.Rebind(query), args...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

func (r *TaskRepository) SaveTx(tx *sqlx.Tx, e *TaskEntity) error {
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

type ActiveJobRepository struct {
	db *sqlx.DB
}

func NewActiveJobRepository(db *sqlx.DB) *ActiveJobRepository {
	return &ActiveJobRepository{db: db}
}

func (r *ActiveJobRepository) FindByID(id string) (*ActiveJobEntity, error) {
	var e ActiveJobEntity
	err := r.db.Get(&e, "SELECT * FROM fizz_active_job WHERE id = ?", id)
	if err != nil {
		return nil, err
	}
	return &e, nil
}

func (r *ActiveJobRepository) FindPendingReady(status JobStatus, now time.Time) ([]ActiveJobEntity, error) {
	var entities []ActiveJobEntity
	err := r.db.Select(&entities,
		`SELECT * FROM fizz_active_job WHERE status = ? AND (scheduled_at IS NULL OR scheduled_at <= ?)
		ORDER BY scheduled_at ASC LIMIT 2000`, status, now)
	return entities, err
}

func (r *ActiveJobRepository) Save(e *ActiveJobEntity) error {
	query := `INSERT INTO fizz_active_job (id, tenant_id, service_name, job_type, mutex_key, status, scheduled_at, version)
		VALUES (:id, :tenant_id, :service_name, :job_type, :mutex_key, :status, :scheduled_at, :version)
		ON DUPLICATE KEY UPDATE
			status = VALUES(status),
			scheduled_at = VALUES(scheduled_at),
			version = version + 1`
	_, err := r.db.NamedExec(query, e)
	return err
}

func (r *ActiveJobRepository) SaveTx(tx *sqlx.Tx, e *ActiveJobEntity) error {
	query := `INSERT INTO fizz_active_job (id, tenant_id, service_name, job_type, mutex_key, status, scheduled_at, version)
		VALUES (:id, :tenant_id, :service_name, :job_type, :mutex_key, :status, :scheduled_at, :version)
		ON DUPLICATE KEY UPDATE
			status = VALUES(status),
			scheduled_at = VALUES(scheduled_at),
			version = version + 1`
	_, err := tx.NamedExec(query, e)
	return err
}

func (r *ActiveJobRepository) DeleteByID(id string) error {
	_, err := r.db.Exec("DELETE FROM fizz_active_job WHERE id = ?", id)
	return err
}

func (r *ActiveJobRepository) DeleteByIDTx(tx *sqlx.Tx, id string) error {
	_, err := tx.Exec("DELETE FROM fizz_active_job WHERE id = ?", id)
	return err
}

type JobNotificationRepository struct {
	db *sqlx.DB
}

func NewJobNotificationRepository(db *sqlx.DB) *JobNotificationRepository {
	return &JobNotificationRepository{db: db}
}

func (r *JobNotificationRepository) FindByAvailableAtBefore(now time.Time, limit int) ([]JobNotificationEntity, error) {
	var entities []JobNotificationEntity
	err := r.db.Select(&entities,
		"SELECT * FROM fizz_job_notification WHERE available_at <= ? ORDER BY available_at LIMIT ?",
		now, limit)
	return entities, err
}

func (r *JobNotificationRepository) Save(e *JobNotificationEntity) error {
	query := `INSERT INTO fizz_job_notification
		(id, job_id, service_name, status, attempts, available_at, last_message, version, created_at, updated_at)
		VALUES (:id, :job_id, :service_name, :status, :attempts, :available_at, :last_message, :version, :created_at, :updated_at)
		ON DUPLICATE KEY UPDATE
			status = VALUES(status),
			attempts = VALUES(attempts),
			available_at = VALUES(available_at),
			last_message = VALUES(last_message),
			version = version + 1,
			updated_at = VALUES(updated_at)`
	_, err := r.db.NamedExec(query, e)
	return err
}

func (r *JobNotificationRepository) Delete(e *JobNotificationEntity) error {
	_, err := r.db.Exec("DELETE FROM fizz_job_notification WHERE id = ?", e.ID)
	return err
}
