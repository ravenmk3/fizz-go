package domain

import "time"

type SchedulerLockEntity struct {
	ID          int       `db:"id"`
	InstanceID  string    `db:"instance_id"`
	AcquiredAt  time.Time `db:"acquired_at"`
	HeartbeatAt time.Time `db:"heartbeat_at"`
}

type ServiceEntity struct {
	ID          string    `db:"id"`
	ServiceName string    `db:"service_name"`
	Version     int       `db:"version"`
	CreatedAt   time.Time `db:"created_at"`
	UpdatedAt   time.Time `db:"updated_at"`
}

type ServiceInstanceEntity struct {
	ID          string    `db:"id"`
	ServiceName string    `db:"service_name"`
	Scheme      string    `db:"scheme"`
	Host        string    `db:"host"`
	Port        int       `db:"port"`
	Version     int       `db:"version"`
	CreatedAt   time.Time `db:"created_at"`
	UpdatedAt   time.Time `db:"updated_at"`
}

type JobTypeEntity struct {
	ID               string           `db:"id"`
	JobType          string           `db:"job_type"`
	ServiceName      string           `db:"service_name"`
	TaskPath         string           `db:"task_path"`
	NotifyPath       *string          `db:"notify_path"`
	HTTPMethod       string           `db:"http_method"`
	TimeoutMs        int              `db:"timeout_ms"`
	BackoffStrategy  BackoffStrategy  `db:"backoff_strategy"`
	BackoffInitialMs int              `db:"backoff_initial_ms"`
	BackoffMaxMs     int              `db:"backoff_max_ms"`
	JobConcurrency   int              `db:"job_concurrency"`
	TaskConcurrency  int              `db:"task_concurrency"`
	Version          int              `db:"version"`
	CreatedAt        time.Time        `db:"created_at"`
	UpdatedAt        time.Time        `db:"updated_at"`
}

type JobEntity struct {
	ID              string    `db:"id"`
	TenantID        string    `db:"tenant_id"`
	ServiceName     string    `db:"service_name"`
	JobType         string    `db:"job_type"`
	MutexKey        *string   `db:"mutex_key"`
	BizKey          *string   `db:"biz_key"`
	TaskConcurrency int       `db:"task_concurrency"`
	MaxAttempts     int       `db:"max_attempts"`
	Status          JobStatus `db:"status"`
	ScheduledAt     *time.Time `db:"scheduled_at"`
	TotalCount      int       `db:"total_count"`
	SucceededCount  int       `db:"succeeded_count"`
	FailedCount     int       `db:"failed_count"`
	CancelledCount  int       `db:"cancelled_count"`
	InstanceID      *string   `db:"instance_id"`
	Version         int       `db:"version"`
	CreatedAt       time.Time `db:"created_at"`
	UpdatedAt       time.Time `db:"updated_at"`
}

type ActiveJobEntity struct {
	ID          string     `db:"id"`
	TenantID    string     `db:"tenant_id"`
	ServiceName string     `db:"service_name"`
	JobType     string     `db:"job_type"`
	MutexKey    *string    `db:"mutex_key"`
	Status      JobStatus  `db:"status"`
	ScheduledAt *time.Time `db:"scheduled_at"`
	Version     int        `db:"version"`
}

type TaskEntity struct {
	ID          string           `db:"id"`
	JobID       string           `db:"job_id"`
	Status      TaskStatus       `db:"status"`
	Attempts    int              `db:"attempts"`
	AvailableAt time.Time        `db:"available_at"`
	LastResult  *TaskResultStatus `db:"last_result"`
	LastMessage *string           `db:"last_message"`
	InstanceID  *string           `db:"instance_id"`
	Params      string           `db:"params"`
	Version     int              `db:"version"`
	CreatedAt   time.Time        `db:"created_at"`
	UpdatedAt   time.Time        `db:"updated_at"`
}

type JobNotificationEntity struct {
	ID          string    `db:"id"`
	JobID       string    `db:"job_id"`
	ServiceName string    `db:"service_name"`
	Status      string    `db:"status"`
	Attempts    int       `db:"attempts"`
	AvailableAt time.Time `db:"available_at"`
	LastMessage *string   `db:"last_message"`
	Version     int       `db:"version"`
	CreatedAt   time.Time `db:"created_at"`
	UpdatedAt   time.Time `db:"updated_at"`
}
