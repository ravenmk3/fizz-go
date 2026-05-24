package domain

type JobStatus string

const (
	JobStatusPending   JobStatus = "PENDING"
	JobStatusAllocated JobStatus = "ALLOCATED"
	JobStatusRunning   JobStatus = "RUNNING"
	JobStatusSucceeded JobStatus = "SUCCEEDED"
	JobStatusFailed    JobStatus = "FAILED"
	JobStatusCancelled JobStatus = "CANCELLED"
)

func (s JobStatus) IsTerminal() bool {
	return s == JobStatusSucceeded || s == JobStatusFailed || s == JobStatusCancelled
}

type TaskStatus string

const (
	TaskStatusPending   TaskStatus = "PENDING"
	TaskStatusRunning   TaskStatus = "RUNNING"
	TaskStatusWaiting   TaskStatus = "WAITING"
	TaskStatusSucceeded TaskStatus = "SUCCEEDED"
	TaskStatusFailed    TaskStatus = "FAILED"
	TaskStatusCancelled TaskStatus = "CANCELLED"
)

func (s TaskStatus) IsNonTerminal() bool {
	return s == TaskStatusPending || s == TaskStatusRunning || s == TaskStatusWaiting
}

type TaskResultStatus string

const (
	TaskResultStatusSucceeded  TaskResultStatus = "SUCCEEDED"
	TaskResultStatusFailed     TaskResultStatus = "FAILED"
	TaskResultStatusInProgress TaskResultStatus = "IN_PROGRESS"
)

type BackoffStrategy string

const (
	BackoffFixed       BackoffStrategy = "FIXED"
	BackoffExponential BackoffStrategy = "EXPONENTIAL"
)

type NotificationStatus string

const (
	NotificationStatusPending   NotificationStatus = "PENDING"
	NotificationStatusSucceeded NotificationStatus = "SUCCEEDED"
)
