package model

import (
	"time"

	"fizz/internal/domain"
)

type TaskResult struct {
	Status     domain.TaskResultStatus `json:"status"`
	Message    *string                 `json:"message,omitempty"`
	RetryAfter *time.Time              `json:"retryAfter,omitempty"`
}

func TaskResultSucceeded() TaskResult {
	return TaskResult{Status: domain.TaskResultStatusSucceeded}
}

func TaskResultFailed(message string) TaskResult {
	return TaskResult{Status: domain.TaskResultStatusFailed, Message: &message}
}

func TaskResultInProgress(retryAfter time.Time) TaskResult {
	return TaskResult{Status: domain.TaskResultStatusInProgress, RetryAfter: &retryAfter}
}
