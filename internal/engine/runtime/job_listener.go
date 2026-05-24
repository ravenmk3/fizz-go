package runtime

import "fizz/internal/domain"

type JobListener interface {
	OnStatusChanged(job *domain.JobEntity, newStatus domain.JobStatus)
	OnProgressChanged(job *domain.JobEntity, terminal, total int)
}

type noopJobListener struct{}

func (n noopJobListener) OnStatusChanged(job *domain.JobEntity, newStatus domain.JobStatus) {}
func (n noopJobListener) OnProgressChanged(job *domain.JobEntity, terminal, total int)       {}

var NoopJobListener JobListener = noopJobListener{}
