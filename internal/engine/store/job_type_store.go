package store

import (
	"context"
	"database/sql"
	log "github.com/sirupsen/logrus"
	"sync"
	"time"

	"fizz/internal/domain"
)

type JobTypeStore struct {
	repo  *domain.JobTypeRepository
	mu    sync.RWMutex
	cache map[string]cachedJobType
}

type cachedJobType struct {
	entity     *domain.JobTypeEntity
	expireTime time.Time
}

func NewJobTypeStore(repo *domain.JobTypeRepository) *JobTypeStore {
	return &JobTypeStore{
		repo:  repo,
		cache: make(map[string]cachedJobType),
	}
}

func (s *JobTypeStore) Get(ctx context.Context, jobType string) *domain.JobTypeEntity {
	s.mu.RLock()
	cached, ok := s.cache[jobType]
	s.mu.RUnlock()

	if ok && time.Now().Before(cached.expireTime) {
		return cached.entity
	}

	entity, err := s.repo.FindByJobType(jobType)
	if err != nil {
		if err != sql.ErrNoRows {
			log.WithFields(log.Fields{"jobType": jobType, "error": err}).Error("Failed to load job type")
		}
		return nil
	}

	s.mu.Lock()
	s.cache[jobType] = cachedJobType{
		entity:     entity,
		expireTime: time.Now().Add(1 * time.Minute),
	}
	s.mu.Unlock()

	return entity
}
