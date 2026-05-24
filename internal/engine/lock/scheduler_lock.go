package lock

import (
	"database/sql"
	log "github.com/sirupsen/logrus"
	"time"

	"fizz/internal/common"
	"fizz/internal/domain"
)

type PulseResult int

const (
	PulseAcquired PulseResult = iota
	PulseRenewed
	PulseLost
	PulseFailed
)

const lockExpiry = 60 * time.Second

type SchedulerLock struct {
	repo     *domain.SchedulerLockRepository
	acquired bool
}

func NewSchedulerLock(repo *domain.SchedulerLockRepository) *SchedulerLock {
	return &SchedulerLock{repo: repo}
}

func (l *SchedulerLock) Init() {
	ok := l.acquireInternal()
	if ok {
		log.WithField("instance", common.InstanceID()).Info("Coordinator lock initialized and acquired")
	}
}

func (l *SchedulerLock) Pulse() PulseResult {
	if l.acquired {
		renewed := l.renewInternal()
		if renewed {
			return PulseRenewed
		}
		l.acquired = false
		log.Error("Coordinator lock renew failed, lock lost")
		return PulseLost
	}
	ok := l.acquireInternal()
	if ok {
		l.acquired = true
		log.WithField("instance", common.InstanceID()).Info("Coordinator lock acquired")
		return PulseAcquired
	}
	return PulseFailed
}

func (l *SchedulerLock) Release() {
	if err := l.repo.ReleaseLock(common.InstanceID()); err != nil {
		log.WithField("error", err).Error("Coordinator lock release failed")
	} else {
		l.acquired = false
		log.WithField("instance", common.InstanceID()).Info("Coordinator lock released")
	}
}

func (l *SchedulerLock) acquireInternal() bool {
	lock, err := l.repo.FindByID(1)
	now := time.Now()

	if err != nil {
		if err == sql.ErrNoRows {
			e := &domain.SchedulerLockEntity{
				ID:          1,
				InstanceID:  common.InstanceID(),
				AcquiredAt:  now,
				HeartbeatAt: now,
			}
			if err := l.repo.Save(e); err != nil {
			log.WithField("error", err).Error("Failed to create lock row")
				return false
			}
			return true
		}
		log.WithField("error", err).Error("Failed to query lock")
		return false
	}

	if lock.InstanceID == common.InstanceID() {
		return true
	}

	expiry := lock.HeartbeatAt.Add(lockExpiry)
	if now.After(expiry) {
		lock.InstanceID = common.InstanceID()
		lock.AcquiredAt = now
		lock.HeartbeatAt = now
		if err := l.repo.Save(lock); err != nil {
			log.WithField("error", err).Error("Failed to steal lock")
			return false
		}
		return true
	}

	return false
}

func (l *SchedulerLock) renewInternal() bool {
	rows, err := l.repo.RenewHeartbeat(common.InstanceID(), time.Now())
	if err != nil {
		log.WithField("error", err).Error("Failed to renew heartbeat")
		return false
	}
	return rows > 0
}
