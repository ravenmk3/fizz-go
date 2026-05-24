package runtime

import (
	"context"
	log "github.com/sirupsen/logrus"
	"time"

	"fizz/internal/common"
	"fizz/internal/domain"
	"fizz/internal/engine/discovery"
	"fizz/internal/engine/invoker"
	"fizz/internal/engine/model"
	"fizz/internal/engine/store"
)

const (
	notifyBatchSize   = 100
	notifyTimeoutMs   = 30000
)

type wakeup struct{}

type Notifier struct {
	eventLoop       *common.EventLoop
	notificationRepo *domain.JobNotificationRepository
	jobStore         *store.JobStore
	jobTypeRegistry  *store.JobTypeStore
	invoker          *invoker.NotificationInvoker
	healthIndicator  discovery.ServiceHealthIndicator
}

func NewNotifier(notificationRepo *domain.JobNotificationRepository,
	jobStore *store.JobStore,
	jobTypeRegistry *store.JobTypeStore,
	invoker *invoker.NotificationInvoker,
	healthIndicator discovery.ServiceHealthIndicator) *Notifier {
	n := &Notifier{
		notificationRepo: notificationRepo,
		jobStore:         jobStore,
		jobTypeRegistry:  jobTypeRegistry,
		invoker:          invoker,
		healthIndicator:  healthIndicator,
	}
	n.eventLoop = common.NewEventLoop("Notifier", 10000, n.dispatch)
	return n
}

func (n *Notifier) Start() {
	n.eventLoop.Start()
}

func (n *Notifier) Shutdown() <-chan struct{} {
	return n.eventLoop.Shutdown()
}

func (n *Notifier) Wake() {
	n.eventLoop.Enqueue(wakeup{})
}

func (n *Notifier) dispatch(event interface{}) {
	switch event.(type) {
	case common.Idle:
		n.processBatch()
	case wakeup:
		n.processBatch()
	case common.Started, common.PreShutdown, common.Terminated:
	default:
		log.WithField("event", event).Warn("Notifier unhandled event")
	}
}

func (n *Notifier) processBatch() {
	for {
		records, err := n.notificationRepo.FindByAvailableAtBefore(time.Now(), notifyBatchSize)
		if err != nil {
			log.WithField("error", err).Error("Notifier failed to load notifications")
			break
		}
		if len(records) == 0 {
			break
		}

		for i := range records {
			record := &records[i]

			if !n.healthIndicator.IsAvailable(record.ServiceName) {
				record.AvailableAt = time.Now().Add(5 * time.Minute)
				n.notificationRepo.Save(record)
				continue
			}

			n.processRecord(record)
		}
	}
}

func (n *Notifier) processRecord(record *domain.JobNotificationEntity) {
	job := n.jobStore.FindJob(context.Background(), record.JobID)
	if job == nil {
		log.WithField("jobId", record.JobID).Warn("Notification: job not found, delete record")
		n.notificationRepo.Delete(record)
		return
	}

	jobType := n.jobTypeRegistry.Get(context.Background(), job.JobType)
	if jobType == nil || jobType.NotifyPath == nil {
	log.WithField("jobType", job.JobType).Warn("Notification: job type not found or no notifyPath, delete record")
		n.notificationRepo.Delete(record)
		return
	}

	body := model.NotificationBody{
		JobID:          job.ID,
		Status:         string(job.Status),
		SucceededCount: job.SucceededCount,
		FailedCount:    job.FailedCount,
		CancelledCount: job.CancelledCount,
		TotalCount:     job.TotalCount,
	}
	if job.BizKey != nil {
		body.BizKey = *job.BizKey
	}

	err := n.invoker.Notify(record.ServiceName, *jobType.NotifyPath, body, notifyTimeoutMs)
	if err != nil {
		msg := err.Error()
		record.LastMessage = truncateStr(msg)
		record.Attempts++
		record.AvailableAt = time.Now().Add(1 * time.Minute)
		n.notificationRepo.Save(record)
		log.WithFields(log.Fields{"jobId": record.JobID, "error": err}).Warn("Notification failed")
	} else {
		n.notificationRepo.Delete(record)
		log.WithField("jobId", record.JobID).Debug("Notification sent")
	}
}

func truncateStr(msg string) *string {
	if msg == "" {
		return nil
	}
	if len(msg) > 512 {
		truncated := msg[:512]
		return &truncated
	}
	return &msg
}
