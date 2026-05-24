package runtime

import (
	"context"
	log "github.com/sirupsen/logrus"
	"time"

	"fizz/internal/common"
	"fizz/internal/domain"
	"fizz/internal/engine/discovery"
	"fizz/internal/engine/invoker"
	"fizz/internal/engine/lock"
	"fizz/internal/engine/store"
)

const allocateBatchSize = 1000

type wakeupSignal struct{}
type coordCancelJobReq struct {
	jobID  string
	result chan error
}

type Coordinator struct {
	eventLoop        *common.EventLoop
	jobStore         *store.JobStore
	schedulerLock    *lock.SchedulerLock
	taskInvoker      *invoker.TaskInvoker
	jobTypeStore     *store.JobTypeStore
	healthIndicator  discovery.ServiceHealthIndicator
	notificationRepo *domain.JobNotificationRepository
	notificationInvoker *invoker.NotificationInvoker

	workers  map[string]*Worker
	notifier *Notifier
}

func NewCoordinator(jobStore *store.JobStore,
	schedulerLock *lock.SchedulerLock,
	taskInvoker *invoker.TaskInvoker,
	jobTypeStore *store.JobTypeStore,
	healthIndicator discovery.ServiceHealthIndicator,
	notificationRepo *domain.JobNotificationRepository,
	notificationInvoker *invoker.NotificationInvoker) *Coordinator {
	c := &Coordinator{
		jobStore:            jobStore,
		schedulerLock:       schedulerLock,
		taskInvoker:         taskInvoker,
		jobTypeStore:        jobTypeStore,
		healthIndicator:     healthIndicator,
		notificationRepo:    notificationRepo,
		notificationInvoker: notificationInvoker,
		workers:             make(map[string]*Worker),
	}
	c.eventLoop = common.NewEventLoop("Coordinator", 5000, c.dispatch)
	return c
}

func (c *Coordinator) Start() {
	c.eventLoop.Start()
}

func (c *Coordinator) Shutdown() <-chan struct{} {
	return c.eventLoop.Shutdown()
}

func (c *Coordinator) Wake() {
	c.eventLoop.Enqueue(wakeupSignal{})
}

func (c *Coordinator) Cancel(jobID string) chan error {
	ch := make(chan error, 1)
	c.eventLoop.Enqueue(coordCancelJobReq{jobID: jobID, result: ch})
	return ch
}

func (c *Coordinator) dispatch(event interface{}) {
	switch e := event.(type) {
	case wakeupSignal:
		c.schedule()
	case common.Idle:
		c.schedule()
	case common.Started:
		c.onStarted()
	case common.PreShutdown:
		c.onPreShutdown()
	case common.Terminated:
		c.onTerminated()
	case coordCancelJobReq:
		c.onCancelJob(e)
	default:
		log.WithField("event", e).Warn("Coordinator unhandled event")
	}
}

func (c *Coordinator) onStarted() {
	c.schedulerLock.Init()
}

func (c *Coordinator) onPreShutdown() {
	c.shutdownWorkers()
	c.shutdownNotifier()
}

func (c *Coordinator) onTerminated() {
	c.schedulerLock.Release()
}

func (c *Coordinator) schedule() {
	pr := c.schedulerLock.Pulse()
	switch pr {
	case lock.PulseAcquired:
		c.startNotifier()
		recovered := c.jobStore.RecoverActiveJobs(context.Background())
		for i := range recovered {
			c.notifyJob(&recovered[i])
		}
	case lock.PulseLost:
		c.shutdownWorkers()
		c.shutdownNotifier()
		return
	case lock.PulseFailed:
		return
	}

	jobs := c.jobStore.AllocatePendingJobs(context.Background(), time.Now(), allocateBatchSize)
	if len(jobs) == 0 {
		return
	}

	for i := range jobs {
		job := &jobs[i]
		workerName := makeWorkerName(job.TenantID, job.JobType)

		worker, exists := c.workers[workerName]
		if !exists {
			jobType := c.jobTypeStore.Get(context.Background(), job.JobType)
			if jobType == nil {
			log.WithFields(log.Fields{"jobType": job.JobType, "jobId": job.ID}).Warn("JobType not found, skip job")
				continue
			}
		log.WithField("name", workerName).Info("Create worker")
			worker = NewWorker(workerName, c.jobStore, c.taskInvoker,
				jobType, c.healthIndicator)
			worker.SetListener(c.newWorkerListener())
			worker.Start()
			c.workers[workerName] = worker
		}
		worker.Assign(job)
	}

	log.WithFields(log.Fields{"jobs": len(jobs), "workers": len(c.workers)}).Info("Scheduled jobs across workers")
}

func (c *Coordinator) shutdownWorkers() {
	for name, worker := range c.workers {
		<-worker.Shutdown()
		delete(c.workers, name)
	}
}

func (c *Coordinator) startNotifier() {
	if c.notifier == nil {
		c.notifier = NewNotifier(c.notificationRepo, c.jobStore,
			c.jobTypeStore, c.notificationInvoker, c.healthIndicator)
		c.notifier.Start()
	log.Info("Notifier started")
	}
}

func (c *Coordinator) shutdownNotifier() {
	if c.notifier != nil {
		<-c.notifier.Shutdown()
		c.notifier = nil
	log.Info("Notifier shutdown")
	}
}

func (c *Coordinator) newWorkerListener() JobListener {
	return &coordJobListener{coordinator: c}
}

type coordJobListener struct {
	coordinator *Coordinator
}

func (l *coordJobListener) OnStatusChanged(job *domain.JobEntity, newStatus domain.JobStatus) {
	l.coordinator.notifyJob(job)
}

func (l *coordJobListener) OnProgressChanged(job *domain.JobEntity, terminal, total int) {
	l.coordinator.notifyJob(job)
}

func (c *Coordinator) notifyJob(job *domain.JobEntity) {
	jobType := c.jobTypeStore.Get(context.Background(), job.JobType)
	if jobType == nil || jobType.NotifyPath == nil {
		return
	}

	now := time.Now()
	record := &domain.JobNotificationEntity{
		ID:          common.Uuid7Hex(),
		JobID:       job.ID,
		ServiceName: jobType.ServiceName,
		Status:      string(domain.NotificationStatusPending),
		AvailableAt: now,
	}
	if err := c.notificationRepo.Save(record); err != nil {
		log.WithFields(log.Fields{"jobId": job.ID, "error": err}).Error("Failed to save notification")
		return
	}

	if c.notifier != nil {
		c.notifier.Wake()
	}
}

func (c *Coordinator) onCancelJob(req coordCancelJobReq) {
	active := c.jobStore.FindActiveJob(req.jobID)
	if active == nil {
		log.WithField("jobId", req.jobID).Warn("Cancel failed: job not found in active jobs")
		req.result <- nil
		return
	}

	workerName := makeWorkerName(active.TenantID, active.JobType)
	worker, ok := c.workers[workerName]
	if !ok {
		log.WithField("worker", workerName).Warn("Cancel failed: no worker found")
		req.result <- nil
		return
	}

	log.WithFields(log.Fields{"jobId": req.jobID, "worker": workerName}).Info("Cancel job routed to worker")
	resultChan := worker.Cancel(active)
	go func() {
		err := <-resultChan
		req.result <- err
	}()
}

func makeWorkerName(tenantID, jobType string) string {
	return tenantID + "-" + jobType
}
