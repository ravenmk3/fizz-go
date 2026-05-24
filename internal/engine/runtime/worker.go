package runtime

import (
	"context"
	log "github.com/sirupsen/logrus"
	"sort"
	"sync"
	"time"

	"fizz/internal/common"
	"fizz/internal/domain"
	"fizz/internal/engine/discovery"
	"fizz/internal/engine/invoker"
	"fizz/internal/engine/model"
	"fizz/internal/engine/store"
)

type tryDispatch struct{}
type jobAssigned struct{ job *domain.JobEntity }
type cancelJobReq struct {
	active *domain.ActiveJobEntity
	result chan error
}
type taskCompleted struct {
	taskID   string
	jobID    string
	result   model.TaskResult
	err      error
}

type Worker struct {
	name            string
	eventLoop       *common.EventLoop
	jobStore        *store.JobStore
	taskInvoker     *invoker.TaskInvoker
	jobType         *domain.JobTypeEntity
	serviceName     string
	healthIndicator discovery.ServiceHealthIndicator
	listener        JobListener
	shuttingDown    bool

	mu               sync.Mutex
	assignedJobs     map[string]*jobContext
	runningJobs      map[string]*jobContext
	runningMutexKeys map[string]string
}

type jobContext struct {
	job         *domain.JobEntity
	tasks       map[string]*domain.TaskEntity
	futures     map[string]chan model.TaskResult
	active      bool
	tasksLoaded bool
}

func NewWorker(name string, jobStore *store.JobStore, taskInvoker *invoker.TaskInvoker,
	jobType *domain.JobTypeEntity, healthIndicator discovery.ServiceHealthIndicator) *Worker {
	w := &Worker{
		name:             name,
		jobStore:         jobStore,
		taskInvoker:      taskInvoker,
		jobType:          jobType,
		serviceName:      jobType.ServiceName,
		healthIndicator:  healthIndicator,
		listener:         NoopJobListener,
		assignedJobs:     make(map[string]*jobContext),
		runningJobs:      make(map[string]*jobContext),
		runningMutexKeys: make(map[string]string),
	}
	w.eventLoop = common.NewEventLoop("Worker-"+name, 10000, w.dispatch)
	return w
}

func (w *Worker) Start() {
	w.eventLoop.Start()
}

func (w *Worker) Shutdown() <-chan struct{} {
	return w.eventLoop.Shutdown()
}

func (w *Worker) Assign(job *domain.JobEntity) {
	w.eventLoop.Enqueue(jobAssigned{job: job})
}

func (w *Worker) Cancel(active *domain.ActiveJobEntity) chan error {
	ch := make(chan error, 1)
	w.eventLoop.Enqueue(cancelJobReq{active: active, result: ch})
	return ch
}

func (w *Worker) SetListener(listener JobListener) {
	w.listener = listener
}

func (w *Worker) dispatch(event interface{}) {
	switch e := event.(type) {
	case common.Idle:
		w.tryDispatch()
	case common.Started:
		w.onStarted()
	case common.PreShutdown:
		w.onPreShutdown()
	case common.Terminated:
		w.onTerminated()
	case tryDispatch:
		w.tryDispatch()
	case jobAssigned:
		w.onJobAssigned(e)
	case cancelJobReq:
		w.onCancelJob(e)
	case taskCompleted:
		w.onTaskCompleted(e)
	default:
		log.WithFields(log.Fields{"name": w.name, "event": e}).Warn("Worker unhandled event")
	}
}

func (w *Worker) onStarted() {
	log.WithFields(log.Fields{
		"name":            w.name,
		"jobType":         w.jobType.JobType,
		"serviceName":     w.serviceName,
		"jobConcurrency":  w.jobType.JobConcurrency,
	}).Info("Worker started")
	w.tryDispatch()
}

func (w *Worker) onPreShutdown() {
	w.shuttingDown = true
	w.mu.Lock()
	defer w.mu.Unlock()

	totalFutures := 0
	for _, ctx := range w.runningJobs {
		totalFutures += len(ctx.futures)
		ctx.futures = make(map[string]chan model.TaskResult)
	}
	if totalFutures > 0 {
		log.WithFields(log.Fields{"name": w.name, "count": totalFutures}).Warn("Worker shutting down, cancelled in-flight tasks")
	}
}

func (w *Worker) onTerminated() {
	log.WithField("name", w.name).Info("Worker terminated")
}

func (w *Worker) onJobAssigned(e jobAssigned) {
	job := e.job
	log.WithFields(log.Fields{"name": w.name, "jobId": job.ID,
		"jobType": job.JobType, "tasks": job.TotalCount}).Info("Worker assigned job")

	w.mu.Lock()
	defer w.mu.Unlock()

	ctx := &jobContext{
		job:         job,
		tasks:       make(map[string]*domain.TaskEntity),
		futures:     make(map[string]chan model.TaskResult),
		tasksLoaded: false,
	}
	w.assignedJobs[job.ID] = ctx
	w.enqueueTryDispatch()
}

func (w *Worker) onCancelJob(e cancelJobReq) {
	active := e.active
	jobID := active.ID
	log.WithFields(log.Fields{"name": w.name, "jobId": jobID}).Info("Worker cancel job")

	w.mu.Lock()
	ctx, ok := w.assignedJobs[jobID]
	if !ok {
		w.mu.Unlock()
		log.WithFields(log.Fields{"name": w.name, "jobId": jobID}).Warn("Cancel failed: job not found")
		e.result <- nil
		return
	}

	ctx.futures = make(map[string]chan model.TaskResult)

	if ctx.active {
		delete(w.runningJobs, jobID)
		if ctx.job.MutexKey != nil {
			delete(w.runningMutexKeys, *ctx.job.MutexKey)
		}
	}
	delete(w.assignedJobs, jobID)
	w.mu.Unlock()

	w.jobStore.CancelJob(context.Background(), jobID)
	w.listener.OnStatusChanged(ctx.job, domain.JobStatusCancelled)
	e.result <- nil
	w.enqueueTryDispatch()
}

func (w *Worker) tryDispatch() {
	if w.shuttingDown {
		return
	}
	w.promoteJobs()
	w.dispatchTasks()

	w.mu.Lock()
	defer w.mu.Unlock()

	futures := 0
	pendingInMemory := 0
	for _, ctx := range w.runningJobs {
		futures += len(ctx.futures)
		for _, t := range ctx.tasks {
			if t.Status == domain.TaskStatusPending {
				pendingInMemory++
			}
		}
	}
	log.WithFields(log.Fields{
		"name":             w.name,
		"runningJobs":      len(w.runningJobs),
		"assignedJobs":     len(w.assignedJobs),
		"futures":          futures,
		"pendingInMemory":  pendingInMemory,
	}).Debug("Worker dispatch")
}

func (w *Worker) promoteJobs() {
	now := time.Now()

	w.mu.Lock()
	defer w.mu.Unlock()

	type entry struct {
		jobID string
		ctx   *jobContext
	}
	var assignedList []entry
	for id, ctx := range w.assignedJobs {
		assignedList = append(assignedList, entry{id, ctx})
	}
	sort.Slice(assignedList, func(i, j int) bool {
		return assignedList[i].jobID < assignedList[j].jobID
	})

	for _, e := range assignedList {
		ctx := e.ctx
		if ctx.active {
			continue
		}

		job := ctx.job

		if len(w.runningJobs) >= w.jobType.JobConcurrency {
			break
		}

		if job.ScheduledAt != nil && job.ScheduledAt.After(now) {
			continue
		}

		if job.MutexKey != nil {
			if _, ok := w.runningMutexKeys[*job.MutexKey]; ok {
				holderID := w.runningMutexKeys[*job.MutexKey]
			log.WithFields(log.Fields{"name": w.name, "jobId": job.ID,
					"mutexKey": *job.MutexKey, "holder": holderID}).Info("Worker job blocked by mutexKey")
				continue
			}
		}

		if !w.healthIndicator.IsAvailable(w.serviceName) {
		log.WithField("name", w.name).Warn("Worker service unavailable, skip dispatch")
			break
		}

		if !ctx.tasksLoaded {
			w.loadTasksLocked(ctx)
		}

		if !w.hasReadyTaskLocked(ctx) {
			continue
		}

		if ctx.job.Status == domain.JobStatusAllocated {
			w.jobStore.TransitionJobToRunning(context.Background(), ctx.job)
		}

		ctx.active = true
		w.runningJobs[job.ID] = ctx
		if job.MutexKey != nil {
			w.runningMutexKeys[*job.MutexKey] = job.ID
		}
	log.WithFields(log.Fields{"name": w.name, "jobId": job.ID,
			"active": len(w.runningJobs), "concurrency": w.jobType.JobConcurrency}).Info("Worker job promoted to running")
		w.listener.OnStatusChanged(job, domain.JobStatusRunning)
	}
}

func (w *Worker) loadTasksLocked(ctx *jobContext) {
	tasks := w.jobStore.LoadNonTerminalTasks(context.Background(), ctx.job.ID)
	for i := range tasks {
		ctx.tasks[tasks[i].ID] = &tasks[i]
	}
	ctx.tasksLoaded = true

	pending := 0
	waiting := 0
	running := 0
	for _, t := range ctx.tasks {
		switch t.Status {
		case domain.TaskStatusPending:
			pending++
		case domain.TaskStatusWaiting:
			waiting++
		case domain.TaskStatusRunning:
			running++
		}
	}
	log.WithFields(log.Fields{"name": w.name, "jobId": ctx.job.ID,
		"total": len(tasks), "pending": pending, "waiting": waiting, "running": running}).Info("Worker job loaded tasks")
}

func (w *Worker) hasReadyTaskLocked(ctx *jobContext) bool {
	now := time.Now()
	for _, t := range ctx.tasks {
		if !t.AvailableAt.After(now) &&
			(t.Status == domain.TaskStatusPending || t.Status == domain.TaskStatusWaiting) {
			return true
		}
	}
	return false
}

func (w *Worker) dispatchTasks() {
	now := time.Now()

	w.mu.Lock()
	defer w.mu.Unlock()

	for _, ctx := range w.runningJobs {
		taskConcurrency := ctx.job.TaskConcurrency
		if taskConcurrency <= 0 {
			taskConcurrency = w.jobType.TaskConcurrency
		}

		running := len(ctx.futures)
		available := taskConcurrency - running
		if available <= 0 {
			continue
		}

		var ready []*domain.TaskEntity
		for _, t := range ctx.tasks {
			if len(ready) >= available {
				break
			}
			if !t.AvailableAt.After(now) &&
				(t.Status == domain.TaskStatusPending || t.Status == domain.TaskStatusWaiting) {
				ready = append(ready, t)
			}
		}

		sort.Slice(ready, func(i, j int) bool {
			return ready[i].AvailableAt.Before(ready[j].AvailableAt)
		})

		if len(ready) > available {
			ready = ready[:available]
		}

		for _, task := range ready {
			w.dispatchTaskLocked(ctx, task)
		}
	}
}

func (w *Worker) dispatchTaskLocked(ctx *jobContext, task *domain.TaskEntity) {
	if !w.healthIndicator.IsAvailable(w.serviceName) {
		return
	}

	w.jobStore.AllocateTask(context.Background(), task.ID)
	task.Status = domain.TaskStatusRunning

	resultChan := make(chan model.TaskResult, 1)

	go func() {
		result := w.taskInvoker.Invoke(
			w.serviceName,
			w.jobType.HTTPMethod,
			w.jobType.TaskPath,
			task.Params,
			w.jobType.TimeoutMs)
		resultChan <- result
	}()

	ctx.futures[task.ID] = resultChan

	go func() {
		result := <-resultChan
		close(resultChan)
		w.eventLoop.Enqueue(taskCompleted{
			taskID: task.ID,
			jobID:  ctx.job.ID,
			result: result,
		})
	}()

	log.WithFields(log.Fields{"name": w.name, "taskId": task.ID, "jobId": ctx.job.ID, "attempts": task.Attempts}).Debug("Worker task dispatched")
}

func (w *Worker) onTaskCompleted(e taskCompleted) {
	w.mu.Lock()
	ctx, ok := w.assignedJobs[e.jobID]
	if !ok {
		w.mu.Unlock()
		log.WithFields(log.Fields{"name": w.name, "taskId": e.taskID, "jobId": e.jobID}).Warn("Orphan task completed: job not found")
		return
	}
	task, ok := ctx.tasks[e.taskID]
	if !ok {
		w.mu.Unlock()
		log.WithFields(log.Fields{"name": w.name, "taskId": e.taskID, "jobId": e.jobID}).Warn("Orphan task completed: task not found")
		return
	}

	delete(ctx.futures, e.taskID)
	w.mu.Unlock()

	if e.err != nil {
		w.handleTaskFailure(ctx, task, e.err.Error())
	} else {
		switch e.result.Status {
		case domain.TaskResultStatusSucceeded:
			w.handleTaskSuccess(ctx, task)
		case domain.TaskResultStatusFailed:
			w.handleTaskFailure(ctx, task, getMessage(e.result.Message))
		case domain.TaskResultStatusInProgress:
			w.handleTaskInProgress(ctx, task, e.result)
		}
	}

	w.logJobProgress(ctx)

	completed := w.checkJobCompletion(ctx)
	if !completed {
		w.maybeDeactivateJob(ctx)
	}
	w.enqueueTryDispatch()
}

func (w *Worker) handleTaskSuccess(ctx *jobContext, task *domain.TaskEntity) {
	w.jobStore.MarkTaskSucceeded(context.Background(), task.ID, ctx.job.ID)
	w.mu.Lock()
	ctx.job.SucceededCount++
	delete(ctx.tasks, task.ID)
	w.mu.Unlock()
	log.WithFields(log.Fields{"name": w.name, "taskId": task.ID, "jobId": ctx.job.ID}).Debug("Worker task succeeded")
}

func (w *Worker) handleTaskFailure(ctx *jobContext, task *domain.TaskEntity, message string) {
	maxAttempts := ctx.job.MaxAttempts
	currentAttempt := task.Attempts

	if maxAttempts == -1 || currentAttempt < maxAttempts {
		nextRetry := w.computeBackoff(currentAttempt)
		w.jobStore.MarkTaskRetry(context.Background(), task.ID, nextRetry,
			domain.TaskResultStatusFailed, message)

		w.mu.Lock()
		task.Status = domain.TaskStatusWaiting
		task.AvailableAt = nextRetry
		w.mu.Unlock()

		maxStr := "∞"
		if maxAttempts != -1 {
			m := maxAttempts
			_ = m
		}
	log.WithFields(log.Fields{"name": w.name, "taskId": task.ID,
			"attempt": currentAttempt, "maxAttempts": maxStr,
			"retryAt": nextRetry, "error": message}).Warn("Worker task failed, will retry")
	} else {
		w.jobStore.MarkTaskFailed(context.Background(), task.ID, ctx.job.ID, message)
		w.mu.Lock()
		ctx.job.FailedCount++
		delete(ctx.tasks, task.ID)
		w.mu.Unlock()
	log.WithFields(log.Fields{"name": w.name, "taskId": task.ID, "attempts": currentAttempt, "error": message}).Warn("Worker task permanently failed")
	}
}

func (w *Worker) handleTaskInProgress(ctx *jobContext, task *domain.TaskEntity, result model.TaskResult) {
	retryAfter := time.Now().Add(60 * time.Second)
	if result.RetryAfter != nil {
		retryAfter = *result.RetryAfter
	}

	msg := ""
	if result.Message != nil {
		msg = *result.Message
	}

	w.jobStore.MarkTaskRetry(context.Background(), task.ID, retryAfter,
		domain.TaskResultStatusInProgress, msg)

	w.mu.Lock()
	task.Status = domain.TaskStatusWaiting
	task.AvailableAt = retryAfter
	w.mu.Unlock()

	log.WithFields(log.Fields{"name": w.name, "taskId": task.ID,
		"attempts": task.Attempts, "retryAfter": retryAfter, "message": msg}).Info("Worker task IN_PROGRESS")
}

func (w *Worker) computeBackoff(attempts int) time.Time {
	initial := w.jobType.BackoffInitialMs
	max := w.jobType.BackoffMaxMs

	var delayMs int64
	if w.jobType.BackoffStrategy == domain.BackoffExponential {
		delayMs = int64(initial) * int64(1<<uint(attempts-1))
	} else {
		delayMs = int64(initial)
	}
	if delayMs > int64(max) {
		delayMs = int64(max)
	}
	return time.Now().Add(time.Duration(delayMs) * time.Millisecond)
}

func (w *Worker) checkJobCompletion(ctx *jobContext) bool {
	w.mu.Lock()
	terminal := ctx.job.SucceededCount + ctx.job.FailedCount + ctx.job.CancelledCount
	total := ctx.job.TotalCount
	w.mu.Unlock()

	if terminal < total {
		return false
	}

	var finalStatus domain.JobStatus
	if ctx.job.CancelledCount > 0 {
		finalStatus = domain.JobStatusCancelled
	} else if ctx.job.FailedCount > 0 {
		finalStatus = domain.JobStatusFailed
	} else {
		finalStatus = domain.JobStatusSucceeded
	}

	w.jobStore.CompleteJob(context.Background(), ctx.job.ID, finalStatus)

	w.mu.Lock()
	delete(w.runningJobs, ctx.job.ID)
	if ctx.job.MutexKey != nil {
		delete(w.runningMutexKeys, *ctx.job.MutexKey)
	}
	delete(w.assignedJobs, ctx.job.ID)
	w.mu.Unlock()

	log.WithFields(log.Fields{"name": w.name, "jobId": ctx.job.ID, "status": finalStatus}).Info("Worker job completed")
	w.listener.OnStatusChanged(ctx.job, finalStatus)
	return true
}

func (w *Worker) maybeDeactivateJob(ctx *jobContext) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if !ctx.active || len(ctx.futures) > 0 {
		return
	}

	allWaiting := true
	for _, t := range ctx.tasks {
		if t.Status != domain.TaskStatusWaiting {
			allWaiting = false
			break
		}
	}
	if !allWaiting {
		return
	}

	hasWaitingJob := false
	for _, c := range w.assignedJobs {
		if !c.active {
			hasWaitingJob = true
			break
		}
	}
	if !hasWaitingJob {
		return
	}

	ctx.active = false
	delete(w.runningJobs, ctx.job.ID)
	if ctx.job.MutexKey != nil {
		delete(w.runningMutexKeys, *ctx.job.MutexKey)
	}
	log.WithFields(log.Fields{"name": w.name, "jobId": ctx.job.ID}).Info("Worker job deactivated (all tasks waiting)")
}

func (w *Worker) logJobProgress(ctx *jobContext) {
	w.mu.Lock()
	terminal := ctx.job.SucceededCount + ctx.job.FailedCount + ctx.job.CancelledCount
	total := ctx.job.TotalCount
	w.mu.Unlock()

	if total == 0 {
		return
	}

	pct := terminal * 100 / total
	prevPct := (terminal - 1) * 100 / total
	if pct != prevPct && pct%25 == 0 {
	log.WithFields(log.Fields{"name": w.name, "jobId": ctx.job.ID,
				"terminal": terminal, "total": total, "pct": pct,
				"succeeded": ctx.job.SucceededCount,
				"failed": ctx.job.FailedCount,
				"cancelled": ctx.job.CancelledCount}).Info("Worker job progress")
		w.listener.OnProgressChanged(ctx.job, terminal, total)
	}
}

func (w *Worker) enqueueTryDispatch() {
	w.eventLoop.Enqueue(tryDispatch{})
}

func getMessage(msg *string) string {
	if msg == nil {
		return ""
	}
	return *msg
}
