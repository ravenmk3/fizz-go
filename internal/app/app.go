package app

import (
	"context"
	"fmt"
	log "github.com/sirupsen/logrus"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"fizz/internal/config"
	"fizz/internal/domain"
	"fizz/internal/engine/discovery"
	"fizz/internal/engine/invoker"
	"fizz/internal/engine/lock"
	"fizz/internal/engine/runtime"
	"fizz/internal/engine/store"
	"fizz/internal/service"
	"fizz/internal/web"
	"fizz/internal/web/controller"

	_ "github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
)

type App struct {
	config *config.Config
	db     *sqlx.DB
	echo   *echo.Echo

	scheduler *runtime.Coordinator
}

func New(configPath string) (*App, error) {
	cfg, err := config.Load(configPath)
	if err != nil {
		return nil, fmt.Errorf("load config: %w", err)
	}

	db, err := sqlx.Open(cfg.Database.Driver, cfg.Database.DSN)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}

	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(10)
	db.SetConnMaxLifetime(5 * time.Minute)

	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("ping database: %w", err)
	}

	e := echo.New()
	e.HideBanner = true
	e.HidePort = true
	e.Use(middleware.Recover())
	e.Use(middleware.Logger())

	e.HTTPErrorHandler = web.ErrorHandler

	return &App{
		config: cfg,
		db:     db,
		echo:   e,
	}, nil
}

func (a *App) wire() {
	db := a.db

	serviceRepo := domain.NewServiceRepository(db)
	serviceInstanceRepo := domain.NewServiceInstanceRepository(db)
	jobTypeRepo := domain.NewJobTypeRepository(db)
	jobRepo := domain.NewJobRepository(db)
	taskRepo := domain.NewTaskRepository(db)
	activeJobRepo := domain.NewActiveJobRepository(db)
	lockRepo := domain.NewSchedulerLockRepository(db)
	notificationRepo := domain.NewJobNotificationRepository(db)

	schedulerLock := lock.NewSchedulerLock(lockRepo)

	dbServiceDiscovery := discovery.NewDbServiceDiscovery(serviceInstanceRepo)
	loadBalancer := discovery.NewServiceLoadBalancer(dbServiceDiscovery)

	httpClient := &http.Client{
		Timeout: 30 * time.Second,
	}

	serviceClient := invoker.NewServiceClient(httpClient, loadBalancer)
	taskInvoker := invoker.NewTaskInvoker(serviceClient)
	notificationInvoker := invoker.NewNotificationInvoker(serviceClient)

	jobStore := store.NewJobStore(db, activeJobRepo, jobRepo, taskRepo)
	jobTypeStore := store.NewJobTypeStore(jobTypeRepo)

	scheduler := runtime.NewCoordinator(jobStore, schedulerLock, taskInvoker,
		jobTypeStore, loadBalancer, notificationRepo, notificationInvoker)

	a.scheduler = scheduler

	jobService := service.NewJobService(scheduler, serviceRepo, jobTypeRepo,
		jobRepo, taskRepo, activeJobRepo, jobStore)
	jobTypeService := service.NewJobTypeService(serviceRepo, jobTypeRepo, jobRepo)
	serviceConfigService := service.NewServiceConfigService(serviceRepo, serviceInstanceRepo, jobTypeRepo)
	instanceService := service.NewServiceInstanceService(serviceRepo, serviceInstanceRepo)

	homeCtrl := controller.NewHomeController()
	jobCtrl := controller.NewJobController(jobService)
	jobTypeCtrl := controller.NewJobTypeController(jobTypeService)
	serviceCtrl := controller.NewServiceController(serviceConfigService)
	instanceCtrl := controller.NewInstanceController(instanceService)

	web.RegisterRoutes(a.echo, homeCtrl, jobCtrl, jobTypeCtrl, serviceCtrl, instanceCtrl)
}

func (a *App) Run() {
	a.wire()

	a.scheduler.Start()

	go func() {
		addr := fmt.Sprintf(":%d", a.config.Server.Port)
		log.WithField("addr", addr).Info("Server starting")
		if err := a.echo.Start(addr); err != nil && err != http.ErrServerClosed {
		log.WithField("error", err).Error("Server error")
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Info("Shutting down...")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := a.echo.Shutdown(ctx); err != nil {
	log.WithField("error", err).Error("Server shutdown error")
	}

	<-a.scheduler.Shutdown()

	if err := a.db.Close(); err != nil {
	log.WithField("error", err).Error("Database close error")
	}

	log.Info("Shutdown complete")
}
