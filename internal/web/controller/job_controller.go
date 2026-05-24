package controller

import (
	"net/http"

	"fizz/internal/common"
	"fizz/internal/service"

	"github.com/labstack/echo/v4"
)

type JobController struct {
	jobService *service.JobService
}

func NewJobController(jobService *service.JobService) *JobController {
	return &JobController{jobService: jobService}
}

func (c *JobController) Register(e *echo.Echo) {
	e.POST("/api/jobs/create", c.create)
	e.POST("/api/jobs/get", c.get)
	e.POST("/api/jobs/list", c.list)
	e.POST("/api/jobs/cancel", c.cancel)
}

func (c *JobController) create(ctx echo.Context) error {
	var req service.CreateJobRequest
	if err := ctx.Bind(&req); err != nil {
		return echo.NewHTTPError(http.StatusBadRequest, err.Error())
	}
	resp, err := c.jobService.Create(ctx.Request().Context(), req)
	if err != nil {
		return err
	}
	return ctx.JSON(http.StatusOK, common.Success(resp))
}

func (c *JobController) get(ctx echo.Context) error {
	var req service.GetJobRequest
	if err := ctx.Bind(&req); err != nil {
		return echo.NewHTTPError(http.StatusBadRequest, err.Error())
	}
	resp, err := c.jobService.Get(ctx.Request().Context(), req.ID)
	if err != nil {
		return err
	}
	return ctx.JSON(http.StatusOK, common.Success(resp))
}

func (c *JobController) list(ctx echo.Context) error {
	var req service.ListJobsRequest
	if err := ctx.Bind(&req); err != nil {
		return echo.NewHTTPError(http.StatusBadRequest, err.Error())
	}
	resp, err := c.jobService.List(ctx.Request().Context(), req)
	if err != nil {
		return err
	}
	return ctx.JSON(http.StatusOK, common.Success(resp))
}

func (c *JobController) cancel(ctx echo.Context) error {
	var req service.CancelJobRequest
	if err := ctx.Bind(&req); err != nil {
		return echo.NewHTTPError(http.StatusBadRequest, err.Error())
	}
	resp, err := c.jobService.Cancel(ctx.Request().Context(), req.ID)
	if err != nil {
		return err
	}
	return ctx.JSON(http.StatusOK, common.Success(resp))
}
