package controller

import (
	"net/http"

	"fizz/internal/common"
	"fizz/internal/service"

	"github.com/labstack/echo/v4"
)

type JobTypeController struct {
	jobTypeService *service.JobTypeService
}

func NewJobTypeController(jobTypeService *service.JobTypeService) *JobTypeController {
	return &JobTypeController{jobTypeService: jobTypeService}
}

func (c *JobTypeController) Register(e *echo.Echo) {
	e.POST("/api/job-types/save", c.save)
	e.POST("/api/job-types/update", c.update)
	e.POST("/api/job-types/list", c.list)
	e.POST("/api/job-types/delete", c.delete)
}

func (c *JobTypeController) save(ctx echo.Context) error {
	var req service.SaveJobTypeRequest
	if err := ctx.Bind(&req); err != nil {
		return echo.NewHTTPError(http.StatusBadRequest, err.Error())
	}
	resp, err := c.jobTypeService.Save(req)
	if err != nil {
		return err
	}
	return ctx.JSON(http.StatusOK, common.Success(resp))
}

func (c *JobTypeController) update(ctx echo.Context) error {
	var req service.UpdateJobTypeRequest
	if err := ctx.Bind(&req); err != nil {
		return echo.NewHTTPError(http.StatusBadRequest, err.Error())
	}
	resp, err := c.jobTypeService.Update(req)
	if err != nil {
		return err
	}
	return ctx.JSON(http.StatusOK, common.Success(resp))
}

type listJobTypesRequest struct {
	ServiceName *string `json:"serviceName"`
}

func (c *JobTypeController) list(ctx echo.Context) error {
	var req listJobTypesRequest
	if err := ctx.Bind(&req); err != nil {
		return echo.NewHTTPError(http.StatusBadRequest, err.Error())
	}
	resp, err := c.jobTypeService.List(req.ServiceName)
	if err != nil {
		return err
	}
	return ctx.JSON(http.StatusOK, common.Success(resp))
}

type deleteJobTypeRequest struct {
	JobType string `json:"jobType"`
}

func (c *JobTypeController) delete(ctx echo.Context) error {
	var req deleteJobTypeRequest
	if err := ctx.Bind(&req); err != nil {
		return echo.NewHTTPError(http.StatusBadRequest, err.Error())
	}
	if err := c.jobTypeService.Delete(req.JobType); err != nil {
		return err
	}
	return ctx.JSON(http.StatusOK, common.SuccessEmpty())
}
