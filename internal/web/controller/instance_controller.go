package controller

import (
	"net/http"

	"fizz/internal/common"
	"fizz/internal/service"

	"github.com/labstack/echo/v4"
)

type InstanceController struct {
	instanceService *service.ServiceInstanceService
}

func NewInstanceController(instanceService *service.ServiceInstanceService) *InstanceController {
	return &InstanceController{instanceService: instanceService}
}

func (c *InstanceController) Register(e *echo.Echo) {
	e.POST("/api/service-instances/save", c.save)
	e.POST("/api/service-instances/list", c.list)
	e.POST("/api/service-instances/delete", c.delete)
}

func (c *InstanceController) save(ctx echo.Context) error {
	var req service.SaveServiceInstanceRequest
	if err := ctx.Bind(&req); err != nil {
		return echo.NewHTTPError(http.StatusBadRequest, err.Error())
	}
	resp, err := c.instanceService.Save(req)
	if err != nil {
		return err
	}
	return ctx.JSON(http.StatusOK, common.Success(resp))
}

type listInstancesRequest struct {
	ServiceName *string `json:"serviceName"`
}

func (c *InstanceController) list(ctx echo.Context) error {
	var req listInstancesRequest
	if err := ctx.Bind(&req); err != nil {
		return echo.NewHTTPError(http.StatusBadRequest, err.Error())
	}
	resp, err := c.instanceService.List(req.ServiceName)
	if err != nil {
		return err
	}
	return ctx.JSON(http.StatusOK, common.Success(resp))
}

type deleteInstanceRequest struct {
	ID string `json:"id"`
}

func (c *InstanceController) delete(ctx echo.Context) error {
	var req deleteInstanceRequest
	if err := ctx.Bind(&req); err != nil {
		return echo.NewHTTPError(http.StatusBadRequest, err.Error())
	}
	if err := c.instanceService.Delete(req.ID); err != nil {
		return err
	}
	return ctx.JSON(http.StatusOK, common.SuccessEmpty())
}
