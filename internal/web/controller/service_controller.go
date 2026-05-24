package controller

import (
	"net/http"

	"fizz/internal/common"
	"fizz/internal/service"

	"github.com/labstack/echo/v4"
)

type ServiceController struct {
	serviceConfigService *service.ServiceConfigService
}

func NewServiceController(serviceConfigService *service.ServiceConfigService) *ServiceController {
	return &ServiceController{serviceConfigService: serviceConfigService}
}

func (c *ServiceController) Register(e *echo.Echo) {
	e.POST("/api/services/save", c.save)
	e.POST("/api/services/list", c.list)
	e.POST("/api/services/delete", c.delete)
}

type saveServiceRequest struct {
	ServiceName string `json:"serviceName"`
}

func (c *ServiceController) save(ctx echo.Context) error {
	var req saveServiceRequest
	if err := ctx.Bind(&req); err != nil {
		return echo.NewHTTPError(http.StatusBadRequest, err.Error())
	}
	if err := c.serviceConfigService.Save(req.ServiceName); err != nil {
		return err
	}
	return ctx.JSON(http.StatusOK, common.SuccessEmpty())
}

func (c *ServiceController) list(ctx echo.Context) error {
	resp, err := c.serviceConfigService.List()
	if err != nil {
		return err
	}
	return ctx.JSON(http.StatusOK, common.Success(resp))
}

type deleteServiceRequest struct {
	ServiceName string `json:"serviceName"`
}

func (c *ServiceController) delete(ctx echo.Context) error {
	var req deleteServiceRequest
	if err := ctx.Bind(&req); err != nil {
		return echo.NewHTTPError(http.StatusBadRequest, err.Error())
	}
	if err := c.serviceConfigService.Delete(req.ServiceName); err != nil {
		return err
	}
	return ctx.JSON(http.StatusOK, common.SuccessEmpty())
}
