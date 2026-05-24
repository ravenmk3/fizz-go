package web

import (
	"fizz/internal/web/controller"

	"github.com/labstack/echo/v4"
)

func RegisterRoutes(e *echo.Echo,
	homeCtrl *controller.HomeController,
	jobCtrl *controller.JobController,
	jobTypeCtrl *controller.JobTypeController,
	serviceCtrl *controller.ServiceController,
	instanceCtrl *controller.InstanceController) {

	homeCtrl.Register(e)
	jobCtrl.Register(e)
	jobTypeCtrl.Register(e)
	serviceCtrl.Register(e)
	instanceCtrl.Register(e)
}
