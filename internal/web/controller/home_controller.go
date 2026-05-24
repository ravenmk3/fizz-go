package controller

import (
	"net/http"

	"fizz/internal/common"

	"github.com/labstack/echo/v4"
)

type HomeController struct{}

func NewHomeController() *HomeController {
	return &HomeController{}
}

func (c *HomeController) Register(e *echo.Echo) {
	e.GET("/", c.home)
}

func (c *HomeController) home(ctx echo.Context) error {
	return ctx.JSON(http.StatusOK, common.Success("fizz ok"))
}
