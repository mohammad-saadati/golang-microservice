package health

import (
	"context"
	"net/http"
	"sync"

	"github.com/gin-gonic/gin"
)

type Checker func(ctx context.Context) error

type Registry struct {
	mu       sync.RWMutex
	checkers map[string]Checker
}

func NewRegistry() *Registry {
	return &Registry{checkers: make(map[string]Checker)}
}

func (r *Registry) Register(name string, checker Checker) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checkers[name] = checker
}

func (r *Registry) Handler() gin.HandlerFunc {
	return func(c *gin.Context) {
		r.mu.RLock()
		defer r.mu.RUnlock()

		status := http.StatusOK
		results := make(map[string]string, len(r.checkers))

		for name, checker := range r.checkers {
			if err := checker(c.Request.Context()); err != nil {
				results[name] = "unhealthy: " + err.Error()
				status = http.StatusServiceUnavailable
			} else {
				results[name] = "ok"
			}
		}

		c.JSON(status, gin.H{
			"status": map[bool]string{true: "healthy", false: "unhealthy"}[status == http.StatusOK],
			"checks": results,
		})
	}
}

func (r *Registry) LivenessHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "alive"})
	}
}

func (r *Registry) ReadinessHandler() gin.HandlerFunc {
	return r.Handler()
}
