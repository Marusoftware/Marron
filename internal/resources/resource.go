package resources

import (
	"context"
	"time"
)

type Resource struct {
	ID        string    `json:"id"`
	TenantID  string    `json:"tenant_id"`
	Kind      string    `json:"kind"`
	Name      string    `json:"name"`
	Lifecycle string    `json:"lifecycle"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type CreateInput struct {
	Kind string
	Name string
}

type Repository interface {
	Create(context.Context, CreateInput) (Resource, error)
	List(context.Context, int) ([]Resource, error)
}

type Service struct{ repository Repository }

func NewService(repository Repository) *Service { return &Service{repository: repository} }

func (s *Service) Create(ctx context.Context, input CreateInput) (Resource, error) {
	return s.repository.Create(ctx, input)
}

func (s *Service) List(ctx context.Context, limit int) ([]Resource, error) {
	return s.repository.List(ctx, limit)
}
