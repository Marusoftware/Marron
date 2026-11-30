package resources

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresRepository struct{ pool *pgxpool.Pool }

func NewPostgresRepository(pool *pgxpool.Pool) *PostgresRepository {
	return &PostgresRepository{pool: pool}
}

func (r *PostgresRepository) Create(ctx context.Context, input CreateInput) (Resource, error) {
	var resource Resource
	err := r.pool.QueryRow(ctx, `
		INSERT INTO resources (tenant_id, kind, name)
		SELECT id, $1, $2 FROM tenants WHERE slug = 'default'
		RETURNING id, tenant_id, kind, name, lifecycle, created_at, updated_at
	`, input.Kind, input.Name).Scan(
		&resource.ID, &resource.TenantID, &resource.Kind, &resource.Name,
		&resource.Lifecycle, &resource.CreatedAt, &resource.UpdatedAt,
	)
	return resource, err
}

func (r *PostgresRepository) List(ctx context.Context, limit int) ([]Resource, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT id, tenant_id, kind, name, lifecycle, created_at, updated_at
		FROM resources
		WHERE tenant_id = (SELECT id FROM tenants WHERE slug = 'default')
		ORDER BY created_at DESC, id
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	resources := make([]Resource, 0)
	for rows.Next() {
		var resource Resource
		if err := rows.Scan(&resource.ID, &resource.TenantID, &resource.Kind, &resource.Name,
			&resource.Lifecycle, &resource.CreatedAt, &resource.UpdatedAt); err != nil {
			return nil, err
		}
		resources = append(resources, resource)
	}
	return resources, rows.Err()
}
