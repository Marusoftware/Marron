package httpapi

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Marusoftware/Marron/internal/resources"
)

type fakeResources struct {
	items  []resources.Resource
	create resources.CreateInput
}

func (f *fakeResources) Create(_ context.Context, input resources.CreateInput) (resources.Resource, error) {
	f.create = input
	return resources.Resource{ID: "resource-id", Kind: input.Kind, Name: input.Name, CreatedAt: time.Unix(1, 0)}, nil
}

func (f *fakeResources) List(_ context.Context, _ int) ([]resources.Resource, error) {
	return f.items, nil
}

func TestCreateResourceTrimsInputAndReturnsCreated(t *testing.T) {
	service := &fakeResources{}
	handler := New(nil, service, slog.New(slog.NewTextHandler(io.Discard, nil)))
	request := httptest.NewRequest(http.MethodPost, "/api/v1/resources", strings.NewReader(`{"kind":" server ","name":" host-01 "}`))
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)

	if response.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d; body=%s", response.Code, http.StatusCreated, response.Body.String())
	}
	if service.create.Kind != "server" || service.create.Name != "host-01" {
		t.Fatalf("input = %#v, want trimmed kind and name", service.create)
	}
}

func TestCreateResourceRejectsUnknownFields(t *testing.T) {
	handler := New(nil, &fakeResources{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	request := httptest.NewRequest(http.MethodPost, "/api/v1/resources", strings.NewReader(`{"kind":"server","name":"host-01","lifecycle":"managed"}`))
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)

	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusBadRequest)
	}
}

func TestListResourcesRejectsInvalidLimit(t *testing.T) {
	handler := New(nil, &fakeResources{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	request := httptest.NewRequest(http.MethodGet, "/api/v1/resources?limit=501", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)

	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusBadRequest)
	}
}

func TestHealthzDoesNotRequireDatabase(t *testing.T) {
	handler := New(nil, &fakeResources{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	request := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
}
