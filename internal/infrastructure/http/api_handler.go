package http

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"csv-kafka-emitter/internal/infrastructure/cache"
	"csv-kafka-emitter/internal/infrastructure/database"
)

type APIHandler struct {
	repo  *database.Repository
	cache *cache.RedisCache
}

type UserSegmentationsResponse struct {
	UserID        int64                    `json:"user_id"`
	Segmentations map[string][]interface{} `json:"segmentations"`
}

type Segmentation struct {
	Name string                 `json:"name"`
	Data map[string]interface{} `json:"data"`
}

type ErrorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message,omitempty"`
}

type SuccessResponse struct {
	Message string                     `json:"message"`
	Data    *UserSegmentationsResponse `json:"data,omitempty"`
}

func NewAPIHandler(repo *database.Repository) *APIHandler {
	return &APIHandler{
		repo: repo,
	}
}

func NewAPIHandlerWithCache(repo *database.Repository, cache *cache.RedisCache) *APIHandler {
	return &APIHandler{
		repo:  repo,
		cache: cache,
	}
}

// GetUserSegmentations handles GET /users/{user_id}/segmentations
func (h *APIHandler) GetUserSegmentations(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		h.sendError(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Extract user_id from URL context (set by server router)
	userIDValue := r.Context().Value("user_id")
	if userIDValue == nil {
		h.sendError(w, "User ID is required", http.StatusBadRequest)
		return
	}

	userIDStr, ok := userIDValue.(string)
	if !ok {
		h.sendError(w, "Invalid user ID format", http.StatusBadRequest)
		return
	}

	// Convert user_id to int64
	userID, err := strconv.ParseInt(userIDStr, 10, 64)
	if err != nil {
		h.sendError(w, "Invalid user ID format", http.StatusBadRequest)
		return
	}

	// Try to get from cache first
	cacheKey := cache.GetUserSegmentationsKey(userID)
	var response UserSegmentationsResponse

	if h.cache != nil {
		err := h.cache.Get(r.Context(), cacheKey, &response)
		if err == nil {
			// Cache hit
			h.sendJSON(w, response, http.StatusOK)
			return
		}
		// Cache miss or error, continue with database query
	}

	// Query database for user segmentations
	userSegmentations, err := h.repo.GetUserSegmentationsByUserID(r.Context(), userID)
	if err != nil {
		h.sendError(w, fmt.Sprintf("Failed to query user segmentations: %v", err), http.StatusInternalServerError)
		return
	}
	// Transform data to match expected format
	segmentationsByType := make(map[string][]interface{})

	for _, us := range userSegmentations {
		if us.Segmentation != nil && us.Segmentation.SegmentationType != nil {
			typeName := us.Segmentation.SegmentationType.Name

			// Convert type name to expected format (lowercase plural)
			var categoryKey string
			switch typeName {
			case "specialty":
				categoryKey = "specialties"
			case "drug":
				categoryKey = "drugs"
			case "patient":
				categoryKey = "patients"
			default:
				categoryKey = typeName + "s"
			}

			segmentation := Segmentation{
				Name: us.Segmentation.Name,
				Data: us.Data,
			}

			if segmentationsByType[categoryKey] == nil {
				segmentationsByType[categoryKey] = []interface{}{}
			}
			segmentationsByType[categoryKey] = append(segmentationsByType[categoryKey], segmentation)
		}
	}

	// Build response
	response = UserSegmentationsResponse{
		UserID:        userID,
		Segmentations: segmentationsByType,
	}

	// Cache the response for 5 minutes
	if h.cache != nil {
		if err := h.cache.Set(r.Context(), cacheKey, response, 5*time.Minute); err != nil {
			// Log cache error but don't fail the request
			fmt.Printf("Failed to cache user segmentations: %v\n", err)
		}
	}

	h.sendJSON(w, response, http.StatusOK)
}

// HealthCheck handles GET /health
func (h *APIHandler) HealthCheck(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		h.sendError(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	response := map[string]string{
		"status":   "healthy",
		"service":  "api",
		"database": "connected",
	}

	h.sendJSON(w, response, http.StatusOK)
}

// Helper methods
func (h *APIHandler) sendJSON(w http.ResponseWriter, data interface{}, statusCode int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	json.NewEncoder(w).Encode(data)
}

func (h *APIHandler) sendError(w http.ResponseWriter, message string, statusCode int) {
	response := ErrorResponse{
		Error:   "error",
		Message: message,
	}
	h.sendJSON(w, response, statusCode)
}
