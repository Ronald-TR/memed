package http

import (
	"context"
	"log"
	"net/http"
	"os"
	"path/filepath"

	"github.com/gorilla/mux"
)

type APIServer struct {
	apiHandler *APIHandler
	port       string
}

func NewAPIServer(apiHandler *APIHandler, port string) *APIServer {
	return &APIServer{
		apiHandler: apiHandler,
		port:       port,
	}
}

func (s *APIServer) Routes() http.Handler {
	router := mux.NewRouter()

	// API routes with proper path variables
	router.HandleFunc("/api/v1/users/{user_id}/segmentations", s.handleUserSegmentations).Methods("GET")
	router.HandleFunc("/api/v1/health", s.handleHealth).Methods("GET")

	// Swagger documentation routes
	router.HandleFunc("/swagger.json", s.handleSwaggerJSON).Methods("GET")
	router.HandleFunc("/swagger", s.handleSwaggerUI).Methods("GET")
	router.PathPrefix("/swagger/").Handler(http.StripPrefix("/swagger/", http.FileServer(http.Dir("./swagger-ui/"))))

	return router
}

func (s *APIServer) handleUserSegmentations(w http.ResponseWriter, r *http.Request) {
	// Extract user_id from URL path variable
	vars := mux.Vars(r)
	userID, ok := vars["user_id"]
	if !ok {
		http.Error(w, "User ID is required", http.StatusBadRequest)
		return
	}

	// Set user_id in context for the handler
	r = r.WithContext(context.WithValue(r.Context(), "user_id", userID))
	s.apiHandler.GetUserSegmentations(w, r)
}

func (s *APIServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	s.apiHandler.HealthCheck(w, r)
}

func (s *APIServer) handleSwaggerJSON(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	// Read swagger.json file
	swaggerPath := filepath.Join("swagger.json")
	data, err := os.ReadFile(swaggerPath)
	if err != nil {
		log.Printf("Error reading swagger.json: %v", err)
		http.Error(w, "Swagger documentation not found", http.StatusNotFound)
		return
	}

	w.Write(data)
}

func (s *APIServer) handleSwaggerUI(w http.ResponseWriter, r *http.Request) {
	html := `<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>API Documentation</title>
    <link rel="stylesheet" type="text/css" href="https://unpkg.com/swagger-ui-dist@5.9.0/swagger-ui.css" />
    <style>
        html { box-sizing: border-box; overflow: -moz-scrollbars-vertical; overflow-y: scroll; }
        *, *:before, *:after { box-sizing: inherit; }
        body { margin:0; background: #fafafa; }
    </style>
</head>
<body>
    <div id="swagger-ui"></div>
    <script src="https://unpkg.com/swagger-ui-dist@5.9.0/swagger-ui-bundle.js"></script>
    <script src="https://unpkg.com/swagger-ui-dist@5.9.0/swagger-ui-standalone-preset.js"></script>
    <script>
        window.onload = function() {
            const ui = SwaggerUIBundle({
                url: '/swagger.json',
                dom_id: '#swagger-ui',
                deepLinking: true,
                presets: [
                    SwaggerUIBundle.presets.apis,
                    SwaggerUIStandalonePreset
                ],
                plugins: [
                    SwaggerUIBundle.plugins.DownloadUrl
                ],
                layout: "StandaloneLayout"
            });
        };
    </script>
</body>
</html>`
	w.Header().Set("Content-Type", "text/html")
	w.Write([]byte(html))
}

func (s *APIServer) Start() error {
	log.Printf("Starting API server on port %s", s.port)
	log.Printf("Swagger UI available at http://localhost:%s/swagger", s.port)
	return http.ListenAndServe(":"+s.port, s.Routes())
}
