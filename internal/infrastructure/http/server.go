package http

import (
	"log"
	"net/http"
	"os"
	"path/filepath"
)

type Server struct {
	handler *APIHandler
	port    string
}

func NewServer(handler *APIHandler, port string) *Server {
	return &Server{
		handler: handler,
		port:    port,
	}
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	// /users/{user_id}/segmentations
	mux.HandleFunc("/api/v1/users/{user_id}/segmentations", s.handler.GetUserSegmentations)
	mux.HandleFunc("/api/v1/health", s.handleHealth)

	// Swagger documentation routes
	mux.HandleFunc("/swagger.json", s.handleSwaggerJSON)
	mux.HandleFunc("/swagger", s.handleSwaggerUI)

	return mux
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	s.handler.HealthCheck(w, r)
}

func (s *Server) handleSwaggerJSON(w http.ResponseWriter, r *http.Request) {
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

func (s *Server) handleSwaggerUI(w http.ResponseWriter, r *http.Request) {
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

func (s *Server) Start() error {
	log.Printf("Starting HTTP server on port %s", s.port)
	log.Printf("Swagger UI available at http://localhost:%s/swagger", s.port)
	return http.ListenAndServe(":"+s.port, s.Routes())
}
