package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	pb "GoRestApi/match-proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// MatchData representa el JSON REST recibido
type MatchData struct {
	HomeTeam  string `json:"home_team"`
	AwayTeam  string `json:"away_team"`
	HomeGoals uint32 `json:"home_goals"`
	AwayGoals uint32 `json:"away_goals"`
	Username  string `json:"username"`
	Timestamp string `json:"timestamp"`
}

type App struct {
	grpcClient pb.MatchServiceClient
}

func main() {
	// Configurar puerto HTTP desde variables de entorno
	port := os.Getenv("PORT")
	if port == "" {
		port = "3000"
	}

	// Configurar dirección del servidor gRPC desde variables de entorno
	grpcAddr := os.Getenv("GRPC_SERVER_ADDRESS")
	if grpcAddr == "" {
		grpcAddr = "localhost:50051"
	}

	log.Printf("Conectando al servidor gRPC en %s (en segundo plano)...", grpcAddr)

	// Dial gRPC sin bloqueo para permitir que el servidor HTTP se inicie de forma independiente
	conn, err := grpc.Dial(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Error al inicializar la conexión gRPC: %v", err)
	}
	defer conn.Close()

	client := pb.NewMatchServiceClient(conn)
	app := &App{grpcClient: client}

	mux := http.NewServeMux()
	mux.HandleFunc("/match", app.handleMatch)

	server := &http.Server{
		Addr:         ":" + port,
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	log.Printf("Iniciando Go REST API en el puerto %s...", port)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("Error al iniciar el servidor HTTP: %v", err)
	}
}

func (a *App) handleMatch(w http.ResponseWriter, r *http.Request) {
	// Solo permitir peticiones POST
	if r.Method != http.MethodPost {
		http.Error(w, "Método no permitido. Utilizar POST.", http.StatusMethodNotAllowed)
		return
	}

	var data MatchData
	err := json.NewDecoder(r.Body).Decode(&data)
	if err != nil {
		log.Printf("Error al decodificar JSON: %v", err)
		http.Error(w, "JSON inválido", http.StatusBadRequest)
		return
	}

	// Serializar e imprimir el JSON REST con indentación
	prettyJSON, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		log.Printf("Recibido JSON REST: %+v", data)
	} else {
		log.Printf("Recibido JSON REST:\n%s", string(prettyJSON))
	}

	// Transformar los datos REST en el contrato de gRPC
	grpcReq := &pb.MatchRequest{
		HomeTeam:  data.HomeTeam,
		AwayTeam:  data.AwayTeam,
		HomeGoals: data.HomeGoals,
		AwayGoals: data.AwayGoals,
		Username:  data.Username,
		Timestamp: data.Timestamp,
	}

	// Mostrar detalle de la petición gRPC a enviar
	log.Printf("----------------------------------------")
	log.Printf("Enviando Petición gRPC:")
	log.Printf("  Equipo Local: %s", grpcReq.GetHomeTeam())
	log.Printf("  Equipo Visitante: %s", grpcReq.GetAwayTeam())
	log.Printf("  Goles Local: %d", grpcReq.GetHomeGoals())
	log.Printf("  Goles Visitante: %d", grpcReq.GetAwayGoals())
	log.Printf("  Usuario: %s", grpcReq.GetUsername())
	log.Printf("  Timestamp: %s", grpcReq.GetTimestamp())
	log.Printf("----------------------------------------")

	// Establecer un tiempo de espera límite (timeout) para la llamada gRPC
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Enviar los datos del partido al servidor gRPC
	res, err := a.grpcClient.SendMatch(ctx, grpcReq)
	if err != nil {
		log.Printf("Error en la llamada gRPC: %v", err)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadGateway)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"success": false,
			"error":   fmt.Sprintf("Error al contactar el servidor gRPC: %v", err),
		})
		return
	}

	log.Printf("Respuesta recibida del servidor gRPC: success=%t, message=%s", res.GetSuccess(), res.GetMessage())

	// Responder de vuelta al cliente REST
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success": res.GetSuccess(),
		"message": res.GetMessage(),
	})
}
