package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"

	pb "go-grpc-server/match-proto"

	"google.golang.org/grpc"
)

type server struct {
	pb.UnimplementedMatchServiceServer
}

// SendMatch recibe los datos del partido, los procesa (los imprime en consola) y devuelve una respuesta de éxito
func (s *server) SendMatch(ctx context.Context, req *pb.MatchRequest) (*pb.MatchResponse, error) {
	log.Printf("----------------------------------------")
	log.Printf("Petición gRPC Recibida:")
	log.Printf("  Equipo Local: %s", req.GetHomeTeam())
	log.Printf("  Equipo Visitante: %s", req.GetAwayTeam())
	log.Printf("  Goles Local: %d", req.GetHomeGoals())
	log.Printf("  Goles Visitante: %d", req.GetAwayGoals())
	log.Printf("  Usuario: %s", req.GetUsername())
	log.Printf("  Timestamp: %s", req.GetTimestamp())
	log.Printf("----------------------------------------")

	message := fmt.Sprintf("Partido %s vs %s recibido correctamente por el servidor gRPC", req.GetHomeTeam(), req.GetAwayTeam())
	return &pb.MatchResponse{
		Success: true,
		Message: message,
	}, nil
}

func main() {
	// Configurar puerto del servidor gRPC (por defecto 50051)
	port := os.Getenv("PORT")
	if port == "" {
		port = "50051"
	}

	listener, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Fatalf("Error al escuchar en el puerto %s: %v", port, err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterMatchServiceServer(grpcServer, &server{})

	log.Printf("Servidor gRPC escuchando en el puerto %s...", port)
	if err := grpcServer.Serve(listener); err != nil {
		log.Fatalf("Error al iniciar el servidor gRPC: %v", err)
	}
}
