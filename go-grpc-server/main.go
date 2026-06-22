package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"

	pb "go-grpc-server/match-proto"

	amqp "github.com/rabbitmq/amqp091-go"
	"google.golang.org/grpc"
)

type server struct {
	pb.UnimplementedMatchServiceServer
	rabbitConn    *amqp.Connection
	rabbitChannel *amqp.Channel
	queueName     string
}

// MatchData representa el payload en formato JSON que se enviará a RabbitMQ
type MatchData struct {
	HomeTeam  string `json:"home_team"`
	AwayTeam  string `json:"away_team"`
	HomeGoals uint32 `json:"home_goals"`
	AwayGoals uint32 `json:"away_goals"`
	Username  string `json:"username"`
	Timestamp string `json:"timestamp"`
}

// SendMatch recibe los datos del partido, los procesa (los imprime en consola), los publica en RabbitMQ y devuelve una respuesta de éxito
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

	// 1. Serializar el mensaje a JSON
	matchData := MatchData{
		HomeTeam:  req.GetHomeTeam(),
		AwayTeam:  req.GetAwayTeam(),
		HomeGoals: req.GetHomeGoals(),
		AwayGoals: req.GetAwayGoals(),
		Username:  req.GetUsername(),
		Timestamp: req.GetTimestamp(),
	}

	body, err := json.Marshal(matchData)
	if err != nil {
		log.Printf("Error al serializar partido a JSON: %v", err)
		return &pb.MatchResponse{
			Success: false,
			Message: "Error interno al serializar los datos del partido",
		}, nil
	}

	// 2. Publicar en RabbitMQ
	err = s.rabbitChannel.PublishWithContext(
		ctx,
		"",          // exchange por defecto (directo)
		s.queueName, // routing key = nombre de la cola
		false,       // mandatory
		false,       // immediate
		amqp.Publishing{
			ContentType: "application/json",
			Body:        body,
		},
	)
	if err != nil {
		log.Printf("Error al publicar en RabbitMQ: %v", err)
		return &pb.MatchResponse{
			Success: false,
			Message: fmt.Sprintf("Error al publicar el partido en RabbitMQ: %v", err),
		}, nil
	}

	log.Printf("Partido %s vs %s publicado exitosamente en RabbitMQ", req.GetHomeTeam(), req.GetAwayTeam())

	message := fmt.Sprintf("Partido %s vs %s recibido correctamente por el servidor gRPC y enviado a la cola", req.GetHomeTeam(), req.GetAwayTeam())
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

	// Cargar variables de entorno para RabbitMQ
	rabbitHost := os.Getenv("RABBITMQ_HOST")
	if rabbitHost == "" {
		rabbitHost = "localhost"
	}
	rabbitPort := os.Getenv("RABBITMQ_PORT")
	if rabbitPort == "" {
		rabbitPort = "5672"
	}
	rabbitUser := os.Getenv("RABBITMQ_DEFAULT_USER")
	if rabbitUser == "" {
		rabbitUser = "guest"
	}
	rabbitPass := os.Getenv("RABBITMQ_DEFAULT_PASS")
	if rabbitPass == "" {
		rabbitPass = "guest"
	}
	rabbitQueue := os.Getenv("RABBITMQ_QUEUE")
	if rabbitQueue == "" {
		rabbitQueue = "matches"
	}

	// Conectarse a RabbitMQ
	rabbitURL := fmt.Sprintf("amqp://%s:%s@%s:%s/", rabbitUser, rabbitPass, rabbitHost, rabbitPort)
	log.Printf("Conectando a RabbitMQ en amqp://%s:***@%s:%s/ ...", rabbitUser, rabbitHost, rabbitPort)

	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		log.Fatalf("Error al conectar con RabbitMQ: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("Error al abrir canal en RabbitMQ: %v", err)
	}
	defer ch.Close()

	// Declarar la cola como durable
	_, err = ch.QueueDeclare(
		rabbitQueue, // name
		true,        // durable
		false,       // delete when unused
		false,       // exclusive
		false,       // no-wait
		nil,         // arguments
	)
	if err != nil {
		log.Fatalf("Error al declarar la cola %s: %v", rabbitQueue, err)
	}

	listener, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Fatalf("Error al escuchar en el puerto %s: %v", port, err)
	}

	grpcServer := grpc.NewServer()
	s := &server{
		rabbitConn:    conn,
		rabbitChannel: ch,
		queueName:     rabbitQueue,
	}
	pb.RegisterMatchServiceServer(grpcServer, s)

	log.Printf("Servidor gRPC escuchando en el puerto %s...", port)
	if err := grpcServer.Serve(listener); err != nil {
		log.Fatalf("Error al iniciar el servidor gRPC: %v", err)
	}
}
