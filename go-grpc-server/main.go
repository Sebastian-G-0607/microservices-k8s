package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"sync"
	"time"

	pb "go-grpc-server/match-proto"

	amqp "github.com/rabbitmq/amqp091-go"
	"google.golang.org/grpc"
)

type server struct {
	pb.UnimplementedMatchServiceServer
	mu            sync.Mutex
	rabbitURL     string
	rabbitConn    *amqp.Connection
	rabbitChannel *amqp.Channel
	queueName     string
}

type MatchData struct {
	HomeTeam  string `json:"home_team"`
	AwayTeam  string `json:"away_team"`
	HomeGoals uint32 `json:"home_goals"`
	AwayGoals uint32 `json:"away_goals"`
	Username  string `json:"username"`
	Timestamp string `json:"timestamp"`
}

func (s *server) getChannel() (*amqp.Channel, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// If connection is nil or closed, recreate it
	if s.rabbitConn == nil || s.rabbitConn.IsClosed() {
		log.Println("Conexión de RabbitMQ no disponible. Intentando conectar...")
		var err error
		for i := 1; i <= 3; i++ {
			s.rabbitConn, err = amqp.Dial(s.rabbitURL)
			if err == nil {
				log.Println("Conectado a RabbitMQ exitosamente en runtime!")
				break
			}
			log.Printf("Intento %d: Error al conectar a RabbitMQ: %v", i, err)
			time.Sleep(1 * time.Second)
		}
		if err != nil {
			return nil, fmt.Errorf("no se pudo conectar a RabbitMQ: %w", err)
		}
		s.rabbitChannel = nil
	}

	// If channel is nil, recreate it
	if s.rabbitChannel == nil {
		ch, err := s.rabbitConn.Channel()
		if err != nil {
			s.rabbitConn.Close()
			s.rabbitConn = nil
			return nil, fmt.Errorf("error al abrir canal de RabbitMQ: %w", err)
		}

		_, err = ch.QueueDeclare(
			s.queueName,
			true,
			false,
			false,
			false,
			nil,
		)
		if err != nil {
			ch.Close()
			s.rabbitConn.Close()
			s.rabbitConn = nil
			return nil, fmt.Errorf("error al declarar cola: %w", err)
		}
		s.rabbitChannel = ch
	}

	return s.rabbitChannel, nil
}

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

	ch, err := s.getChannel()
	if err != nil {
		log.Printf("Error al obtener canal de RabbitMQ: %v", err)
		return &pb.MatchResponse{
			Success: false,
			Message: fmt.Sprintf("Error de conexión a la cola de mensajería: %v", err),
		}, nil
	}

	err = ch.PublishWithContext(
		ctx,
		"",
		s.queueName,
		false,
		false,
		amqp.Publishing{
			ContentType: "application/json",
			Body:        body,
		},
	)
	if err != nil {
		log.Printf("Error al publicar en RabbitMQ: %v. Limpiando conexión fallida.", err)
		// Force connection reconstruction on next call
		s.mu.Lock()
		if s.rabbitChannel != nil {
			s.rabbitChannel.Close()
			s.rabbitChannel = nil
		}
		if s.rabbitConn != nil {
			s.rabbitConn.Close()
			s.rabbitConn = nil
		}
		s.mu.Unlock()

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
	port := os.Getenv("PORT")
	if port == "" {
		port = "50051"
	}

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

	rabbitURL := fmt.Sprintf("amqp://%s:%s@%s:%s/", rabbitUser, rabbitPass, rabbitHost, rabbitPort)
	log.Printf("Conectando a RabbitMQ en amqp://%s:***@%s:%s/ ...", rabbitUser, rabbitHost, rabbitPort)

	var conn *amqp.Connection
	var err error
	for i := 1; i <= 10; i++ {
		log.Printf("Conectando a RabbitMQ (intento %d/10)...", i)
		conn, err = amqp.Dial(rabbitURL)
		if err == nil {
			break
		}
		log.Printf("Error al conectar a RabbitMQ: %v. Reintentando en 5 segundos...", err)
		time.Sleep(5 * time.Second)
	}

	if err != nil {
		log.Fatalf("No se pudo establecer conexion con RabbitMQ despues de 10 intentos: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("Error al abrir canal en RabbitMQ: %v", err)
	}
	defer ch.Close()

	_, err = ch.QueueDeclare(
		rabbitQueue,
		true,
		false,
		false,
		false,
		nil,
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
		rabbitURL:     rabbitURL,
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
