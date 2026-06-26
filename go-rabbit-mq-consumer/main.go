package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/redis/go-redis/v9"
)

// MatchData representa el payload en formato JSON que se recibe de RabbitMQ
type MatchData struct {
	HomeTeam  string `json:"home_team"`
	AwayTeam  string `json:"away_team"`
	HomeGoals uint32 `json:"home_goals"`
	AwayGoals uint32 `json:"away_goals"`
	Username  string `json:"username"`
	Timestamp string `json:"timestamp"`
}

func main() {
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

	rabbitURL := fmt.Sprintf("amqp://%s:%s@%s:%s/", rabbitUser, rabbitPass, rabbitHost, rabbitPort)
	log.Printf("Iniciando consumidor de RabbitMQ...")
	log.Printf("Configurando conexion a: amqp://%s:***@%s:%s/", rabbitUser, rabbitHost, rabbitPort)

	// Cargar variables de entorno para Valkey
	valkeyHost := os.Getenv("VALKEY_HOST")
	if valkeyHost == "" {
		valkeyHost = "localhost"
	}
	valkeyPort := os.Getenv("VALKEY_PORT")
	if valkeyPort == "" {
		valkeyPort = "6379"
	}
	valkeyPassword := os.Getenv("VALKEY_PASSWORD")
	valkeyDBStr := os.Getenv("VALKEY_DB")
	valkeyDB := 0
	if valkeyDBStr != "" {
		if db, err := strconv.Atoi(valkeyDBStr); err == nil {
			valkeyDB = db
		}
	}

	valkeyAddr := fmt.Sprintf("%s:%s", valkeyHost, valkeyPort)
	log.Printf("Configurando conexion a Valkey en: %s", valkeyAddr)

	// Inicializar cliente de Valkey (usando go-redis compatible)
	rdb := redis.NewClient(&redis.Options{
		Addr:     valkeyAddr,
		Password: valkeyPassword,
		DB:       valkeyDB,
	})

	// Validar conexion con Valkey usando reintentos (útil en entornos de k8s/kubevirt)
	var err error
	for i := 1; i <= 10; i++ {
		log.Printf("Conectando a Valkey (intento %d/10)...", i)
		pingCtx, pingCancel := context.WithTimeout(context.Background(), 3*time.Second)
		_, err = rdb.Ping(pingCtx).Result()
		pingCancel()
		if err == nil {
			log.Println("Conexion exitosa con Valkey!")
			break
		}
		log.Printf("Error al conectar a Valkey: %v. Reintentando en 3 segundos...", err)
		time.Sleep(3 * time.Second)
	}

	if err != nil {
		log.Fatalf("No se pudo establecer conexion con Valkey despues de 10 intentos: %v", err)
	}
	defer func() {
		log.Println("Cerrando conexion de Valkey...")
		rdb.Close()
	}()

	var conn *amqp.Connection

	// Reintento de conexion en caso de que RabbitMQ este levantando
	for i := 1; i <= 10; i++ {
		log.Printf("Conectando a RabbitMQ (intento %d/10)...", i)
		conn, err = amqp.Dial(rabbitURL)
		if err == nil {
			break
		}
		log.Printf("Error al conectar: %v. Reintentando en 5 segundos...", err)
		time.Sleep(5 * time.Second)
	}

	if err != nil {
		log.Fatalf("No se pudo establecer conexion con RabbitMQ despues de 10 intentos: %v", err)
	}
	defer func() {
		log.Println("Cerrando conexion de RabbitMQ...")
		conn.Close()
	}()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("Error al abrir un canal: %v", err)
	}
	defer func() {
		log.Println("Cerrando canal de RabbitMQ...")
		ch.Close()
	}()

	// Aseguramos que la cola existe y es durable
	_, err = ch.QueueDeclare(
		rabbitQueue,
		true,  // durable
		false, // delete when unused
		false, // exclusive
		false, // no-wait
		nil,   // arguments
	)
	if err != nil {
		log.Fatalf("Error al declarar la cola %s: %v", rabbitQueue, err)
	}

	// Qos para distribuir la carga equitativamente si hay multiples replicas del consumidor
	err = ch.Qos(
		1,     // prefetch count
		0,     // prefetch size
		false, // global
	)
	if err != nil {
		log.Fatalf("Error al configurar QoS: %v", err)
	}

	msgs, err := ch.Consume(
		rabbitQueue, // queue
		"",          // consumer
		false,       // auto-ack (falso para asegurar entrega manual tras procesar)
		false,       // exclusive
		false,       // no-local
		false,       // no-wait
		nil,         // args
	)
	if err != nil {
		log.Fatalf("Error al registrar consumidor: %v", err)
	}

	// Configurar canal para escuchar senales del sistema y apagar ordenadamente
	stopChan := make(chan os.Signal, 1)
	signal.Notify(stopChan, syscall.SIGINT, syscall.SIGTERM)

	log.Printf(" [*] Esperando mensajes en la cola '%s'. Presione CTRL+C para salir.", rabbitQueue)

	go func() {
		for d := range msgs {
			var match MatchData
			err := json.Unmarshal(d.Body, &match)
			if err != nil {
				log.Printf("Error al deserializar mensaje: %v. Raw body: %s", err, string(d.Body))
				// Si no es un JSON valido, igual lo acknowledge para no bloquear la cola
				d.Ack(false)
				continue
			}

			// Imprimir la informacion recibida de forma formateada
			log.Printf("========================================")
			log.Printf("Mensaje Recibido de la Cola RabbitMQ:")
			log.Printf("  Partido:   %s vs %s", match.HomeTeam, match.AwayTeam)
			log.Printf("  Resultado: %d - %d", match.HomeGoals, match.AwayGoals)
			log.Printf("  Usuario:   %s", match.Username)
			log.Printf("  Timestamp: %s", match.Timestamp)
			log.Printf("========================================")

			// Guardar datos en Valkey
			ctxWrite, cancelWrite := context.WithTimeout(context.Background(), 5*time.Second)
			
			// 1. Guardar en la lista 'matches'
			err = rdb.RPush(ctxWrite, "matches", string(d.Body)).Err()
			if err != nil {
				log.Printf("Error al guardar partido en la lista 'matches' de Valkey: %v", err)
			} else {
				log.Printf("Partido guardado exitosamente en la lista 'matches' de Valkey")
			}

			// 2. Guardar con una clave única usando el usuario, timestamp y un ID único aleatorio
			log.Printf("Guardando partido con clave única en Valkey...")
			valkeyKey := fmt.Sprintf("match:%s:%s:%s", match.Username, match.Timestamp, generateUniqueID())
			err = rdb.Set(ctxWrite, valkeyKey, string(d.Body), 0).Err()
			if err != nil {
				log.Printf("Error al guardar partido con clave '%s' en Valkey: %v", valkeyKey, err)
			} else {
				log.Printf("Partido guardado con clave '%s' en Valkey", valkeyKey)
			}
			cancelWrite()

			// Confirmamos el procesamiento exitoso del mensaje
			d.Ack(false)
		}
	}()

	// Bloquear hasta recibir una senal de parada
	<-stopChan
	log.Println("Deteniendo el consumidor de manera ordenada...")
}

// generateUniqueID genera un string hexadecimal pseudo-aleatorio de 32 caracteres (equivalente a 16 bytes de entropía)
// para evitar colisiones de claves en Valkey cuando se reciben peticiones idénticas en el mismo instante.
func generateUniqueID() string {
	bytes := make([]byte, 16)
	if _, err := rand.Read(bytes); err != nil {
		// En caso de error de entropía, se recurre a la marca de tiempo en nanosegundos
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(bytes)
}
