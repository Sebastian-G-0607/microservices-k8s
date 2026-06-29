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

type MatchData struct {
	HomeTeam  string `json:"home_team"`
	AwayTeam  string `json:"away_team"`
	HomeGoals uint32 `json:"home_goals"`
	AwayGoals uint32 `json:"away_goals"`
	Username  string `json:"username"`
	Timestamp string `json:"timestamp"`
}

type silentLogger struct{}

func (l silentLogger) Printf(ctx context.Context, format string, v ...interface{}) {}

func main() {
	redis.SetLogger(silentLogger{})

	rabbitHost := getEnv("RABBITMQ_HOST", "localhost")
	rabbitPort := getEnv("RABBITMQ_PORT", "5672")
	rabbitUser := getEnv("RABBITMQ_DEFAULT_USER", "guest")
	rabbitPass := getEnv("RABBITMQ_DEFAULT_PASS", "guest")
	rabbitQueue := getEnv("RABBITMQ_QUEUE", "matches")

	rabbitURL := fmt.Sprintf("amqp://%s:%s@%s:%s/", rabbitUser, rabbitPass, rabbitHost, rabbitPort)
	log.Printf("Iniciando consumidor de RabbitMQ...")
	log.Printf("Configurando conexion a: amqp://%s:***@%s:%s/", rabbitUser, rabbitHost, rabbitPort)

	valkeyHost := getEnv("VALKEY_HOST", "localhost")
	valkeyPort := getEnv("VALKEY_PORT", "6379")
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

	stopChan := make(chan os.Signal, 1)
	signal.Notify(stopChan, syscall.SIGINT, syscall.SIGTERM)

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-stopChan
		log.Println("Deteniendo el consumidor de manera ordenada...")
		cancel()
	}()

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		rdb := redis.NewClient(&redis.Options{
			Addr:     valkeyAddr,
			Password: valkeyPassword,
			DB:       valkeyDB,
		})

		var valkeyConnected bool
		for {
			select {
			case <-ctx.Done():
				rdb.Close()
				return
			default:
			}
			log.Printf("Conectando a Valkey en %s...", valkeyAddr)
			pingCtx, pingCancel := context.WithTimeout(ctx, 3*time.Second)
			_, err := rdb.Ping(pingCtx).Result()
			pingCancel()
			if err == nil {
				log.Println("Conexion exitosa con Valkey!")
				valkeyConnected = true
				break
			}
			log.Printf("Error al conectar a Valkey: %v. Reintentando en 3 segundos...", err)
			time.Sleep(3 * time.Second)
		}

		if !valkeyConnected {
			rdb.Close()
			continue
		}

		var conn *amqp.Connection
		var err error
		for {
			select {
			case <-ctx.Done():
				rdb.Close()
				return
			default:
			}
			log.Printf("Conectando a RabbitMQ...")
			conn, err = amqp.Dial(rabbitURL)
			if err == nil {
				log.Println("Conexion exitosa con RabbitMQ!")
				break
			}
			log.Printf("Error al conectar a RabbitMQ: %v. Reintentando en 5 segundos...", err)
			time.Sleep(5 * time.Second)
		}

		ch, err := conn.Channel()
		if err != nil {
			log.Printf("Error al abrir un canal de RabbitMQ: %v", err)
			conn.Close()
			rdb.Close()
			time.Sleep(2 * time.Second)
			continue
		}

		_, err = ch.QueueDeclare(
			rabbitQueue,
			true,
			false,
			false,
			false,
			nil,
		)
		if err != nil {
			log.Printf("Error al declarar la cola %s: %v", rabbitQueue, err)
			ch.Close()
			conn.Close()
			rdb.Close()
			time.Sleep(2 * time.Second)
			continue
		}

		err = ch.Qos(1, 0, false)
		if err != nil {
			log.Printf("Error al configurar QoS: %v", err)
			ch.Close()
			conn.Close()
			rdb.Close()
			time.Sleep(2 * time.Second)
			continue
		}

		msgs, err := ch.Consume(
			rabbitQueue,
			"",
			false,
			false,
			false,
			false,
			nil,
		)
		if err != nil {
			log.Printf("Error al registrar consumidor: %v", err)
			ch.Close()
			conn.Close()
			rdb.Close()
			time.Sleep(2 * time.Second)
			continue
		}

		closeChan := conn.NotifyClose(make(chan *amqp.Error))

		log.Printf(" [*] Esperando mensajes en la cola '%s'. Presione CTRL+C para salir.", rabbitQueue)

		loopCtx, cancelLoop := context.WithCancel(ctx)

		go func() {
			defer cancelLoop()
			for d := range msgs {
				var match MatchData
				err := json.Unmarshal(d.Body, &match)
				if err != nil {
					log.Printf("Error al deserializar mensaje: %v. Raw body: %s", err, string(d.Body))
					d.Ack(false)
					continue
				}

				log.Printf("========================================")
				log.Printf("Mensaje Recibido de la Cola RabbitMQ:")
				log.Printf("  Partido:   %s vs %s", match.HomeTeam, match.AwayTeam)
				log.Printf("  Resultado: %d - %d", match.HomeGoals, match.AwayGoals)
				log.Printf("  Usuario:   %s", match.Username)
				log.Printf("  Timestamp: %s", match.Timestamp)
				log.Printf("========================================")

				ctxWrite, cancelWrite := context.WithTimeout(loopCtx, 5*time.Second)

				err = rdb.RPush(ctxWrite, "matches", string(d.Body)).Err()
				if err != nil {
					log.Printf("Error al guardar partido en la lista 'matches' de Valkey: %v", err)
					cancelWrite()
					time.Sleep(2 * time.Second)
					d.Nack(false, true)
					continue
				}
				log.Printf("Partido guardado exitosamente en la lista 'matches' de Valkey")

				valkeyKey := fmt.Sprintf("match:%s:%s:%s", match.Username, match.Timestamp, generateUniqueID())
				err = rdb.Set(ctxWrite, valkeyKey, string(d.Body), 0).Err()
				if err != nil {
					log.Printf("Error al guardar partido con clave '%s' en Valkey: %v", valkeyKey, err)
					cancelWrite()
					time.Sleep(2 * time.Second)
					d.Nack(false, true)
					continue
				}
				log.Printf("Partido guardado con clave '%s' en Valkey", valkeyKey)

				err = rdb.ZAddArgs(ctxWrite, "stats:home_goals:max_by_team", redis.ZAddArgs{
					GT:      true,
					Members: []redis.Z{{Score: float64(match.HomeGoals), Member: match.HomeTeam}},
				}).Err()
				if err != nil {
					log.Printf("Error al guardar max local en Valkey: %v", err)
				}
				err = rdb.ZAddArgs(ctxWrite, "stats:home_goals:min_by_team", redis.ZAddArgs{
					LT:      true,
					Members: []redis.Z{{Score: float64(match.HomeGoals), Member: match.HomeTeam}},
				}).Err()
				if err != nil {
					log.Printf("Error al guardar min local en Valkey: %v", err)
				}
				err = rdb.ZAddArgs(ctxWrite, "stats:away_goals:max_by_team", redis.ZAddArgs{
					GT:      true,
					Members: []redis.Z{{Score: float64(match.AwayGoals), Member: match.AwayTeam}},
				}).Err()
				if err != nil {
					log.Printf("Error al guardar max visitante en Valkey: %v", err)
				}
				err = rdb.ZAddArgs(ctxWrite, "stats:away_goals:min_by_team", redis.ZAddArgs{
					LT:      true,
					Members: []redis.Z{{Score: float64(match.AwayGoals), Member: match.AwayTeam}},
				}).Err()
				if err != nil {
					log.Printf("Error al guardar min visitante en Valkey: %v", err)
				}

				err = rdb.ZIncrBy(ctxWrite, "stats:home_goals:frequencies", 1, strconv.Itoa(int(match.HomeGoals))).Err()
				if err != nil {
					log.Printf("Error al incrementar frecuencia de goles local: %v", err)
				}
				err = rdb.ZIncrBy(ctxWrite, "stats:away_goals:frequencies", 1, strconv.Itoa(int(match.AwayGoals))).Err()
				if err != nil {
					log.Printf("Error al incrementar frecuencia de goles visitante: %v", err)
				}

				if match.HomeGoals > match.AwayGoals {
					err = rdb.ZIncrBy(ctxWrite, "stats:team_wins", 1, match.HomeTeam).Err()
					if err != nil {
						log.Printf("Error al incrementar victorias de local: %v", err)
					}
				} else if match.AwayGoals > match.HomeGoals {
					err = rdb.ZIncrBy(ctxWrite, "stats:team_wins", 1, match.AwayTeam).Err()
					if err != nil {
						log.Printf("Error al incrementar victorias de visitante: %v", err)
					}
				}

				err = rdb.ZIncrBy(ctxWrite, "stats:user_predictions", 1, match.Username).Err()
				if err != nil {
					log.Printf("Error al incrementar predicciones de usuario: %v", err)
				}

				err = rdb.ZIncrBy(ctxWrite, "stats:team_predictions", 1, match.HomeTeam).Err()
				if err != nil {
					log.Printf("Error al incrementar total predicciones local: %v", err)
				}
				err = rdb.ZIncrBy(ctxWrite, "stats:team_predictions", 1, match.AwayTeam).Err()
				if err != nil {
					log.Printf("Error al incrementar total predicciones visitante: %v", err)
				}

				matchJSON, _ := json.Marshal(match)
				rdb.RPush(ctxWrite, fmt.Sprintf("team:%s:predictions", match.HomeTeam), string(matchJSON))
				rdb.LTrim(ctxWrite, fmt.Sprintf("team:%s:predictions", match.HomeTeam), -100, -1)
				rdb.RPush(ctxWrite, fmt.Sprintf("team:%s:predictions", match.AwayTeam), string(matchJSON))
				rdb.LTrim(ctxWrite, fmt.Sprintf("team:%s:predictions", match.AwayTeam), -100, -1)

				cancelWrite()
				d.Ack(false)
			}
		}()

		select {
		case <-loopCtx.Done():
			log.Println("El loop del consumidor terminó (posible pérdida de conexión/canal). Reconfigurando...")
		case amqpErr := <-closeChan:
			log.Printf("Conexión con RabbitMQ cerrada: %v. Intentando reconectar...", amqpErr)
		case <-ctx.Done():
			log.Println("Apagando conexiones...")
		}

		cancelLoop()
		ch.Close()
		conn.Close()
		rdb.Close()

		time.Sleep(2 * time.Second)
	}
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func generateUniqueID() string {
	bytes := make([]byte, 16)
	if _, err := rand.Read(bytes); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(bytes)
}
