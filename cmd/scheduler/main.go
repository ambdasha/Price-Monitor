//парсер сообщений
package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ambdasha/price-monitor/internal/config"
	"github.com/ambdasha/price-monitor/internal/models"

	"github.com/jackc/pgx/v5"
	"github.com/segmentio/kafka-go"
)

func main() {
	cfg := config.GetConfig()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	conn, err := pgx.Connect(ctx, cfg.Postgres.URL)
	if err != nil {
		log.Fatalf("Ошибка подключения к базе данный: %v", err)
	}
	defer conn.Close(context.Background())

	writer := &kafka.Writer{
		Addr:     kafka.TCP(cfg.Kafka.Broker),
		Topic:    cfg.Kafka.SearchTopic,
		Balancer: &kafka.LeastBytes{},
	}
	defer writer.Close()

	log.Println("Парсер сообщений запущен")

	runOnce := func() {
		log.Println("проверка на наличие подписок на мониторинг цен ")

		rows, err := conn.Query(ctx,
			"SELECT id, chat_id, origin_code, COALESCE(origin_name,''), destination_code, COALESCE(destination_name,''), departure_date, COALESCE(airline,''), COALESCE(direct,false) FROM subscriptions WHERE departure_date >= CURRENT_DATE",
		)
		if err != nil {
			log.Printf("Ошибка запроса к БД: %v", err)
			return
		}
		count := 0
		for rows.Next() {
			var req models.SearchRequest
			var depDate time.Time
			var id int

			err := rows.Scan(
				&id, &req.ChatID, &req.Origin, &req.OriginName,
				&req.Destination, &req.DestinationName,
				&depDate, &req.Airline, &req.Direct,
			)
			if err != nil {
				log.Printf("Ошибка сканирования строки: %v", err)
				continue
			}
			req.SubscriptionID = id
			req.DepartureDate = depDate.Format("2006-01-02")

			msgBytes, err := json.Marshal(req)
			if err != nil {
				log.Printf("Ошибка marshal: %v", err)
				continue
			}
			err = writer.WriteMessages(ctx, kafka.Message{
				Value: msgBytes,
			})
			if err != nil {
				log.Printf("Ошибка отправки в Kafka: %v", err)
			}
			count++
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			log.Printf("Ошибка итерации rows: %v", err)
		}

		log.Printf("Отправлено запросов на поиск: %d", count)

	}

	runOnce()

	ticker := time.NewTicker(1 * time.Hour)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Println("Scheduler остановлен")
			return
		case <-ticker.C:
			runOnce()
		}
	}

}
