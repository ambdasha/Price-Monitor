package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"

	"github.com/ambdasha/price-monitor/internal/config"
	"github.com/ambdasha/price-monitor/internal/models"
	"github.com/segmentio/kafka-go"
)

type AviasalesResponse struct {
	Success bool `json:"success"`

	Data    []struct {
		Origin      string  `json:"origin"`
		Destination string  `json:"destination"`
		Airline     string  `json:"airline"`
		Price       float64 `json:"price"`
		Transfers   int     `json:"transfers"`
		DepartureAt string  `json:"departure_at"`
		Link        string  `json:"link"`
		Duration    int     `json:"duration"`
	} `json:"data"`

}


func processAndSend(writer *kafka.Writer, req models.SearchRequest, apiData AviasalesResponse) {
	ctx := context.Background()

	if len(apiData.Data) == 0 {
		notFoundSignal := models.PriceUpdate{
			ChatID:          req.ChatID,
			OriginName:      req.OriginName,
			DestinationName: req.DestinationName,
			NotFound:        true, 
		}
		b, _ := json.Marshal(notFoundSignal)
		writer.WriteMessages(ctx, kafka.Message{Value: b})
		return
	}

	var finalTicket *models.PriceUpdate

	for _, t := range apiData.Data {
		if req.Direct && t.Transfers > 0 {
			continue 
		}

		if req.Airline != "" && !strings.EqualFold(t.Airline, req.Airline) {
			continue
		}

		finalTicket = &models.PriceUpdate{
			ChatID:          req.ChatID,
			Origin:          t.Origin,
			OriginName:      req.OriginName,      
			Destination:     t.Destination,
			DestinationName: req.DestinationName, 
			Price:           t.Price,
			Airline:         t.Airline,
			DepartureDate:   t.DepartureAt,
			Transfers:       t.Transfers,
			Duration:        t.Duration, 
			Link:            "https://www.aviasales.ru" + t.Link,
			SubscriptionID:  req.SubscriptionID,

		}
		break
	}

	if finalTicket == nil {
		best := apiData.Data[0]
		finalTicket = &models.PriceUpdate{
			ChatID:          req.ChatID,
			OriginName:      req.OriginName,
			DestinationName: req.DestinationName,
			Price:           best.Price,
			Airline:         best.Airline,
			DepartureDate:   best.DepartureAt,
			Transfers:       best.Transfers,
			Duration:        best.Duration,
			Link:            "https://www.aviasales.ru" + best.Link,
			IsFallback:      true,
			
		}
	}

	b, _ := json.Marshal(finalTicket)
	writer.WriteMessages(context.Background(), kafka.Message{Value: b})
}


func main() {
	cfg := config.GetConfig()

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{cfg.Kafka.Broker},
		Topic:   cfg.Kafka.SearchTopic,
		GroupID: "collector-group",
	})

	defer reader.Close()

	writer := &kafka.Writer{
		Addr:     kafka.TCP(cfg.Kafka.Broker),
		Topic:    cfg.Kafka.Topic,
		Balancer: &kafka.LeastBytes{},
	}
	defer writer.Close()

	log.Println("Collector запущен ")

	for {
		m, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Printf("Ошибка Kafka: %v", err)
			continue
		}

		var req models.SearchRequest
		json.Unmarshal(m.Value, &req)

		apiURL := fmt.Sprintf(
			"https://api.travelpayouts.com/aviasales/v3/prices_for_dates?origin=%s&destination=%s&departure_at=%s&token=%s&currency=rub&unique=false",
			req.Origin, req.Destination, req.DepartureDate, cfg.TravelpayoutsToken,
		)

		resp, err := http.Get(apiURL)
		if err != nil { continue }
		
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		var apiData AviasalesResponse
		json.Unmarshal(body, &apiData)

		processAndSend(writer, req, apiData)
	}
}

