package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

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

//выбор нужного билета из ответа API
func processAndSend(writer *kafka.Writer, req models.SearchRequest, apiData AviasalesResponse) {
	ctx := context.Background()

	if len(apiData.Data) == 0 {
		notFoundSignal := models.PriceUpdate{
			ChatID:          req.ChatID,
			OriginName:      req.OriginName,
			DestinationName: req.DestinationName,
			NotFound:        true, 
			SubscriptionID: req.SubscriptionID,
		}
		b, _ := json.Marshal(notFoundSignal)
		writer.WriteMessages(ctx, kafka.Message{Value: b})
		return
	}

	var bestMatch *models.PriceUpdate
	var bestOverall *models.PriceUpdate

	for _, t := range apiData.Data {
		if bestOverall == nil || t.Price < bestOverall.Price {
			bestOverall = &models.PriceUpdate{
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
		}

		if req.Direct && t.Transfers > 0 {
			continue 
		}

		if req.Airline != "" && !strings.EqualFold(t.Airline, req.Airline) {
			continue
		}

		if bestMatch == nil || t.Price < bestMatch.Price {
			bestMatch = &models.PriceUpdate{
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
		}
	}

	finalTicket := bestMatch
	if finalTicket == nil {
		if req.SubscriptionID > 0 {
			notFoundSignal := models.PriceUpdate{
				ChatID:          req.ChatID,
				OriginName:      req.OriginName,
				DestinationName: req.DestinationName,
				NotFound:        true,
				SubscriptionID:  req.SubscriptionID,
			}
			b, _ := json.Marshal(notFoundSignal)
			writer.WriteMessages(ctx, kafka.Message{Value: b})
			return
		}

		if bestOverall != nil {
			bestOverall.IsFallback = true
			finalTicket = bestOverall
		}
	}

	b, _ := json.Marshal(finalTicket)
	writer.WriteMessages(context.Background(), kafka.Message{Value: b})
}


func main() {
	cfg := config.GetConfig()
	
	httpClient := &http.Client{Timeout: 7 * time.Second}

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


		reqCtx, cancel := context.WithTimeout(context.Background(), 7*time.Second) 
		httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodGet, apiURL, nil)
		if err != nil {
			cancel()
			log.Printf("HTTP request build error: %v", err)
			continue
		}

		resp, err := httpClient.Do(httpReq) 
		if err != nil {
			cancel()
			log.Printf("HTTP error: %v", err)
			continue
		}

		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()

		cancel()
		
		if readErr != nil {
			log.Printf("HTTP read error: %v", readErr)
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 { 
			log.Printf("HTTP bad status: %d body=%s", resp.StatusCode, string(body))
			continue
		}

		var apiData AviasalesResponse
		if err := json.Unmarshal(body, &apiData); err != nil { 
			log.Printf("JSON unmarshal error: %v", err)
			continue
		}

		processAndSend(writer, req, apiData)
	}
}

