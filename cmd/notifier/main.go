package main

import (
	"encoding/json"
	"log"
	"net/http"
	"sync"
	"context"
	"fmt"
	"time"
	"os/signal"
	"syscall"
	"os"

	"github.com/ambdasha/price-monitor/internal/config"
	"github.com/ambdasha/price-monitor/internal/models"
	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
	"github.com/segmentio/kafka-go"
	"github.com/jackc/pgx/v5"

)

var (
	airlineCache = make(map[string]string)
	cacheMutex   sync.RWMutex
)

func loadAirlines() {
	log.Println("Загружаю справочник авиакомпаний...")
	resp, err := http.Get("https://api.travelpayouts.com/data/ru/airlines.json")
	if err != nil {
		log.Printf("Не удалось загрузить авиакомпании: %v", err)
		return
	}
	defer resp.Body.Close()

	var data []struct {
		Code string `json:"code"`
		Name string `json:"name"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&data); err != nil {
		log.Printf("Ошибка парсинга справочника: %v", err)
		return
	}

	cacheMutex.Lock()
	for _, a := range data {
		if a.Name != "" {
			airlineCache[a.Code] = a.Name
		}
	}
	cacheMutex.Unlock()
	log.Printf("Загружено %d авиакомпаний", len(airlineCache))
}


func formatDate(rawDate string) string {
	t, err := time.Parse(time.RFC3339, rawDate)
	if err != nil {
		return rawDate
	}
	months := []string{"", "января", "февраля", "марта", "апреля", "мая", "июня", "июля", "августа", "сентября", "октября", "ноября", "декабря"}
	return fmt.Sprintf("%d %s в %02d:%02d", t.Day(), months[t.Month()], t.Hour(), t.Minute())
}

func formatDuration(mins int) string {
	h := mins / 60
	m := mins % 60
	if h > 0 {
		return fmt.Sprintf("%d ч. %d мин.", h, m)
	}
	return fmt.Sprintf("%d мин.", m)
}

func getAirlineName(code string) string {
	cacheMutex.RLock()
	defer cacheMutex.RUnlock()

	if name, ok := airlineCache[code]; ok {
		return name 
	}
	return "Рейс " + code 
}

func sendTicket(bot *tgbotapi.BotAPI, conn *pgx.Conn, ctx context.Context, ticket models.PriceUpdate) {
	if ticket.NotFound {
		text := fmt.Sprintf(
			"Билетов не нашлось.\n\nМаршрут: %s -> %s\nДанных на эти даты сейчас нет (рейсы могут быть еще не открыты).",
			ticket.OriginName, ticket.DestinationName,
		)
		msg := tgbotapi.NewMessage(ticket.ChatID, text)
		if _, err := bot.Send(msg); err != nil {
			log.Printf("Telegram send error (notfound): %v", err)
		}
		return
	}

	header := "Лучшая цена найдена!"
	if ticket.IsFallback {
		header = "Прямых рейсов (или этой компании) нет, но вот самый дешевый:"
	}

	transfersText := "Прямой рейс"
	if ticket.Transfers > 0 {
		transfersText = fmt.Sprintf("количество пересадок: %d", ticket.Transfers)
	}

	text := fmt.Sprintf(
		"%s\n\n%s -> %s\nЦена: %.0f ₽\nВылет: %s\nВ пути: %s\nРейс: %s (%s)",
		header,
		ticket.OriginName, ticket.DestinationName,
		ticket.Price,
		formatDate(ticket.DepartureDate),
		formatDuration(ticket.Duration),
		getAirlineName(ticket.Airline),
		transfersText,
	)

	msg := tgbotapi.NewMessage(ticket.ChatID, text)

	row := []tgbotapi.InlineKeyboardButton{
		tgbotapi.NewInlineKeyboardButtonURL("Купить", ticket.Link),
	}
	if ticket.SubscriptionID > 0 {
		row = append(row, tgbotapi.NewInlineKeyboardButtonData("Отписаться", fmt.Sprintf("unsub_%d", ticket.SubscriptionID)))
	} else {
		row = append(row, tgbotapi.NewInlineKeyboardButtonData("Следить за ценой", "track"))
	}
	msg.ReplyMarkup = tgbotapi.NewInlineKeyboardMarkup(tgbotapi.NewInlineKeyboardRow(row...))

	sent, err := bot.Send(msg)
if err != nil {
    log.Printf("Telegram send error: %v", err)
    return
}

if ticket.SubscriptionID <= 0 && !ticket.NotFound {
    _, e := conn.Exec(ctx, `
        INSERT INTO chat_state(chat_id, last_track_message_id)
        VALUES ($1, $2)
        ON CONFLICT (chat_id) DO UPDATE
        SET last_track_message_id = EXCLUDED.last_track_message_id
    `, ticket.ChatID, sent.MessageID)
    if e != nil {
        log.Printf("DB error updating chat_state: %v", e)
    }
}
}


func main() {
	cfg := config.GetConfig()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	bot, err := tgbotapi.NewBotAPI(cfg.Telegram.Token)
	if err != nil {
		log.Fatal(err)
	}

	conn, err := pgx.Connect(context.Background(), cfg.Postgres.URL)
    if err != nil {
        log.Fatalf("Ошибка подключения к БД: %v", err)
    }
    defer conn.Close(context.Background())

	loadAirlines()

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{cfg.Kafka.Broker},
		Topic:   cfg.Kafka.Topic,
		GroupID: "notifier-group",
	})

	log.Println("Notifier запущен ")

	for {
		m, err := reader.ReadMessage(ctx)
		if err != nil {
			log.Printf("Ошибка чтения Kafka: %v", err)
			continue
		}

		var ticket models.PriceUpdate
		if err := json.Unmarshal(m.Value, &ticket); err != nil {
			log.Printf("Ошибка парсинга JSON: %v", err)
			continue
		}
		if ticket.SubscriptionID <= 0 {
			sendTicket(bot,conn, ctx, ticket)
			continue
		}

		if ticket.SubscriptionID > 0 {
			var lastPrice float64

			err := conn.QueryRow(ctx,
				"SELECT last_price FROM subscriptions WHERE id = $1", ticket.SubscriptionID,
			).Scan(&lastPrice)
			if err != nil {
				log.Printf("Подписка %d не найдена в БД (возможно, удалена): %v", ticket.SubscriptionID, err)
				continue
			}
			if ticket.NotFound || ticket.Price <= 0 {
				continue
			}
			if lastPrice == 0 {
				_, _ = conn.Exec(ctx,
					"UPDATE subscriptions SET last_price = $1 WHERE id = $2",
					ticket.Price, ticket.SubscriptionID,
				)
				log.Printf("Базовая цена сохранена %d: %.0f", ticket.SubscriptionID, ticket.Price)
				sendTicket(bot,conn, ctx, ticket)
				continue
			}

			if ticket.Price < lastPrice {
				log.Printf("ЦЕНА УПАЛА %d: было %.0f, стало %.0f", ticket.SubscriptionID, lastPrice, ticket.Price)
				_, _ = conn.Exec(ctx,
					"UPDATE subscriptions SET last_price = $1 WHERE id = $2",
					ticket.Price, ticket.SubscriptionID,
				)
				sendTicket(bot,conn, ctx, ticket)
			} else {
				log.Printf("Цена не упала %d: было %.0f, стало %.0f (молчим)", ticket.SubscriptionID, lastPrice, ticket.Price)
			}

		}
	}
}
