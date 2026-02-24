package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"
	"strconv"
	

	"github.com/ambdasha/price-monitor/internal/config"
	"github.com/ambdasha/price-monitor/internal/models"
	"github.com/ambdasha/price-monitor/internal/db"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api/v5"
	"github.com/jackc/pgx/v5"
	"github.com/segmentio/kafka-go"
	
)

var lastRequests = make(map[int64]models.SearchRequest)

func parseHumanRequest(text string, chatID int64) (models.SearchRequest, error) {
	words := strings.Fields(text)
	if len(words) < 3 {
		return models.SearchRequest{}, fmt.Errorf("Мало данных. Пиши, например: Москва Сочи 15.03")
	}

	origin, _ := getPlaceInfo(words[0])
	dest, _ := getPlaceInfo(words[1])

	if origin.Code == "" || dest.Code == "" {
		return models.SearchRequest{}, fmt.Errorf("Не удалось найти такой город")
	}


	t, err := time.Parse("02.01.2006", words[2])
	if err != nil {
		t, err = time.Parse("02.01", words[2])
		if err == nil {
			now := time.Now()
			t = time.Date(now.Year(), t.Month(), t.Day(), 0, 0, 0, 0, now.Location())
		}
	}
	if err != nil || t.Before(time.Now().Truncate(24*time.Hour)) {
		return models.SearchRequest{}, fmt.Errorf("Ошибка в дате или она уже прошла")
	}

	req := models.SearchRequest{
		ChatID:          chatID,
		Origin:          origin.Code,
		OriginName:      origin.Name,
		Destination:     dest.Code,
		DestinationName: dest.Name,
		DepartureDate:   t.Format("2006-01-02"),
	}

	for _, w := range words[3:] {
		w = strings.ToLower(w)
		if w == "прямой" {
			req.Direct = true
		}
		if len(w) == 2 {
			req.Airline = strings.ToUpper(w)
		}
	}
	return req, nil
}

type PlaceInfo struct{ Code, Name string }

func getPlaceInfo(query string) (PlaceInfo, error) {

	apiURL := fmt.Sprintf("https://autocomplete.travelpayouts.com/places2?term=%s&locale=ru&types[]=city", url.QueryEscape(query))
	resp, err := http.Get(apiURL)
	if err != nil {
		return PlaceInfo{}, err
	}

	defer resp.Body.Close()

	var res []struct{ Code, Name string }
	body, _ := io.ReadAll(resp.Body)
	json.Unmarshal(body, &res)
	if len(res) > 0 {
		return PlaceInfo{res[0].Code, res[0].Name}, nil
	}
	return PlaceInfo{}, nil

}

func handleCallback(ctx context.Context, db *pgx.Conn, bot *tgbotapi.BotAPI, cb *tgbotapi.CallbackQuery) {
	chatID := cb.Message.Chat.ID
	msgID := cb.Message.MessageID

	var lastMsgID int
	err := db.QueryRow(ctx,
		"SELECT last_track_message_id FROM chat_state WHERE chat_id=$1",
		chatID,
	).Scan(&lastMsgID)

	if err != nil || lastMsgID == 0 || msgID != lastMsgID {
			bot.Request(tgbotapi.NewCallback(cb.ID, "Эта кнопка неактивна. Используйте кнопку в последнем сообщении"))
		return
	}

	if strings.HasPrefix(cb.Data, "unsub_") {
    chatID := cb.Message.Chat.ID
    idStr := strings.TrimPrefix(cb.Data, "unsub_")
    subID, err := strconv.Atoi(idStr)
    if err != nil {
        bot.Send(tgbotapi.NewCallback(cb.ID, "Неверный ID подписки"))
        return
    }

    tag, err := db.Exec(ctx,
        "DELETE FROM subscriptions WHERE id=$1 AND chat_id=$2",
        subID, chatID,
    )
    if err != nil {
        bot.Send(tgbotapi.NewCallback(cb.ID, "Ошибка удаления"))
        return
    }
    if tag.RowsAffected() == 0 {
        bot.Send(tgbotapi.NewCallback(cb.ID, "Подписка не найдена"))
        return
    }

    bot.Send(tgbotapi.NewCallback(cb.ID, "Подписка удалена"))
    return
}
	
	if cb.Data == "track" {
		
		req, ok := lastRequests[chatID]
		if !ok {
			bot.Request(tgbotapi.NewCallback(cb.ID, "Данные устарели. Повторите поиск "))
			return
		}

		query := `
			INSERT INTO subscriptions (chat_id, origin_code, origin_name, destination_code, destination_name, departure_date, airline, direct, last_price)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
			ON CONFLICT (chat_id, origin_code, destination_code, departure_date)
			DO UPDATE SET airline = EXCLUDED.airline, direct = EXCLUDED.direct,
					origin_name = EXCLUDED.origin_name, destination_name = EXCLUDED.destination_name`

		_, err := db.Exec(ctx, query,
			req.ChatID, req.Origin, req.OriginName,
			req.Destination, req.DestinationName,
			req.DepartureDate,
			req.Airline, req.Direct,
			0,
		)

		if err != nil {
			log.Printf("Ошибка сохранения подписки: %v", err)
			bot.Request(tgbotapi.NewCallback(cb.ID, "Ошибка сохранения "))
		} else {
			bot.Request(tgbotapi.NewCallback(cb.ID, "Подписка активирована "))
			bot.Send(tgbotapi.NewMessage(chatID, fmt.Sprintf(" Если цена на рейс %s -> %s упадет, я сразу напишу.", req.OriginName, req.DestinationName)))
		}
	}
}
func main() {
	cfg := config.GetConfig()

	db.RunMigrations(cfg.Postgres.URL)

	db, err := pgx.Connect(context.Background(), cfg.Postgres.URL)
	if err != nil {
		log.Fatalf("Не удалось подключиться к БД: %v", err)
	}
	defer db.Close(context.Background())
	
	bot, err := tgbotapi.NewBotAPI(cfg.Telegram.Token)
	if err != nil {
		log.Panic(err)
	}
	

	writer := &kafka.Writer{
		Addr:     kafka.TCP(cfg.Kafka.Broker),
		Topic:    cfg.Kafka.SearchTopic,
		Balancer: &kafka.LeastBytes{},
	}

	log.Println("Бот запущен ")

	u := tgbotapi.NewUpdate(0)
	updates := bot.GetUpdatesChan(u)

	for update := range updates {
        if update.CallbackQuery != nil {
            handleCallback(context.Background(), db, bot, update.CallbackQuery)
            continue
        }

        if update.Message == nil {
            continue
        }
		var kbRows [][]tgbotapi.InlineKeyboardButton
        if update.Message.IsCommand() {
            switch update.Message.Command() {
            case "start":
                bot.Send(tgbotapi.NewMessage(update.Message.Chat.ID, 
                    "Привет! Напиши маршрут и дату, например: `Москва Сочи 25.05`"))
                
            case "list":

                rows, err := db.Query(context.Background(),
					"SELECT id, COALESCE(origin_name,''), COALESCE(destination_name,''), departure_date, last_price FROM subscriptions WHERE chat_id = $1 ORDER BY created_at DESC",
					update.Message.Chat.ID,
				)
				if err != nil {
					log.Printf("/list: ошибка запроса: %v", err)
					_, _ = bot.Send(tgbotapi.NewMessage(update.Message.Chat.ID, "Не удалось получить подписки. Попробуйте позже."))
					break
				}
                response := "Ваши подписки:\n\n"
                hasSubs := false

                for rows.Next() {
					hasSubs = true
					var id int
					var origin, dest string
					var depDate time.Time
					var price float64
					if err := rows.Scan(&id, &origin, &dest, &depDate, &price); err != nil {
						log.Printf("/list: ошибка scan: %v", err)
						continue
					}
					btnText := fmt.Sprintf("Отписаться: %s→%s %s (ID %d)",
						origin, dest, depDate.Format("02.01"), id,
					)
					kbRows = append(kbRows,
						tgbotapi.NewInlineKeyboardRow(
							tgbotapi.NewInlineKeyboardButtonData(btnText, fmt.Sprintf("unsub_%d", id)),
						),
					)

					dateStr := depDate.Format("02.01.2006")
					priceStr := "ещё нет данных"
					if price > 0 {
						priceStr = fmt.Sprintf("последняя цена: %.0f руб.", price)
					}
					response += fmt.Sprintf(" %s -> %s\n %s\n %s\n \n", origin, dest, dateStr, priceStr)
				}
				rows.Close()
				if err := rows.Err(); err != nil {
					log.Printf("/list: ошибка rows: %v", err)
				}

				if !hasSubs {
					_, _ = bot.Send(tgbotapi.NewMessage(update.Message.Chat.ID, "У вас нет активных подписок."))
				} else {
					msg := tgbotapi.NewMessage(update.Message.Chat.ID, response)
					if len(kbRows) > 0 {
						msg.ReplyMarkup = tgbotapi.NewInlineKeyboardMarkup(kbRows...)
					}
					_, err := bot.Send(msg)
					if err != nil {
						log.Printf("/list: ошибка отправки: %v", err)
					}
				}
			}
            continue 
        }

        req, err := parseHumanRequest(update.Message.Text, update.Message.Chat.ID)
        if err != nil {
            bot.Send(tgbotapi.NewMessage(update.Message.Chat.ID, err.Error()))
            continue
        }

        lastRequests[update.Message.Chat.ID] = req
        msgBytes, _ := json.Marshal(req)
        writer.WriteMessages(context.Background(), kafka.Message{Value: msgBytes})

        bot.Send(tgbotapi.NewMessage(update.Message.Chat.ID,
            fmt.Sprintf("Ищем билеты %s -> %s на %s...", req.OriginName, req.DestinationName, req.DepartureDate)))
    }
}