package config

import (
	"log"
	"sync"

	"github.com/ilyakaznacheev/cleanenv"
	"github.com/joho/godotenv"
)

type Config struct {
	IsDebug  bool   `env:"IS_DEBUG" env-default:"false"`
	Port     string `env:"HTTP_PORT" env-default:":8080"`
	Postgres struct {
		URL string `env:"DB_URL" env-required:"true"`
	}
	Kafka struct {
		Broker string `env:"KAFKA_BROKER" env-required:"true"`
		Topic  string `env:"KAFKA_TOPIC" env-default:"raw-prices"`
		SearchTopic string `env:"KAFKA_SEARCH_TOPIC" env-default:"search-requests"`
	}
	Telegram struct {
        Token string `env:"TELEGRAM_BOT_TOKEN" env-default:""`
    }
	TravelpayoutsToken string `env:"TRAVELPAYOUTS_TOKEN" env-default:""`
}

var instance *Config
var once sync.Once

func GetConfig() *Config {
    once.Do(func() {
        instance = &Config{}

        _ = godotenv.Load()

		if err := cleanenv.ReadEnv(instance); err != nil {
			log.Fatalf("Ошибка чтения переменных окружения: %v", err)
		}
        
    })
    return instance
}
