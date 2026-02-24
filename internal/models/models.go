package models

import "time"

type SearchRequest struct {
	ChatID          int64  `json:"chat_id"`
	Origin          string `json:"origin"`      
	OriginName      string `json:"origin_name"`    
	Destination     string `json:"destination"`      
	DestinationName string `json:"destination_name"` 
	DepartureDate   string `json:"departure_date"`   
	Airline         string `json:"airline"`          
	Direct          bool   `json:"direct"`  
	Duration int `json:"duration"` 
	SubscriptionID int   `json:"subscription_id,omitempty"`       
}

type PriceUpdate struct {
	ChatID          int64     `json:"chat_id"`
	Origin          string    `json:"origin"`
	OriginName      string    `json:"origin_name"`
	Destination     string    `json:"destination"`
	DestinationName string    `json:"destination_name"`
	Price           float64   `json:"price"`
	Airline         string    `json:"airline"`
	DepartureDate   string    `json:"departure_date"`
	Transfers       int       `json:"transfers"`
	Link            string    `json:"link"`
	IsFallback      bool      `json:"is_fallback"`
	UpdatedAt       time.Time `json:"updated_at"`
	Duration int `json:"duration"`  
	NotFound bool `json:"not_found"`      

	SubscriptionID int `json:"subscription_id,omitempty"`
	
}