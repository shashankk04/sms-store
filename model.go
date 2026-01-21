package main

type SmsEvent struct {
	EventId     string `json:"eventId" bson:"eventId"`
	PhoneNumber string `json:"phoneNumber" bson:"phoneNumber"`
	Message     string `json:"message" bson:"message"`
	Status      string `json:"status" bson:"status"`
	Timestamp   string `json:"timestamp" bson:"timestamp"`
}
