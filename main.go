package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"

	"github.com/segmentio/kafka-go"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
)

func main() {
	collection := connectMongo()

	go startKafkaConsumer(collection)
	startHttpServer(collection)
}
func startKafkaConsumer(collection *mongo.Collection) {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"127.0.0.1:9092"},
		Topic:   "sms-events",
		GroupID: "sms-store-group",
	})

	fmt.Println("Kafka consumer started...")

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Println("Kafka read error:", err)
			continue
		}

		var event SmsEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			log.Println("JSON unmarshal error:", err)
			continue
		}

		_, err = collection.InsertOne(context.Background(), event)
		if err != nil {
			log.Println("Mongo insert error:", err)
			continue
		}

		fmt.Println("Stored SMS event:", event.EventId)
	}
}

func startHttpServer(collection *mongo.Collection) {
	http.HandleFunc("/events", func(w http.ResponseWriter, r *http.Request) {
		phone := r.URL.Query().Get("phoneNumber")
		if phone == "" {
			http.Error(w, "phoneNumber query param required", http.StatusBadRequest)
			return
		}

		cursor, err := collection.Find(
			context.Background(),
			bson.M{"phoneNumber": phone},
		)
		if err != nil {
			http.Error(w, "database error", http.StatusInternalServerError)
			return
		}
		defer cursor.Close(context.Background())

		var events []SmsEvent
		if err := cursor.All(context.Background(), &events); err != nil {
			http.Error(w, "decode error", http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(events)
	})

	fmt.Println("HTTP server started on :8081")
	log.Fatal(http.ListenAndServe(":8081", nil))
}
