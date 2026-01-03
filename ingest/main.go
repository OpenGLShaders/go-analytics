package main

import (
	"net/http"
    "context"
    "fmt"
    "log"
	"time"
	"encoding/json"
	"os"

    "github.com/ClickHouse/clickhouse-go/v2"
    "github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/gin-gonic/gin"
)
type Event struct {
	ID   string `json:"id"`
	Type string `json:"type"`
}

var events = []Event{
	{ID: "1", Type: "Hover"},
	{ID: "2", Type: "Click"},
	{ID: "3", Type: "Click"},
}

var (
	conn driver.Conn
	kafkaClient *kgo.Client
)

func writeEvent(router *gin.Engine) *gin.Engine {
	router.POST("/event/add", func(c *gin.Context) {
		var event Event
		if err := c.BindJSON(&event); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		eventJSON, err := json.Marshal(event)
		if err != nil {
			log.Printf("Error marshaling event: %v", err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to serialize event"})
			return
		}

		record := &kgo.Record{
			Key:   []byte(event.ID),
			Value: eventJSON,
			Topic: "events",
		}
		
		ctx := context.Background()
		kafkaClient.Produce(ctx, record, nil)

		c.JSON(http.StatusOK, gin.H{"message": "Event queued successfully", "event": event})
	})
	return router
}

func getEvents(c *gin.Context) {
	c.IndentedJSON(http.StatusOK, events)
}

func main() {
	preCheck()
	initKafka()
	
	go consumeEvents()
	gin.SetMode(gin.ReleaseMode)
	router := gin.New()	
	router = writeEvent(router)
	router.GET("/events", getEvents)

	log.Println("Server starting on localhost:8080")
	router.Run("localhost:8080")
}


func preCheck() {
    var err error
    conn, err = connect()
    if err != nil {
        panic(err)
    }

    ctx := context.Background()
    
    if err := conn.Exec(ctx, `
        CREATE TABLE IF NOT EXISTS events (
            id String,
            type String,
            timestamp DateTime DEFAULT now()
        ) ENGINE = MergeTree()
        ORDER BY (timestamp, id)
    `); err != nil {
        log.Fatalf("Error creating table: %v", err)
    }
    
    log.Println("Events table ready")

    rows, err := conn.Query(ctx, "SELECT name, toString(uuid) as uuid_str FROM system.tables LIMIT 5")
    if err != nil {
        log.Fatal(err)
    }
    defer rows.Close()

    for rows.Next() {
        var name, uuid string
        if err := rows.Scan(&name, &uuid); err != nil {
            log.Fatal(err)
        }
        log.Printf("name: %s, uuid: %s", name, uuid)
    }

    if err := rows.Err(); err != nil {
        log.Fatal(err)
    }

}

func connect() (driver.Conn, error) {
    var (
        ctx       = context.Background()
        conn, err = clickhouse.Open(&clickhouse.Options{
            Addr: []string{"localhost:9000"},
            Auth: clickhouse.Auth{
                Database: "default",
                Username: "default",
                Password: "clickhouse",
            },
            ClientInfo: clickhouse.ClientInfo{
                Products: []struct {
                    Name    string
                    Version string
                }{
                    {Name: "an-example-go-client", Version: "0.1"},
                },
            },
            Debugf: func(format string, v ...interface{}) {
                fmt.Printf(format, v...)
            },
        })
    )

    if err != nil {
        return nil, err
    }

    if err := conn.Ping(ctx); err != nil {
        if exception, ok := err.(*clickhouse.Exception); ok {
            fmt.Printf("Exception [%d] %s \n%s\n", exception.Code, exception.Message, exception.StackTrace)
        }
        return nil, err
    }
    return conn, nil
}

func initKafka() {
	var err error
	hostname, _ := os.Hostname()
	instanceID := fmt.Sprintf("%s-%d", hostname, os.Getpid())
	
	kafkaClient, err = kgo.NewClient(
		kgo.SeedBrokers("localhost:9092"),
		kgo.DefaultProduceTopic("events"),
		kgo.ConsumeTopics("events"),
		kgo.ConsumerGroup("clickhouse-consumer-franz"), 
		kgo.InstanceID(instanceID),  // Unique instance ID to avoid protocol conflicts
		kgo.FetchMinBytes(10e3),     // 10KB
		kgo.FetchMaxBytes(10e7),    // 100MB
		kgo.ProduceRequestTimeout(5*time.Second),
		kgo.RecordDeliveryTimeout(5*time.Second),
	)
	if err != nil {
		log.Fatalf("Error initializing Kafka client: %v", err)
	}
	log.Printf("Kafka client initialized (producer and consumer) with instance ID: %s", instanceID)
}

func consumeEvents() {
	log.Println("Starting Kafka consumer...")
	ctx := context.Background()
	
	const (
		batchSize    = 50000  // Number of events per batch
		flushInterval = 5 * time.Second  // Flush interval
	)
	
	var events []Event
	var batch driver.Batch
	var lastFlush = time.Now()
	
	flushBatch := func() {
		if len(events) == 0 {
			return
		}
		
		if batch == nil {
			var err error
			batch, err = conn.PrepareBatch(ctx, "INSERT INTO events (id, type, timestamp)")
			if err != nil {
				log.Printf("Error preparing batch: %v", err)
				events = nil
				return
			}
		}
		
		for _, event := range events {
			if err := batch.Append(event.ID, event.Type, time.Now()); err != nil {
				log.Printf("Error appending to batch: %v", err)
				continue
			}
		}
		
		if err := batch.Send(); err != nil {
			log.Printf("Error sending batch: %v", err)
		} else {
			log.Printf("Batch sent: %d events", len(events))
		}
		
		events = nil
		batch = nil
		lastFlush = time.Now()
	}

	for {
		// Poll for fetches from Kafka
		fetches := kafkaClient.PollFetches(ctx)
		if fetches.IsClientClosed() {
			log.Println("Kafka client closed")
			flushBatch()
			break
		}
		
		// Log any fetch errors and continue
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, err := range errs {
				if err.Err != nil {
					log.Printf("Error fetching from Kafka: %v", err)
				}
			}
			// Flush any pending events on error
			flushBatch()
			continue
		}
		
		// Iterate over all fetches
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			// Iterate over all records in this partition
			for _, record := range p.Records {
				// Deserialize event
				var event Event
				if err := json.Unmarshal(record.Value, &event); err != nil {
					log.Printf("Error unmarshaling event: %v", err)
					continue
				}

				events = append(events, event)
				
				// Flush if batch size reached
				if len(events) >= batchSize {
					flushBatch()
				}
			}
		})
		
		// Flush if interval elapsed
		if time.Since(lastFlush) >= flushInterval {
			flushBatch()
		}
	}
}