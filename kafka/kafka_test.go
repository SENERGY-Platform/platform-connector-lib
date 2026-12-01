package kafka

import (
	"context"
	"fmt"
	"log"
	"sync"
	"testing"
	"time"

	"github.com/SENERGY-Platform/device-repository/v3/lib/tests/docker"
)

func TestProducer_Produce(t *testing.T) {
	wg := &sync.WaitGroup{}
	defer wg.Wait()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	kafkaUrl, err := docker.Kafka(ctx, wg)
	if err != nil {
		t.Error(err)
		return
	}

	time.Sleep(2 * time.Second)

	err = InitTopic(kafkaUrl, nil, "test")
	if err != nil {
		t.Error(err)
		return
	}

	err = InitTopic(kafkaUrl, nil, "test2")
	if err != nil {
		t.Error(err)
		return
	}

	result := [][]byte{}

	time.Sleep(1 * time.Second)

	err = NewConsumer(ctx, ConsumerConfig{
		KafkaUrl: kafkaUrl,
		GroupId:  "test",
		Topic:    "test",
		MinBytes: 0,
		MaxBytes: 0,
		MaxWait:  0,
	}, func(topic string, msg []byte, t time.Time) error {
		result = append(result, msg)
		return nil
	}, func(err error) {
		t.Error(err)
	})

	time.Sleep(1 * time.Second)

	producer, err := PrepareProducer(ctx, kafkaUrl, true, true, 2, 1, true)
	if err != nil {
		t.Error(err)
		return
	}
	log.Println("produce 1")
	err = producer.Produce("test", "msg1")
	if err != nil {
		t.Error(err)
		return
	}
	log.Println("produce 2")
	err = producer.Produce("test", "msg2")
	if err != nil {
		t.Error(err)
		return
	}
	log.Println("produce 3")
	err = producer.Produce("test2", "msg3")
	if err != nil {
		t.Error(err)
		return
	}
	log.Println("produced")

	time.Sleep(5 * time.Second)

	if len(result) != 2 {
		t.Error(len(result))
	}

	if len(result) > 0 && string(result[0]) != "msg1" {
		t.Error(string(result[0]))
	}
}

func TestProducer_ProduceToUnknownTopic(t *testing.T) {
	wg := &sync.WaitGroup{}
	defer wg.Wait()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	kafkaUrl, err := docker.Kafka(ctx, wg)
	if err != nil {
		t.Error(err)
		return
	}

	time.Sleep(2 * time.Second)

	//no InitTopic() and InitTopics:false, so the broker has to create the topic on
	//produce, which is what the sarama producer relied on
	producer, err := PrepareProducerWithConfig(ctx, kafkaUrl, Config{
		Sync:              true,
		SyncIdempotent:    true,
		PartitionNum:      1,
		ReplicationFactor: 1,
		InitTopics:        false,
	})
	if err != nil {
		t.Error(err)
		return
	}

	err = producer.Produce("topic-that-does-not-exist-yet", "msg")
	if err != nil {
		t.Error(err)
		return
	}
}

// TestProducer_ProduceToNewTopicsConcurrently publishes to several topics that
// do not exist yet from one goroutine each, which is what a connector does when
// a fresh environment starts sending for the first time. With InitTopics the
// produce path records every topic it created in the producer, so an
// unsynchronized bookkeeping map turns this into a concurrent map access: `go
// test -race` reports the data race, and without the race detector Go can end
// the process with "fatal error: concurrent map writes".
func TestProducer_ProduceToNewTopicsConcurrently(t *testing.T) {
	wg := &sync.WaitGroup{}
	defer wg.Wait()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	kafkaUrl, err := docker.Kafka(ctx, wg)
	if err != nil {
		t.Error(err)
		return
	}

	time.Sleep(2 * time.Second)

	producer, err := PrepareProducerWithConfig(ctx, kafkaUrl, Config{
		Sync:              true,
		SyncIdempotent:    true,
		PartitionNum:      1,
		ReplicationFactor: 1,
		InitTopics:        true,
	})
	if err != nil {
		t.Error(err)
		return
	}

	const topics = 8
	errs := make([]error, topics)
	produceWg := &sync.WaitGroup{}
	for i := range errs {
		produceWg.Add(1)
		go func(i int) {
			defer produceWg.Done()
			errs[i] = producer.Produce(fmt.Sprintf("test-concurrent-new-topic-%v", i), "msg")
		}(i)
	}
	produceWg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("produce to topic %v: %v", i, err)
		}
	}
}
