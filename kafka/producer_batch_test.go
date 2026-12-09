/*
 * Copyright 2026 InfAI (CC SES)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package kafka

import (
	"context"
	"log/slog"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/SENERGY-Platform/device-repository/v3/lib/tests/docker"
	"github.com/segmentio/kafka-go"
)

// A batch reaches the topic complete and in its order, with key and time of each message, also when the topic does
// not exist yet and needs more than one produce request (BatchMaxMessages).
func TestSyncProducer_ProduceBatch(t *testing.T) {
	wg := &sync.WaitGroup{}
	defer wg.Wait()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	kafkaUrl, err := docker.Kafka(ctx, wg)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Second) //as the other tests: the broker creates no topic right after its start
	producer, err := PrepareProducer(ctx, kafkaUrl, true, true, 1, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	const topic, count = "batch", 2*BatchMaxMessages + 500
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	messages := make([]Message, count)
	for i := range messages {
		messages[i] = Message{Key: "device", Value: []byte(strconv.Itoa(i)), Time: base.Add(time.Duration(i) * time.Minute)}
	}
	start := time.Now()
	if err = producer.(BatchProducer).ProduceBatch(topic, messages); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d messages in %s", count, time.Since(start))

	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{kafkaUrl}, Topic: topic, Partition: 0, MaxWait: 100 * time.Millisecond})
	defer reader.Close()
	readCtx, readCancel := context.WithTimeout(ctx, 30*time.Second)
	defer readCancel()
	for i := 0; i < count; i++ {
		msg, err := reader.ReadMessage(readCtx)
		if err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
		if string(msg.Value) != strconv.Itoa(i) || string(msg.Key) != "device" || !msg.Time.Equal(messages[i].Time) {
			t.Fatalf("message %d: got value %s, key %s, time %s", i, msg.Value, msg.Key, msg.Time)
		}
	}
}

func TestSyncProducer_ProduceBatchAfterClose(t *testing.T) {
	producer := &SyncProducer{logger: slog.Default(), producer: unreachableWriter(), batchProducer: unreachableWriter()}
	ctx, cancel := context.WithCancel(context.Background())
	producer.closeOnDone(ctx)
	cancel()
	deadline := time.Now().Add(time.Second)
	for !producer.isClosed.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if err := producer.ProduceBatch("t", []Message{{Value: []byte("x")}}); err != errProducerClosed {
		t.Fatalf("expected errProducerClosed, got %v", err)
	}
}
