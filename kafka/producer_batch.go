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
	"time"

	"github.com/segmentio/kafka-go"
)

// BatchMaxMessages is the most messages the sync producer puts into one produce request of ProduceBatch. A request
// also ends at the kafka-go default of 1 MiB.
const BatchMaxMessages = 1000

// batchFlushTimeout is how long the sync batch writer waits for a request that is not full. ProduceBatch hands over
// all its messages at once, so only the last request of a call waits, and it waits this long.
const batchFlushTimeout = 5 * time.Millisecond

// Message is one message of ProduceBatch.
type Message struct {
	Key   string
	Value []byte
	Time  time.Time
}

// BatchProducer writes several messages to one topic in one call. SyncProducer and AsyncProducer implement it; it is
// not part of ProducerInterface, so implementations of that interface outside this package keep compiling.
type BatchProducer interface {
	// ProduceBatch writes the messages in their order. The sync producer returns once every message is acknowledged.
	// A failed call can leave a part of the messages written: they go out in requests of up to BatchMaxMessages, and
	// the error is a kafka.WriteErrors with one entry per message.
	ProduceBatch(topic string, messages []Message) error
}

func toKafkaMessages(topic string, messages []Message) []kafka.Message {
	result := make([]kafka.Message, len(messages))
	for i, m := range messages {
		result[i] = kafka.Message{Topic: topic, Key: []byte(m.Key), Value: m.Value, Time: m.Time}
	}
	return result
}

func (this *SyncProducer) ProduceBatch(topic string, messages []Message) error {
	if this.isClosed.Load() {
		return errProducerClosed
	}
	if len(messages) == 0 {
		return nil
	}
	this.logger.Debug("kafka produce sync batch", "topic", topic, "count", len(messages))
	if this.initTopic {
		err := this.usedTopics.EnsureTopic(topic, this.kafkaBootstrapUrl, this.topicConfigMap, this.partitionsNum, this.replicationFactor)
		if err != nil {
			this.logger.Warn("unable to ensure topic", "error", err)
		}
	}
	writer := this.batchProducer
	if writer == nil {
		//a SyncProducer not built by PrepareProducerWithConfig
		writer = this.producer
	}
	return writeMessages(writer, toKafkaMessages(topic, messages)...)
}

func (this *AsyncProducer) ProduceBatch(topic string, messages []Message) error {
	if this.isClosed.Load() {
		return errProducerClosed
	}
	if len(messages) == 0 {
		return nil
	}
	this.logger.Debug("kafka produce async batch", "topic", topic, "count", len(messages))
	if this.initTopic {
		err := this.usedTopics.EnsureTopic(topic, this.kafkaBootstrapUrl, this.topicConfigMap, this.partitionsNum, this.replicationFactor)
		if err != nil {
			this.logger.Warn("unable to ensure topic", "error", err)
		}
	}
	return writeMessages(this.producer, toKafkaMessages(topic, messages)...)
}
