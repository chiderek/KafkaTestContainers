package test

import (
	"context"
	"fmt"
	"log"

	"github.com/docker/go-connections/nat"
	"github.com/testcontainers/testcontainers-go"
	testContainersKafka "github.com/testcontainers/testcontainers-go/modules/kafka"

	"github.com/segmentio/kafka-go"
)

type globalKafkaContainer struct {
	testContainer *testcontainers.Container
	client        kafka.Client
}

var globalKc *globalKafkaContainer

func InitKafka(ctx context.Context) {

	kafkaContainer, err := testContainersKafka.Run(ctx,
		// "confluentinc/confluent-local:7.5.0",
		"confluentinc/cp-kafka:7.2.15",
		testContainersKafka.WithClusterID("test-cluster"),
	)

	defer func() {
		if err := testcontainers.TerminateContainer(kafkaContainer); err != nil {
			log.Printf("failed to terminate container: %s", err)
		}
	}()
	if err != nil {
		log.Printf("failed to start container: %s", err)
		return
	}

	mappedPort, err := kafkaContainer.MappedPort(ctx, nat.Port("9093/tcp"))

	if err != nil {
		fmt.Sprintln("error getting mapped port")
	}

	client := createKafkaClient(ctx, mappedPort)

	globalKc = &globalKafkaContainer{
		testContainer: &kafkaContainer.Container,
		client:        *client,
	}
}

func createKafkaClient(ctx context.Context, port nat.Port) *kafka.Client {
	sPort := string(port)

	cUrl := fmt.Sprintf("localhost:%s", sPort)

	return &kafka.Client{
		Addr: kafka.TCP(cUrl),
	}
}
