/*
 * Copyright 2019 InfAI (CC SES)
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

package server

import (
	"context"
	"fmt"
	"io"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func Connectionlog(ctx context.Context, wg *sync.WaitGroup, mongourl string, permurl string, postgresip string) (hostport string, containerip string, err error) {
	log.Println("start connectionlog")
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "ghcr.io/senergy-platform/connectionlog:v2.0.0",
			ExposedPorts: []string{"8080/tcp"},
			WaitingFor: wait.ForAll(
				wait.ForListeningPort("8080/tcp"),
			),
			Env: map[string]string{
				"MONGO_URL":          mongourl,
				"PERMISSIONS_V2_URL": permurl,
				"POSTGRES_HOST":      postgresip,
				"POSTGRES_PORT":      "5432",
				"POSTGRES_USER":      postgresUser,
				"POSTGRES_PW":        postgresPw,
				"POSTGRES_DB":        postgresDb,
			},
			AlwaysPullImage: true,
		},
		Started: true,
	})
	if err != nil {
		return "", "", err
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		defer func() {
			log.Println("DEBUG: remove container connectionlog", c.Terminate(context.Background()))
		}()
		<-ctx.Done()
		reader, err := c.Logs(context.Background())
		if err != nil {
			log.Println("ERROR: unable to get container log")
			return
		}
		buf := new(strings.Builder)
		io.Copy(buf, reader)
		fmt.Println("CONNECTION-LOG: ------------------------------------------")
		fmt.Println(buf.String())
		fmt.Println("\n---------------------------------------------------------------")
	}()

	containerip, err = c.ContainerIP(ctx)
	if err != nil {
		return "", "", err
	}
	temp, err := c.MappedPort(ctx, "8080/tcp")
	if err != nil {
		return "", "", err
	}
	hostport = temp.Port()

	return hostport, containerip, err
}

const (
	// postgresDb, postgresUser and postgresPw are what the Timescale fixture provisions for the worker and connection-log.
	postgresDb   = "connectionlog"
	postgresUser = "connectionlog"
	postgresPw   = "pw"
)

func ConnectionlogWorker(ctx context.Context, wg *sync.WaitGroup, mongourl string, postgresip string, kafkaUrl string) (err error) {
	log.Println("start connectionlog worker")
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image: "ghcr.io/senergy-platform/connectionlog-worker:v2.0.0",
			Env: map[string]string{
				"DEVICE_REPOSITORY_URL": "-",
				"MONGO_URL":             mongourl,
				"POSTGRES_HOST":         postgresip,
				"POSTGRES_PORT":         "5432",
				"POSTGRES_USER":         postgresUser,
				"POSTGRES_PW":           postgresPw,
				"POSTGRES_DB":           postgresDb,
				"KAFKA_URL":             kafkaUrl,
				"DEBUG":                 "true",
			},
		},
		Started: true,
	})
	if err != nil {
		return err
	}

	wg.Add(1)
	go func() {
		go func() {
			defer wg.Done()
			defer func() {
				log.Println("DEBUG: remove container connectionlog worker", c.Terminate(context.Background()))
			}()
			<-ctx.Done()
			reader, err := c.Logs(context.Background())
			if err != nil {
				log.Println("ERROR: unable to get container log")
				return
			}
			buf := new(strings.Builder)
			io.Copy(buf, reader)
			fmt.Println("CONNECTION-LOG WORKER: ------------------------------------------")
			fmt.Println(buf.String())
			fmt.Println("\n---------------------------------------------------------------")
		}()
	}()

	return nil
}

// Timescale starts the image of the production serving layer and provisions what the worker and connection-log expect
// to find: the role connectionlog, the database connectionlog owned by it and the timescaledb extension in it.
// The worker creates its tables itself.
func Timescale(ctx context.Context, wg *sync.WaitGroup) (hostport string, containerip string, err error) {
	log.Println("start connectionlog timescale")
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "timescale/timescaledb-ha:pg18.6-ts2.29.2",
			ExposedPorts: []string{"5432/tcp"},
			WaitingFor:   wait.ForListeningPort("5432/tcp"),
			Env: map[string]string{
				"POSTGRES_PASSWORD": "superuser-pw",
			},
		},
		Started: true,
	})
	if err != nil {
		return "", "", err
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		<-ctx.Done()
		log.Println("DEBUG: remove container connectionlog timescale", c.Terminate(context.Background()))
	}()

	// the port is open during the entrypoint's temporary init run already, so retry until the final server answers
	psql := func(database string, statement string) (string, error) {
		code, reader, err := c.Exec(ctx, []string{"psql", "-U", "postgres", "-d", database, "-v", "ON_ERROR_STOP=1", "-tA", "-c", statement})
		if err != nil {
			return "", err
		}
		out, _ := io.ReadAll(reader)
		if code != 0 {
			return string(out), fmt.Errorf("psql exited with %d: %s", code, out)
		}
		return string(out), nil
	}
	deadline := time.Now().Add(120 * time.Second)
	for {
		_, err = psql("postgres", "SELECT 1")
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			return "", "", fmt.Errorf("timescale does not accept connections: %w", err)
		}
		time.Sleep(500 * time.Millisecond)
	}
	for _, step := range []struct{ database, statement string }{
		{"postgres", "CREATE ROLE " + postgresUser + " LOGIN PASSWORD '" + postgresPw + "'"},
		{"postgres", "CREATE DATABASE " + postgresDb + " OWNER " + postgresUser},
		{postgresDb, "CREATE EXTENSION IF NOT EXISTS timescaledb"},
	} {
		if _, err = psql(step.database, step.statement); err != nil {
			return "", "", err
		}
	}

	containerip, err = c.ContainerIP(ctx)
	if err != nil {
		return "", "", err
	}
	temp, err := c.MappedPort(ctx, "5432/tcp")
	if err != nil {
		return "", "", err
	}
	hostport = temp.Port()

	return hostport, containerip, err
}
