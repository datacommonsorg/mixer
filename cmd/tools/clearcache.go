// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// A tool to flush (clear) the redis cache.
// This tool is intended to be run on a kubernetes container.

// Usage on kubernetes (reads REDIS_INFO, REDIS_PASSWORD, REDIS_CA_CERT from env):
// /go/bin/tools/clearcache [--redis_host=REDIS_HOST] [--redis_port=REDIS_PORT]
// Usage on local:
// go run cmd/tools/clearcache.go --redis_host=REDIS_HOST [--redis_port=REDIS_PORT]
package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	dcredis "github.com/datacommonsorg/mixer/internal/server/redis"
	"github.com/go-redis/redis/v8"
)

var (
	redisHost = flag.String("redis_host", "", "The redis host. If empty, resolved from REDIS_INFO env var.")
	redisPort = flag.String("redis_port", "6379", "The redis port (used when --redis_host is set).")
)

func main() {
	flag.Parse()

	var redisAddr string
	if *redisHost != "" {
		redisAddr = fmt.Sprintf("%s:%s", *redisHost, *redisPort)
	} else {
		redisInfo := os.Getenv("REDIS_INFO")
		if redisInfo == "" {
			fmt.Println("REDIS_INFO not configured and --redis_host not specified; skipping cache clear.")
			return
		}
		var err error
		redisAddr, err = dcredis.GetRedisAddress(redisInfo)
		if err != nil {
			fmt.Printf("Error resolving redis address from REDIS_INFO: %v\n", err)
			os.Exit(1)
		}
	}

	options, err := dcredis.BuildRedisOptions(redisAddr, &dcredis.CacheClientOptions{
		Password: os.Getenv("REDIS_PASSWORD"),
		CaCert:   os.Getenv("REDIS_CA_CERT"),
	})
	if err != nil {
		fmt.Printf("Error building redis client options: %v\n", err)
		os.Exit(1)
	}

	ctx := context.Background()
	rdb := redis.NewClient(options)
	defer func() {
		if err := rdb.Close(); err != nil {
			fmt.Printf("Warning: failed to close redis client: %v\n", err)
		}
	}()

	if err := rdb.FlushAll(ctx).Err(); err != nil {
		fmt.Printf("Error clearing redis cache: %s\n", redisAddr)
		fmt.Printf("Error: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Cleared redis cache: %s\n", redisAddr)
}
