/**
 * Tencent is pleased to support the open source community by making CL5 available.
 *
 * Copyright (C) 2019 THL A29 Limited, a Tencent company. All rights reserved.
 *
 * Licensed under the BSD 3-Clause License (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://opensource.org/licenses/BSD-3-Clause
 *
 * Unless required by applicable law or agreed to in writing, software distributed
 * under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
 * CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 */

package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/polarismesh/polaris-go/api"
	"github.com/polarismesh/polaris-go/pkg/config"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	grpcpolaris "github.com/polarismesh/grpc-go-polaris"
	"github.com/polarismesh/grpc-go-polaris/examples/common/pb"
)

var (
	configPath      string
	calleeNamespace string
	calleeService   string
)

func initArgs() {
	flag.StringVar(&configPath, "config", "./polaris.yaml", "path for config file")
	flag.StringVar(&calleeNamespace, "calleeNamespace", "default", "calleeNamespace")
	flag.StringVar(&calleeService, "calleeService", "QuickStartEchoServerGRPC", "calleeService")
}

const (
	listenPort = 18080
)

func main() {
	// 设置日志格式
	log.SetFlags(log.LstdFlags | log.Lshortfile)
	initArgs()
	flag.Parse()

	log.Printf("[STARTUP] Consumer service starting with parameters:")
	log.Printf("[STARTUP]   Config path: %s", configPath)
	log.Printf("[STARTUP]   Callee namespace: %s", calleeNamespace)
	log.Printf("[STARTUP]   Callee service: %s", calleeService)

	if len(calleeNamespace) == 0 || len(calleeService) == 0 {
		log.Print("[ERROR] calleeNamespace and calleeService are required")
		return
	}

	// grpc客户端连接获取
	ctx, cancel := context.WithCancel(context.Background())
	grpcpolaris.GetLogger().SetLevel(grpcpolaris.LogDebug)

	cfg, err := config.LoadConfigurationByFile(configPath)
	if err != nil {
		log.Fatalf("[ERROR] fail to load config file %s: %v", configPath, err)
	}
	log.Printf("[STARTUP] Polaris config loaded successfully from %s", configPath)

	conn, err := grpcpolaris.DialContext(ctx, fmt.Sprintf("polaris://%s", calleeService),
		grpcpolaris.WithGRPCDialOptions(grpc.WithTransportCredentials(insecure.NewCredentials())),
		grpcpolaris.WithPolarisConfig(cfg),
		grpcpolaris.WithClientNamespace(calleeNamespace),
		grpcpolaris.WithDisableRouter(),
		grpcpolaris.WithDisableCircuitBreaker(),
	)
	if err != nil {
		log.Fatal("[ERROR] Failed to create gRPC connection:", err)
	}
	log.Printf("[STARTUP] gRPC connection established to service: %s/%s", calleeNamespace, calleeService)

	echoClient := pb.NewEchoServerClient(conn)

	indexHandler := func(w http.ResponseWriter, r *http.Request) {
		startTime := time.Now()
		log.Printf("[REQUEST] Received HTTP request: %s %s from %s", r.Method, r.URL.Path, r.RemoteAddr)

		err := r.ParseForm()
		if nil != err {
			log.Printf("[ERROR] fail to parse request form: %v\n", err)
			w.WriteHeader(500)
			_, _ = w.Write([]byte(err.Error()))
			return
		}
		values := r.Form["value"]
		log.Printf("[REQUEST] Parsed form values: %v", values)
		var value string
		if len(values) > 0 {
			value = values[0]
		}

		ctx := metadata.NewIncomingContext(context.Background(), metadata.MD{})

		if len(r.Header.Get("uid")) != 0 {
			ctx = metadata.AppendToOutgoingContext(ctx, "uid", r.Header.Get("uid"))
			// 请求时设置本次请求的负载均衡算法
			ctx = grpcpolaris.RequestScopeLbPolicy(ctx, api.LBPolicyRingHash)
			ctx = grpcpolaris.RequestScopeLbHashKey(ctx, r.Header.Get("uid"))
			log.Printf("[REQUEST] Using RingHash LB with uid: %s", r.Header.Get("uid"))
		}

		resp, err := echoClient.Echo(ctx, &pb.EchoRequest{Value: value})
		duration := time.Since(startTime)

		log.Printf("[RESPONSE] gRPC call completed in %v, resp (%v), err(%v)", duration, resp, err)
		if nil != err {
			log.Printf("[ERROR] gRPC call failed: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(err.Error()))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(resp.GetValue()))
		log.Printf("[RESPONSE] Successfully sent response: %s", resp.GetValue())
	}

	http.HandleFunc("/echo", indexHandler)
	log.Printf("[STARTUP] HTTP handler registered for /echo endpoint")

	go func() {
		addr := fmt.Sprintf(":%d", listenPort)
		log.Printf("[STARTUP] Starting HTTP server on %s", addr)
		if err := http.ListenAndServe(addr, nil); nil != err {
			log.Fatal("[ERROR] HTTP server failed to start:", err)
		}
	}()

	log.Printf("[STARTUP] Consumer service started successfully!")
	log.Printf("[STARTUP] Ready to receive requests at http://localhost:%d/echo", listenPort)

	runMainLoop(conn, cancel)
}

func runMainLoop(conn *grpc.ClientConn, cancel context.CancelFunc) {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, []os.Signal{
		syscall.SIGINT, syscall.SIGTERM,
		syscall.SIGSEGV,
	}...)

	for s := range ch {
		log.Printf("[SHUTDOWN] Received signal(%+v), initiating graceful shutdown", s)
		cancel()
		conn.Close()
		grpcpolaris.ClosePolarisContext()
		log.Printf("[SHUTDOWN] All resources cleaned up, exiting...")
		return
	}
}
