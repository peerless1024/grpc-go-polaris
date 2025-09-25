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
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/polarismesh/polaris-go"
	"github.com/polarismesh/polaris-go/pkg/config"
	"google.golang.org/grpc/peer"

	grpcpolaris "github.com/polarismesh/grpc-go-polaris"
	"github.com/polarismesh/grpc-go-polaris/examples/common/pb"
)

var (
	configPath string
	namespace  string
	service    string
)

func initArgs() {
	flag.StringVar(&configPath, "config", "./polaris.yaml", "path for config file")
	flag.StringVar(&namespace, "namespace", "default", "namespace")
	flag.StringVar(&service, "service", "QuickStartEchoServerGRPC", "service")
}

const (
	listenPort = 0
)

// EchoQuickStartService gRPC echo service struct
type EchoQuickStartService struct {
	address    string
	actualPort int
}

// Echo gRPC testing method
func (h *EchoQuickStartService) Echo(ctx context.Context, req *pb.EchoRequest) (*pb.EchoResponse, error) {
	log.Printf("[REQUEST] Received echo request: value=%s", req.Value)
	startTime := time.Now()
	// 获取客户端IP地址
	clientIP := "unknown"
	if p, ok := peer.FromContext(ctx); ok {
		clientIP = p.Addr.String()
	}
	log.Printf("[REQUEST] 收到请求: %s, 客户端IP: %s", req.Value, clientIP)
	response := &pb.EchoResponse{Value: fmt.Sprintf("echo: %s, client:%s, my addr:%s, my port: %d", req.Value, clientIP,
		h.address, h.actualPort)}

	duration := time.Since(startTime)
	log.Printf("[RESPONSE] Sent echo response: value=%s, duration=%v", response.Value, duration)

	return response, nil
}

func main() {
	// 设置日志格式
	log.SetFlags(log.LstdFlags | log.Lshortfile)
	initArgs()
	flag.Parse()
	if len(namespace) == 0 || len(service) == 0 {
		log.Print("namespace and service are required")
		return
	}
	log.Printf("[STARTUP] Starting gRPC service with namespace=%s, service=%s", namespace, service)

	address := fmt.Sprintf("0.0.0.0:%d", listenPort)
	log.Printf("[STARTUP] Attempting to listen on address: %s", address)
	listen, err := net.Listen("tcp", address)
	if err != nil {
		log.Fatalf("[ERROR] Failed to listen on addr %s: %v", address, err)
	}
	log.Printf("[STARTUP] Successfully listening on port: %d", listen.Addr().(*net.TCPAddr).Port)

	cfg, err := config.LoadConfigurationByFile(configPath)
	if err != nil {
		log.Fatalf("[ERROR] Failed to load config file %s: %v", configPath, err)
	}
	log.Printf("[STARTUP] Successfully loaded configuration from: %s", configPath)

	sdkCtx, err := polaris.NewSDKContextByConfig(cfg)
	if nil != err {
		log.Fatalf("[ERROR] Failed to create SDK context, err is %v", err)
	}
	log.Printf("[STARTUP] Successfully created Polaris SDK context")
	defer sdkCtx.Destroy()

	host, err := getLocalHost(sdkCtx.GetConfig().GetGlobal().GetServerConnector().GetAddresses()[0])
	if err != nil {
		log.Fatalf("[ERROR] Failed to get local host, err is %v", err)
	}
	log.Printf("[STARTUP] Successfully determined local host: %s", host)

	srv, err := grpcpolaris.NewServer(grpcpolaris.WithSDKContext(sdkCtx),
		grpcpolaris.WithServerNamespace(namespace),
		grpcpolaris.WithServiceName(service),
		grpcpolaris.WithServerHost(host),
		grpcpolaris.WithDelayRegisterEnable(&grpcpolaris.WaitDelayStrategy{WaitTime: 10 * time.Second}),
		grpcpolaris.WithGracefulStopEnable(10*time.Second))
	if err != nil {
		log.Fatalf("[ERROR] Failed to create gRPC server: %v", err)
	}
	log.Printf("[STARTUP] Successfully created gRPC server with Polaris integration")

	pb.RegisterEchoServerServer(srv.Server, &EchoQuickStartService{
		address:    host,
		actualPort: listen.Addr().(*net.TCPAddr).Port,
	})
	log.Printf("[STARTUP] Successfully registered EchoServer service")

	// 设置优雅关闭
	go func() {
		sigChan := make(chan os.Signal, 1)
		signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
		sig := <-sigChan
		log.Printf("[SHUTDOWN] 收到信号 %v, 开始优雅关闭...", sig)
		srv.Stop()
		log.Println("[SHUTDOWN] 服务已优雅关闭")
		os.Exit(0)
	}()

	// 启动服务
	log.Printf("[STARTUP] Starting gRPC server, ready to accept requests...")
	if err := srv.Serve(listen); nil != err {
		log.Printf("[ERROR] Server serve error: %v", err)
	}
}

func getLocalHost(serverAddr string) (string, error) {
	log.Printf("[STARTUP] Determining local host by connecting to Polaris server: %s", serverAddr)
	conn, err := net.Dial("tcp", serverAddr)
	if err != nil {
		return "", err
	}
	localAddr := conn.LocalAddr().String()
	colonIdx := strings.LastIndex(localAddr, ":")
	if colonIdx > 0 {
		return localAddr[:colonIdx], nil
	}
	return localAddr, nil
}
