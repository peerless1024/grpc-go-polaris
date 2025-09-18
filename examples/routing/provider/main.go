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
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/peer"

	grpcpolaris "github.com/polarismesh/grpc-go-polaris"
	"github.com/polarismesh/grpc-go-polaris/examples/common/pb"
)

var (
	listenPort int
	labels     string
	namespace  string
	service    string
)

func initArgs() {
	flag.StringVar(&labels, "labels", "", "service labels, format: key1=value1&key2=value2")
	flag.IntVar(&listenPort, "port", 0, "listen port (0 for random port)")
	flag.StringVar(&namespace, "namespace", "default", "service namespace")
	flag.StringVar(&service, "service", "RouteEchoServerGRPC", "service name")
}

// EchoVersionService gRPC echo service struct
type EchoVersionService struct {
	labels string
	port   int
}

// Echo gRPC testing method with enhanced logging
func (h *EchoVersionService) Echo(ctx context.Context, req *pb.EchoRequest) (*pb.EchoResponse, error) {
	startTime := time.Now()

	// 获取客户端信息
	clientAddr := "unknown"
	if p, ok := peer.FromContext(ctx); ok {
		clientAddr = p.Addr.String()
	}

	log.Printf("[REQUEST] Received echo request from client %s: value='%s'", clientAddr, req.Value)

	// 构造响应
	response := &pb.EchoResponse{
		Value: fmt.Sprintf("echo: %s, from %s (port: %d)", req.Value, h.labels, h.port),
	}

	duration := time.Since(startTime)
	log.Printf("[RESPONSE] Sent echo response to client %s: value='%s', duration=%v",
		clientAddr, response.Value, duration)

	return response, nil
}

func main() {
	// 设置日志格式
	log.SetFlags(log.LstdFlags | log.Lshortfile)
	log.Printf("[STARTUP] Starting RouteEcho gRPC Provider Service...")

	// 初始化参数
	initArgs()
	flag.Parse()

	log.Printf("[STARTUP] Service configuration:")
	log.Printf("[STARTUP]   - Namespace: %s", namespace)
	log.Printf("[STARTUP]   - Service: %s", service)
	log.Printf("[STARTUP]   - Labels: %s", labels)
	log.Printf("[STARTUP]   - Listen Port: %d", listenPort)

	// 验证必要参数
	if namespace == "" || service == "" {
		log.Fatalf("[ERROR] Namespace and service name are required")
	}

	// 创建监听器
	address := fmt.Sprintf("0.0.0.0:%d", listenPort)
	log.Printf("[STARTUP] Creating TCP listener on %s...", address)

	listen, err := net.Listen("tcp", address)
	if err != nil {
		log.Fatalf("[ERROR] Failed to create listener on %s: %v", address, err)
	}

	actualPort := listen.Addr().(*net.TCPAddr).Port
	listenAddr := listen.Addr().String()
	log.Printf("[STARTUP] Successfully created listener on %s (actual port: %d)", listenAddr, actualPort)

	// 创建gRPC服务器
	log.Printf("[STARTUP] Creating gRPC server...")
	srv := grpc.NewServer()

	// 注册服务
	echoService := &EchoVersionService{
		labels: labels,
		port:   actualPort,
	}
	pb.RegisterEchoServerServer(srv, echoService)
	log.Printf("[STARTUP] Registered EchoServer service")

	// 转换元数据
	metadata := convertMetadata()
	log.Printf("[STARTUP] Service metadata: %+v", metadata)

	// 启动Polaris服务
	log.Printf("[STARTUP] Starting Polaris gRPC server...")
	log.Printf("[STARTUP] Service will be registered to Polaris with:")
	log.Printf("[STARTUP]   - Namespace: %s", namespace)
	log.Printf("[STARTUP]   - Service Name: %s", service)
	log.Printf("[STARTUP]   - Listen Address: %s", listenAddr)
	log.Printf("[STARTUP]   - Metadata: %+v", metadata)

	if err := grpcpolaris.Serve(srv, listen,
		grpcpolaris.WithServerNamespace(namespace),
		grpcpolaris.WithServiceName(service),
		grpcpolaris.WithServerMetadata(metadata),
	); err != nil {
		log.Fatalf("[ERROR] Failed to serve: %v", err)
	}

	log.Printf("[SHUTDOWN] Service stopped")
}

// convertMetadata 将标签字符串转换为元数据映射
// 格式: key1=value1&key2=value2
func convertMetadata() map[string]string {
	if len(labels) == 0 {
		log.Printf("[METADATA] No labels provided, using empty metadata")
		return map[string]string{}
	}

	log.Printf("[METADATA] Converting labels to metadata: %s", labels)
	values := strings.Split(labels, "&")
	meta := make(map[string]string)

	for i, value := range values {
		entry := strings.Split(value, "=")
		if len(entry) == 2 {
			key := strings.TrimSpace(entry[0])
			val := strings.TrimSpace(entry[1])
			if key != "" && val != "" {
				meta[key] = val
				log.Printf("[METADATA] Added metadata: %s=%s", key, val)
			} else {
				log.Printf("[METADATA] Skipping invalid metadata entry: %s", value)
			}
		} else {
			log.Printf("[METADATA] Skipping malformed metadata entry %d: %s (expected format: key=value)", i, value)
		}
	}

	log.Printf("[METADATA] Final metadata map: %+v", meta)
	return meta
}
